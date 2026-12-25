use super::*;
use cortexkit_role_compaction::{
    read::Role,
    view::{Edit, EditOp, InsertAt, InsertedMessage, View},
};
use cortexkit_role_llm_runner::{
    baseline::{Baseline, BaselineReply},
    capabilities::{session::MID_RUN_APPLY, RICH_UI_STAMP},
    describe::RoleDescribe,
    display::{DisplayPage, DisplayRow},
    live::RunStarted,
    rich_ui::RichUiStamp,
};
use cortexkit_role_llm_runner_conformance::{
    PlanMidRunApplyObservation, PlanMidRunModelRequest, PlanNotesFixture,
};
use model::PLAN_MID_RUN_APPLY_SESSION as SESSION;

const SUMMARY: &str = "Summary of the conformance conversation.";

async fn baseline(owner: &route::Route) -> Result<Baseline, HarnessError> {
    let reply: BaselineReply =
        serde_json::from_value(request(owner, "session.baseline", json!({})).await?)
            .map_err(error)?;
    reply
        .baseline
        .ok_or_else(|| error("session.baseline omitted the baseline"))
}

async fn rows(owner: &route::Route) -> Result<Vec<DisplayRow>, HarnessError> {
    let reply: DisplayPage = serde_json::from_value(
        request(
            owner,
            "session.history",
            json!({"form":"display","from_ordinal":1,"limit":100}),
        )
        .await?,
    )
    .map_err(error)?;
    Ok(reply
        .messages
        .into_iter()
        .map(|message| message.row)
        .collect())
}

async fn run_started(owner: &route::Route, run: &str) -> Result<Option<RunStarted>, HarnessError> {
    frames(
        owner,
        json!({"from":cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
    )
    .await?
    .into_iter()
    .map(|frame| frame["event"].clone())
    .find(|event| event["type"] == "run_started" && event["run_id"] == run)
    .map(|event| serde_json::from_value(event).map_err(error))
    .transpose()
}

fn provider_stamp(subject: &Subject, phase: &str) -> Result<Option<RichUiStamp>, HarnessError> {
    let state = subject.model.shared.0.lock().unwrap();
    state
        .mid_run_system_answers
        .get(phase)
        .and_then(|answer| answer.get("rich_ui"))
        .map(|stamp| serde_json::from_value(stamp.clone()).map_err(error))
        .transpose()
}

fn captured(subject: &Subject) -> Result<Vec<PlanMidRunModelRequest>, HarnessError> {
    let model = subject.model(SESSION);
    let state = subject.model.shared.0.lock().unwrap();
    let raw: Vec<_> = state
        .raw
        .iter()
        .filter(|capture| capture.model == model)
        .collect();
    let decoded = model::observations(&state, SESSION);
    if raw.len() != decoded.len() {
        return Err(error(
            "raw and decoded model captures disagree on the number of attempts",
        ));
    }
    Ok(raw
        .into_iter()
        .zip(decoded)
        .map(|(raw, decoded)| PlanMidRunModelRequest::new(raw.body.clone(), decoded))
        .collect())
}

async fn hand_over_summary(root: &Path) -> Result<(), HarnessError> {
    // Keep the open tool loop intact. Adding a message at its first history
    // position invalidates the cached history without changing the saved rows.
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("head", Role::User, vec![SUMMARY.into()]),
            },
        )],
    );
    let route = compaction_route(root, SESSION).await?;
    let mut stream = route.stream.lock().await;
    let send = json!({"method":"session.apply_view","params":{"view":view}});
    let reply = route::rpc(&mut stream, route.channel, route.epoch, 1, send)
        .await
        .map_err(route_failure)?;
    match reply {
        Reply::Response(answer) if answer["answer"] == "accepted" => Ok(()),
        other => Err(error(format!(
            "compaction view was not accepted: {other:?}"
        ))),
    }
}

struct ReleaseTool<'a>(&'a Subject, String);

impl Drop for ReleaseTool<'_> {
    fn drop(&mut self) {
        let mut state = self.0.model.shared.0.lock().unwrap();
        state.released.push(std::mem::take(&mut self.1));
        drop(state);
        self.0.model.shared.1.notify_all();
    }
}

pub(in super::super) async fn observe_plan_apply(
    subject: &Subject,
    root: &Path,
    fixture: &PlanNotesFixture,
    mut script: Script,
) -> Result<PlanMidRunApplyObservation, HarnessError> {
    let call = script
        .turns
        .first_mut()
        .and_then(|turn| {
            turn.parts.iter_mut().find_map(|part| match part {
                ScriptedPart::ToolCall(call) => Some(call),
                _ => None,
            })
        })
        .ok_or_else(|| error("mid-run plan script is missing the opening call"))?;
    call.hold = true;
    let tool = ReleaseTool(subject, call.arguments.to_string());
    let _model_release = ReleaseModel {
        subject,
        sessions: vec![SESSION.into()],
    };
    subject.install_script(SESSION, script).await?;
    let instance = subject.launch(root).await?;
    let stamp = subject.owner_stamp();
    let owner = subject.bound_root(root, SESSION, &stamp).await?;
    let describe: RoleDescribe =
        serde_json::from_value(request(&owner, "role.describe", json!({})).await?)
            .map_err(error)?;
    let stamped = describe.declares(RICH_UI_STAMP);

    // Both tools start offered so that the replacement only removes a tool.
    let compaction = json!({"provider": COMPACTION_PROVIDER, "preset": COMPACTION_PRESET});
    let mut send = Value::Object(
        subject
            .send_fields_with_tools(
                SESSION,
                true,
                &[fixture.removed_tool.as_str(), PLAN_NOTES_KEPT_TOOL],
            )
            .ok_or_else(|| error("the adapter supplied no opening plan"))?,
    );
    send["plan"]["compaction_item"] = compaction.clone();
    send["plan"]["system_text_items"] = json!([{"provider":subject.tool_provider_module(),
        "preset":"conformance", "params":{"plan_notes_text":"Use the original instructions."}}]);
    let mut replacement = Value::Object(fixture.plan.clone());
    replacement["compaction_item"] = compaction;
    if stamped {
        send["plan"]["system_text_items"][0]["params"]["mid_run_stamp_phase"] = json!("initial");
        replacement["system_text_items"][0]["params"]["mid_run_stamp_phase"] = json!("replacement");
    }
    send["send_id"] = json!("initial");
    send["prompt"] = json!("Start the conformance conversation.");
    let admission = request(&owner, "session.send", send).await?;
    let mut observed = PlanMidRunApplyObservation::default();
    observed.session_capabilities = match describe.session_capabilities_from.as_deref() {
        Some("admission") => admission["baseline"]["session_capabilities"]
            .as_object()
            .cloned()
            .unwrap_or_default(),
        Some("baseline") => baseline(&owner).await?.session_capabilities,
        other => {
            return Err(error(format!(
                "unknown session capability source: {other:?}"
            )))
        }
    };
    if observed.session_capabilities.get(MID_RUN_APPLY) != Some(&Value::Bool(true)) {
        return Ok(observed);
    }
    let run = admission["run_id"]
        .as_str()
        .ok_or_else(|| error(format!("send has no run: {admission}")))?;

    // Wait until the first call is already admitted. The refresh is allowed to
    // refuse future calls to that tool, but cannot take the result of this one away.
    let opening_call = tokio::time::timeout(Duration::from_secs(60), async {
        while !subject
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .counts
            .contains_key(&tool.1)
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    if opening_call.is_err() {
        let offered: Vec<_> = captured(subject)?
            .into_iter()
            .map(|request| request.input.tools)
            .collect();
        let status = request(&owner, "run.status", json!({"run_id":run})).await;
        return Err(error(format!(
            "the opening call did not reach the provider; tools by model request: {offered:?}; run status: {status:?}"
        )));
    }
    request(
        &owner,
        "session.refresh",
        json!({"generation":1, "policy":"notes_until_rebuild",
        "plan":replacement, "system_note":fixture.system_note}),
    )
    .await?;
    observed.baseline_before_apply = Some(baseline(&owner).await?);
    observed.old_plan_stamp = provider_stamp(subject, "initial")?;
    observed.new_plan_stamp = provider_stamp(subject, "replacement")?;
    hand_over_summary(root).await?;
    subject.hold_next_model_step(SESSION).await?;
    let model = subject.model(SESSION);
    subject
        .model
        .shared
        .0
        .lock()
        .unwrap()
        .hold_model_retries
        .insert(model);
    drop(tool);
    subject.await_model_step(SESSION).await?;

    observed.requests_before_restart = captured(subject)?;
    if let Some(second) = observed.requests_before_restart.get(1) {
        let input: Value = serde_json::from_slice(&second.body).map_err(error)?;
        let first = input["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|message| message["role"] != "system");
        if !first.is_some_and(|message| message.to_string().contains(SUMMARY)) {
            return Err(error(
                "the later request did not render the summary as its first history message",
            ));
        }
    }
    observed.baseline_after_apply = Some(baseline(&owner).await?);
    observed.rows_before_restart = rows(&owner).await?;
    observed.run_started_before_restart = run_started(&owner, run).await?;
    let module_before = module(root).await?;
    let held_host = if subject.host == Host::OpenCode2 {
        Some(
            holder(root)?
                .host
                .ok_or_else(|| error("holder has no OpenCode process"))?,
        )
    } else {
        None
    };
    replace(&instance, &module_before, RestartMode::Crash).await?;
    let owner = subject.bound_root(root, SESSION, &stamp).await?;
    if let Some(host_before) = held_host {
        let host_after = holder(root)?
            .host
            .ok_or_else(|| error("holder lost OpenCode on module replacement"))?;
        if host_after.identity != host_before.identity {
            return Err(error("OpenCode was replaced together with the runner"));
        }
    } else {
        // Claude Code relaunches with the new module. Keep the answer held until
        // the resumed CLI asks for it, so the kit can compare both requests.
        let before = observed.requests_before_restart.len();
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if captured(subject)?.len() > before {
                    return Ok::<(), HarnessError>(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| error("Claude Code did not request the held answer again after restart"))??;
    }
    observed.baseline_after_restart = Some(baseline(&owner).await?);
    subject.release_model_step(SESSION).await?;
    observed.ended = Some(ended(&owner, run).await?);
    observed.rows_after_restart = rows(&owner).await?;
    observed.run_started_after_restart = run_started(&owner, run).await?;
    observed.requests_after_restart = captured(subject)?
        .into_iter()
        .skip(observed.requests_before_restart.len())
        .collect();
    Ok(observed)
}
