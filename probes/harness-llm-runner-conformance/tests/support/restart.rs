//! Conformance observations of a module-only replacement. The model/provider
//! recorders and the daemon live in this probe, outside the module being replaced.
use super::*;
use cortexkit_role_llm_runner::run::RunResult;
use cortexkit_role_llm_runner_conformance::{
    Reply, RestartMode, RestartPoint, RestartSurvivalObservation, SubscribeOutcome,
};
use thalamus_harness_module::process_identity::{read_identity, signal_process, ProcessIdentity};
use thalamus_holder::record::{read_record, HolderRecord};

#[path = "plan_mid_run.rs"]
mod plan_mid_run;
pub(super) use plan_mid_run::observe_plan_apply;

fn route_failure(failure: cortexkit_role_llm_runner_conformance::RouteFailure) -> HarnessError {
    error(format!("{failure:?}"))
}

async fn control(root: &Path, body: Value) -> Result<Value, HarnessError> {
    let mut stream = route::connect(&root.join("runtime/subc-connection.json")).await?;
    match route::rpc(&mut stream, 0, 0, 7, body)
        .await
        .map_err(route_failure)?
    {
        Reply::Response(value) => Ok(value),
        Reply::Error(value) => Err(error(format!("daemon control refused: {value:?}"))),
    }
}

async fn request(route: &route::Route, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route.request(method, params).await.map_err(route_failure)? {
        Reply::Response(value) => Ok(value),
        Reply::Error(value) => Err(error(format!("{method} refused: {value:?}"))),
    }
}

fn holder(root: &Path) -> Result<HolderRecord, HarnessError> {
    read_record(&root.join("data/cortexkit/thalamus-harness/holders/opencode2.json"))
        .map_err(error)?
        .ok_or_else(|| error("OpenCode has no held process record"))
}

async fn module(root: &Path) -> Result<ProcessIdentity, HarnessError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let census = control(root, json!({"op":"supervisor.spawn_snapshot"})).await?;
        if let Some(pid) = census["live"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["module_id"] == "thalamus-harness")
            .and_then(|entry| entry["pid"].as_u64())
            .and_then(|pid| u32::try_from(pid).ok())
        {
            if let Some(identity) = read_identity(pid).map_err(error)? {
                return Ok(identity);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(error("daemon has no live module"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn replace(
    instance: &Instance,
    before: &ProcessIdentity,
    mode: RestartMode,
) -> Result<ProcessIdentity, HarnessError> {
    match mode {
        RestartMode::Crash => {
            if !signal_process(before, libc::SIGKILL).map_err(error)? {
                return Err(error("module disappeared before its crash"));
            }
        }
        RestartMode::Orderly => {
            control(
                &instance.root,
                json!({"op":"supervisor.restart","module_id":"thalamus-harness"}),
            )
            .await?;
        }
        _ => return Err(error("unsupported restart mode")),
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let after = module(&instance.root).await?;
        if &after != before && read_identity(before.pid).map_err(error)?.as_ref() != Some(before) {
            return Ok(after);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(error("daemon did not reap and replace its module"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn frames(route: &route::Route, params: Value) -> Result<Vec<Value>, HarnessError> {
    match route.subscribe(params).await.map_err(route_failure)? {
        SubscribeOutcome::Events(frames) => Ok(frames),
        other => Err(error(format!("subscription refused: {other:?}"))),
    }
}

async fn ended(route: &route::Route, run: &str) -> Result<RunResult, HarnessError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let value = request(route, "run.result", json!({"run_id":run})).await?;
        let result: RunResult = serde_json::from_value(value).map_err(error)?;
        if result.state != "active" && result.state != "pending" {
            return Ok(result);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(error(format!("run did not finish: {result:?}")));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn text(row: &Value) -> String {
    if row["type"] == "user" {
        return row["text"].as_str().unwrap_or_default().to_owned();
    }
    row["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect()
}

fn projected_controls(
    rows: &[(native::EventPosition, Value)],
    resumed: &mut [Value],
) -> Result<Vec<Value>, HarnessError> {
    let mut controls = Vec::new();
    let mut wrappers = Vec::new();
    for (position, row) in rows {
        let event = &row["event"];
        let control = if event.is_object() {
            event.clone()
        } else {
            match event.as_str() {
                Some("run_started") => json!({"type":"run_started","run_id":row["run_id"]}),
                Some("run_ended") => {
                    let reason = row.get("reason").filter(|reason| !reason.is_null());
                    json!({"type":"run_finished","run_id":row["run_id"],"reason":reason.unwrap_or(&row["state"])})
                }
                Some("message") => json!({"type":"message_finished","mid":row["mid"]}),
                Some(name @ ("resume" | "send_accepted" | "delivered")) => {
                    wrappers.push((*position, name));
                    continue;
                }
                _ => return Err(error(format!("unrecognized stored event: {row}"))),
            }
        };
        controls.push(control);
    }

    // Runner bookkeeping has no typed host payload. Prove its raw replay against
    // SQLite, then retain each frame's sequence number while excluding only its
    // wrapper from the kit's host payload comparison.
    let mut wrappers = wrappers.into_iter();
    for frame in resumed {
        if frame["kind"] != "control" || frame.get("event").is_some() {
            continue;
        }
        let cursor = &frame["cursor"];
        let actual = cursor["wal_seq"]
            .as_i64()
            .zip(cursor["sub_index"].as_i64())
            .zip(frame["runner_event"].as_str());
        let expected = wrappers.next();
        if actual.is_none() || actual != expected {
            return Err(error(format!(
                "runner bookkeeping replay: expected {expected:?}, found {frame}"
            )));
        }
        frame["kind"] = json!("runner_bookkeeping");
    }
    if let Some(expected) = wrappers.next() {
        return Err(error(format!(
            "runner bookkeeping replay ended before {expected:?}"
        )));
    }
    Ok(controls)
}

#[test]
fn projected_controls_require_each_bookkeeping_cursor_in_order() {
    let stored = [
        ((2, 0), json!({"event":"resume"})),
        ((3, 0), json!({"event":"resume"})),
        ((3, 1), json!({"event":"message","mid":"m"})),
    ];
    let frames = [
        json!({"seq":1,"kind":"control","runner_event":"resume","cursor":{"wal_seq":2,"sub_index":0}}),
        json!({"seq":2,"kind":"control","runner_event":"resume","cursor":{"wal_seq":3,"sub_index":0}}),
        json!({"seq":3,"kind":"control","event":{"type":"message_finished","mid":"m"},"cursor":{"wal_seq":3,"sub_index":1}}),
    ];
    let mut reordered = frames.clone();
    reordered.swap(0, 1);
    assert!(projected_controls(&stored, &mut reordered).is_err());

    let mut resumed = frames.clone();
    assert_eq!(
        projected_controls(&stored, &mut resumed).unwrap(),
        vec![json!({"type":"message_finished","mid":"m"})]
    );
    assert_eq!(resumed[0]["kind"], "runner_bookkeeping");
    assert_eq!(resumed[0]["seq"], 1);
    assert_eq!(resumed[2], frames[2]);
}

fn failure_evidence(subject: &Subject, root: &Path, session: &str, reason: &str) {
    let state = subject.model.shared.0.lock().unwrap();
    let evidence = json!({"reason":reason,"provider_counts":state.counts,"provider_call_keys":state.dispatch_keys,
        "model_requests":state.requests,"stored_sends":native::sends(root,session).ok(),"stored_session":native::session(root,session).ok()});
    let _ = std::fs::write(
        root.join("restart-failure.log"),
        serde_json::to_vec_pretty(&evidence).unwrap(),
    );
}

fn native_control_expectation(
    rows: &[Value],
    initial_run: &str,
    later_run: &str,
    prior: &[Value],
) -> Result<Vec<Value>, HarnessError> {
    // The native transcript is independent of the module's event log. The scripted
    // exchange has exactly two user/reply pairs; their native ids and completion
    // facts determine the message controls, while the public sends name the runs.
    let messages: Vec<&Value> = rows
        .iter()
        .filter(|row| matches!(row["type"].as_str(), Some("user" | "assistant")))
        .collect();
    if messages.len() != 4
        || messages
            .iter()
            .enumerate()
            .any(|(index, row)| row["type"] != if index % 2 == 0 { "user" } else { "assistant" })
        || messages
            .iter()
            .skip(1)
            .step_by(2)
            .any(|row| row["finish"] != "stop")
    {
        return Err(error(
            "native transcript is not two completed user/reply exchanges",
        ));
    }
    let mid = |index: usize| {
        messages[index]["id"]
            .as_str()
            .ok_or_else(|| error("native transcript row has no message id"))
    };
    let first = mid(1)?;
    let user = mid(2)?;
    let last = mid(3)?;
    if !prior
        .iter()
        .any(|frame| frame["event"]["type"] == "message_started" && frame["event"]["mid"] == first)
    {
        return Err(error(
            "the partial native reply's start was not observed before restart",
        ));
    }
    Ok(vec![
        json!({"type":"message_finished","mid":first}),
        json!({"type":"run_finished","run_id":initial_run,"reason":"completed"}),
        json!({"type":"message_started","mid":user}),
        json!({"type":"message_finished","mid":user}),
        json!({"type":"run_started","run_id":later_run}),
        json!({"type":"message_started","mid":last}),
        json!({"type":"message_finished","mid":last}),
        json!({"type":"run_finished","run_id":later_run,"reason":"completed"}),
    ])
}

struct ReleaseModel<'a> {
    subject: &'a Subject,
    sessions: Vec<String>,
}

struct PausedHolder(ProcessIdentity);
impl PausedHolder {
    fn new(identity: ProcessIdentity) -> Result<Self, HarnessError> {
        if !signal_process(&identity, libc::SIGSTOP).map_err(error)? {
            return Err(error("the held process disappeared before the experiment"));
        }
        Ok(Self(identity))
    }
}
impl Drop for PausedHolder {
    fn drop(&mut self) {
        let _ = signal_process(&self.0, libc::SIGCONT);
    }
}

fn audit(root: &Path) -> Result<Vec<Value>, HarnessError> {
    let bytes = std::fs::read(root.join("host-calls.log")).map_err(error)?;
    if bytes.len() >= 256 * 1024 {
        return Err(error(
            "the independent native-request recorder reached its cap",
        ));
    }
    let complete = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .ok_or_else(|| error("native evidence has no complete arming header"))?;
    String::from_utf8(bytes[..=complete].to_vec())
        .map_err(error)?
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).map_err(error))
        .collect()
}

async fn unknown_head(
    route: &route::Route,
) -> Result<cortexkit_role_llm_runner::read::HeadMeta, HarnessError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let head: cortexkit_role_llm_runner::read::HeadMeta =
            serde_json::from_value(request(route, "session.head", json!({})).await?)
                .map_err(error)?;
        if head.host == Some(cortexkit_role_llm_runner::read::HostState::Unknown) {
            return Ok(head);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(error("a paused holder never became Unknown"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
impl Drop for ReleaseModel<'_> {
    fn drop(&mut self) {
        let mut state = self.subject.model.shared.0.lock().unwrap();
        for session in &self.sessions {
            let model = model::model_id(&mut state, session);
            state.model_holds.insert(model, model::ModelHold::Released);
        }
        drop(state);
        self.subject.model.shared.1.notify_all();
    }
}

pub(super) async fn observe(
    subject: &Subject,
    root: &Path,
    point: RestartPoint,
    mode: RestartMode,
    marker: &str,
) -> Result<RestartSurvivalObservation, HarnessError> {
    if !subject.host_survives_restart() {
        return Err(error("module-only survival was not selected"));
    }
    let session = format!("surviving-{marker}");
    let mut _release = ReleaseModel {
        subject,
        sessions: vec![session.clone()],
    };
    let held = matches!(point, RestartPoint::HeldToolCall);
    let handoff = matches!(point, RestartPoint::SendHandoff);
    let arguments = json!({"marker":marker});
    if held {
        // A held acknowledgment gives the provider reply custody. A lost synchronous
        // read-only result can instead be executed again after a restart.
        subject
            .install_held_reply(&session, &arguments, "reply_custody")
            .await?;
    }
    let first = if held {
        ScriptedTurn::new(vec![ScriptedPart::ToolCall(
            cortexkit_role_llm_runner_conformance::ScriptedToolCall {
                tool_call_id: format!("call-{marker}"),
                tool: "conformance_echo".into(),
                arguments: arguments.clone(),
                result: json!(marker),
                hold: false,
            },
        )])
    } else {
        ScriptedTurn::new(vec![ScriptedPart::Text(marker.into())])
    };
    subject
        .install_script(
            &session,
            Script {
                turns: vec![
                    first,
                    ScriptedTurn::new(vec![ScriptedPart::Text(marker.into())]),
                ],
            },
        )
        .await?;
    if !held {
        subject.hold_next_model_step(&session).await?;
        if matches!(point, RestartPoint::ModelStep) {
            let mut state = subject.model.shared.0.lock().unwrap();
            let model = model::model_id(&mut state, &session);
            state.midstream_models.insert(model);
        }
    }
    if handoff {
        private_dir(&root.join("handoff"))?;
        json_file(
            &root.join("handoff/arm"),
            &json!({"marker":"restart-survival-handoff-barrier/v1","send_id":json!([subject.owner_stamp().principal.trim_start_matches("reserved:"),"handoff"]).to_string()}),
        )?;
    }
    let instance = subject.launch(root).await?;
    let daemon = read_identity(instance.state.daemon.lock().unwrap().as_ref().unwrap().id())
        .map_err(error)?
        .ok_or_else(|| error("daemon has no native identity"))?;
    let stamp = subject.owner_stamp();
    let route = subject.bound_root(root, &session, &stamp).await?;
    let mut params = Value::Object(
        subject
            .send_fields_with_tools(
                &session,
                true,
                if held { &["conformance_echo"] } else { &[] },
            )
            .ok_or_else(|| error("no initial fields"))?,
    );
    params["send_id"] = json!("initial");
    params["prompt"] = json!(format!("INITIAL {marker}"));
    let sent = request(&route, "session.send", params).await?;
    let run = sent["run_id"]
        .as_str()
        .ok_or_else(|| error(format!("send has no run: {sent}")))?
        .to_owned();
    let mut held_record_before = None;
    let held_key = if held {
        let (key, record) = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if let Some(key) = model::held::call_key(&subject.model.shared, &arguments) {
                    let record = native::tool_call_record(root, &session, &key)?;
                    if record["state"] == "held" {
                        break Ok::<_, HarnessError>((key, record));
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| {
            failure_evidence(
                subject,
                root,
                &session,
                "provider-held-call boundary was not observed",
            );
            error("the provider's reply custody was not durably acknowledged")
        })??;
        held_record_before = Some(record);
        Some(key)
    } else {
        subject.await_model_step(&session).await?;
        None
    };
    let mut observed = RestartSurvivalObservation::default();
    observed.before = Some(
        serde_json::from_value(request(&route, "run.result", json!({"run_id":run})).await?)
            .map_err(error)?,
    );
    observed.head_before = Some(
        serde_json::from_value(request(&route, "session.head", json!({})).await?).map_err(error)?,
    );
    observed.prior_frames = frames(
        &route,
        json!({"from":cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
    )
    .await?;
    if matches!(point, RestartPoint::ModelStep) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !observed.prior_frames.iter().any(|frame| {
            frame["event"]["type"] == "text_delta" && frame.to_string().contains(marker)
        }) {
            if tokio::time::Instant::now() >= deadline {
                return Err(error(
                    "the module never displayed the real partial native text delta before restart",
                ));
            }
            observed.prior_frames = frames(
                &route,
                json!({"from":cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
            )
            .await?;
        }
    }
    observed.saved_cursor = observed.prior_frames.iter().rev().find_map(|frame| {
        frame
            .get("cursor")
            .filter(|cursor| !cursor.is_null())
            .cloned()
    });
    let before = module(root).await?;
    let host_before = holder(root)?;
    subject.native_read_grants.prepare(root).await?;
    native::record_native_message_schema(root, &session)?;
    let mut other = None;
    if matches!(point, RestartPoint::UnknownHost) {
        let session = format!("other-{marker}");
        subject
            .install_script(
                &session,
                Script {
                    turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(
                        "the other turn remains live".into(),
                    )])],
                },
            )
            .await?;
        subject.hold_next_model_step(&session).await?;
        _release.sessions.push(session.clone());
        let route = subject.bound_root(root, &session, &stamp).await?;
        let mut params = Value::Object(
            subject
                .send_fields_with_tools(&session, true, &[])
                .ok_or_else(|| error("no fields for other session"))?,
        );
        params["send_id"] = json!("other");
        params["prompt"] = json!("the other session must remain active");
        let sent = request(&route, "session.send", params).await?;
        subject.await_model_step(&session).await?;
        let run = sent["run_id"]
            .as_str()
            .ok_or_else(|| error("the other session has no run"))?
            .to_owned();
        observed.other_session_before = Some(
            serde_json::from_value(request(&route, "run.result", json!({"run_id":run})).await?)
                .map_err(error)?,
        );
        other = Some((session, run));
    }
    let paused = if matches!(point, RestartPoint::UnknownHost | RestartPoint::Recovering) {
        Some(PausedHolder::new(host_before.holder.identity.clone())?)
    } else {
        None
    };
    observed.runner_process_before = Some(serde_json::to_string(&before).map_err(error)?);
    observed.host_process_before = Some(
        serde_json::to_string(
            &host_before
                .host
                .as_ref()
                .ok_or_else(|| error("holder has no host"))?
                .identity,
        )
        .map_err(error)?,
    );
    let mut handoff_task = None;
    if handoff {
        let route = subject.bound_root(root, &session, &stamp).await?;
        let prompt = format!("HANDOFF {marker}");
        handoff_task = Some(tokio::spawn(async move {
            request(
                &route,
                "session.send",
                json!({"send_id":"handoff","prompt":prompt,"delivery":"steer"}),
            )
            .await
        }));
        if let Err(error) = wait_file(&root.join("handoff/reached")).await {
            failure_evidence(
                subject,
                root,
                &session,
                "post-handoff barrier was not observed",
            );
            if let Some(task) = &handoff_task {
                task.abort();
            }
            return Err(error);
        }
        let reached: Value =
            serde_json::from_slice(&std::fs::read(root.join("handoff/reached")).map_err(error)?)
                .map_err(error)?;
        if reached["run_id"] != run
            || reached["identity"] != serde_json::to_value(&before).map_err(error)?
        {
            return Err(error(format!("wrong handoff boundary: {reached}")));
        }
    }
    let after = replace(&instance, &before, mode).await?;
    if handoff {
        std::fs::write(root.join("handoff/release"), b"release").map_err(error)?;
    }
    if let Some(task) = handoff_task {
        let _ = task.await;
    }
    let route = std::sync::Arc::new(subject.bound_root(root, &session, &stamp).await?);
    observed.runner_process_after = Some(serde_json::to_string(&after).map_err(error)?);
    let host_after = holder(root)?;
    observed.host_process_after = Some(
        serde_json::to_string(
            &host_after
                .host
                .as_ref()
                .ok_or_else(|| error("surviving holder has no host"))?
                .identity,
        )
        .map_err(error)?,
    );
    if read_identity(daemon.pid).map_err(error)?.as_ref() != Some(&daemon)
        || host_after.holder.identity != host_before.holder.identity
    {
        return Err(error("daemon or holder changed in a module-only restart"));
    }
    if matches!(point, RestartPoint::UnknownHost | RestartPoint::Recovering) {
        observed.unknown_head = Some(unknown_head(&route).await?);
        if matches!(point, RestartPoint::UnknownHost) {
            let before_requests = audit(root)?.len();
            let stop = tokio::time::timeout(
                Duration::from_secs(5),
                request(&route, "run.cancel", json!({"run_id":run,"at":"now"})),
            )
            .await
            .map_err(|_| {
                error("owner Stop did not settle immediately while the held host was Unknown")
            })??;
            let _ = stop;
            observed.stopped = Some(
                serde_json::from_value(request(&route, "run.result", json!({"run_id":run})).await?)
                    .map_err(error)?,
            );
            observed.requests_while_unknown =
                audit(root)?.into_iter().skip(before_requests).collect();
            let (other_session, other_run) = other
                .as_ref()
                .ok_or_else(|| error("unknown-host experiment has no other session"))?;
            let other_route = subject.bound_root(root, other_session, &stamp).await?;
            observed.session = Some(
                native::session(root, &session)?["host"]["native_id"]
                    .as_str()
                    .ok_or_else(|| error("no native session"))?
                    .into(),
            );
            drop(paused);
            let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
            loop {
                let rows = audit(root)?;
                let late: Vec<String> = rows
                    .iter()
                    .skip(before_requests)
                    .filter(|row| row["method"] == "POST")
                    .filter_map(|row| {
                        row["path"]
                            .as_str()?
                            .strip_prefix("/api/session/")?
                            .strip_suffix("/interrupt")
                            .map(str::to_owned)
                    })
                    .collect();
                if !late.is_empty()
                    && native::pending_stops(root, &session)? == 0
                    && !native::active(root, &session, &subject.native_read_grants).await?
                {
                    observed.late_interrupted_sessions = late;
                    observed.host_process_stops = rows
                        .iter()
                        .filter(|row| row["label"] == "CONTROL_STOP")
                        .count();
                    observed.replacement_hosts_started = rows
                        .iter()
                        .filter(|row| row["label"] == "HOST_START")
                        .count()
                        .checked_sub(1)
                        .ok_or_else(|| {
                            error("the native lifecycle recorder never observed its initial host")
                        })?;
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    std::fs::write(
                        root.join("restart-failure.log"),
                        format!(
                            "audit={rows:?}\nholder={:?}\npending={}\n",
                            holder(root)?,
                            native::pending_stops(root, &session)?
                        ),
                    )
                    .map_err(error)?;
                    return Err(error(format!(
                        "the exact session's deferred Stop did not settle: {late:?}"
                    )));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if !native::active(root, other_session, &subject.native_read_grants).await? {
                return Err(error("owner Stop interrupted the other native session"));
            }
            observed.other_session_after = Some(
                serde_json::from_value(
                    request(&other_route, "run.result", json!({"run_id":other_run})).await?,
                )
                .map_err(error)?,
            );
            std::fs::write(
                root.join("restart-observation.log"),
                format!("{observed:?}"),
            )
            .map_err(error)?;
            return Ok(observed);
        }
        let before_requests = audit(root)?.len();
        let read_params =
            serde_json::to_value(cortexkit_role_llm_runner::read::ReadRequest::range(1))
                .map_err(error)?;
        for (operation, params) in [
            ("session.head", json!({})),
            ("session.read", read_params),
            ("run.status", json!({"run_id":run})),
            ("session.history", json!({"from_ordinal":1,"limit":100})),
        ] {
            let reply = request(&route, operation, params).await?;
            if operation == "session.read"
                && !reply.to_string().contains(&format!("INITIAL {marker}"))
            {
                return Err(error(
                    "recovery session.read omitted the stored native user's body",
                ));
            }
            observed.recovery_reads.push((operation.into(), reply));
        }
        observed.history_served = true;
        let before_mutation = native::recovery_snapshot(root, &session)?;
        let refusal = route
            .request(
                "session.send",
                json!({"send_id":"during-recovery","prompt":"must not reach the host"}),
            )
            .await
            .map_err(route_failure)?;
        observed.recovery_refusal = match refusal {
            Reply::Error(refusal) => Some(serde_json::to_value(refusal).map_err(error)?),
            Reply::Response(_) => {
                return Err(error(
                    "a host-dependent mutation succeeded while its holder was paused",
                ))
            }
        };
        observed.recovery_writes =
            usize::from(before_mutation != native::recovery_snapshot(root, &session)?);
        observed.requests_while_unknown = audit(root)?.into_iter().skip(before_requests).collect();
        if !observed.requests_while_unknown.is_empty() {
            return Err(error(
                "a recovery read or refused mutation contacted its Unknown host",
            ));
        }
        drop(paused);
        std::fs::write(
            root.join("restart-observation.log"),
            format!("{observed:?}"),
        )
        .map_err(error)?;
        return Ok(observed);
    }
    observed.recovering = Some(
        serde_json::from_value(request(&route, "run.result", json!({"run_id":run})).await?)
            .map_err(error)?,
    );
    observed.head_after = Some(
        serde_json::from_value(request(&route, "session.head", json!({})).await?).map_err(error)?,
    );
    if matches!(point, RestartPoint::ModelStep) {
        // Check the native transcript at reattach, before letting the model finish.
        // The only new output since the saved cursor is partial display text;
        // neither the reply nor its run has produced a durable finish yet.
        let rows = native::stored_messages(root, &session, &subject.native_read_grants).await?;
        let messages: Vec<_> = rows
            .iter()
            .filter(|row| matches!(row["type"].as_str(), Some("user" | "assistant")))
            .collect();
        match messages.as_slice() {
            [user, reply]
                if user["type"] == "user"
                    && reply["type"] == "assistant"
                    && reply["finish"].is_null() =>
            {
                observed.downtime_event_count = Some(0);
            }
            _ => return Err(error("native transcript advanced while the model was held")),
        }
    }
    let cursor = observed
        .saved_cursor
        .clone()
        .ok_or_else(|| error("no stored cursor before restart"))?;
    observed.resumed_from = Some(cursor.clone());
    let held_record_after = held_key
        .as_ref()
        .map(|key| native::tool_call_record(root, &session, key))
        .transpose()?;
    if held {
        if held_record_after != held_record_before {
            return Err(error(
                "recovery changed the provider-held call before its late answer",
            ));
        }
        subject
            .publish_late_entry(
                &arguments,
                cortexkit_role_llm_runner_conformance::ScriptedLateEntry::result(json!(marker)),
            )
            .await?;
    } else {
        subject.release_model_step(&session).await?;
    }
    observed.ended = Some(ended(&route, &run).await?);
    let mut later_run = None;
    if matches!(point, RestartPoint::ModelStep) {
        let next = request(
            &route,
            "session.send",
            json!({"send_id":"later","prompt":format!("LATER {marker}")}),
        )
        .await?;
        let next_run = next["run_id"]
            .as_str()
            .ok_or_else(|| error("later send has no run"))?;
        ended(&route, next_run).await?;
        later_run = Some(next_run.to_owned());
    }
    let resumed_frames = frames(&route, json!({"from":cursor})).await?;
    observed.resumed_frames = resumed_frames.clone();
    let rows = native::stored_messages(root, &session, &subject.native_read_grants).await?;
    let stored = native::stored_controls(root, &session, observed.saved_cursor.as_ref().unwrap())?;
    if let Some(later) = later_run {
        observed.host_events =
            native_control_expectation(&rows, &run, &later, &observed.prior_frames)?;
        observed.stored_events = projected_controls(&stored, &mut observed.resumed_frames)?;
    }
    observed.stored_text = rows
        .iter()
        .rev()
        .find(|row| row["type"] == "assistant")
        .map(text);
    let held_record_completed = held_key
        .as_ref()
        .map(|key| native::tool_call_record(root, &session, key))
        .transpose()?;
    if let Some(key) = held_key {
        observed.held_keys = vec![key.clone()];
        observed.executed_keys = subject
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .dispatch_keys
            .get(&arguments.to_string())
            .cloned()
            .unwrap_or_default();
    }
    if handoff {
        observed.send_handoffs = rows
            .iter()
            .filter(|row| row["type"] == "user" && text(row).contains(&format!("HANDOFF {marker}")))
            .count();
        observed.send_outcome = Some(
            serde_json::from_value(
                request(&route, "session.send_status", json!({"send_id":"handoff"})).await?,
            )
            .map_err(error)?,
        );
        observed.send_replay = Some(
            serde_json::from_value(
                request(
                    &route,
                    "session.send",
                    json!({"send_id":"handoff","prompt":format!("HANDOFF {marker}"),"delivery":"steer"}),
                )
                .await?,
            )
            .map_err(error)?,
        );
    }
    std::fs::write(
        root.join("restart-observation.log"),
        serde_json::to_vec_pretty(
            &json!({"observation":format!("{observed:?}"),"host_rows":rows,
            "held_record_before":held_record_before,"held_record_after":held_record_after,
            "held_record_completed":held_record_completed,
            "prior_frames":observed.prior_frames,"resumed_frames":resumed_frames,
            "stored_controls":stored.iter().map(|(_, row)| row).collect::<Vec<_>>()}),
        )
        .map_err(error)?,
    )
    .map_err(error)?;
    Ok(observed)
}
