//! What the output-reference cases need of a session whose messages its host keeps in a
//! file of its own (Claude Code, Pi): the number a model request showed for a stored part;
//! and, on Claude Code, a compaction and a call its provider handed back. Each event is the
//! module's own: a view its compaction provider hands it, and a `tool.yield` it sends the
//! tool provider. Nothing here writes the module's store or the host's file.
use super::super::pi;
use super::*;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use cortexkit_role_llm_runner_conformance::{ScriptedLateEntry, ScriptedToolCall, SCRIPTED_TOOL};

/// The number the session's part `part` of message `mid` has for the model: the one the
/// latest request showed, or, for a message no request has carried yet, such as a run's
/// final reply, the one the runner gave it when it stored the message
/// ([`compaction_part_tags`]).
pub(super) fn shown_number(
    subject: &Subject,
    session: &str,
    model: &str,
    mid: &str,
    part: &str,
) -> Option<u64> {
    let root = subject.captures.lock().unwrap().root_for(session).ok()?;
    let stored = match subject.host {
        Host::Pi => pi::stored_entry(&root, session, mid),
        _ => claude_code::stored_message(&root, session, mid),
    };
    let message = match stored {
        Ok(message) => message,
        Err(error) => {
            eprintln!("KIT_STORED_MESSAGE_UNREAD {}", error.message);
            return None;
        }
    };
    let requests: Vec<Value> = {
        let state = subject.model.shared.0.lock().unwrap();
        let requests = state.requests.iter();
        requests
            .filter(|request| request["model"] == model)
            .cloned()
            .collect()
    };
    let shown = |part: &str| match subject.host {
        Host::Pi => shown::pi_number(&requests, &message, part),
        _ => shown::anthropic_number(&requests, &message, part),
    };
    if let Some(number) = shown(part) {
        return Some(number);
    }
    // A message that a request carried shows its own numbers. Only one that none has
    // carried is asked for elsewhere.
    if read_parts(subject.host, &message)
        .iter()
        .any(|(key, _)| shown(key).is_some())
    {
        return None;
    }
    let (name, mid, part) = (session.to_owned(), mid.to_owned(), part.to_owned());
    let tags = blocking(async move {
        let tags = compaction_part_tags(&root, &name, &mid).await?;
        Ok(tags
            .into_iter()
            .find(|(id, _)| *id == part)
            .and_then(|(_, tag)| tag))
    })?;
    tags.unwrap_or_else(|error| {
        eprintln!("KIT_COMPACTION_ENTRIES_UNREAD {}", error.message);
        None
    })
}

/// Sends `prompt` as the session's owner and waits until its run completed.
async fn finish_run(
    subject: &Subject,
    handle: &Instance,
    session: &str,
    prompt: &str,
) -> Result<(), HarnessError> {
    let owner = subject
        .bound(handle, session, &subject.owner_stamp())
        .await?;
    let params = json!({"send_id": format!("{session}-{prompt}"), "prompt": prompt});
    let sent = fixture_call(&owner, "session.send", params).await?;
    wait_completed(&owner, &sent["run_id"]).await
}

async fn wait_completed(owner: &route::Route, run: &Value) -> Result<(), HarnessError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let status = fixture_call(owner, "run.status", json!({"run_id": run})).await?;
        match status["state"].as_str() {
            Some("completed") => return Ok(()),
            Some("pending" | "active") if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            _ => {
                return Err(error(format!(
                    "the fixture's run didn't complete: {status}"
                )))
            }
        }
    }
}

/// Compacts the session as its compaction provider does: hands the runner a view that cuts
/// everything before the last prompt, and makes one more turn. The gateway renders that
/// turn's request from the view, and the runner then has Claude Code write its own
/// compaction boundary, which this waits for.
pub(super) async fn compact(
    subject: &Subject,
    handle: &Instance,
    session: &str,
) -> Result<(), HarnessError> {
    let provider = compaction_route(&handle.root, session).await?;
    let page = compaction_call(
        &provider,
        1,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "compact"}),
    )
    .await?;
    let entries = page["entries"]
        .as_array()
        .ok_or_else(|| error(format!("session.entries served no entries: {page}")))?;
    // The last user message is the prompt of the turn that wrote the references, so the cut
    // hides the tool output they name.
    let through = entries
        .iter()
        .rposition(|entry| entry["role"] == "user")
        .and_then(|prompt| entries[..prompt].last())
        .and_then(|entry| entry["mid"].as_str())
        .ok_or_else(|| error(format!("nothing stands before the last prompt: {page}")))?;
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: through.to_owned(),
            },
        )],
    );
    let answer =
        compaction_call(&provider, 2, "session.apply_view", json!({ "view": view })).await?;
    if answer["answer"] != "accepted" {
        return Err(error(format!("the runner refused the view: {answer}")));
    }
    let model = subject.model(session);
    subject
        .model
        .shared
        .0
        .lock()
        .unwrap()
        .cut_models
        .insert(model.clone());
    model::insert_next(
        &subject.model.shared,
        session,
        ScriptedTurn::new(vec![ScriptedPart::Text("after the cut".into())]),
    );
    finish_run(subject, handle, session, "a turn after the cut").await?;
    let cut = {
        let state = subject.model.shared.0.lock().unwrap();
        let mut requests = state.requests.iter().rev();
        requests
            .find(|request| request["model"] == model.as_str())
            .is_some_and(|request| !request.to_string().contains("refs-source"))
    };
    if !cut {
        return Err(error("the turn's request still held what the view cuts"));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !claude_code::compacted(&handle.root, session)? {
        if tokio::time::Instant::now() > deadline {
            return Err(error("Claude Code wrote no compaction boundary"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// Whether `session` belongs to the case that references a handed-back call.
pub(super) fn held_case(session: &str) -> bool {
    session.starts_with("cf-output_refs_held_placeholder-")
}

/// Lets `plan`'s scripted tool hand a call back, and names whom that takes: the person
/// whose message asks for it, and the tool provider, whose late result comes as a notice.
pub(super) fn handing_back_plan(plan: &mut Value) {
    yielding_plan(plan);
    plan["senders"] = json!([{"module": PERSON_SENDER, "idle_start": true, "person": true}]);
    with_provider_sender(plan);
}

/// The tool-use id of the call that is handed back.
const HANDED_BACK: &str = "handed-back-call";

fn handed_back_arguments(session: &str) -> Value {
    json!({"marker": format!("{session}-handed-back")})
}

/// Has a call of the session handed back with the interim text `placeholder`, and gives the
/// number the model saw on it. A person's message steered into a run that waits for a call
/// makes the module ask the call's provider to hand it back, so the run goes on.
pub(super) async fn hand_back(
    subject: &Subject,
    handle: &Instance,
    session: &str,
    placeholder: &str,
) -> Result<String, HarnessError> {
    let arguments = handed_back_arguments(session);
    let call = ScriptedToolCall {
        tool_call_id: HANDED_BACK.into(),
        tool: SCRIPTED_TOOL.into(),
        arguments: arguments.clone(),
        result: json!("the call ended without being handed back"),
        hold: true,
    };
    model::insert_turns(
        &subject.model.shared,
        session,
        vec![
            ScriptedTurn::new(vec![ScriptedPart::ToolCall(call)]),
            ScriptedTurn::new(vec![ScriptedPart::Text("went on without it".into())]),
        ],
    );
    subject
        .install_call_yield(session, &arguments, false)
        .await?;
    if let Some(fixture) = subject
        .model
        .shared
        .0
        .lock()
        .unwrap()
        .call_yields
        .get_mut(&arguments.to_string())
    {
        fixture.interim = placeholder.to_owned();
    }
    let owner = subject
        .bound(handle, session, &subject.owner_stamp())
        .await?;
    let person = subject
        .bound(handle, session, &stamp(PERSON_SENDER))
        .await?;
    let start = json!({"send_id": format!("{session}-hold"), "prompt": "make a call that waits"});
    let sent = fixture_call(&owner, "session.send", start).await?;
    subject.await_tool_call(&arguments).await?;
    let steer = json!({"send_id": format!("{session}-steer"), "prompt": "go on meanwhile",
        "delivery": "steer"});
    fixture_call(&person, "session.send", steer).await?;
    wait_completed(&owner, &sent["run_id"]).await?;
    let model = subject.model(session);
    let state = subject.model.shared.0.lock().unwrap();
    let mut requests = state.requests.iter().rev();
    let latest = requests
        .find(|request| request["model"] == model.as_str())
        .ok_or_else(|| error("the session made no model request"))?;
    shown::shown(latest)
        .into_iter()
        .find(|shown| shown.call.as_deref() == Some(HANDED_BACK))
        .map(|shown| shown.number.to_string())
        .ok_or_else(|| error("no request showed a number on the handed-back call"))
}

/// The handed-back call's late result, which its provider publishes and the module takes
/// from the provider's late results. Waits until the module's store holds the notice made
/// of it.
pub(super) async fn finish_handed_back(
    subject: &Subject,
    handle: &Instance,
    session: &str,
    answer: &str,
) -> Result<(), HarnessError> {
    let entry = ScriptedLateEntry::result(json!({
        (MCP_RESULT): {"content": [{"type": "text", "text": answer}], "isError": false}
    }));
    subject
        .publish_late_entry(&handed_back_arguments(session), entry)
        .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let notices = native::provider_notices(
            &handle.root,
            session,
            subject.host,
            &subject.native_read_grants,
        )
        .await?;
        if !notices.is_empty() {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            return Err(error("the module never took the late result"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
