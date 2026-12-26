//! A host can report a tool start before the module sends the call to its provider.
//! Hold that control, not its timestamp, until the lane dispatches or the host moves on.
use super::*;

const PENDING: &str = "pending_tool_starts";
/// The events of a reply's calls that wait behind its own held start.
const CALLS: &str = "calls";

pub(super) fn recorded(
    tx: &store::Tx<'_>,
    key: &str,
) -> rusqlite::Result<store::call_times::CallTimes> {
    let times = tx.call_times(key)?;
    if times.dispatched_at.is_none() && times.refused.is_none() {
        if let Some(journal_key) = super::super::call_identity::PiNames::in_tx(tx)?
            .and_then(|names| names.journal_key(key))
        {
            return tx.call_times(&journal_key);
        }
    }
    Ok(times)
}

pub(super) fn start(
    tx: &mut store::Tx<'_>,
    state: &mut Value,
    event: Value,
    order: Option<u64>,
    run: Option<&str>,
) -> rusqlite::Result<()> {
    let key = event["call_key"].as_str().unwrap_or_default().to_owned();
    let mut control = json!({"event": event});
    if let Some(order) = order {
        control["_order"] = json!(order);
    }
    if let Some(at) = recorded(tx, &key)?.dispatched_at {
        control["event"]["started_at"] = json!(at);
    } else if let Some(run) = run {
        hold(state, &key, control, run);
        return Ok(());
    }
    tell(tx, state, control);
    Ok(())
}

/// Write one of a call's events. While the start of the reply that holds the call waits to be
/// told (`canonical_controls[mid].held`), the event waits behind it: Pi can run a call before
/// the runner has read the reply from its journal, and a call is never told of before the
/// message that it is in.
pub(super) fn tell(tx: &mut store::Tx<'_>, state: &mut Value, control: Value) {
    let held = control["event"]["mid"]
        .as_str()
        .and_then(|mid| {
            state
                .get_mut("canonical_controls")?
                .get_mut(mid)?
                .get_mut("held")
        })
        .and_then(Value::as_object_mut);
    let Some(held) = held else {
        tx.event(control);
        return;
    };
    match held.get_mut(CALLS).and_then(Value::as_array_mut) {
        Some(calls) => calls.push(control),
        None => {
            held.insert(CALLS.into(), json!([control]));
        }
    }
}

/// Write the calls' events that waited behind `held`, a reply's start that was just told.
pub(super) fn tell_waiting(tx: &mut store::Tx<'_>, held: &mut Value) {
    if let Value::Array(calls) = held[CALLS].take() {
        for control in calls {
            tx.event(control);
        }
    }
}

/// OpenCode supplies its own start time. Only the dispatch record, not the runner's
/// dispatch timestamp, is needed before publishing the control.
pub(super) fn opencode2_start(
    tx: &mut store::Tx<'_>,
    state: &mut Value,
    event: Value,
    order: u64,
    run: &str,
) -> rusqlite::Result<()> {
    let key = event["call_key"]
        .as_str()
        .ok_or(rusqlite::Error::InvalidQuery)?;
    let control = json!({"event": event, "_order": order});
    if tx.call_dispatch(key)?.is_some() {
        tx.event(control);
    } else {
        hold(state, key, control, run);
    }
    Ok(())
}

fn hold(state: &mut Value, key: &str, control: Value, run: &str) {
    state[PENDING][key] = json!({"control": control, "run": run});
}

/// Complete the handoff from the host's lifecycle to the lane's dispatch transaction.
pub(in crate::runner) fn dispatched(tx: &mut store::Tx<'_>, key: &str) -> rusqlite::Result<()> {
    let (_, mut state) = tx.transport()?;
    let mut released = release(tx, &mut state, key)?;
    if !released && state[PENDING].is_object() {
        // A hosted Pi dispatch names the journal; the waiting control keeps the wire key.
        if let Some(runner_key) =
            super::super::call_identity::PiNames::in_tx(tx)?.and_then(|names| names.runner_key(key))
        {
            released = release(tx, &mut state, &runner_key)?;
        }
    }
    if released {
        tx.put_transport(&state)?;
    }
    Ok(())
}

/// Whether any call's start waits here for its dispatch.
pub(super) fn any_waits(state: &Value) -> bool {
    state[PENDING]
        .as_object()
        .is_some_and(|pending| !pending.is_empty())
}

/// Commit an early start exactly once, also when the host ended it without a dispatch.
pub(super) fn release(
    tx: &mut store::Tx<'_>,
    state: &mut Value,
    key: &str,
) -> rusqlite::Result<bool> {
    let Some(pending) = state.get_mut(PENDING).and_then(Value::as_object_mut) else {
        return Ok(false);
    };
    let Some(mut start) = pending.remove(key) else {
        return Ok(false);
    };
    if pending.is_empty() {
        state.as_object_mut().expect("object").remove(PENDING);
    }
    let mut control = start["control"].take();
    if control["event"].get("started_at").is_none() {
        if let Some(at) = recorded(tx, key)?.dispatched_at {
            control["event"]["started_at"] = json!(at);
        }
    }
    tell(tx, state, control);
    Ok(true)
}

pub(super) fn run_ended(
    tx: &mut store::Tx<'_>,
    state: &mut Value,
    run: &str,
) -> rusqlite::Result<bool> {
    let keys = state[PENDING]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, start)| start["run"] == run)
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();
    for key in &keys {
        release(tx, state, key)?;
    }
    Ok(!keys.is_empty())
}

/// A stored Pi result can arrive before its `toolEnd` frame. The same model call id
/// may be used again, so release only the most recent matching reply before the result.
pub(in crate::runner) fn pi_result(
    tx: &mut store::Tx<'_>,
    mid: &str,
    message: &Value,
) -> rusqlite::Result<()> {
    if message["message"]["role"] != "toolResult" {
        return Ok(());
    }
    let Some(id) = message["message"]["toolCallId"].as_str() else {
        return Ok(());
    };
    let (_, mut state) = tx.transport()?;
    let Some(pending) = state[PENDING].as_object() else {
        return Ok(());
    };
    let Some(result) = tx.message_assignment(mid)? else {
        return Ok(());
    };
    let mut latest = None;
    for (key, start) in pending {
        let event = &start["control"]["event"];
        if event["tool_call_id"] != id {
            continue;
        }
        let Some(reply) = event["mid"].as_str() else {
            continue;
        };
        let Some(reply) = tx.message_assignment(reply)? else {
            continue;
        };
        if reply.ordinal < result.ordinal
            && latest.is_none_or(|(ordinal, _)| reply.ordinal > ordinal)
        {
            latest = Some((reply.ordinal, key));
        }
    }
    if let Some((_, key)) = latest {
        let key = key.to_owned();
        if release(tx, &mut state, &key)? {
            tx.put_transport(&state)?;
        }
    }
    Ok(())
}

/// If no dispatch or result came, release the start on the observation after the
/// runner sees the stored reply. A refusal with no result row must not hold it forever.
pub(in crate::runner) fn observed(tx: &mut store::Tx<'_>) -> rusqlite::Result<()> {
    let (_, mut state) = tx.transport()?;
    let Some(pending) = state.get_mut(PENDING).and_then(Value::as_object_mut) else {
        return Ok(());
    };
    let mut changed = false;
    let mut ready = Vec::new();
    for (key, start) in pending {
        if start["observed"] == true {
            ready.push(key.clone());
        } else if let Some(mid) = start["control"]["event"]["mid"].as_str() {
            if tx.message_assignment(mid)?.is_some() {
                start["observed"] = json!(true);
                changed = true;
            }
        }
    }
    for key in ready {
        changed |= release(tx, &mut state, &key)?;
    }
    if changed {
        tx.put_transport(&state)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in;

    #[tokio::test]
    async fn pi_early_tool_start_waits_for_the_recorded_dispatch() {
        assert_early_tool_start(None).await;
    }

    #[tokio::test]
    async fn pi_early_tool_start_waits_for_dispatch_under_its_journal_name() {
        assert_early_tool_start(Some("pi-journal")).await;
    }

    async fn assert_early_tool_start(journal: Option<&str>) {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let reference = owner.session_ref().unwrap();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"echo", "send_id":"test",
            "model":{"provider":"anthropic", "model":"claude-opus-5"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let store = &f.runner.store;
        let controls = || {
            store
                .events_after(&reference, None, 100)
                .unwrap()
                .into_iter()
                .map(|(_, frame)| frame["event"].clone())
                .filter(|event| event["tool_call_id"] == "call_1")
                .collect::<Vec<_>>()
        };
        let start = json!({"type":"tool_started", "mid":"e1", "tool_call_id":"call_1",
            "name":"echo", "arguments":{}, "started_at":5000});
        let finish = json!({"type":"tool_finished", "mid":"e1", "tool_call_id":"call_1",
            "outcome":"ok", "finished_at":6000});
        let key = store
            .write(&reference, |tx| {
                let mut session = tx.session::<SessionRecord>()?.unwrap();
                session.harness = "pi".into();
                session.session = "pi-session".into();
                if let Some(journal) = journal {
                    session.content = Some(store::harness_content::ContentLocator::Pi {
                        file: "unused-test-journal.jsonl".into(),
                        session: journal.into(),
                    });
                }
                tx.put_session(&session, 1)?;
                record_canonical(tx, "pi", &start, Some("assistant"), 1)?;
                Ok("pi-session/e1/call_1")
            })
            .unwrap();
        assert!(
            controls().is_empty(),
            "an untimed start escaped before dispatch"
        );

        let dispatch_key = format!("{}/e1/call_1", journal.unwrap_or("pi-session"));
        store
            .write(&reference, |tx| {
                tx.record_timed_call_dispatch(&dispatch_key, "provider", "pin", 100)?;
                tx.record_timed_call_dispatch(&dispatch_key, "provider", "pin", 900)?;
                record_canonical(tx, "pi", &start, Some("assistant"), 2)
            })
            .unwrap();
        let starts = controls();
        assert_eq!(starts.len(), 1, "{starts:?}");
        assert_eq!(starts[0]["type"], "tool_started", "{starts:?}");
        assert_eq!(starts[0]["started_at"], 100, "{starts:?}");
        assert_eq!(starts[0]["call_key"], key, "{starts:?}");

        store
            .write(&reference, |tx| {
                tx.record_call_answered_at(&dispatch_key, 200)?;
                tx.record_call_answered_at(&dispatch_key, 901)?;
                record_canonical(tx, "pi", &finish, Some("assistant"), 3)
            })
            .unwrap();
        let ended = controls();
        assert_eq!(ended.len(), 2, "{ended:?}");
        assert_eq!(ended[0], starts[0], "replay changed the start");
        assert_eq!(ended[1]["type"], "tool_finished", "{ended:?}");
        assert_eq!(ended[1]["finished_at"], 200, "{ended:?}");

        // A refusal is terminal evidence even when there will be no dispatch.
        let mut start = start.clone();
        start["tool_call_id"] = json!("refused");
        let mut finish = finish.clone();
        finish["tool_call_id"] = json!("refused");
        finish["outcome"] = json!("denied");
        store
            .write(&reference, |tx| {
                record_canonical(tx, "pi", &start, Some("assistant"), 4)?;
                record_canonical(tx, "pi", &finish, Some("assistant"), 5)
            })
            .unwrap();
        let refused: Vec<_> = store
            .events_after(&reference, None, 100)
            .unwrap()
            .into_iter()
            .map(|(_, frame)| frame["event"].clone())
            .filter(|event| event["tool_call_id"] == "refused")
            .collect();
        assert_eq!(refused.len(), 2, "{refused:?}");
        assert_eq!(refused[0]["type"], "tool_started", "{refused:?}");
        assert_eq!(refused[1]["type"], "tool_finished", "{refused:?}");
        assert!(refused[0].get("started_at").is_none(), "{refused:?}");
        assert!(refused[1].get("finished_at").is_none(), "{refused:?}");
    }

    /// An Antigravity session on the stand-in fixture with an active run, as Antigravity's
    /// host reports its calls: once the step holding them is stored.
    async fn antigravity_session() -> (stand_in::Fixture, String) {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let reference = owner.session_ref().unwrap();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"echo", "send_id":"test",
            "model":{"provider":"google", "model":"antigravity-gemini-4-neon"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        f.runner
            .store
            .write(&reference, |tx| {
                let mut session = tx.session::<SessionRecord>()?.unwrap();
                session.harness = crate::runner::host::ANTIGRAVITY.into();
                tx.put_session(&session, 1)
            })
            .unwrap();
        (f, reference)
    }

    /// Antigravity runs its plan calls on the module's MCP lane, as Claude Code does, and
    /// the lane's dispatch and answer are the only times its calls have: both are kept.
    #[tokio::test]
    async fn antigravity_keeps_the_lanes_dispatch_and_answer_times() {
        let (f, reference) = antigravity_session().await;
        let times = f
            .runner
            .store
            .write(&reference, |tx| {
                tx.record_timed_call_dispatch("step-1/call_1", "provider", "pin", 100)?;
                // A retried dispatch keeps the first time.
                tx.record_timed_call_dispatch("step-1/call_1", "provider", "pin", 900)?;
                tx.record_call_answered_at("step-1/call_1", 200)?;
                tx.call_times("step-1/call_1")
            })
            .unwrap();
        assert_eq!(times.dispatched_at, Some(100));
        assert_eq!(times.answered_at, Some(200));
    }

    /// Antigravity reports a call's start and finish once the steps holding the call and
    /// its result are stored. Both are keyed `<step id>/<call id>`. A plan call's start
    /// waits for the lane's dispatch and carries its time, and its finish carries the time
    /// the lane recorded its answer. One of the agent's own tools, which the lane never
    /// runs, starts at once and has no times.
    #[tokio::test]
    async fn antigravity_plan_call_starts_at_its_dispatch_and_finishes_with_its_answer() {
        let (f, reference) = antigravity_session().await;
        let store = &f.runner.store;
        let controls = |call: &str| {
            store
                .events_after(&reference, None, 100)
                .unwrap()
                .into_iter()
                .map(|(_, frame)| frame["event"].clone())
                .filter(|event| event["tool_call_id"] == call)
                .collect::<Vec<_>>()
        };
        let start = json!({"type":"tool_started", "mid":"step-1", "tool_call_id":"call_1",
            "plan_tool":true});
        let finish = json!({"type":"tool_finished", "mid":"step-1", "tool_call_id":"call_1",
            "outcome":"error", "output_bytes":4});
        store
            .write(&reference, |tx| {
                record_canonical(
                    tx,
                    crate::runner::host::ANTIGRAVITY,
                    &start,
                    Some("assistant"),
                    1,
                )
            })
            .unwrap();
        assert!(
            controls("call_1").is_empty(),
            "a plan call started before the lane dispatched it"
        );

        store
            .write(&reference, |tx| {
                tx.record_timed_call_dispatch("step-1/call_1", "provider", "pin", 100)
            })
            .unwrap();
        assert_eq!(
            controls("call_1"),
            [
                json!({"type":"tool_started", "mid":"step-1", "tool_call_id":"call_1",
                "call_key":"step-1/call_1", "started_at":100})
            ]
        );

        store
            .write(&reference, |tx| {
                tx.record_call_answered_at("step-1/call_1", 200)?;
                record_canonical(
                    tx,
                    crate::runner::host::ANTIGRAVITY,
                    &finish,
                    Some("assistant"),
                    2,
                )
            })
            .unwrap();
        assert_eq!(
            controls("call_1")[1],
            json!({"type":"tool_finished", "mid":"step-1", "tool_call_id":"call_1",
                "outcome":"error", "output_bytes":4, "call_key":"step-1/call_1",
                "finished_at":200})
        );

        let native = json!({"type":"tool_started", "mid":"step-1", "tool_call_id":"native"});
        store
            .write(&reference, |tx| {
                record_canonical(
                    tx,
                    crate::runner::host::ANTIGRAVITY,
                    &native,
                    Some("assistant"),
                    3,
                )
            })
            .unwrap();
        assert_eq!(
            controls("native"),
            [
                json!({"type":"tool_started", "mid":"step-1", "tool_call_id":"native",
                "call_key":"step-1/native"})
            ]
        );
    }
}
