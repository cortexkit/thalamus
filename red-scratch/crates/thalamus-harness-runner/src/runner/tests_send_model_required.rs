use super::{fixture, owner, send, worker_plan, Binding, Fixture, RunRecord, SendRecord};
use serde_json::{json, Value};
use std::sync::atomic::Ordering::SeqCst;

fn without_default(harness: &'static str) -> (Fixture, Binding) {
    let f = crate::runner::stand_in::fixture_for(harness);
    f.host.configured_model.store(false, SeqCst);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
    (f, binding)
}

fn prompt(id: &str) -> Value {
    json!({"send_id":id,"prompt":id})
}

#[tokio::test]
async fn unsupported_reasoning_modes_are_refused_without_writes_on_all_harnesses() {
    for harness in [
        crate::runner::host::OPENCODE2,
        crate::runner::host::PI,
        crate::runner::host::CLAUDE_CODE,
    ] {
        let (f, binding) = without_default(harness);
        let reference = binding.session_ref().unwrap();
        let before = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        for mode in ["persistent", " Future/Mode ", ""] {
            for keyed in [true, false] {
                let mut request = send("first", "first");
                if !keyed {
                    request.as_object_mut().unwrap().remove("send_id");
                }
                request["reasoning_mode"] = json!(mode);
                let refusal = f.call(&binding, "session.send", request).await.unwrap_err();
                assert_eq!(refusal.code, "reasoning_mode_unsupported", "{harness}");
                assert_eq!(
                    refusal.detail,
                    Some(json!({"class":"permanent", "reasoning_mode":mode})),
                    "{harness}"
                );
            }
        }
        assert!(f.runner.session(&reference).unwrap().is_none());
        assert_no_send(&f, &reference, "first");
        assert!(f.host.launches.lock().unwrap().is_empty(), "{harness}");
        assert_eq!(
            f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
            before,
            "{harness}"
        );
    }
}

#[tokio::test]
async fn unsupported_reasoning_mode_cannot_replay_an_ordinary_send() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut request = send("first", "first");
    f.call(&binding, "session.send", request.clone())
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let before = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    request["reasoning_mode"] = json!("persistent");
    let refusal = f.call(&binding, "session.send", request).await.unwrap_err();
    assert_eq!(refusal.code, "reasoning_mode_unsupported");
    assert_eq!(
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        before
    );
}

#[tokio::test]
async fn opencode2_send_accepts_a_model_from_the_send_or_plan() {
    for from_plan in [false, true] {
        let (f, binding) = without_default(crate::runner::host::OPENCODE2);
        let request = if from_plan {
            let mut plan = worker_plan();
            plan["model"] = json!({"provider":"anthropic","model":"claude-opus-5"});
            let mut request = prompt("first");
            request["plan"] = plan;
            request
        } else {
            send("first", "first")
        };
        let reply = f.call(&binding, "session.send", request).await.unwrap();
        assert!(reply["run_id"].is_string(), "{reply}");
        let launches = f.host.launches.lock().unwrap();
        assert_eq!(launches[0].model.as_ref().unwrap().id, "claude-opus-5");
    }
}

#[tokio::test]
async fn opencode2_send_accepts_a_session_with_a_recorded_model() {
    let (f, binding) = without_default(crate::runner::host::OPENCODE2);
    let first = f
        .call(&binding, "session.send", send("first", "first"))
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "finished");
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &reference, &first), "completed");
    let stored = f.runner.session(&reference).unwrap().unwrap();
    assert!(stored.plan_identity.is_none());
    assert!(stored.head_selection.asked.is_some());

    let second = f
        .call(&binding, "session.send", prompt("second"))
        .await
        .unwrap();
    assert!(second["run_id"].is_string(), "{second}");
    assert_ne!(second["run_id"], first["run_id"]);
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn pi_and_claude_code_send_does_not_require_a_model() {
    for harness in [crate::runner::host::PI, crate::runner::host::CLAUDE_CODE] {
        let (f, binding) = without_default(harness);
        f.call(&binding, "session.send", prompt("first"))
            .await
            .unwrap();
        let launches = f.host.launches.lock().unwrap();
        assert_eq!(launches.len(), 1, "{harness}");
        assert!(launches[0].model.is_none(), "{harness}");
    }
}

fn run_state(f: &Fixture, reference: &str, reply: &Value) -> String {
    let id = reply["run_id"].as_str().unwrap();
    let run: RunRecord = f
        .runner
        .store
        .read(reference, |tx| tx.run(id))
        .unwrap()
        .unwrap();
    run.state
}

#[tokio::test]
async fn opencode2_send_rechecks_a_modelless_steer_after_observing_the_run_end() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = f
        .call(&binding, "session.send", prompt("first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &reference, &first), "active");
    // Simulate a session admitted with a deployment default that was later removed.
    f.host.configured_model.store(false, SeqCst);
    let stored = f.runner.session(&reference).unwrap().unwrap();
    assert!(stored.launch.model.is_none() && stored.head_selection.is_empty());

    let mut steer = prompt("joining");
    steer["delivery"] = json!("steer");
    let joined = f
        .call(&binding, "session.send", steer.clone())
        .await
        .unwrap();
    assert_eq!(joined["run_id"], first["run_id"]);
    f.handover_finished(&reference).await;

    // Catch-up in the next send ingests the host's reply, after preflight sees the
    // still-active run. No watcher or timing assumption is needed to end the run.
    f.host.answer(&f.host.only(), "finished");
    assert_eq!(run_state(&f, &reference, &first), "active");
    let rows = f.host.session(|host| host.rows.clone());
    let host_writes = *f.host.next.lock().unwrap();
    steer["send_id"] = json!("raced");
    let refusal = f.call(&binding, "session.send", steer).await.unwrap_err();
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(refusal.detail, Some(json!({"field":"model"})));
    assert_eq!(run_state(&f, &reference, &first), "completed");
    assert_no_send(&f, &reference, "raced");
    assert_eq!(f.host.session(|host| host.rows.clone()), rows);
    assert_eq!(*f.host.next.lock().unwrap(), host_writes);
}

#[tokio::test]
async fn opencode2_send_requires_a_model_for_an_ordered_idle_start_fallback() {
    let (f, binding) = without_default(crate::runner::host::OPENCODE2);
    let reference = binding.session_ref().unwrap();
    let mut request = prompt("first");
    request["delivery"] = json!(["steer", "idle_start"]);
    let refusal = f
        .call(&binding, "session.send", request.clone())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(refusal.detail, Some(json!({"field":"model"})));
    assert_no_send(&f, &reference, "first");
    assert!(f.host.launches.lock().unwrap().is_empty());

    request["delivery"] = json!(["steer"]);
    f.call(&binding, "session.send", request).await.unwrap();
}

fn assert_no_send(f: &Fixture, reference: &str, id: &str) {
    let key = json!(["prefrontal-core", id]).to_string();
    let send: Option<SendRecord> = f.runner.store.read(reference, |tx| tx.send(&key)).unwrap();
    assert!(send.is_none(), "refused send was recorded");
}

fn model(name: &str) -> Value {
    json!({"provider": "anthropic", "model": name, "variant": "high"})
}

/// A model picked while the session is idle stays the selection when a send that can only
/// join a running turn arrives first and waits: the host still running the model of its
/// last turn is not a model someone picked in the host.
#[tokio::test]
async fn opencode2_a_waiting_steer_keeps_a_model_picked_between_turns() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut plan = worker_plan();
    plan["model"] = model("claude-old");
    let mut request = prompt("first");
    request["plan"] = plan.clone();
    let first = f.call(&binding, "session.send", request).await.unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "finished");
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &reference, &first), "completed");
    // OpenCode keeps the model of the turn it last ran on the session.
    *f.host.reported_model.lock().unwrap() =
        Some(serde_json::from_value(model("claude-old")).unwrap());

    plan["model"] = model("claude-new");
    f.call(
        &binding,
        "session.refresh",
        json!({"plan": plan, "policy": "immediately", "generation": 2}),
    )
    .await
    .unwrap();
    // A reminder that can only join a running turn waits for one.
    let mut reminder = prompt("reminder");
    reminder["delivery"] = json!(["steer"]);
    f.call(&binding, "session.send", reminder).await.unwrap();

    let second = f
        .call(&binding, "session.send", prompt("second"))
        .await
        .unwrap();
    let run: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run(second["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(run.model.unwrap().model, "claude-new");
    let stored = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(stored.head_selection.current.unwrap().model, "claude-new");
}

/// A model someone picks in the host itself between turns still becomes the selection.
#[tokio::test]
async fn opencode2_a_model_picked_in_the_host_between_turns_is_the_selection() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut plan = worker_plan();
    plan["model"] = model("claude-old");
    let mut request = prompt("first");
    request["plan"] = plan;
    let first = f.call(&binding, "session.send", request).await.unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "finished");
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &reference, &first), "completed");
    *f.host.reported_model.lock().unwrap() =
        Some(serde_json::from_value(model("claude-picked")).unwrap());

    let second = f
        .call(&binding, "session.send", prompt("second"))
        .await
        .unwrap();
    let run: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run(second["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(run.model.unwrap().model, "claude-picked");
    let stored = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        stored.head_selection.current.unwrap().model,
        "claude-picked"
    );
}
