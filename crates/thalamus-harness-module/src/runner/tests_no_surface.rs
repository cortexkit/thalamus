use super::*;
use crate::runner::plan_notes::{self, RunStart, PENDING_CEILING_MS};
use std::sync::atomic::Ordering;

async fn idle() -> (Fixture, String) {
    let f = fixture();
    f.host.in_place.store(true, Ordering::SeqCst);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Keep these bytes.".into());
    let reference = owner().session_ref().unwrap();
    f.call(
        &owner(),
        "session.send",
        json!({
            "prompt": "hello", "send_id": "first", "plan": worker_plan(),
            "model": {"provider": "anthropic", "model": "claude-opus-5-5"}
        }),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    (f, reference)
}

async fn refresh(f: &Fixture, plan: Value, policy: &str, generation: u64) -> Value {
    f.call(
        &owner(),
        "session.refresh",
        json!({
            "plan": plan, "policy": policy, "generation": generation
        }),
    )
    .await
    .unwrap()
}

async fn start(f: &Fixture, reference: &str, id: &str) {
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "next", "send_id": id}),
    )
    .await
    .unwrap();
    f.handover_finished(reference).await;
    f.observe(reference).await;
}

fn record(f: &Fixture, reference: &str) -> SessionRecord {
    f.runner.session(reference).unwrap().unwrap()
}

/// The stand-in's model input, excluding bookkeeping such as the plan generation.
fn request_bytes(f: &Fixture, reference: &str) -> Vec<u8> {
    let session = record(f, reference);
    let surface = crate::runner::session_change::surface(&session);
    let messages = f.host.session(|host| host.rows.clone());
    serde_json::to_vec(
        &json!({"system": surface["system_text"], "tools": surface["tools"],
        "messages": messages, "plan_notes": plan_notes::listed(&session.change)}),
    )
    .unwrap()
}

#[tokio::test]
async fn no_surface_applies_at_next_run_without_note_floor_or_request_changes() {
    let (control, control_ref) = idle().await;
    start(&control, &control_ref, "second").await;
    let expected = request_bytes(&control, &control_ref);
    for policy in cortexkit_role_llm_runner::rungs::ALL
        .iter()
        .copied()
        .chain([cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD])
    {
        let (f, reference) = idle().await;
        let reply = refresh(&f, worker_plan(), policy, 1).await;
        assert_eq!(reply["applies_from_next_run"], true, "{reply}");
        let pending = record(&f, &reference);
        assert!(pending
            .change
            .pending
            .as_ref()
            .unwrap()
            .surfaces()
            .is_empty());
        assert_eq!(
            pending.baseline.applied_generation, 0,
            "applied at acceptance: {policy}"
        );
        f.clock.fetch_add(PENDING_CEILING_MS, Ordering::SeqCst);
        let sweep = f.runner.sweep_session(&reference).unwrap().unwrap();
        assert!(sweep.pending_no_surface());
        assert!(!sweep.change_due(f.runner.now()));
        let mut guard = Some(f.runner.lock(&reference).await);
        assert!(!f.runner.apply_change(&reference, &mut guard).await.unwrap());
        drop(guard);
        assert_eq!(record(&f, &reference).baseline.applied_generation, 0);
        start(&f, &reference, "second").await;
        let applied = record(&f, &reference);
        assert_eq!(applied.baseline.applied_generation, 1, "{policy}");
        assert!(applied.change.pending.is_none());
        assert!(applied.change.notes.is_empty());
        assert!(!applied.change.ride_due);
        assert!(applied.change.reconcile.is_none());
        assert!(f.runner.stored_floor(&reference).is_none());
        assert_eq!(request_bytes(&f, &reference), expected, "{policy}");
    }
}

fn without_bash() -> Value {
    let mut plan = worker_plan();
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        provider["tools"]
            .as_array_mut()
            .unwrap()
            .retain(|tool| tool["name"] != "bash");
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

#[tokio::test]
async fn no_surface_only_advances_for_a_new_start_and_matching_generation() {
    let (f, reference) = idle().await;
    start(&f, &reference, "second").await;
    f.runner
        .record_request_first(
            &reference,
            plan_notes::First::Transcript {
                mid: Some("first-message".into()),
            },
        )
        .await
        .unwrap();
    refresh(&f, worker_plan(), "on_prefix_rebuild", 1).await;
    f.runner
        .run_start_reconcile(&reference, None, None, RunStart::Runner)
        .await
        .unwrap();
    assert_eq!(
        record(&f, &reference).baseline.applied_generation,
        0,
        "a later request is not a run start"
    );
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    assert_eq!(
        record(&f, &reference).baseline.applied_generation,
        0,
        "ending a run is not starting one"
    );
    refresh(&f, worker_plan(), "on_prefix_rebuild", 2).await;
    let guard = f.runner.lock(&reference).await;
    f.runner
        .apply_no_surface_at_start(&reference, Some(1), None)
        .await
        .unwrap();
    drop(guard);
    assert_eq!(
        record(&f, &reference).baseline.applied_generation,
        0,
        "a superseded start applied a later generation"
    );
    // Pi can start its next run before the preceding run's final report lands.
    // Its before-agent-start signal, not the runner's previous request mark, is final.
    f.runner
        .run_start_reconcile(&reference, None, None, RunStart::Host)
        .await
        .unwrap();
    assert_eq!(record(&f, &reference).baseline.applied_generation, 2);
    let surface = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(surface["generation"], 2);
    assert_ne!(
        surface["install"], true,
        "identical tools need no install handshake"
    );
}

#[tokio::test]
async fn no_surface_is_not_a_rebuild_for_the_next_tools_change() {
    let (f, reference) = idle().await;
    refresh(&f, worker_plan(), "on_prefix_rebuild", 1).await;
    start(&f, &reference, "second").await;
    assert_eq!(record(&f, &reference).baseline.applied_generation, 1);
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    let tools = crate::runner::session_change::surface(&record(&f, &reference))["tools"].clone();
    let reply = refresh(&f, without_bash(), "on_prefix_rebuild", 2).await;
    assert_eq!(reply["applies_from_next_run"], false);
    assert_eq!(
        record(&f, &reference)
            .change
            .pending
            .as_ref()
            .unwrap()
            .surfaces(),
        vec![cortexkit_role_llm_runner::session_change::surfaces::TOOLS]
    );
    start(&f, &reference, "third").await;
    f.runner
        .run_start_reconcile(
            &reference,
            Some("anthropic/claude-opus-5-5"),
            Some("system"),
            RunStart::Runner,
        )
        .await
        .unwrap();
    let surface = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(surface["tools"], tools);
    assert_ne!(surface["install"], true);
    let session = record(&f, &reference);
    assert_eq!(session.baseline.applied_generation, 1);
    assert_eq!(session.change.pending.unwrap().generation, 2);
    assert!(session.change.reconcile.is_none());
    assert!(!session.change.ride_due);
    assert!(f.runner.stored_floor(&reference).is_none());
}
