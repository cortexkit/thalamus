use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests_sweep_cost::{decoded_bytes, large_change};
use std::sync::atomic::Ordering;

async fn started(in_place: bool, answer: bool) -> (Fixture, String) {
    let f = fixture();
    f.host.in_place.store(in_place, Ordering::SeqCst);
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hello", "send_id": "first", "plan": crate::runner::tests::worker_plan()}),
    )
    .await
    .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    if answer {
        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;
    }
    (f, reference)
}

fn inflate(f: &Fixture, reference: &str, head: bool) -> SessionRecord {
    let mut session = f.runner.session(reference).unwrap().unwrap();
    large_change(&mut session, 24);
    // Keep the large first-item marker and replay answers, but let each test create
    // its own pending change through the ordinary refresh operation.
    session.change.pending = None;
    session.change.pending_since_ms = None;
    session.change.notes.clear();
    session.baseline.accepted_generation = 10;
    session.baseline.applied_generation = 10;
    session.head = head;
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    session
}

#[tokio::test]
async fn projected_sweep_facts_match_the_full_large_record() {
    let (f, reference) = started(true, true).await;
    let mut full = inflate(&f, &reference, true);
    large_change(&mut full, 24);
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&full, f.runner.now()))
        .unwrap();
    let (view, bytes) = decoded_bytes(|| f.runner.sweep_session(&reference).unwrap().unwrap());
    assert!(
        bytes < 16_384,
        "sweep facts decoded {bytes} unrelated bytes"
    );
    assert_eq!(view.harness, full.harness);
    assert_eq!(view.project_root, full.project_root);
    assert_eq!(view.session, full.session);
    assert_eq!(view.lineage, full.lineage);
    assert_eq!(json!(view.host), json!(full.host));
    assert_eq!(json!(view.content), json!(full.content));
    assert_eq!(view.retention, full.retention);
    assert_eq!(view.last_activity, full.last_activity);
    assert_eq!(view.expired_at, full.expired_at);
    assert_eq!(view.parked(), full.parked);
    assert_eq!(view.head(), full.head);
    assert_eq!(view.ended_reason, full.ended_reason);
    assert_eq!(view.cleans_replies(), full.cleans_replies());
    assert_eq!(
        view.pending_policy.as_deref(),
        full.change.pending.as_ref().map(|p| p.policy.as_str())
    );
    assert_eq!(
        view.flush_requested,
        Some(full.change.flush_requested).filter(|value| *value)
    );
    assert_eq!(
        view.change_due(),
        !full.change.pending.as_ref().unwrap().surfaces().is_empty()
            && super::super::session_change::ready(&full, full.change.pending.as_ref().unwrap())
    );
    assert_eq!(
        json!(f.runner.session(&reference).unwrap().unwrap()),
        json!(full)
    );
}

#[tokio::test]
async fn idle_head_visits_do_not_decode_or_replace_the_large_change() {
    let (f, reference) = started(true, true).await;
    let full = inflate(&f, &reference, true);
    f.runner.sweep().await;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&full, f.runner.now()))
        .unwrap();
    let (_, bytes) = crate::runner::tests_sweep_cost::decoded_bytes_async(f.runner.sweep()).await;
    assert!(
        bytes < 16_384,
        "an idle visit decoded {bytes} unrelated bytes"
    );
    assert_eq!(
        json!(f.runner.session(&reference).unwrap().unwrap()),
        json!(full)
    );
}

#[tokio::test]
async fn projected_idle_check_still_parks_and_preserves_the_large_marker() {
    let (f, reference) = started(true, true).await;
    let full = inflate(&f, &reference, false);
    f.runner.sweep().await;
    f.clock.fetch_add(61_000, Ordering::SeqCst);
    f.runner.sweep().await;
    let parked = f.runner.session(&reference).unwrap().unwrap();
    assert!(parked.parked);
    assert_eq!(parked.change.last_request, full.change.last_request);
    assert_eq!(parked.change.refreshes, full.change.refreshes);
    assert!(parked.ended_reason.is_none());
}

#[tokio::test]
async fn projected_expiry_still_waits_for_the_running_turn_then_expires() {
    let (f, reference) = started(true, false).await;
    let mut full = inflate(&f, &reference, true);
    full.retention = Some(1);
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&full, f.runner.now()))
        .unwrap();
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    assert!(f.runner.expiry(&reference, &full).is_none());
    f.runner.sweep().await;
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .expired_at
        .is_none());
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
}

/// A date far ahead makes every time limit look long past. It counts only after an hour, and
/// not at all when it was corrected before that. The owner's own release never waits.
#[tokio::test]
async fn a_date_that_jumps_ahead_erases_no_chat_within_the_hour() {
    use cortexkit_role_llm_runner::session_retention::Released;

    let (f, reference) = started(true, true).await;
    let mut session = inflate(&f, &reference, true);
    session.retention = Some(3 * 3600);
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    tokio::time::pause();
    f.runner.wait_for_steady_clock();
    let pass = async |seconds: u64| {
        tokio::time::advance(std::time::Duration::from_secs(seconds)).await;
        f.clock.fetch_add(seconds * 1000, Ordering::SeqCst);
        f.runner.sweep().await;
        let session = f.runner.session(&reference).unwrap().unwrap();
        session.expired_at.is_some()
    };
    assert!(!pass(2 * 3600).await, "the limit isn't over");

    const YEAR_MS: u64 = 365 * 86_400_000;
    f.clock.fetch_add(YEAR_MS, Ordering::SeqCst);
    assert!(!pass(1).await, "the date has just jumped");
    assert!(!pass(3000).await, "the hour isn't over");
    let now = f.runner.now();
    session.released = Some(Released::new(now, now));
    assert_eq!(f.runner.expiry(&reference, &session), Some(now));

    f.clock.fetch_sub(YEAR_MS, Ordering::SeqCst);
    assert!(!pass(1).await, "the date is right again");
    assert!(!pass(3599).await, "the hour began again");
    // The watcher noted its next visit on the wrong date, so its regular pass finds the
    // chat. By now the limit is over.
    for _ in 0..120 {
        if pass(60).await {
            return;
        }
    }
    panic!("a limit that is really over still ends the chat");
}

#[tokio::test]
async fn projected_poll_still_deletes_terminal_commands_at_the_retention_boundary() {
    let (f, reference) = started(true, true).await;
    let full = inflate(&f, &reference, true);
    let terminal = f.runner.now();
    let command: super::super::user_commands::Invocation = serde_json::from_value(json!({
        "invocation_id": "old-command", "call_key": "old-call", "provider": "aft",
        "first": null, "latest": null, "forwarded": false, "progress": [], "seen": [],
        "started_ms": terminal, "next_pull_ms": terminal, "terminal_ms": terminal
    }))
    .unwrap();
    f.runner
        .store
        .write(&reference, |tx| tx.put_user_command(&command))
        .unwrap();
    f.clock
        .store(terminal + 24 * 60 * 60 * 1000 - 1, Ordering::SeqCst);
    f.runner.sweep().await;
    assert!(f
        .runner
        .store
        .snapshot(&reference, |tx| tx
            .user_command_key::<super::super::user_commands::Invocation>(
                "old-call"
            ))
        .unwrap()
        .is_some());
    f.clock.fetch_add(1, Ordering::SeqCst);
    f.runner.sweep_visits_next(&reference);
    f.runner.sweep().await;
    assert!(f
        .runner
        .store
        .snapshot(&reference, |tx| tx
            .user_command_key::<super::super::user_commands::Invocation>(
                "old-call"
            ))
        .unwrap()
        .is_none());
    assert_eq!(
        json!(f.runner.session(&reference).unwrap().unwrap()),
        json!(full)
    );
}

#[tokio::test]
async fn projected_visit_retries_a_locked_session_and_performs_its_due_work() {
    let (f, reference) = started(true, true).await;
    let mut full = inflate(&f, &reference, true);
    full.retention = Some(1);
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&full, f.runner.now()))
        .unwrap();
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    let guard = f.runner.lock(&reference).await;
    f.runner.sweep().await;
    assert!(f
        .runner
        .sweep_sets
        .lock()
        .unwrap()
        .active
        .contains(&reference));
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .expired_at
        .is_none());
    drop(guard);
    f.runner.sweep().await;
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
}

#[tokio::test]
async fn projected_visit_keeps_a_held_hosts_outstanding_run_active_until_its_answer() {
    let (f, reference) = started(true, false).await;
    f.host.held.store(true, Ordering::SeqCst);
    let full = inflate(&f, &reference, true);
    for _ in 0..3 {
        let before = super::super::io_phase::io_waits(&reference);
        f.runner.sweep().await;
        assert!(
            super::super::io_phase::io_waits(&reference) > before,
            "outstanding work must still observe the held host, not only keep it scheduled"
        );
        assert!(f
            .runner
            .sweep_sets
            .lock()
            .unwrap()
            .active
            .contains(&reference));
    }
    let live: Vec<RunRecord> = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.live_runs())
        .unwrap();
    assert_eq!(live.len(), 1);
    f.host.answer(&f.host.only(), "the held host finished");
    f.runner.catch_up(&reference).await;
    f.runner.sweep().await;
    let live: Vec<RunRecord> = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.live_runs())
        .unwrap();
    assert!(
        live.is_empty(),
        "the sweep must observe the held host's answer"
    );
    assert!(!f
        .runner
        .sweep_sets
        .lock()
        .unwrap()
        .active
        .contains(&reference));
    assert_eq!(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .change
            .last_request,
        full.change.last_request
    );
}

#[tokio::test]
async fn projected_idle_check_preserves_an_in_place_change_for_the_next_run_start() {
    let (f, reference) = started(true, true).await;
    let full = inflate(&f, &reference, true);
    let generation = full.baseline.accepted_generation + 1;
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "The new system text.".into());
    let refreshed = f.call(&owner(), "session.refresh", json!({
        "plan": crate::runner::tests::worker_plan(), "policy": "immediately", "generation": generation
    })).await.unwrap();
    assert_eq!(refreshed["accepted_generation"], generation);
    f.runner.sweep().await;
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .change
        .pending
        .is_some());
    let offer = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(offer["generation"], generation);
    f.runner
        .confirm_surface(&reference, generation, true, "")
        .await
        .unwrap();
    let applied = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(applied.baseline.applied_generation, generation);
    assert!(applied.change.pending.is_none());
    assert_eq!(applied.change.last_request, full.change.last_request);
}

#[tokio::test]
async fn projected_idle_check_still_applies_a_due_restarted_host_change_after_the_turn() {
    let (f, reference) = started(false, false).await;
    let full = inflate(&f, &reference, true);
    let generation = full.baseline.accepted_generation + 1;
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "The new system text.".into());
    f.call(&owner(), "session.refresh", json!({
        "plan": crate::runner::tests::worker_plan(), "policy": "immediately", "generation": generation
    })).await.unwrap();
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .change
        .pending
        .is_some());
    f.host.answer(&f.host.only(), "done before applying");
    f.runner.catch_up(&reference).await;
    assert!(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .change
            .pending
            .is_some(),
        "intake must leave the pending change for the sweep's idle check"
    );
    f.runner.sweep().await;
    let applied = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(applied.baseline.applied_generation, generation);
    assert!(applied.change.pending.is_none());
    assert_eq!(applied.change.last_request, full.change.last_request);
}
