//! When a deferred plan change applies (llm-runner `plan_notes`' reconcile point), on a
//! session at a run boundary: a run's first request that rewrites from the history's
//! first message, a route change, a change pending six hours, or a flush; never a
//! history rewrite by itself. And how a route without a note form splits a change.
use super::*;
use crate::runner::plan_notes::{forms, reasons, First, PENDING_CEILING_MS};

/// A session admitted with the worker plan whose first run has ended.
async fn idle_session() -> (Fixture, String) {
    let f = fixture();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a mason.".into());
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer", None);
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    (f, reference)
}

/// The worker plan asking its persona for another role: a change to the system text.
fn persona_plan() -> Value {
    let mut plan = worker_plan();
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    plan
}

/// A deferred change, accepted and waiting.
async fn deferred(f: &Fixture, generation: u64) {
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": persona_plan(), "policy": "on_prefix_rebuild", "generation": generation}),
        )
        .await
        .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
}

async fn applied_generation(f: &Fixture) -> u64 {
    f.call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap()["baseline"]["applied_generation"]
        .as_u64()
        .unwrap()
}

async fn boundary(f: &Fixture, reference: &str) -> bool {
    let mut guard = Some(f.runner.lock(reference).await);
    f.runner.apply_change(reference, &mut guard).await.unwrap()
}

fn edit_session(f: &Fixture, reference: &str, edit: impl FnOnce(&mut SessionRecord)) {
    let mut session = f.runner.session(reference).unwrap().unwrap();
    edit(&mut session);
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&session, 1))
        .unwrap();
}

/// An undo or restore moves the session to a new history line, which keeps the first
/// message as it was: the provider's cache up to it still holds, so the change keeps
/// waiting.
#[tokio::test]
async fn a_history_rewrite_alone_is_no_reconcile_point() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    edit_session(&f, &reference, |session| {
        session.lineage = format!("{}-rewritten", session.lineage)
    });
    assert!(!boundary(&f, &reference).await, "the change applied");
    assert_eq!(applied_generation(&f).await, 0);
}

/// A change pending six hours applies at the next boundary, and a refresh replacing it
/// meanwhile doesn't start the six hours again.
#[tokio::test]
async fn a_change_pending_six_hours_applies_and_a_replacement_keeps_its_age() {
    let (f, reference) = idle_session().await;
    let accepted = f.clock.load(Ordering::SeqCst);
    deferred(&f, 1).await;
    f.clock
        .fetch_add(PENDING_CEILING_MS - 60_000, Ordering::SeqCst);
    deferred(&f, 2).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.pending_since_ms, Some(accepted));
    assert!(!boundary(&f, &reference).await, "applied before six hours");
    f.clock.fetch_add(60_000, Ordering::SeqCst);
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 2);
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.pending_since_ms, None);
}

/// A run that starts on another provider or model has no cache to keep: the change
/// applies with it. The same route keeps it waiting.
#[tokio::test]
async fn a_route_change_at_a_runs_start_applies_the_change() {
    let (f, reference) = idle_session().await;
    f.runner
        .run_start_reconcile(&reference, Some("anthropic/claude-opus-5-5"), None)
        .await
        .unwrap();
    deferred(&f, 1).await;
    f.runner
        .run_start_reconcile(&reference, Some("anthropic/claude-opus-5-5"), None)
        .await
        .unwrap();
    assert!(!boundary(&f, &reference).await, "applied on the same route");
    f.runner
        .run_start_reconcile(&reference, Some("anthropic/claude-sonnet-5"), None)
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.change.reconcile.as_ref().map(|r| r.reason.as_str()),
        Some(reasons::ROUTE_CHANGED)
    );
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 1);
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.reconcile, None);
}

/// A run whose first request already differs from the last one at its first history
/// message applies the change there; one that keeps it doesn't.
#[tokio::test]
async fn a_first_request_rewriting_the_first_message_applies_the_change() {
    let (f, reference) = idle_session().await;
    let first = |mid: &str| First::Transcript {
        mid: Some(mid.into()),
    };
    f.runner
        .record_request_first(&reference, first("m1"))
        .await
        .unwrap();
    deferred(&f, 1).await;
    assert!(!f
        .runner
        .reconcile_on_first_change(&reference, &first("m1"))
        .await
        .unwrap());
    assert!(
        !boundary(&f, &reference).await,
        "applied with the same first message"
    );
    assert!(f
        .runner
        .reconcile_on_first_change(&reference, &first("m9"))
        .await
        .unwrap());
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 1);
}

/// Waiting under `notes_until_rebuild`, on a route with no form for a note: a change to
/// the system text applies at the run's start (`no_note_form`), as the model would
/// otherwise not learn of it; a change to tools alone keeps waiting, its removals
/// refused at the per-call gate. A route with a form keeps either waiting.
#[tokio::test]
async fn without_a_note_form_a_system_change_applies_and_a_tools_only_change_waits() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    let notes = |system_changed: bool| {
        move |session: &mut SessionRecord| {
            let pending = session.change.pending.as_mut().unwrap();
            pending.policy = cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD.into();
            pending.system_changed = system_changed;
            pending.system_note = system_changed.then(|| "Review, don't build.".into());
            pending.removed = vec!["bash".into()];
            session.change.reconcile = None;
        }
    };
    let reason = |f: &Fixture| {
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .change
            .reconcile
            .map(|r| r.reason)
    };
    for (system_changed, form, expected) in [
        (true, None, Some(reasons::NO_NOTE_FORM)),
        (true, Some(forms::SYSTEM), None),
        (false, None, None),
        (false, Some(forms::DEVELOPER), None),
    ] {
        edit_session(&f, &reference, notes(system_changed));
        f.runner
            .run_start_reconcile(&reference, Some("anthropic/claude-sonnet-4-5"), form)
            .await
            .unwrap();
        assert_eq!(
            reason(&f).as_deref(),
            expected,
            "system changed {system_changed}, form {form:?}"
        );
        // The tools it removes are refused at the gate meanwhile.
        let lifetime = f
            .runner
            .store
            .read(&reference, |tx| tx.lifetime())
            .unwrap()
            .unwrap();
        assert_eq!(lifetime.removed, ["bash"]);
    }
    edit_session(&f, &reference, notes(true));
    f.runner
        .run_start_reconcile(&reference, Some("anthropic/claude-sonnet-4-5"), None)
        .await
        .unwrap();
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 1);
    let lifetime = f
        .runner
        .store
        .read(&reference, |tx| tx.lifetime())
        .unwrap()
        .unwrap();
    assert!(
        lifetime.removed.is_empty(),
        "nothing pending removes a tool"
    );
}

/// A change waiting under another policy doesn't refuse the tools it drops: the plan in
/// effect stays whole until it applies.
#[tokio::test]
async fn only_a_notes_change_refuses_its_removals_before_it_applies() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    edit_session(&f, &reference, |session| {
        session.change.pending.as_mut().unwrap().removed = vec!["bash".into()];
    });
    let lifetime = f
        .runner
        .store
        .read(&reference, |tx| tx.lifetime())
        .unwrap()
        .unwrap();
    assert!(lifetime.removed.is_empty(), "{:?}", lifetime.removed);
}

/// A runner without `plan_notes` (this fixture's host) takes neither the policy nor the
/// `system_note` member.
#[tokio::test]
async fn a_runner_without_plan_notes_refuses_the_policy_and_the_note() {
    let (f, _) = idle_session().await;
    for (request, field) in [
        (
            json!({"plan": persona_plan(), "policy": "notes_until_rebuild", "generation": 1}),
            "policy",
        ),
        (
            json!({"plan": persona_plan(), "policy": "notes_until_rebuild", "generation": 1,
                "system_note": "Review now."}),
            "system_note",
        ),
        (
            json!({"plan": persona_plan(), "policy": "immediately", "generation": 1,
                "system_note": "Review now."}),
            "system_note",
        ),
    ] {
        let error = f
            .call(&owner(), "session.refresh", request.clone())
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params", "{request}");
        assert_eq!(error.detail.unwrap()["field"], field, "{request}");
    }
    deferred(&f, 1).await;
    let error = f
        .call(
            &owner(),
            "session.refresh_policy",
            json!({"generation": 1, "policy": "notes_until_rebuild", "send_id": "p1"}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "policy");
}
