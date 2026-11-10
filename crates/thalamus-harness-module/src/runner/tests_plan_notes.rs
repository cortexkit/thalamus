//! When a deferred plan change applies (llm-runner `plan_notes`' reconcile point), on a
//! session at a run boundary: a run's first request that rewrites from the history's
//! first message, a route change, a change pending six hours, or a flush; never a
//! history rewrite by itself. And a runner that doesn't declare `plan_notes` refuses its
//! policy and note.
use super::*;
use crate::runner::plan_notes::{First, RunStart, PENDING_CEILING_MS};
use std::sync::atomic::Ordering;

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
    f.host.answer(&f.host.only(), "answer");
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

/// A deferred change, accepted and waiting, sent by `binding` to `runner`.
async fn deferred_on(runner: &Runner, binding: &Binding, generation: u64) {
    let body = json!({"method": "session.refresh", "params":
        {"plan": persona_plan(), "policy": "on_prefix_rebuild", "generation": generation}});
    let reply: Value = serde_json::from_str(
        &runner
            .dispatch(binding, body.to_string().as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
}

async fn deferred(f: &Fixture, generation: u64) {
    deferred_on(&f.runner, &owner(), generation).await;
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
/// message as it was. The model provider's prompt cache covers the request up to that
/// message and stays valid, so a rewrite gains nothing from applying the change, which
/// keeps waiting.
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
        .reconcile_on_first_change(&reference, &first("m1"), RunStart::Runner)
        .await
        .unwrap());
    assert!(
        !boundary(&f, &reference).await,
        "applied with the same first message"
    );
    assert!(f
        .runner
        .reconcile_on_first_change(&reference, &first("m9"), RunStart::Runner)
        .await
        .unwrap());
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 1);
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

/// A runner without `plan_notes` takes neither the policy nor the `system_note` member.
/// Pi heads don't declare the group: the stand-in's session, moved onto a Pi head under
/// the Pi heads module's runner, is refused both.
#[tokio::test]
async fn a_runner_without_plan_notes_refuses_the_policy_and_the_note() {
    let (f, reference) = idle_session().await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let mut binding = owner();
    binding.identity.harness = "pi".into();
    let reference = binding.session_ref().unwrap();
    session.harness = "pi".into();
    session.head = true;
    session.key = "pi-plan-notes-host".into();
    session.lineage_generation = 1;
    session.lineage = crate::runner::lineage::lineage_id(&reference, 1);
    session.launch.session_ref = reference.clone();
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let pi = Arc::new(crate::pi_head::PiHeadHost::new(f.ledger.clone()).unwrap());
    let tick = f.clock.clone();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([("pi".into(), pi.clone() as Arc<dyn host::Host>)]),
        Some(Arc::new(fakes::ProviderHandle(f.provider.clone()))),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    pi.attach(
        &session.key,
        &reference,
        session.host.as_ref().unwrap().id.clone(),
        crate::pi_head::Model {
            model: session.host_model.clone().unwrap(),
            context_window: 200_000,
            max_output_tokens: Some(4096),
        },
    )
    .unwrap();
    let call = |method: &str, params: Value| {
        let body = json!({"method": method, "params": params}).to_string();
        let runner = runner.clone();
        let binding = binding.clone();
        async move { runner.dispatch(&binding, body.as_bytes()).await }
    };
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
        let error = call("session.refresh", request.clone()).await.unwrap_err();
        assert_eq!(error.code, "invalid_params", "{request}");
        assert_eq!(error.detail.unwrap()["field"], field, "{request}");
    }
    deferred_on(&runner, &binding, 1).await;
    let error = call(
        "session.refresh_policy",
        json!({"generation": 1, "policy": "notes_until_rebuild", "send_id": "p1"}),
    )
    .await
    .unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "policy");
}
