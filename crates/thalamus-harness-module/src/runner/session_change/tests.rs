//! `session.refresh` and a session's compaction item (compaction contract W2.5). A
//! change may add an item to a session that has none: it is accepted, waits for the next
//! run boundary like the rest of the change, and from then on the session is compacted
//! by that provider, whose first Setup covers the history already there. Any other
//! change to the item is refused naming `plan.compaction_item`. A change to whether the
//! session is interactive keeps a refusal of its own.
use super::*;
use crate::runner::stand_in::{binding_as, fixture, owner, Fixture};
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::tests::{send, worker_plan};
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// The worker plan, naming Magic Context as the session's compaction provider.
fn compacted_plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

/// A runner whose host renders compaction, with `Mc` answering the provider's calls.
fn compacting() -> (Fixture, Arc<Mc>) {
    let f = fixture();
    f.host.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.runner, &f.store, &mc);
    (f, mc)
}

/// Start a session on `plan`. Its first turn runs until the test answers it.
async fn started(f: &Fixture, plan: Value) -> String {
    let mut params = send("hello", "first");
    params["plan"] = plan;
    f.call(&owner(), "session.send", params).await.unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    owner().session_ref().unwrap()
}

/// [`started`], with the first turn answered and its end observed.
async fn idle(f: &Fixture, plan: Value) -> String {
    let reference = started(f, plan).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    reference
}

async fn refresh(f: &Fixture, plan: Value, generation: u64) -> Result<Value, Refusal> {
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": plan, "policy": "immediately", "generation": generation}),
    )
    .await
}

/// Magic Context calling the runner on its own `compaction-runner/v1` route.
fn provider() -> Binding {
    let mut binding = binding_as("magic-context");
    binding.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    binding
}

/// Apply the pending change if the session is at a run boundary.
async fn boundary(f: &Fixture, reference: &str) {
    let mut guard = Some(f.runner.lock(reference).await);
    f.runner.apply_change(reference, &mut guard).await.unwrap();
}

#[tokio::test]
async fn an_added_compaction_item_is_accepted_and_applies_at_the_next_run_boundary() {
    let (f, mc) = compacting();
    let reference = started(&f, worker_plan()).await;
    // The change arrives while the first turn still runs.
    let reply = refresh(&f, compacted_plan(), 1)
        .await
        .unwrap_or_else(|refusal| panic!("the added item was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(reply["run_in_progress"], true, "{reply}");
    let session = f.runner.session(&reference).unwrap().unwrap();
    let added = session
        .change
        .pending
        .as_ref()
        .and_then(|pending| pending.compaction_added.as_ref())
        .expect("the added item waits with the change");
    assert_eq!(
        (added.provider.as_str(), added.preset.as_str()),
        ("magic-context", "head")
    );
    // Not inside the running run.
    boundary(&f, &reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.compaction, None, "the item applied inside a run");
    // Until it applies, the provider is not the applied plan's, so it may not call.
    let refused = f
        .call(&provider(), "session.applied_view", json!({}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "compaction_not_permitted", "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "no_compaction_item"}))
    );

    // The change leaves tools and system text unchanged, so ending the turn is not
    // enough: its metadata advances only when the next run starts.
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    boundary(&f, &reference).await;
    assert_eq!(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .baseline
            .applied_generation,
        0
    );
    f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(
        session.change.pending.is_none(),
        "{:?}",
        session.change.pending
    );
    assert_eq!(session.baseline.applied_generation, 1);
    let applied = session.compaction.as_ref().expect("the added item applied");
    assert_eq!(
        (applied.provider.as_str(), applied.preset.as_str()),
        ("magic-context", "head")
    );
    // Its requests render tag numbers from now on: its replies are served cleaned, and
    // the replies stored before are moved to their cleaned form's digest.
    assert!(session.cleans_replies());
    assert!(
        !f.runner
            .store
            .read(&reference, |tx| tx.replies_resealed())
            .unwrap(),
        "the replies stored before the item applied are never resealed"
    );
    // The provider is the applied plan's now.
    let answer = f
        .call(&provider(), "session.applied_view", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("the added provider was refused: {refusal:?}"));
    assert!(answer.get("view").is_none(), "{answer}");
    // The session's next step sends Setup to the provider for the history already
    // there, and renders that history unreduced until the provider applies a view.
    assert!(mc.calls_to("compaction.setup").is_empty());
    let step = f
        .runner
        .compaction_step(
            &reference,
            "surface",
            Some(("system", &serde_json::json!([]))),
            Some(f.clock.load(Ordering::SeqCst)),
            None,
        )
        .await
        .unwrap_or_else(|refusal| panic!("the step was refused: {refusal:?}"))
        .expect("the session is compacted");
    assert!(step.managed);
    assert_eq!(step.view_version, None);
    let setups = mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    assert_eq!(setups[0]["params"]["preset"], "head", "{setups:?}");
    assert!(
        setups[0]["params"]["newest"].is_object(),
        "Setup doesn't name the history already there: {setups:?}"
    );
}

#[tokio::test]
async fn any_other_change_to_the_compaction_item_is_refused_naming_the_item() {
    let (f, _mc) = compacting();
    let reference = idle(&f, compacted_plan()).await;
    let changed = |member: &str, value: Value| {
        let mut plan = compacted_plan();
        plan["compaction_item"][member] = value;
        plan
    };
    for (what, plan) in [
        (
            "another provider",
            changed("provider", json!("other-compactor")),
        ),
        ("another preset", changed("preset", json!("worker"))),
        ("other params", changed("params", json!({"budget": 1}))),
        ("no item", worker_plan()),
    ] {
        let refusal = refresh(&f, plan, 1)
            .await
            .expect_err(&format!("{what} was accepted"));
        assert_eq!(refusal.code, "invalid_params", "{what}: {refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"field": "plan.compaction_item"})),
            "{what}: {refusal:?}"
        );
    }
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.baseline.accepted_generation, 0);
    assert!(session.change.pending.is_none());
    // The same item again changes nothing about it.
    let reply = refresh(&f, compacted_plan(), 1)
        .await
        .unwrap_or_else(|refusal| panic!("the kept item was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
}

/// On a host that confirms an install only once it has rendered the run's first request
/// (OpenCode 2's plugin), that request is offered the pending change and renders under
/// it: the added provider gets Setup and manages the request. Once the change applies,
/// the provider gets Setup again at the next step: its own calls were refused until then,
/// and a refused provider waits for a later Setup.
#[tokio::test]
async fn a_request_offered_an_added_item_for_install_renders_under_it() {
    let (f, mc) = compacting();
    let reference = started(&f, worker_plan()).await;
    // Accepted while the first turn runs, so it waits for a run boundary.
    refresh(&f, compacted_plan(), 1).await.unwrap();
    let at = f.clock.load(Ordering::SeqCst);
    let tools = serde_json::json!([]);
    let step = |offered: Option<u64>| {
        f.runner.compaction_step(
            &reference,
            "surface",
            Some(("system", &tools)),
            Some(at),
            offered,
        )
    };
    // A request offered no change, or another generation, renders as the plan in effect
    // does: without a provider.
    assert!(step(None).await.unwrap().is_none());
    assert!(step(Some(2)).await.unwrap().is_none());
    assert!(mc.calls_to("compaction.setup").is_empty());
    let offered = step(Some(1))
        .await
        .unwrap_or_else(|refusal| panic!("the offered step was refused: {refusal:?}"))
        .expect("the request renders under the offered change");
    assert!(offered.managed);
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
    // The host confirms the install it rendered.
    f.runner
        .confirm_surface(&reference, 1, true, "")
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
    assert!(session.compaction.is_some());
    step(None).await.unwrap().expect("the session is compacted");
    assert_eq!(
        mc.calls_to("compaction.setup").len(),
        2,
        "the provider wasn't set up again once the change applied"
    );
}

/// The module may stop between recording the added provider's next Setup and applying the
/// change it was offered with. The plugin then repeats its install report under the same
/// request id, and the provider is still set up again once the change applies.
#[tokio::test]
async fn an_install_report_repeated_after_a_stop_still_sets_the_added_provider_up_again() {
    use crate::runner::answers::AFTER_SETUP_AGAIN;
    let (f, mc) = compacting();
    let reference = started(&f, worker_plan()).await;
    refresh(&f, compacted_plan(), 1).await.unwrap();
    let at = f.clock.load(Ordering::SeqCst);
    let no_tools = json!([]);
    let step = |offered: Option<u64>| {
        f.runner.compaction_step(
            &reference,
            "surface",
            Some(("system", &no_tools)),
            Some(at),
            offered,
        )
    };
    step(Some(1))
        .await
        .unwrap()
        .expect("rendered under the offer");
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
    let confirm = || {
        f.runner
            .answer_once(&reference, "/test/confirm", "confirm-1", || {
                f.runner.confirm_surface(&reference, 1, true, "")
            })
    };
    f.runner.stop_at(&reference, AFTER_SETUP_AGAIN);
    confirm().await.expect_err("the module stopped mid-report");
    let answer = confirm().await.unwrap();
    assert_eq!(answer["generation"], 1, "{answer}");
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
    step(None).await.unwrap().expect("the session is compacted");
    assert_eq!(
        mc.calls_to("compaction.setup").len(),
        2,
        "the added provider wasn't set up again after the repeated report"
    );
}

/// An install report's answer is kept in the write that applies the change, or records its
/// failure, so a module that stops before the write after the route keeps the answer
/// anyway. A repeat of the report then gets that answer: a failure is recorded once, and a
/// change applied is answered under the plan it put in effect.
#[tokio::test]
async fn an_install_reports_answer_is_kept_with_what_it_recorded() {
    for verified in [true, false] {
        let (f, _mc) = compacting();
        let reference = started(&f, worker_plan()).await;
        refresh(&f, compacted_plan(), 1).await.unwrap();
        let at = f.clock.load(Ordering::SeqCst);
        f.runner
            .compaction_step(
                &reference,
                "surface",
                Some(("system", &json!([]))),
                Some(at),
                Some(1),
            )
            .await
            .unwrap();
        let confirm = || {
            f.runner
                .answer_once(&reference, "/test/confirm", "confirm-1", || {
                    f.runner
                        .confirm_surface(&reference, 1, verified, "install_not_verified")
                })
        };
        f.runner.stop_before_keeping(&reference);
        let first = confirm().await.unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        let epoch = f.runner.store.epoch();
        let kept = f
            .runner
            .store
            .read(&reference, |tx| {
                tx.request_answer(
                    "/test/confirm",
                    "confirm-1",
                    epoch.as_deref(),
                    session.plan_identity.as_deref(),
                )
            })
            .unwrap();
        assert_eq!(
            kept.as_ref(),
            Some(&first),
            "verified {verified}: answer not kept"
        );
        assert_eq!(confirm().await.unwrap(), first, "verified {verified}");
        if !verified {
            let session = f.runner.session(&reference).unwrap().unwrap();
            let failure = session.change.pending.and_then(|pending| pending.failure);
            assert_eq!(
                failure.map(|failure| failure.attempts),
                Some(1),
                "a repeated report recorded its failure again"
            );
        }
    }
}

/// A host that renders no view refuses an added item as admission refuses one.
#[tokio::test]
async fn a_host_that_renders_no_compaction_refuses_an_added_item() {
    let f = fixture();
    let reference = idle(&f, worker_plan()).await;
    let refusal = refresh(&f, compacted_plan(), 1).await.unwrap_err();
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(
        refusal.detail,
        Some(json!({"field": "plan.compaction_item"}))
    );
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
}

#[tokio::test]
async fn a_change_of_interactivity_keeps_its_own_refusal() {
    let (f, _mc) = compacting();
    let reference = idle(&f, worker_plan()).await;
    // The session was admitted not interactive; the plans below are, as a plan without
    // an `interactive` member is.
    f.runner
        .store
        .write(&reference, |tx| tx.reset_user_commands(false))
        .unwrap();
    for plan in [worker_plan(), compacted_plan()] {
        let refusal = refresh(&f, plan, 1).await.unwrap_err();
        assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"field": "plan", "problem": "fixed_member_changed"})),
            "{refusal:?}"
        );
        assert!(refusal.message.contains("interactive"), "{refusal:?}");
    }
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
}
