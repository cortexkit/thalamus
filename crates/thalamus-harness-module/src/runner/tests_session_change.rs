//! An observation pass writes back the session record it read before it released the
//! session's lock, carrying forward the members others changed meanwhile
//! (`carry_concurrent_writes`): none of those changes may be lost to its write.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

/// A session admitted on the worker plan, whose first turn has ended.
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

#[tokio::test]
async fn ordinary_observation_compares_only_fields_it_can_change() {
    let (f, reference) = idle_session().await;
    let mut before = f.runner.session(&reference).unwrap().unwrap();
    super::tests_sweep_cost::large_change(&mut before, 24);
    let mut after = before.clone();
    let _no_shadow = super::store::session_facts::without_shadow();
    let (same, comparisons) =
        super::tests_sweep_cost::count_work("observe whole-record comparison", || {
            super::events::observation_record_changed(&before, &after, false)
        });
    assert!(!same);
    assert_eq!(
        comparisons, 0,
        "a no-op must not serialize the stored plan-change state"
    );

    after.last_activity += 1;
    assert!(super::events::observation_record_changed(
        &before, &after, false
    ));
    after.last_activity = before.last_activity;
    after.change.relaunch_abort_run = Some("run-that-aborted".into());
    assert!(super::events::observation_record_changed(
        &before, &after, false
    ));
    after.change.relaunch_abort_run = before.change.relaunch_abort_run.clone();
    after.launches += 1;
    assert!(super::events::observation_record_changed(
        &before, &after, true
    ));
}

/// The session's model selection. A plan change that selected a new model while the
/// pass waited keeps that model, and the pass keeps its own change.
#[tokio::test]
async fn a_model_selected_during_an_observation_pass_survives_its_write() {
    let (f, reference) = idle_session().await;
    let original = f.runner.session(&reference).unwrap().unwrap();
    // What an accepted refresh naming a new `plan.model` stored meanwhile.
    let mut stored = original.clone();
    let model =
        serde_json::from_value(json!({"provider": "anthropic", "model": "claude-new"})).unwrap();
    assert!(stored.head_selection.plan_accepted(Some(model), 1));
    // The pass's own copy, with a change of its own.
    let mut pass = original.clone();
    pass.last_activity += 1;
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(
        pass.head_selection, stored.head_selection,
        "the observation pass wrote back the selection from before the change"
    );
    assert_eq!(pass.last_activity, original.last_activity + 1);
}

/// A head's adoption. `session.adopt` records the head's owner while an observation pass
/// waits on the host (one starts as soon as the head's Pi reports its state at attach);
/// the pass's write must not put back the owner from before, which would refuse the
/// adopter's every send as not the owner's.
#[tokio::test]
async fn an_adoption_during_an_observation_pass_survives_its_write() {
    let (f, reference) = idle_session().await;
    let mut original = f.runner.session(&reference).unwrap().unwrap();
    // A head waiting for its adoption, as the pass read it.
    original.awaiting_adopt = true;
    let mut stored = original.clone();
    stored.awaiting_adopt = false;
    stored.owner = Owner {
        principal: subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_owner: None,
    };
    let mut pass = original.clone();
    pass.last_activity += 1;
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(
        pass.owner, stored.owner,
        "the observation pass wrote back the owner from before the adoption"
    );
    assert!(
        !pass.awaiting_adopt,
        "the adopted head waits for adoption again"
    );
    assert_eq!(pass.last_activity, original.last_activity + 1);
}

/// The session's last activity, which a send landing while an observation pass waits on
/// the host sets. The pass's write keeps the later time, so the session's retention
/// still counts from that send and the session doesn't expire early.
#[tokio::test]
async fn a_send_during_an_observation_pass_keeps_its_activity_time() {
    let (f, reference) = idle_session().await;
    let original = f.runner.session(&reference).unwrap().unwrap();
    // A send stored meanwhile.
    let mut stored = original.clone();
    stored.last_activity = original.last_activity + 60_000;
    // The pass ended nothing, so its copy still holds the time it read.
    let mut pass = original.clone();
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(
        pass.last_activity, stored.last_activity,
        "the observation pass wrote back the activity time from before the send"
    );
    // A pass that set a later time itself (a run it ended) keeps that.
    let mut pass = original.clone();
    pass.last_activity = original.last_activity + 90_000;
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(pass.last_activity, original.last_activity + 90_000);
}

/// A compaction item an applied plan change gave the session while the pass waited on
/// its host. The pass's write must not put back the session without one: its provider
/// would then be refused as no longer the session's, and its steps would go unmanaged.
#[tokio::test]
async fn a_compaction_item_added_during_an_observation_pass_survives_its_write() {
    let (f, reference) = idle_session().await;
    let original = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(original.compaction, None);
    let mut stored = original.clone();
    stored.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    let mut pass = original.clone();
    pass.last_activity += 1;
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(
        pass.compaction, stored.compaction,
        "the observation pass wrote back the session without its added compaction item"
    );
    assert_eq!(pass.last_activity, original.last_activity + 1);
}
