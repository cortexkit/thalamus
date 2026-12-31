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
        .insert("prefrontal-core".into(), "You are a worker.".into());
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    (f, reference)
}

/// The worker plan with another role, and what its provider then answers.
fn another_role(f: &Fixture, role: &str) -> Value {
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), format!("You are a {role}."));
    let mut plan = worker_plan();
    plan["system_text_items"][0]["params"]["role"] = json!(role);
    plan
}

/// A chat can be archived while an accepted change waits for its point. Its owner brings it back
/// with the plan that it was last told was accepted.
#[tokio::test]
async fn an_adoption_may_name_the_accepted_plan_that_still_waits() {
    let (f, reference) = idle_session().await;
    let applied = worker_plan();
    let accepted = another_role(&f, "reviewer");
    f.runner
        .refresh(
            &owner(),
            &json!({"plan": accepted, "generation": 1, "policy": "on_prefix_rebuild"}),
        )
        .await
        .unwrap();
    let id = |plan: &Value| plan::identity(plan.as_object().unwrap()).unwrap();
    let waits = || {
        let session = f.runner.session(&reference).unwrap().unwrap();
        let pending = session.change.pending.expect("the change still waits");
        assert_eq!(pending.plan_identity, id(&accepted));
        assert_eq!(session.plan_identity, Some(id(&applied)));
    };
    waits();
    let adopt = async |plan: &Value| {
        let params = json!({"send_id": format!("adopt:{}", id(plan)), "plan": plan});
        f.call(&owner(), "session.adopt", params).await
    };
    for plan in [&accepted, &applied] {
        assert_eq!(
            adopt(plan).await.unwrap()["applied_plan_digest"],
            id(plan).as_str()
        );
        waits();
    }
    let mut other = applied.clone();
    other["senders"] = json!([{"module": "peer", "idle_start": true}]);
    let refused = adopt(&other).await.unwrap_err();
    assert_eq!(refused.code, errors::PLAN_DRIFT);
    assert_eq!(
        refused.detail,
        Some(json!({"frozen": id(&accepted), "sent": id(&other)}))
    );

    // A start of the chat's program compares the plans in the same way.
    for (plan, taken) in [(&accepted, true), (&other, false)] {
        let started = f
            .call(
                &owner(),
                "harness.host_start",
                json!({"send_id": format!("start:{}", id(plan)), "plan": plan,
                    "model": {"provider": "anthropic", "model": "claude-opus-5-5"}}),
            )
            .await;
        match started {
            Ok(reply) if taken => assert_eq!(reply["applied_plan_digest"], id(plan).as_str()),
            Err(refused) if !taken => assert_eq!(refused.code, errors::PLAN_DRIFT),
            other => panic!("{other:?}"),
        }
    }

    // What versions up to 0.1.6 saved for such an adoption: success under the applied plan.
    // The owner repeats the request that this failed for, and it is decided anew.
    let key = format!("adopt:{}", id(&accepted));
    f.runner
        .store
        .write(&reference, |tx| {
            let mut saved: Value = tx.adopt(&key)?.unwrap();
            saved["reply"]["applied_plan_digest"] = json!(id(&applied));
            tx.put_adopt(&key, &saved)
        })
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            adopt(&accepted).await.unwrap()["applied_plan_digest"],
            id(&accepted).as_str()
        );
    }
}

/// A chat comes back from the archive after its tools changed, and its owner starts it with a plan
/// that it never had.
#[tokio::test]
async fn a_start_of_a_chat_at_rest_brings_another_plan() {
    let (f, reference) = idle_session().await;
    let id = |plan: &Value| plan::identity(plan.as_object().unwrap()).unwrap();
    let other = another_role(&f, "reviewer");
    let start = async || {
        let params = json!({"send_id": format!("start:{}", id(&other)), "plan": other,
            "model": {"provider": "anthropic", "model": "claude-opus-5-5"}});
        f.call(&owner(), "harness.host_start", params).await
    };
    let running = start().await.unwrap_err();
    assert_eq!(running.code, errors::PLAN_DRIFT);

    let now = f.runner.now();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.parked = true;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, now))
        .unwrap();
    let started = start().await.unwrap();
    assert_eq!(started["applied_plan_digest"], id(&other).as_str());
    assert_eq!(start().await.unwrap(), started, "a repeat gets its answer");
    let kept = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(kept.baseline.accepted_generation, 1);
    assert_eq!(kept.change.pending.unwrap().plan_identity, id(&other));

    let adopt = json!({"send_id": format!("adopt:{}", id(&other)), "plan": other});
    let adopted = f.call(&owner(), "session.adopt", adopt).await.unwrap();
    assert_eq!(adopted["applied_plan_digest"], id(&other).as_str());
    let mut next = send("go on", "next");
    next["plan"] = other.clone();
    f.call(&owner(), "session.send", next).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let running = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(running.plan_identity, Some(id(&other)));
    assert!(running.change.pending.is_none());
}

#[tokio::test]
async fn a_send_waiting_on_host_state_rechecks_a_revoked_sender_grant() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module":"peer","idle_start":true}]);
    let mut first = send("start the turn", "first");
    first["plan"] = plan.clone();
    f.call(&binding, "session.send", first).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;

    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *f.host.pause_next_state.lock().unwrap() = Some((started, resume));
    let runner = f.runner.clone();
    let task = tokio::spawn(async move {
        let peer = stand_in::binding_as("peer");
        runner
            .send(&peer, send("not admitted yet", "peer-send"))
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    let id = json!(["peer", "peer-send"]).to_string();
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.send::<Value>(&id))
        .unwrap()
        .is_none());
    plan["senders"] = json!([]);
    f.runner
        .refresh(
            &binding,
            &json!({"plan":plan,"policy":"notes_until_rebuild","generation":1}),
        )
        .await
        .unwrap();
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .senders
        .is_empty());
    release.send(()).unwrap();
    let answer = task.await.unwrap();
    assert!(
        answer.is_err(),
        "a send with a revoked grant was admitted: {answer:?}"
    );
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.send::<Value>(&id))
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_send_prepared_with_a_replaced_template_can_retry() {
    refresh_during_template_send(true).await;
}

#[tokio::test]
async fn a_send_prepared_with_an_unchanged_template_survives_refresh() {
    refresh_during_template_send(false).await;
}

async fn refresh_during_template_send(replace_used_template: bool) {
    use cortexkit_role_llm_runner::delivery_order::{template_digest, Template};

    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let template: Template = serde_json::from_value(json!({
        "id": "note", "text": "Note {n}",
        "slots": {"n": {"type": "integer", "min": 1, "max": 9}}
    }))
    .unwrap();
    let digest = template_digest(&template);
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module": "peer", "idle_start": true, "templates": [template]}]);
    let mut first = send("start the turn", "first");
    first["plan"] = plan.clone();
    f.call(&binding, "session.send", first).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;

    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *f.host.pause_next_state.lock().unwrap() = Some((started, resume));
    let runner = f.runner.clone();
    let task = tokio::spawn(async move {
        runner
            .send(
                &stand_in::binding_as("peer"),
                json!({
                    "send_id": "note", "delivery": ["idle_start"],
                    "template": {"id": "note", "digest": digest, "slots": {"n": 4}}
                }),
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    if replace_used_template {
        plan["senders"][0]["templates"][0]["text"] = json!("New note {n}");
    } else {
        plan["senders"]
            .as_array_mut()
            .unwrap()
            .push(json!({"module": "another-peer", "idle_start": true}));
    }
    f.runner
        .refresh(
            &binding,
            &json!({"plan": plan, "policy": "immediately", "generation": 1}),
        )
        .await
        .unwrap();
    release.send(()).unwrap();
    let answer = task.await.unwrap();
    let id = json!(["peer", "note"]).to_string();
    let (recorded, run_count) = f
        .runner
        .store
        .read(&reference, |tx| {
            Ok((tx.send::<Value>(&id)?, tx.run_summaries::<Value>()?.len()))
        })
        .unwrap();
    assert_eq!(run_count, 1);
    if replace_used_template {
        assert_eq!(answer.unwrap_err().code, errors::TRANSIENT);
        assert!(recorded.is_none());
    } else {
        assert_eq!(answer.unwrap()["state"], "pending");
        assert_eq!(recorded.unwrap()["prompt"], "Note 4");
    }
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

#[tokio::test]
async fn a_restart_exclusion_during_an_observation_pass_survives_its_write() {
    let (f, reference) = idle_session().await;
    let original = f.runner.session(&reference).unwrap().unwrap();
    let mut stored = original.clone();
    stored.excluded_message_ids.insert("abandoned-reply".into());
    let mut pass = original.clone();
    pass.last_activity += 1;

    super::events::carry_concurrent_writes(&original, &stored, &mut pass);

    assert!(pass.excluded_message_ids.contains("abandoned-reply"));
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
