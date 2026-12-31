use super::*;
use crate::routing::tests::Fake;

fn budget_calls(fake: &Fake) -> Vec<(String, Value)> {
    fake.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == cortexkit_role_budget::VERDICT)
        .map(|(module, _, body)| (module.clone(), body.clone()))
        .collect()
}

async fn spend_owner_fixture() -> (stand_in::Fixture, Binding, Arc<Fake>, Arc<Relay>, String) {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.runner.set_spend_check_waits(true);
    f.call(
        &owner,
        "session.send",
        json!({"send_id":"owner-test", "prompt":"hello",
        "model":{"provider":"anthropic","model":"opus"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    (f, owner, fake, relay, session)
}

async fn spend_owner_account(f: &stand_in::Fixture, session: &str) -> Value {
    f.runner
        .route_account_reply(
            session,
            &json!({"op":"account_for", "provider":"anthropic",
        "model":"opus", "request_id":"first", "step":"main", "refusals":true}),
        )
        .await
}

#[tokio::test]
async fn spend_approval_is_reasked_only_at_the_owner_that_opened_it() {
    let limit = json!({"scope":"overall", "period":"month", "limit_nanos":80_000,
        "spent_nanos":80_000, "resets_at_ms":2_000_000});
    for through_routing in [false, true] {
        let (f, owner, fake, relay, session) = spend_owner_fixture().await;
        *fake.budget_owner.lock().unwrap() = "new-budget".into();
        if through_routing {
            *fake.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached",
                "detail":{"limit":limit, "card_id":"card-a"}}));
        } else {
            *fake.answer.lock().unwrap() =
                Ok(json!({"account":{"account_id":"a","credential_id":"a-key","method":"apikey"}}));
            *fake.verdict_reply.lock().unwrap() =
                Ok(json!({"decision":"pending", "limit":limit, "card_id":"card-a"}));
        }
        let reply = spend_owner_account(&f, &session).await;
        assert_eq!(reply["refused"]["routing_code"], "spend_limit", "{reply}");
        let run = f.runner.admitted_run(&session).unwrap().unwrap();
        let restart = run.restart.as_ref().unwrap();
        let pause = restart.spend_pause().unwrap().owned();
        assert_eq!(pause.as_ref().approval_owner(), Some("new-budget"));
        assert!(run.budget_hold.is_none());
        let pause_id = &restart.reask.as_ref().unwrap().id;
        let (routing_count, verdicts) = (fake.account_requests().len(), budget_calls(&fake));

        fake.budget_missing.store(true, Ordering::SeqCst);
        let answer = ask(&relay, &session, &run, &pause, None, &f.runner.clock).await;
        assert!(matches!(answer, Answer::Wait));
        f.runner
            .apply_spend_reask(&relay, &session, &run, pause_id, answer)
            .unwrap();
        assert!(f
            .runner
            .admitted_run(&session)
            .unwrap()
            .unwrap()
            .is_spend_paused());
        assert_eq!(
            (fake.account_requests().len(), budget_calls(&fake)),
            (routing_count, verdicts.clone())
        );

        fake.budget_missing.store(false, Ordering::SeqCst);
        *fake.budget_owner.lock().unwrap() = "astrocyte".into();
        let answer = ask(&relay, &session, &run, &pause, None, &f.runner.clock).await;
        assert!(matches!(answer, Answer::OwnerChanged));
        f.runner
            .apply_spend_reask(&relay, &session, &run, pause_id, answer)
            .unwrap();
        let status = f
            .call(&owner, "run.status", json!({"run_id":run.run_id}))
            .await
            .unwrap();
        assert_eq!(status["state"], "error");
        assert_eq!(status["error"]["provider_code"], "spend_check_unavailable");
        assert_eq!(
            (fake.account_requests().len(), budget_calls(&fake)),
            (routing_count, verdicts)
        );
    }
}

#[tokio::test]
async fn unanswered_unheld_spend_can_take_the_next_owners_hold() {
    let (f, _, fake, relay, session) = spend_owner_fixture().await;
    *fake.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"a","credential_id":"a-key","method":"apikey"}}));
    *fake.verdict_reply.lock().unwrap() = Err(crate::routing::CallFailure::Unreachable);
    let reply = spend_owner_account(&f, &session).await;
    assert_eq!(
        reply["refused"]["routing_code"], "spend_check_unavailable",
        "{reply}"
    );
    let run = f.runner.admitted_run(&session).unwrap().unwrap();
    let restart = run.restart.as_ref().unwrap();
    let pause = restart.spend_pause().unwrap().owned();
    assert!(matches!(pause, SpendPause::Unchecked(_)));
    assert!(run.budget_hold.is_none());
    assert_eq!(pause.as_ref().approval_owner(), None);

    *fake.budget_owner.lock().unwrap() = "new-budget".into();
    *fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow", "hold_id":"new-hold",
        "hold_expires_at_ms":2_000_000}));
    let answer = ask(&relay, &session, &run, &pause, None, &f.runner.clock).await;
    f.runner
        .apply_spend_reask(
            &relay,
            &session,
            &run,
            &restart.reask.as_ref().unwrap().id,
            answer,
        )
        .unwrap();
    let calls = budget_calls(&fake);
    assert_eq!(calls.len(), 2);
    assert_eq!((&*calls[0].0, &*calls[1].0), ("astrocyte", "new-budget"));
    assert_eq!(calls[0].1, calls[1].1);
    let resumed = f.runner.admitted_run(&session).unwrap().unwrap();
    let hold = resumed.budget_hold.unwrap();
    assert_eq!(
        (hold.owner(), hold.hold_id.as_str()),
        ("new-budget", "new-hold")
    );
}

#[test]
fn spend_reask_schedule_coalesces_resets_without_restarting_backoff() {
    let mut schedule = ReaskSchedule {
        id: "pause".into(),
        process: "boot".into(),
        tick_ms: 30_000,
        delay_ms: FIRST_MS,
        resets_seen: BTreeSet::new(),
        selection_id: None,
    };
    assert_eq!(schedule.due("boot", 0, Some(10_000)), 10_000);
    schedule.claim("boot", 10_000, Some(10_000), false);
    assert_eq!(schedule.due("boot", 10_000, Some(10_000)), 30_000);
    let mut now = 0;
    for delay in [30_000, 60_000, 60_000] {
        let next = now + delay;
        assert_eq!(schedule.due("boot", now, Some(10_000)), next);
        schedule.claim("boot", next, Some(next), false);
        assert!(schedule.resets_seen.contains(&next));
        now = next;
    }
    assert!(schedule.due("boot", now, Some(1)) < now);
    schedule.claim("boot", now, Some(1), false);
    assert_eq!(schedule.due("boot", now, Some(1)), now + MAX_MS);
    assert_eq!(schedule.due("next boot", now, Some(1)), now);
}

/// A person who allows the cost on the card waits for the chat to go on. With the slower pace of a
/// limit without a card, that took up to four minutes.
#[test]
fn an_open_card_is_asked_about_within_seconds_of_the_answer() {
    let mut schedule = ReaskSchedule {
        id: "pause".into(),
        process: "boot".into(),
        tick_ms: CARD_FIRST_MS,
        delay_ms: CARD_FIRST_MS,
        resets_seen: BTreeSet::new(),
        selection_id: None,
    };
    let (mut now, mut asked) = (0, 0);
    while now < 3_600_000 {
        let next = schedule.due("boot", now, None);
        assert!(next - now >= 2_000, "the owner takes no earlier question");
        assert!(next - now <= (CARD_FIRST_MS + now / 10).min(CARD_MAX_MS));
        schedule.claim("boot", next, None, true);
        now = next;
        asked += 1;
    }
    assert!(asked < 300, "{asked}");
}

#[tokio::test]
async fn runner_causes_keep_the_routing_card_and_its_facts_across_restart() {
    let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors/thalamus-causes-v1/routing-inputs");
    let mut old = None;
    for version in ["old", "new"] {
        let mut f = stand_in::fixture();
        let owner = stand_in::owner();
        let session = owner.session_ref().unwrap();
        let fake = Fake::new();
        let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
        f.runner.set_routing(relay);
        f.runner.set_resume_after_restart(true);
        let sent = f
            .call(
                &owner,
                "session.send",
                json!({"send_id":"fixture-send","prompt":"Synthetic message",
            "model":{"provider":"anthropic","model":"opus"}}),
            )
            .await
            .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let input: Value = serde_json::from_slice(
            &std::fs::read(vectors.join(format!("pending.{version}.json"))).unwrap(),
        )
        .unwrap();
        *fake.answer.lock().unwrap() = Err(input.clone());
        let answer = f.runner.route_account_reply(&session, &json!({"op":"account_for",
            "provider":"anthropic","model":"opus","request_id":"fixture-step","step":"main","refusals":true})).await;
        assert_eq!(answer["refused"]["routing_code"], "spend_limit");
        let pause = |f: &stand_in::Fixture| {
            f.runner
                .store
                .read(&session, |tx| {
                    tx.run_state::<RunRecord>(sent["run_id"].as_str().unwrap())
                })
                .unwrap()
                .unwrap()
                .restart
                .as_ref()
                .unwrap()
                .spend_pause()
                .unwrap()
                .owned()
        };
        let before = pause(&f);
        f.restart();
        let after = pause(&f);
        assert_eq!(after.as_ref().refusal(), before.as_ref().refusal());
        assert_eq!(
            after.as_ref().origin_causes(),
            before.as_ref().origin_causes()
        );
        if version == "old" {
            assert!(after.as_ref().origin_causes().is_empty());
            old = Some(after.as_ref().refusal());
        } else {
            assert_eq!(Some(after.as_ref().refusal()), old);
            let mut expected = input["detail"]["causes"][0].clone();
            expected["module"] = json!("router");
            assert_eq!(after.as_ref().origin_causes(), [expected]);
        }
    }
}

#[tokio::test]
async fn a_spending_grant_arriving_during_a_hold_is_kept_for_the_woken_run() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.runner.set_session_holds(true);
    f.runner.set_resume_after_restart(true);
    f.call(
        &owner,
        "session.send",
        json!({"send_id":"first","prompt":"hello",
        "model":{"provider":"anthropic","model":"opus"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    *fake.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached", "detail":{"limit":{
        "scope":"overall", "period":"month", "limit_nanos":80_000,
        "spent_nanos":80_000, "resets_at_ms":2_000_000
    }}}));
    let denied = f.runner.route_account_reply(&session, &json!({"op":"account_for",
        "provider":"anthropic","model":"opus","request_id":"first-denied","step":"main","refusals":true})).await;
    assert_eq!(denied["refused"]["routing_code"], "spend_limit");
    f.host.stop_turn(&f.host.only());
    let run = f.runner.admitted_run(&session).unwrap().unwrap();
    let restart = run.restart.as_ref().unwrap();
    let id = &restart.reask.as_ref().unwrap().id;
    let pause = restart.spend_pause().unwrap().owned();
    f.call(&owner, "session.hold", json!({"on":true,"rev":1}))
        .await
        .unwrap();
    *fake.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"allowed","credential_id":"a-key"}}));
    let answer = ask(&relay, &session, &run, &pause, None, &f.runner.clock).await;
    f.runner
        .apply_spend_reask(&relay, &session, &run, id, answer)
        .unwrap();
    assert!(f
        .runner
        .waiting_run(&session)
        .unwrap()
        .unwrap()
        .restart
        .unwrap()
        .spend_grant()
        .is_some());
    f.runner.sweep().await;
    assert_eq!(
        f.host
            .restart_offers
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );

    f.call(&owner, "session.hold", json!({"on":false,"rev":2}))
        .await
        .unwrap();
    f.runner.sweep().await;
    assert_eq!(
        f.host
            .restart_offers
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let grant = f
        .runner
        .claim_claude_spend_resume(&session, &run.run_id, "resumed-step");
    assert!(
        matches!(grant, Ok(Some(Grant::Routing { choice, .. })) if choice.account_id == "allowed")
    );
}

#[tokio::test]
async fn spend_reask_losing_choices_only_finish_and_release_unheld_resources() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.call(
        &owner,
        "session.send",
        json!({"send_id":"first","prompt":"hello",
        "model":{"provider":"anthropic","model":"opus"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    *fake.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached", "detail":{"limit":{
        "scope":"overall", "period":"month", "limit_nanos":80_000,
        "spent_nanos":80_000, "held_nanos":30_000, "resets_at_ms":2_000_000,
        "later_member":1
    }, "causes":[{"code":"spending_limit", "group":"limit", "started":"unknown"}]}}));
    let refused = f.runner.route_account_reply(&session, &json!({"op":"account_for",
        "provider":"anthropic","model":"opus","request_id":"first-denied","step":"main","refusals":true})).await;
    assert_eq!(refused["refused"]["routing_code"], "spend_limit");
    let run = f.runner.admitted_run(&session).unwrap().unwrap();
    // The person is told how much of the limit is only held for runs that are under way.
    let status = f.call(&owner, "run.status", json!({"run_id": run.run_id}));
    let status = status.await.unwrap();
    assert_eq!(
        status["spend_limit"]["limit"]["held_nanos"], 30_000,
        "{status}"
    );
    let restart = run.restart.as_ref().unwrap();
    let id = &restart.reask.as_ref().unwrap().id;
    let original = restart.spend_pause().unwrap().owned();
    let mut distinct = restart.spend_pause().unwrap().owned();
    let SpendPause::Routing(pause) = &mut distinct else {
        panic!("expected a routing pause")
    };
    pause.denial.question["admission_id"] = json!(uuid::Uuid::new_v4().to_string());
    let losing_id = pause.denial.question["admission_id"].clone();
    let answer = |hold: &str| {
        json!({"account":{"account_id":"a","credential_id":"a-key"},
        "budget_hold":{"hold_id":hold,"expires_at_ms":9_000_000}})
    };
    *fake.answer.lock().unwrap() = Ok(answer("winning-hold"));
    let one = ask(&relay, &session, &run, &original, None, &f.runner.clock).await;
    let same = ask(&relay, &session, &run, &original, None, &f.runner.clock).await;
    *fake.answer.lock().unwrap() = Ok(answer("losing-hold"));
    let different = ask(&relay, &session, &run, &distinct, None, &f.runner.clock).await;

    f.runner
        .apply_spend_reask(&relay, &session, &run, id, one)
        .unwrap();
    f.runner
        .apply_spend_reask(&relay, &session, &run, id, same)
        .unwrap();
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    f.runner
        .apply_spend_reask(&relay, &session, &run, id, different)
        .unwrap();
    let observations = fake.observations(2).await;
    assert_eq!(observations.len(), 2);
    assert_eq!(observations[0]["kind"], "admission_started");
    assert_eq!(observations[1]["kind"], "run_finished");
    assert_eq!(observations[1]["admission_id"], losing_id);
    let hold = f
        .runner
        .admitted_run(&session)
        .unwrap()
        .unwrap()
        .budget_hold
        .unwrap();
    assert_eq!(hold.hold_id, "winning-hold");
    let release = f.runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(release.hold_id, "losing-hold");
}

/// Routing's word that an earlier spending check was for another sign-in or cost, as it answers an
/// admission and as it answers the question for another account.
fn placement_changed(continues: bool) -> Result<Value, Value> {
    let detail = json!({"reason": "spending_placement_changed"});
    if continues {
        return Ok(
            json!({"kind": "refuse", "routing_code": "account_unservable",
            "detail": detail}),
        );
    }
    Err(json!({"code": "account_unservable", "detail": detail,
        "message": "The spending check was for a different key or cost. Start a new request to check the current cost."}))
}

/// A turn that paused at a spending limit and then heard from routing that its earlier check no
/// longer fits, as the answer to an admission or to the question for another account.
async fn ended_after_a_pause(continues: bool) -> (stand_in::Fixture, String) {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    let send = json!({"send_id": "first", "prompt": "hello",
        "model": {"provider": "anthropic", "model": "opus"}});
    f.call(&owner, "session.send", send).await.unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    *fake.answer.lock().unwrap() = Err(json!({"code": "spend_limit_reached",
        "detail": {"limit": {"scope": "overall", "period": "month", "limit_nanos": 80_000,
            "spent_nanos": 80_000, "resets_at_ms": 2_000_000}}}));
    let question = json!({"op": "account_for", "provider": "anthropic", "model": "opus",
        "request_id": "first-denied", "step": "main", "refusals": true});
    f.runner.route_account_reply(&session, &question).await;
    let run = f.runner.admitted_run(&session).unwrap().unwrap();
    f.runner
        .store
        .write(&session, |tx| {
            let mut run = tx.run::<RunRecord>(&run.run_id)?.unwrap();
            run.budget_hold = Some(PlacedHold {
                hold_id: "earlier-hold".into(),
                expires_at_ms: 9_000_000,
                admission_id: "earlier-admission".into(),
                owner: None,
                first_step: None,
            });
            tx.put_run_state(&run.run_id, &run)
        })
        .unwrap();
    let run = f.runner.admitted_run(&session).unwrap().unwrap();
    let restart = run.restart.as_ref().unwrap();
    let id = &restart.reask.as_ref().unwrap().id;
    let mut pause = restart.spend_pause().unwrap().owned();
    let SpendPause::Routing(asked) = &mut pause else {
        panic!("expected a routing pause")
    };
    if continues {
        asked.denial.question["mode"] = json!("continue");
    }
    *fake.answer.lock().unwrap() = placement_changed(continues);
    let selection = continues.then_some("selection");
    let answer = ask(&relay, &session, &run, &pause, selection, &f.runner.clock).await;
    f.runner
        .apply_spend_reask(&relay, &session, &run, id, answer)
        .unwrap();
    (f, run.run_id)
}

/// A turn that comes back from a pause at a spending limit ends when routing says that the earlier
/// check no longer fits. The turn doesn't ask again, gets no account, and leaves the hold with
/// whoever it was placed for.
#[tokio::test]
async fn a_paused_turn_ends_when_its_spending_check_no_longer_fits() {
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    for continues in [false, true] {
        let (f, run_id) = ended_after_a_pause(continues).await;
        let status = f.call(&owner, "run.status", json!({"run_id": run_id}));
        let status = status.await.unwrap();
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(status["error"]["cause"], "spending_placement_changed");
        assert_eq!(status["error"]["provider_code"], "account_selection_final");
        assert_eq!(status["error"]["routing_code"], "account_unservable");
        let head = f.call(&owner, "session.head", json!({})).await.unwrap();
        let ended = &head["last_run_error"];
        assert_eq!(ended["cause"], "spending_placement_changed", "{head}");
        assert!(f.runner.admitted_run(&session).unwrap().is_none());
        assert!(f.runner.store.next_budget_release().unwrap().is_none());
    }
}

/// The same word on a turn's first question for an account: the turn ends with the cause.
#[tokio::test]
async fn a_first_question_names_why_its_spending_check_no_longer_fits() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    let send = json!({"send_id": "first", "prompt": "hello",
        "model": {"provider": "anthropic", "model": "opus"}});
    f.call(&owner, "session.send", send).await.unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    *fake.answer.lock().unwrap() = placement_changed(false);
    let question = json!({"op": "account_for", "provider": "anthropic", "model": "opus",
        "request_id": "first", "step": "main", "refusals": true});
    let reply = f.runner.route_account_reply(&session, &question).await;
    assert_eq!(reply["refused"]["code"], "account_selection_final");
    assert_eq!(reply["refused"]["reason"], "spending_placement_changed");
    let run = f.runner.admitted_run(&session).unwrap().unwrap();
    let event = relay.account_wait(&session, &run.run_id).unwrap();
    let error = event.run_error();
    assert_eq!(error.cause.as_deref(), Some("spending_placement_changed"));
}

const PLACEMENT_VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-spending-placement-v1"
);

/// What readers see of a turn that ended because its spending check no longer fits, compared with
/// the published set, or written into the folder that `THALAMUS_SPENDING_PLACEMENT_SAMPLES` names.
#[tokio::test]
async fn the_published_samples_are_what_an_ended_spending_check_answers() {
    crate::runner::causes::without_causes_for_test(record_ended_spending_check()).await;
}

async fn record_ended_spending_check() {
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let mut samples = std::collections::BTreeMap::new();
    let first = {
        let f = stand_in::fixture();
        let fake = Fake::new();
        let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
        f.runner.set_routing(relay);
        let send = json!({"send_id": "first", "prompt": "hello",
            "model": {"provider": "anthropic", "model": "opus"}});
        f.call(&owner, "session.send", send).await.unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let run_id = f.runner.active_run_id(&session).unwrap();
        *fake.answer.lock().unwrap() = placement_changed(false);
        let question = json!({"op": "account_for", "provider": "anthropic", "model": "opus",
            "request_id": "first", "step": "main", "refusals": true});
        f.runner.route_account_reply(&session, &question).await;
        // The harness ends its turn, because the plugin has no account to send with.
        f.host.push(json!({"id": "m_failed", "type": "assistant",
            "time": {"created": 9_000, "completed": 9_001}, "finish": "error", "content": [],
            "error": {"type": "provider.transport", "message": "no account"}}));
        f.host.stop_turn(&f.host.only());
        f.observe(&session).await;
        (f, run_id)
    };
    let resumed = ended_after_a_pause(false).await;
    for (name, (f, run_id)) in [("first-question", first), ("after-a-pause", resumed)] {
        let run = json!({"run_id": run_id});
        let mut add = |of: &str, body: Value| {
            let text = serde_json::to_string_pretty(&body).unwrap() + "\n";
            samples.insert(format!("{name}.{of}.json"), text);
        };
        for (method, params) in [
            ("run.status", run.clone()),
            ("run.result", run),
            ("session.head", json!({})),
            ("session.send_status", json!({"send_id": "first"})),
        ] {
            let reply = f.call(&owner, method, params).await.unwrap();
            add(&format!("{}.reply", method.replace('.', "-")), reply);
        }
        let from = json!({"from": "start"});
        let mut live = f.runner.subscribe(&owner, &from).await.unwrap();
        let frames = f.runner.poll_later(&mut live).await.unwrap();
        let end = frames
            .into_iter()
            .find(|frame| frame["event"]["type"] == "run_finished")
            .expect("the turn's end");
        add("run-finished.frame", end);
    }
    crate::runner::tests::check_samples(
        PLACEMENT_VECTORS,
        "THALAMUS_SPENDING_PLACEMENT_SAMPLES",
        samples,
    );
}
