use super::*;
use crate::routing::tests::Fake;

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
    schedule.claim("boot", 10_000, Some(10_000));
    assert_eq!(schedule.due("boot", 10_000, Some(10_000)), 30_000);
    let mut now = 0;
    for delay in [30_000, 60_000, 120_000, 240_000, 300_000, 300_000] {
        let next = now + delay;
        assert_eq!(schedule.due("boot", now, Some(10_000)), next);
        schedule.claim("boot", next, Some(next));
        assert!(schedule.resets_seen.contains(&next));
        now = next;
    }
    assert!(schedule.due("boot", now, Some(1)) < now);
    schedule.claim("boot", now, Some(1));
    assert_eq!(schedule.due("boot", now, Some(1)), now + MAX_MS);
    assert_eq!(schedule.due("next boot", now, Some(1)), now);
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
    }}}));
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
