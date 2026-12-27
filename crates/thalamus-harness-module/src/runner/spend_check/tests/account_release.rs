use super::*;

const RELEASE: &str = "route.account_release";

fn relay(rig: &Rig, capable: bool) -> Arc<Relay> {
    *rig.fake.capabilities.lock().unwrap() = Some(if capable {
        ["account_release".into()].into()
    } else {
        Default::default()
    });
    let relay = Relay::open(rig.fake.clone(), rig.f.store.clone(), None).unwrap();
    rig.f.runner.set_routing(relay.clone());
    rig.f.runner.set_account_reuse(false);
    relay
}

async fn cancel(rig: &Rig) {
    rig.f
        .call(&rig.owner, "run.cancel", json!({"run_id":rig.run}))
        .await
        .unwrap();
    assert!(rig.stored().terminal());
}

async fn stop_all(rig: &Rig) {
    rig.f
        .call(&rig.owner, "session.stop_all", json!({"request_id":"stop"}))
        .await
        .unwrap();
    assert!(rig.stored().terminal());
}

async fn wait_until(mut until: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !until() {
        assert!(
            std::time::Instant::now() < deadline,
            "routing outbox did not settle"
        );
        tokio::task::yield_now().await;
    }
}

async fn pause_at_card(rig: &Rig) -> Value {
    *rig.fake.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached",
        "detail":{"limit":pending()["limit"], "card_id":"routing-card"}}));
    assert_eq!(
        rig.main("spend").await["refused"]["routing_code"],
        "spend_limit"
    );
    assert!(rig.stored().is_spend_paused());
    json!({"admission_id":rig.fake.account_requests().last().unwrap()["admission_id"]})
}

async fn silent_question(rig: &Rig, request: &Value) -> Value {
    *rig.fake.answer.lock().unwrap() = Err(Value::Null);
    assert!(rig.ask(request).await["choice"].is_null());
    json!({"admission_id":rig.fake.account_requests().last().unwrap()["admission_id"]})
}

fn held(relay: &Relay) -> u64 {
    relay.snapshot()["observations"]["held"].as_u64().unwrap()
}

#[tokio::test(start_paused = true)]
async fn account_release_stopped_spend_card_is_withdrawn_once() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    let relay = relay(&rig, true);
    let question = pause_at_card(&rig).await;
    assert!(rig.calls(RELEASE).is_empty());
    stop_all(&rig).await;
    wait_until(|| held(&relay) == 0).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(rig.calls(RELEASE), [question]);
}

#[tokio::test(start_paused = true)]
async fn account_release_stopped_spend_card_is_not_forgotten_across_restart() {
    let mut rig = Rig::start(stand_in::owner(), false, false).await;
    let before = relay(&rig, true);
    let question = pause_at_card(&rig).await;
    before.drain(Instant::now()).await;
    assert!(rig.calls(RELEASE).is_empty());
    rig.restart(false);
    let after = relay(&rig, true);
    assert!(rig.stored().is_spend_paused());
    assert_eq!(held(&after), 0);
    assert!(
        rig.calls(RELEASE).is_empty(),
        "the restarted turn is still open"
    );
    stop_all(&rig).await;
    wait_until(|| held(&after) == 0).await;
    assert_eq!(rig.calls(RELEASE), [question]);
}

#[tokio::test(start_paused = true)]
async fn account_release_approved_card_uses_run_finished_not_question_release() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    let relay = relay(&rig, true);
    rig.f.host.restart_waits_for_step.store(true, SeqCst);
    let question = pause_at_card(&rig).await;
    select(&rig.fake, "a", None);
    rig.f.clock.fetch_add(30_000, SeqCst);
    let runner = &rig.f.runner;
    runner.schedule_spend_reask(&rig.session).unwrap();
    wait_until(|| !rig.stored().is_spend_paused()).await;
    let trigger = {
        let mut guard = Some(runner.lock(&rig.session).await);
        runner
            .try_restart_turn(&rig.session, &mut guard)
            .await
            .unwrap();
        serde_json::to_value(rig.stored().restart.unwrap()).unwrap()["trigger"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    runner
        .confirm_restart_step(&rig.session, &[&trigger])
        .await
        .unwrap();
    let chosen = rig.main("after-approval").await;
    assert_eq!(chosen["ask"], question["admission_id"]);
    stop_all(&rig).await;
    wait_until(|| held(&relay) == 0).await;
    assert!(rig.calls(RELEASE).is_empty());
    let observations = rig.calls("route.account_observe");
    assert_eq!(observations.last().unwrap()["kind"], "run_finished");
    assert_eq!(
        observations.last().unwrap()["admission_id"],
        question["admission_id"]
    );
}

#[tokio::test(start_paused = true)]
async fn account_release_unanswered_question_repeats_once_after_its_own_deadline() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    let relay = relay(&rig, true);
    let mut ask = request("silent");
    ask["deadline_ms"] = json!(1000);
    let question = silent_question(&rig, &ask).await;
    assert!(rig.calls(RELEASE).is_empty());
    stop_all(&rig).await;
    wait_until(|| !rig.calls(RELEASE).is_empty()).await;
    assert_eq!(
        rig.calls(RELEASE).as_slice(),
        std::slice::from_ref(&question)
    );
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(
        rig.calls(RELEASE).as_slice(),
        std::slice::from_ref(&question)
    );
    tokio::time::advance(Duration::from_millis(300)).await;
    wait_until(|| held(&relay) == 0).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(rig.calls(RELEASE), [question.clone(), question]);
}

#[tokio::test(start_paused = true)]
async fn account_release_successful_retry_clears_the_unanswered_id() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    let relay = relay(&rig, true);
    let ask = request("retry");
    let question = silent_question(&rig, &ask).await;
    select(&rig.fake, "a", None);
    assert_eq!(rig.ask(&ask).await["ask"], question["admission_id"]);
    stop_all(&rig).await;
    wait_until(|| held(&relay) == 0).await;
    assert!(rig.calls(RELEASE).is_empty());
    assert!(rig
        .calls("route.account_observe")
        .iter()
        .any(|body| body["kind"] == "run_finished"
            && body["admission_id"] == question["admission_id"]));
}

#[tokio::test(start_paused = true)]
async fn account_release_router_without_capability_gets_no_call_or_lingering_row() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    let relay = relay(&rig, false);
    pause_at_card(&rig).await;
    cancel(&rig).await;
    wait_until(|| held(&relay) == 0).await;
    assert!(rig.calls(RELEASE).is_empty());
    assert!(rig.calls("route.account_observe").is_empty());
}

#[tokio::test(start_paused = true)]
async fn account_release_erasure_keeps_only_the_unanswered_question_outbox_row() {
    for asked in [false, true] {
        let rig = Rig::start(stand_in::owner(), false, false).await;
        let _relay = relay(&rig, true);
        let question = if asked {
            Some(silent_question(&rig, &request("retired")).await)
        } else {
            None
        };
        rig.fake.unreachable.store(true, SeqCst);
        let runner = &rig.f.runner;
        let mut session = runner.session(&rig.session).unwrap().unwrap();
        runner
            .retire(&rig.session, &mut session, runner.now())
            .unwrap();
        assert!(runner
            .store
            .snapshot(&rig.session, |tx| tx.run_state::<RunRecord>(&rig.run))
            .unwrap()
            .is_none());
        let queued = rig
            .f
            .store
            .with_read(|conn| {
                conn.prepare("SELECT kind, params FROM harness_runner_routing_outbox ORDER BY seq")?
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()
            })
            .unwrap();
        match question {
            Some(question) => {
                assert_eq!(queued.len(), 1);
                assert_eq!(queued[0].0, "account_release");
                let body: Value = serde_json::from_str(&queued[0].1).unwrap();
                assert_eq!(body["admission_id"], question["admission_id"]);
                assert!(body["repeat_after_ms"].is_u64());
                assert_eq!(body.as_object().unwrap().len(), 3);
            }
            None => assert!(queued.is_empty()),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn account_release_open_unanswered_run_is_not_ended_by_restarting_the_relay() {
    let mut rig = Rig::start(stand_in::owner(), false, false).await;
    let before = relay(&rig, true);
    let question = silent_question(&rig, &request("restart-silence")).await;
    before.drain(Instant::now()).await;
    rig.restart(false);
    let after = relay(&rig, true);
    assert!(!rig.stored().terminal());
    assert_eq!(held(&after), 0);
    assert!(rig.calls(RELEASE).is_empty());
    stop_all(&rig).await;
    wait_until(|| !rig.calls(RELEASE).is_empty()).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    wait_until(|| held(&after) == 0).await;
    assert_eq!(rig.calls(RELEASE), [question.clone(), question]);
}

#[tokio::test(start_paused = true)]
async fn account_release_outbox_does_not_pass_an_earlier_observation_after_restart() {
    let mut rig = Rig::start(stand_in::owner(), false, false).await;
    let before = relay(&rig, true);
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    wait_until(|| held(&before) == 0 && rig.calls("route.account_observe").len() == 1).await;
    let question = pause_at_card(&rig).await;
    rig.fake.observation_pending.store(true, SeqCst);
    stop_all(&rig).await;
    rig.fake.observations(2).await;
    assert!(rig.calls(RELEASE).is_empty());
    assert_eq!(held(&before), 2);
    before.drain(Instant::now()).await;
    rig.fake.observation_pending.store(false, SeqCst);
    rig.restart(false);
    let after = relay(&rig, true);
    wait_until(|| held(&after) == 0).await;
    let calls = rig.fake.calls.lock().unwrap();
    let index = calls
        .iter()
        .position(|(_, method, _)| method == RELEASE)
        .unwrap();
    assert_eq!(calls[index].2, question);
    assert_eq!(calls[index - 1].1, "route.account_observe");
    assert_eq!(calls[index - 1].2["kind"], "run_finished");
    assert_eq!(
        calls
            .iter()
            .filter(|(_, method, _)| method == RELEASE)
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn account_release_side_questions_have_their_own_ids_and_do_not_leak() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    let relay = relay(&rig, true);
    let mut title = request("title");
    title["step"] = json!("title");
    let title = silent_question(&rig, &title).await;
    let mut summary = request("summary");
    summary["step"] = json!("summary");
    let summary = silent_question(&rig, &summary).await;
    assert_ne!(title, summary);
    assert!(rig.calls(RELEASE).is_empty());
    stop_all(&rig).await;
    wait_until(|| rig.calls(RELEASE).len() == 2).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    wait_until(|| held(&relay) == 0).await;
    let releases = rig.calls(RELEASE);
    assert_eq!(releases.iter().filter(|item| **item == title).count(), 2);
    assert_eq!(releases.iter().filter(|item| **item == summary).count(), 2);
}
