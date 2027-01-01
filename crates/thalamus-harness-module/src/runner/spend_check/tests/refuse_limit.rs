use super::*;

pub(super) fn send(id: &str) -> Value {
    json!({"send_id":id, "prompt":id, "model":{"provider":"anthropic","model":"opus"}})
}

fn limit() -> Value {
    json!({"limit": pending()["limit"]})
}

fn deny(fake: &Fake) {
    *fake.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached", "detail":limit()}));
}

fn declares_card(fake: &Fake) {
    *fake.capabilities.lock().unwrap() = Some(["account_for_card".into()].into());
}

async fn run_status(f: &stand_in::Fixture, owner: &Binding, id: &Value) -> Value {
    f.call(owner, "run.status", json!({"run_id":id}))
        .await
        .unwrap()
}

fn assert_spend_error(run: &Value, detail: Value) {
    assert_eq!(run["state"], "error", "{run}");
    assert_eq!(
        run["error"]["provider_code"], "spend_limit_reached",
        "{run}"
    );
    assert_eq!(run["error"]["detail"], detail);
    assert!(run["error"].get("cause").is_none());
    assert!(run.get("spend_limit").is_none());
}

#[tokio::test]
async fn option_is_closed_until_enabled_and_wait_matches_absence() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let mut body = send("first");
    for (enabled, value) in [
        (false, json!("wait")),
        (true, Value::Null),
        (true, json!("later")),
    ] {
        f.runner.set_spend_limit_refusals(enabled);
        body["on_spend_limit"] = value;
        let err = f
            .call(&owner, "session.send", body.clone())
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_params");
        assert_eq!(err.detail, Some(json!({"field":"on_spend_limit"})));
        assert!(f
            .runner
            .session(&owner.session_ref().unwrap())
            .unwrap()
            .is_none());
    }
    body.as_object_mut().unwrap().remove("on_spend_limit");
    let first = f.call(&owner, "session.send", body.clone()).await.unwrap();
    f.handover_finished(&owner.session_ref().unwrap()).await;
    body["on_spend_limit"] = json!("wait");
    let repeated = f.call(&owner, "session.send", body.clone()).await.unwrap();
    assert_eq!(repeated["run_id"], first["run_id"]);
    body["on_spend_limit"] = json!("refuse");
    let err = f.call(&owner, "session.send", body).await.unwrap_err();
    assert_eq!(err.code, "send_id_reuse");
    assert_eq!(err.detail, Some(json!({"field":"on_spend_limit"})));
}

#[tokio::test]
async fn a_denial_before_handover_retires_the_accepted_send() {
    for supports_card in [true, false] {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let session = owner.session_ref().unwrap();
        let fake = Fake::new();
        if supports_card {
            declares_card(&fake);
        }
        deny(&fake);
        f.runner.set_routing(Relay::new(fake.clone()));
        f.runner.set_spend_limit_refusals(true);
        let mut body = send("first");
        body["on_spend_limit"] = json!("refuse");
        let reply = f.call(&owner, "session.send", body.clone()).await.unwrap();
        assert_eq!(reply["state"], "not_delivered", "{reply}");
        assert_eq!(reply["reason"], "spend_limit_reached");
        assert!(reply.get("delivered").is_none());
        assert_spend_error(&run_status(&f, &owner, &reply["run_id"]).await, limit());
        f.observe(&session).await;
        assert_eq!(f.call(&owner, "session.send", body).await.unwrap(), reply);
        let [question]: [Value; 1] = fake.account_requests().try_into().unwrap();
        assert_eq!(
            question.get("card"),
            supports_card.then(|| json!("never")).as_ref()
        );
        assert!(f
            .host
            .sessions
            .lock()
            .unwrap()
            .values()
            .all(|host| host.rows.is_empty()));
    }
}

#[tokio::test]
async fn a_denial_checks_a_queued_send_when_its_turn_comes() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    f.host.held.store(true, SeqCst);
    let fake = Fake::new();
    f.runner.set_routing(Relay::new(fake.clone()));
    f.runner.set_spend_limit_refusals(true);
    f.call(&owner, "session.send", send("first")).await.unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    declares_card(&fake);
    deny(&fake);
    let mut body = send("queued");
    body["on_spend_limit"] = json!("refuse");
    let accepted = f.call(&owner, "session.send", body).await.unwrap();
    assert_eq!(accepted["state"], "pending", "{accepted}");
    assert!(fake.account_requests().is_empty());
    f.host.answer(&f.host.only(), "first turn done");
    f.observe(&session).await;
    let status = f
        .call(&owner, "session.send_status", json!({"send_id":"queued"}))
        .await
        .unwrap();
    assert_eq!(status["state"], "not_delivered", "{status}");
    assert_eq!(status["reason"], "spend_limit_reached");
    assert_spend_error(&run_status(&f, &owner, &status["run_id"]).await, limit());
    let [question]: [Value; 1] = fake.account_requests().try_into().unwrap();
    assert_eq!(question["card"], "never");
    let delivery = f
        .runner
        .store
        .read(&session, |tx| {
            let run = tx
                .run_state::<RunRecord>(status["run_id"].as_str().unwrap())?
                .unwrap();
            let send = tx.send::<crate::runner::SendRecord>(&run.send_id)?.unwrap();
            tx.delivery_receipt(&send.delivery_id)
        })
        .unwrap()
        .unwrap();
    assert!(matches!(
        delivery.state,
        thalamus_harness::ledger::ReceiptState::NotSent { .. }
    ));
    assert!(f
        .host
        .session(|host| host.rows.iter().all(|row| row["text"] != "queued")));
}

#[tokio::test]
async fn a_send_keeps_its_refusal_policy_across_restart_before_handover() {
    let mut f = stand_in::fixture();
    let owner = stand_in::owner();
    let session = owner.session_ref().unwrap();
    let fake = Fake::new();
    declares_card(&fake);
    deny(&fake);
    f.runner.set_routing(Relay::new(fake.clone()));
    f.runner.set_spend_limit_refusals(true);
    let mut body = send("first");
    body["on_spend_limit"] = json!("refuse");
    let (entered, recorded) = oneshot::channel();
    {
        let admitting = crate::runner::send::SEND_RECORDED_BARRIER.scope(
            std::cell::RefCell::new(Some(entered)),
            f.call(&owner, "session.send", body),
        );
        tokio::pin!(admitting);
        tokio::select! {
            result = &mut admitting => panic!("the send did not stop after acceptance: {result:?}"),
            result = recorded => result.unwrap(),
        }
    }
    assert!(fake.account_requests().is_empty());
    f.restart();
    f.runner.set_routing(Relay::new(fake.clone()));
    f.observe(&session).await;
    let status = f
        .call(&owner, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(status["state"], "not_delivered", "{status}");
    assert_spend_error(&run_status(&f, &owner, &status["run_id"]).await, limit());
    let [question]: [Value; 1] = fake.account_requests().try_into().unwrap();
    assert_eq!(question["card"], "never");
    assert!(f
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .all(|host| host.rows.is_empty()));
}

#[tokio::test(start_paused = true)]
async fn a_denial_after_handover_keeps_the_host_receipt() {
    for routing_denies in [true, false] {
        let rig =
            Rig::start_with_spend_policy(stand_in::owner(), false, false, Some("refuse"), |fake| {
                declares_card(fake);
                fake.answer.lock().unwrap().as_mut().unwrap()["account"]["method"] =
                    json!("apikey");
            })
            .await;
        assert_eq!(rig.f.runner.step_limits(&rig.session).unwrap(), json!({}));
        if routing_denies {
            rig.f.runner.set_account_reuse(false);
            deny(&rig.fake);
        } else {
            *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
        }
        let receipt = || {
            rig.f.call(
                &rig.owner,
                "session.send_status",
                json!({"send_id":"first"}),
            )
        };
        let before = receipt().await.unwrap();
        assert_eq!(rig.main("first-step").await, ended());
        assert_spend_error(
            &run_status(&rig.f, &rig.owner, &json!(rig.run)).await,
            limit(),
        );
        assert_eq!(receipt().await.unwrap()["delivered"], before["delivered"]);
        assert!(before["delivered"].is_object(), "{before}");
        assert!(rig.stored().restart.is_none());
        let calls = if routing_denies {
            rig.fake.account_requests()
        } else {
            rig.calls("budget.verdict")
        };
        assert_eq!(calls.len(), if routing_denies { 2 } else { 1 });
        assert!(
            calls.iter().all(|call| call["card"] == "never"),
            "{calls:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn routing_without_billing_continuation_can_only_continue_a_subscription_without_a_card() {
    for (method, paid_credits) in [("apikey", false), ("oauth", true), ("oauth", false)] {
        let paid = method == "apikey" || paid_credits;
        let rig =
            Rig::start_with_spend_policy(stand_in::owner(), false, paid, Some("refuse"), |fake| {
                *fake.capabilities.lock().unwrap() =
                    Some(["account_continue".into(), "account_for_card".into()].into());
                let mut answer = fake.answer.lock().unwrap();
                let choice = answer.as_mut().unwrap();
                choice["account"]["method"] = json!(method);
                if paid_credits {
                    choice["paid_credits"] = json!(true);
                }
            })
            .await;
        rig.first_step().await;
        rig.ask(&json!({"op":"report","sequence":1,"report":{
            "outcome":"exhausted","account_id":"a","credential_id":"key-a",
            "window":"5h","pool":"opus","resets_at":9_000_000,"retry_after_s":60
        }}))
        .await;
        *rig.fake.answer.lock().unwrap() =
            Ok(json!({"kind":"hold", "routing_code":"account_pool_exhausted", "detail":{}}));
        let mut ask = request("two");
        ask["mode"] = json!("continue");
        let reply = rig.ask(&ask).await;
        let asks = rig.fake.account_requests();
        assert_eq!(asks[0]["card"], "never");
        if paid {
            assert_eq!(
                asks.len(),
                1,
                "no continuation or second initial placement: {asks:?}"
            );
            assert_eq!(reply, ended());
        } else {
            assert_eq!(asks.len(), 2);
            assert_eq!(asks[1]["mode"], "continue");
            assert!(asks[1].get("card").is_none());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_continued_account_question_still_asks_for_no_card() {
    use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;

    let rig = Rig::start_with_spend_policy(
        stand_in::owner(),
        false,
        true,
        Some("refuse"),
        declares_card,
    )
    .await;
    rig.first_step().await;
    rig.fake
        .capabilities
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .extend([
            String::from(ACCOUNT_CONTINUE),
            String::from("account_continue_billing"),
        ]);
    rig.ask(&json!({"op":"report","sequence":1,"report":{
        "outcome":"exhausted","account_id":"a","credential_id":"key-a",
        "window":"5h","pool":"opus","resets_at":9_000_000,"retry_after_s":60
    }}))
    .await;
    *rig.fake.answer.lock().unwrap() = Ok(json!({"kind":"hold",
        "routing_code":"spend_limit_reached", "detail":limit()}));
    let mut ask = request("two");
    ask["mode"] = json!("continue");
    assert_eq!(rig.ask(&ask).await, ended());
    let [_, question]: [Value; 2] = rig.fake.account_requests().try_into().unwrap();
    assert_eq!(question["mode"], "continue");
    assert_eq!(question["card"], "never");
    assert_spend_error(
        &run_status(&rig.f, &rig.owner, &json!(rig.run)).await,
        limit(),
    );
}

#[tokio::test(start_paused = true)]
async fn a_denial_during_a_run_ends_it_and_keeps_finished_calls() {
    let rig = Rig::start_with_spend_policy(
        stand_in::owner(),
        false,
        true,
        Some("refuse"),
        declares_card,
    )
    .await;
    super::unpriced::owner_reads_unpriced(&rig, true);
    assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
    assert!(rig.calls("budget.verdict").is_empty());
    rig.f.host.push(
        json!({"id":"m0050", "type":"assistant", "finish":"tool-calls",
        "model":{"providerID":"anthropic","id":"opus"},
        "tokens":{"input":11,"output":7,"reasoning":3,"cache":{"read":2,"write":4}},
        "time":{"created":50,"completed":50}, "content":[{"type":"tool",
        "id":"read-call", "name":"read", "state":{"status":"completed",
        "input":{"filePath":"/clock"}, "content":[{"type":"text","text":"ok"}]}}]}),
    );
    rig.f.observe(&rig.session).await;
    let calls = || {
        rig.f
            .runner
            .store
            .read(&rig.session, |tx| tx.run::<RunRecord>(&rig.run))
            .unwrap()
            .unwrap()
            .calls
    };
    let before = json!(calls());
    assert_eq!(before.as_array().unwrap().len(), 1, "{before}");
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    assert_eq!(rig.main("two").await, ended());
    assert_spend_error(
        &run_status(&rig.f, &rig.owner, &json!(rig.run)).await,
        json!({"limit": pending()["limit"], "card_id": "card-a"}),
    );
    assert!(rig.stored().restart.is_none());
    assert_eq!(json!(calls()), before);
    assert!(rig.f.runner.admitted_run(&rig.session).unwrap().is_none());
    let [question]: [Value; 1] = rig.calls("budget.verdict").try_into().unwrap();
    assert_eq!(question["card"], "never");
    assert_eq!(question["hold_id"], "hold-a");
}

#[tokio::test(start_paused = true)]
async fn wait_and_absence_keep_the_same_pause_even_after_a_refusing_steer() {
    for policy in [None, Some("wait")] {
        let rig =
            Rig::start_with_spend_policy(stand_in::owner(), false, true, policy, declares_card)
                .await;
        rig.f.runner.set_spend_limit_refusals(true);
        rig.first_step().await;
        let steer = json!({"send_id":"steer", "prompt":"steer", "delivery":"steer", "on_spend_limit":"refuse"});
        let joined = rig
            .f
            .call(&rig.owner, "session.send", steer.clone())
            .await
            .unwrap();
        assert_eq!(joined["run_id"], rig.run);
        let mut changed = steer;
        changed["on_spend_limit"] = json!("wait");
        let err = rig
            .f
            .call(&rig.owner, "session.send", changed)
            .await
            .unwrap_err();
        assert_eq!(err.code, "send_id_reuse");
        assert_eq!(err.detail, Some(json!({"field":"on_spend_limit"})));
        *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
        let detail = json!({"limit":pending()["limit"], "card_id":"card-a"});
        assert_eq!(
            rig.main("two").await,
            json!({"choice":null,"refused":{
            "code":"account_selection_final", "routing_code":"spend_limit",
            "spend_limit": detail, "budget_verdict":"pending"}})
        );
        assert!(rig.stored().is_spend_paused());
        let [question]: [Value; 1] = rig.calls("budget.verdict").try_into().unwrap();
        assert!(question.get("card").is_none());
        let [question]: [Value; 1] = rig.fake.account_requests().try_into().unwrap();
        assert!(question.get("card").is_none());
    }
}

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/thalamus-refused-spend-limit-v1.1"
);

/// What the sender of a message with `on_spend_limit: "refuse"` reads, compared with the
/// published set, or written into the folder that `THALAMUS_REFUSED_SPEND_LIMIT_SAMPLES` names.
#[tokio::test(start_paused = true)]
async fn the_published_samples_are_what_a_refused_limit_answers() {
    let mut samples = std::collections::BTreeMap::new();
    let mut add = |name: &str, body: Value| {
        let text = serde_json::to_string_pretty(&body).unwrap() + "\n";
        samples.insert(format!("{name}.json"), text);
    };
    let mut refuses = send("first");
    refuses["on_spend_limit"] = json!("refuse");
    {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        f.runner.set_spend_limit_refusals(true);
        let mut other = refuses.clone();
        other["on_spend_limit"] = json!("later");
        let refused = f.call(&owner, "session.send", other).await.unwrap_err();
        add("another-value.refusal", json!(refused));

        let fake = Fake::new();
        declares_card(&fake);
        deny(&fake);
        f.runner.set_routing(Relay::new(fake));
        let reply = f.call(&owner, "session.send", refuses).await.unwrap();
        add(
            "before-the-start.run-status.reply",
            run_status(&f, &owner, &reply["run_id"]).await,
        );
        add("before-the-start.send.reply", reply);
        let head = f.call(&owner, "session.head", json!({})).await.unwrap();
        add("before-the-start.head.reply", head);
    }
    let rig =
        Rig::start_with_spend_policy(stand_in::owner(), false, false, Some("refuse"), |fake| {
            declares_card(fake);
            fake.answer.lock().unwrap().as_mut().unwrap()["account"]["method"] = json!("apikey");
        })
        .await;
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    assert_eq!(rig.main("first-step").await, ended());
    add(
        "during-the-turn.run-status.reply",
        run_status(&rig.f, &rig.owner, &json!(rig.run)).await,
    );
    let asked = json!({"send_id":"first"});
    let status = rig.f.call(&rig.owner, "session.send_status", asked).await;
    add("during-the-turn.send-status.reply", status.unwrap());
    crate::runner::tests::check_samples(VECTORS, "THALAMUS_REFUSED_SPEND_LIMIT_SAMPLES", samples);
}
