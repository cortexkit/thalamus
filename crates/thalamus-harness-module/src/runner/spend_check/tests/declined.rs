//! The person answered no to a spending card. The turn that asked ends: room under the
//! limit later must not send and bill what they declined.
use super::refuse_limit::send;
use super::resume::{durable_relay, settle, trigger};
use super::*;

fn declined() -> Value {
    let mut answer = refused();
    answer["limit"]["reason"] = json!("declined");
    answer
}

fn assert_ended(rig: &Rig) {
    let run = rig.stored();
    assert_eq!(run.state, "error");
    assert!(!run.is_spend_paused() && run.restart.is_none());
    let error = run.error.unwrap();
    assert_eq!(error["provider_code"], "spend_limit_reached");
    assert_eq!(error["message"], "the person didn't allow the cost");
    assert_eq!(error["detail"]["limit"]["reason"], "declined");
    // A first step went out before.
    assert_eq!(error.get("nothing_ran"), None);
}

/// The chat's head says how its last turn ended: that the person said no, and whether anything of
/// the turn had run.
async fn assert_head(f: &stand_in::Fixture, owner: &Binding, nothing_ran: bool) {
    let head = f.call(owner, "session.head", json!({})).await.unwrap();
    let error = &head["last_run_error"];
    assert_eq!(error["provider_code"], "spend_limit_reached", "{head}");
    assert_eq!(error["spend_limit"]["limit"]["reason"], "declined");
    assert_eq!(
        error.get("nothing_ran"),
        nothing_ran.then_some(&json!(true))
    );
}

#[tokio::test(start_paused = true)]
async fn a_no_ends_the_turn_that_waits_for_the_card() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    assert_eq!(
        rig.main("two").await["refused"]["routing_code"],
        "spend_limit"
    );
    assert!(rig.stored().is_spend_paused());

    *rig.fake.verdict_reply.lock().unwrap() = Ok(declined());
    rig.f.clock.fetch_add(30_000, SeqCst);
    rig.f.runner.schedule_spend_reask(&rig.session).unwrap();
    settle(&rig, || !rig.stored().is_spend_paused()).await;
    assert_ended(&rig);
    assert_head(&rig.f, &stand_in::owner(), false).await;

    // The person raises the limit afterwards: nothing asks again, and the turn stays ended.
    *rig.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow"}));
    let asked = rig.calls("budget.verdict").len();
    assert_eq!(
        rig.f.runner.schedule_spend_reask(&rig.session).unwrap(),
        None
    );
    trigger(&rig).await;
    assert_ended(&rig);
    assert_eq!(rig.calls("budget.verdict").len(), asked);
}

/// An app tells "it wasn't sent" from "it stopped here" by whether anything of the turn ran.
#[tokio::test(start_paused = true)]
async fn a_no_to_the_first_request_says_that_nothing_ran() {
    let refused = |limit: Value| {
        Err(json!({"code":"spend_limit_reached", "detail":{"limit": limit["limit"]}}))
    };
    for another_account_came_first in [false, true] {
        let rig = Rig::start(stand_in::owner(), false, false).await;
        durable_relay(&rig, false);
        if another_account_came_first {
            // Nothing is stored of its request, which may have gone out all the same.
            assert_eq!(rig.main("one").await["choice"]["credential_id"], "key-a");
        }
        *rig.fake.answer.lock().unwrap() = refused(pending());
        rig.main("two").await;
        assert!(rig.stored().is_spend_paused());

        *rig.fake.answer.lock().unwrap() = refused(declined());
        rig.f.clock.fetch_add(30_000, SeqCst);
        rig.f.runner.schedule_spend_reask(&rig.session).unwrap();
        settle(&rig, || !rig.stored().is_spend_paused()).await;
        assert_eq!(rig.stored().state, "error");
        assert_head(&rig.f, &stand_in::owner(), !another_account_came_first).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_repeated_question_that_was_declined_ends_the_turn_at_once() {
    for harness in [host::OPENCODE2, host::PI] {
        let mut owner = stand_in::owner();
        owner.identity.harness = harness.into();
        let rig = Rig::start(owner, false, true).await;
        rig.first_step().await;
        *rig.fake.verdict_reply.lock().unwrap() = Ok(declined());
        assert_eq!(rig.main("two").await, ended());
        assert_ended(&rig);
    }
}

#[tokio::test(start_paused = true)]
async fn a_limit_that_is_used_up_still_waits() {
    for reason in [None, Some("limit_reached"), Some("a_later_reason")] {
        let rig = Rig::start(stand_in::owner(), false, true).await;
        rig.first_step().await;
        let mut answer = refused();
        if let Some(reason) = reason {
            answer["limit"]["reason"] = json!(reason);
        }
        *rig.fake.verdict_reply.lock().unwrap() = Ok(answer);
        assert_eq!(
            rig.main("two").await["refused"]["routing_code"],
            "spend_limit"
        );
        assert!(rig.stored().is_spend_paused(), "{reason:?}");
    }
}

#[tokio::test]
async fn a_no_before_the_hand_over_keeps_the_message_from_the_model() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let fake = Fake::new();
    *fake.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached",
        "detail":{"limit": declined()["limit"]}}));
    f.runner.set_routing(Relay::new(fake.clone()));
    let send = json!({"send_id":"first", "prompt":"first", "route_decision_id":"decision",
        "model":{"provider":"anthropic","model":"opus"}});
    let reply = f.call(&owner, "session.send", send.clone()).await.unwrap();
    assert_eq!(reply["state"], "not_delivered", "{reply}");
    assert_eq!(reply["reason"], "spend_limit_reached");
    // Whoever sends messages again by itself reads here that this one was refused.
    assert_eq!(reply["detail"]["limit"]["reason"], "declined", "{reply}");
    assert_eq!(f.call(&owner, "session.send", send).await.unwrap(), reply);
    let status = json!({"send_id":"first"});
    assert_eq!(
        f.call(&owner, "session.send_status", status).await.unwrap(),
        reply
    );
    assert_head(&f, &owner, true).await;
    assert!(f
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .all(|host| host.rows.is_empty()));
}

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/thalamus-declined-cost-v1"
);

/// What readers see of a message whose cost the person declined, compared with the published set,
/// or written into the folder that `THALAMUS_DECLINED_COST_SAMPLES` names.
#[tokio::test(start_paused = true)]
async fn the_published_samples_are_what_a_declined_cost_answers() {
    let owner = stand_in::owner();
    let mut samples = std::collections::BTreeMap::new();
    let by_routing = || {
        Err(json!({"code":"spend_limit_reached",
            "detail":{"limit": declined()["limit"]}}))
    };
    let before = {
        let f = stand_in::fixture();
        let fake = Fake::new();
        *fake.answer.lock().unwrap() = by_routing();
        f.runner.set_routing(Relay::new(fake));
        let mut first = send("first");
        first["route_decision_id"] = json!("decision");
        let reply = f.call(&owner, "session.send", first).await.unwrap();
        assert_eq!(reply["state"], "not_delivered", "{reply}");
        (f, reply["run_id"].clone())
    };
    let first = {
        let rig = Rig::start(owner.clone(), false, false).await;
        durable_relay(&rig, false);
        *rig.fake.answer.lock().unwrap() = by_routing();
        rig.main("one").await;
        (rig.f, json!(rig.run))
    };
    let later = {
        let rig = Rig::start(owner.clone(), false, true).await;
        rig.first_step().await;
        *rig.fake.verdict_reply.lock().unwrap() = Ok(declined());
        assert_eq!(rig.main("two").await, ended());
        (rig.f, json!(rig.run))
    };
    for (name, (f, run_id)) in [
        ("before-the-start", before),
        ("first-request", first),
        ("later-request", later),
    ] {
        let mut add = |of: &str, body: Value| {
            let text = serde_json::to_string_pretty(&body).unwrap() + "\n";
            samples.insert(format!("{name}.{of}.json"), text);
        };
        let run = json!({"run_id": run_id});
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
        let mut frames = Vec::new();
        while frames.last().map(|frame: &Value| &frame["event"]["type"])
            != Some(&json!("run_finished"))
        {
            let more = f.runner.poll_later(&mut live).await.unwrap();
            assert!(!more.is_empty(), "{name}: no turn's end among {frames:?}");
            frames.extend(more);
        }
        add("run-finished.frame", frames.pop().unwrap());
    }
    crate::runner::tests::check_samples(VECTORS, "THALAMUS_DECLINED_COST_SAMPLES", samples);
}
