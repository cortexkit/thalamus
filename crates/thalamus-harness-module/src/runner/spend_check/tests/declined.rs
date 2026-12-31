//! The person answered no to a spending card. The turn that asked ends: room under the
//! limit later must not send and bill what they declined.
use super::resume::{settle, trigger};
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
    assert!(f
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .all(|host| host.rows.is_empty()));
}
