use super::*;
use crate::runner::spend_check::SpendPause;
use crate::runner::spend_check::VerdictPause;
use crate::runner::stand_in;
use crate::runner::RunRecord;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;

fn detail() -> Value {
    json!({"limit": pending()["limit"], "card_id": "routing-card"})
}

fn deny_admission(fake: &Fake) {
    *fake.answer.lock().unwrap() = Err(json!({"code": "spend_limit_reached", "detail": detail()}));
}

fn denied() -> Value {
    json!({"choice": null, "refused": {"code": "account_selection_final",
        "routing_code": "spend_limit", "spend_limit": detail()}})
}

#[tokio::test(start_paused = true)]
async fn spend_pause_admission_keeps_the_exact_sent_question() {
    use cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN;
    let mut binding = stand_in::owner();
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let rig = Rig::start(binding, false, false).await;
    *rig.fake.capabilities.lock().unwrap() = Some([ACCOUNT_HEAD_TURN.into()].into());
    deny_admission(&rig.fake);
    let mut ask = request("first-denied");
    ask["hold_wait_max_s"] = json!(17);
    assert_eq!(rig.ask(&ask).await, denied());
    let state = rig.stored();
    let pause = state.restart.as_ref().unwrap().spend_pause().unwrap();
    let SpendPause::Routing(pause) = pause else {
        panic!("expected a routing pause");
    };
    let [sent]: [Value; 1] = rig.fake.account_requests().try_into().unwrap();
    assert_eq!(sent["head_turn"], true);
    assert_eq!(sent["hold_wait_max_s"], 17);
    assert!(sent.get("warm_credential").is_none());
    assert_eq!(pause.denial.question, sent);
    assert_eq!(pause.denial.account_id, None);
    assert_eq!(pause.plugin_request_id.as_deref(), Some("first-denied"));
    assert_eq!(rig.main("another").await, denied());
    assert_eq!(rig.fake.account_requests().len(), 1);
    assert!(!state.terminal());
    assert!(state.budget_hold.is_none());
    assert!(state.spend_checks.is_none());
    assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());

    #[derive(Deserialize)]
    struct PreviousPause {
        spend: Option<VerdictPause>,
        since_ms: u64,
    }
    let stored = serde_json::to_value(state.restart.unwrap()).unwrap();
    let previous: PreviousPause = serde_json::from_value(stored).unwrap();
    assert!(previous.spend.is_none());
    assert_eq!(previous.since_ms, rig.f.runner.now());
}

#[tokio::test(start_paused = true)]
async fn spend_pause_continuation_keeps_the_exact_question_and_previous_account() {
    use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.first_step().await;
    *rig.fake.capabilities.lock().unwrap() = Some([ACCOUNT_CONTINUE.into()].into());
    rig.ask(&json!({"op":"report","sequence":1,"report":{
        "outcome":"exhausted","account_id":"a","credential_id":"key-a",
        "window":"5h","pool":"opus","resets_at":9_000_000,"retry_after_s":60
    }}))
    .await;
    *rig.fake.answer.lock().unwrap() =
        Ok(json!({"kind":"hold","routing_code":"spend_limit_reached","detail":detail()}));
    let mut ask = request("continuation-denied");
    ask["mode"] = json!("continue");
    assert_eq!(rig.ask(&ask).await, denied());
    let state = rig.stored();
    let pause = state.restart.as_ref().unwrap().spend_pause().unwrap();
    let SpendPause::Routing(pause) = pause else {
        panic!("expected a routing pause");
    };
    let [_, sent]: [Value; 2] = rig.fake.account_requests().try_into().unwrap();
    assert_eq!(sent["mode"], "continue");
    assert!(uuid::Uuid::parse_str(sent["selection_id"].as_str().unwrap()).is_ok());
    assert_eq!(pause.denial.question, sent);
    assert_eq!(pause.denial.account_id.as_deref(), Some("a"));
    assert_eq!(
        pause.plugin_request_id.as_deref(),
        Some("continuation-denied")
    );
    assert_eq!(state.budget_hold.unwrap().hold_id, "hold-a");
    assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());
    assert!(rig.calls("budget.verdict").is_empty());
}

#[tokio::test(start_paused = true)]
async fn spend_pause_side_and_legacy_denials_do_not_pause_the_run() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    deny_admission(&rig.fake);
    let mut ask = request("title");
    ask.as_object_mut().unwrap().remove("step");
    assert_eq!(rig.ask(&ask).await, denied());
    ask["refusals"] = json!(false);
    assert_eq!(rig.ask(&ask).await, json!({"choice":null}));
    assert!(!rig.stored().is_spend_paused());
    assert_eq!(rig.stored().state, "active");
    assert!(rig.stored().spend_checks.is_none());
    assert!(rig.f.runner.store.next_budget_release().unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn spend_pause_late_routing_denial_does_not_replace_a_cancelled_run() {
    let rig = Rig::start(stand_in::owner(), false, false).await;
    deny_admission(&rig.fake);
    let release = Arc::new(tokio::sync::Notify::new());
    *rig.fake.account_release.lock().unwrap() = Some(release.clone());
    let stalled = rig.spawn(request("first-denied"));
    rig.fake.account_asks(1).await;
    rig.f
        .call(&rig.owner, "run.cancel", json!({"run_id": rig.run}))
        .await
        .unwrap();
    release.notify_one();
    assert_eq!(stalled.await.unwrap(), ended());
    assert!(!rig.stored().is_spend_paused());
    assert!(rig.stored().restart.is_none());
}

#[tokio::test(start_paused = true)]
async fn spend_pause_stop_all_cancels_the_run_and_owes_release() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.pause().await;
    rig.f
        .call(
            &rig.owner,
            "session.stop_all",
            json!({"request_id": "stop"}),
        )
        .await
        .unwrap();
    assert_eq!(rig.stored().state, "cancelled");
    assert_eq!(
        rig.f
            .runner
            .store
            .next_budget_release()
            .unwrap()
            .unwrap()
            .hold_id,
        "hold-a"
    );
    let status = rig
        .f
        .call(&rig.owner, "run.status", json!({"run_id": rig.run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "cancelled");
    assert!(status.get("spend_limit").is_none());
}

#[tokio::test(start_paused = true)]
async fn spend_pause_retirement_preserves_the_release_after_erasure() {
    let rig = Rig::start(stand_in::owner(), false, true).await;
    rig.pause().await;
    let scope = rig.stored().scope;
    let runner = &rig.f.runner;
    let mut session = runner.session(&rig.session).unwrap().unwrap();
    assert!(runner.store.next_budget_release().unwrap().is_none());
    runner
        .retire(&rig.session, &mut session, runner.now())
        .unwrap();
    assert!(runner
        .store
        .snapshot(&rig.session, |tx| tx.run_state::<RunRecord>(&rig.run))
        .unwrap()
        .is_none());
    let release = runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(release.hold_id, "hold-a");
    assert_eq!(release.scope, scope);
}
