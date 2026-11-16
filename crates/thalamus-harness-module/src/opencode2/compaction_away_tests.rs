use crate::neutral::provider::CallError;
use crate::runner::test_providers::{attach_to_runner, Mc};
use std::sync::atomic::Ordering;

fn test_store(f: &Fixture) -> crate::runner::store::Store {
    crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&f.store))
}

async fn compacting_request(over: bool) -> (Fixture, Arc<Endpoint>, Arc<Mc>, Value) {
    let f = request_fixture(json!({})).await;
    f.host.compaction.store(true, Ordering::SeqCst);
    if over {
        *f.host.limits.lock().unwrap() = Some((64, Some(63)));
    }
    let reference = owner().session_ref().unwrap();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    test_store(&f)
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.runner, &f.store, &mc);
    let endpoint = endpoint_for(&f);
    let value = json!({"session_id": f.host.only(), "request_id": uuid::Uuid::new_v4(),
        "step": true, "at_ms": 100, "provider": "anthropic", "model": "claude-opus-5"});
    (f, endpoint, mc, value)
}

fn unopened(code: &str) -> CallError {
    CallError::Unopened {
        code: code.into(),
        detail: Value::Null,
    }
}

async fn surface_answer(endpoint: &Endpoint, value: &Value) -> (StatusCode, Value) {
    endpoint
        .exchange(endpoint.token(), SURFACE, value.clone())
        .await
}

fn no_refusal_or_answer(f: &Fixture, value: &Value) {
    let key = owner().session_ref().unwrap();
    assert!(f.runner.step_refusal(&key).is_none());
    let session = f.runner.session(&key).unwrap().unwrap();
    let kept = test_store(f)
        .read(&key, |tx| {
            tx.request_answer(
                SURFACE,
                value["request_id"].as_str().unwrap(),
                test_store(f).epoch().as_deref(),
                session.plan_identity.as_deref(),
            )
        })
        .unwrap();
    assert!(kept.is_none(), "recovering consumed the request identity");
    let run = test_store(f)
        .read(&key, |tx| tx.live_runs::<crate::runner::RunRecord>())
        .unwrap();
    assert_eq!(run.len(), 1);
    assert_eq!(run[0].state, "active");
}

async fn away_then_ready() {
    let (f, endpoint, mc, value) = compacting_request(false).await;
    let method = "compaction.setup";
    mc.failures
        .lock()
        .unwrap()
        .insert(method.into(), unopened("module_warming"));
    let before = f
        .runner
        .render_seq_for_test(&owner().session_ref().unwrap());
    assert_eq!(
        surface_answer(&endpoint, &value).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "recovering"})
        )
    );
    no_refusal_or_answer(&f, &value);
    assert_eq!(
        f.runner
            .render_seq_for_test(&owner().session_ref().unwrap()),
        before
    );
    mc.failures.lock().unwrap().clear();
    let (status, answer) = surface_answer(&endpoint, &value).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(answer.get("refused").is_none(), "{answer}");
    assert!(answer.get("plan").is_some(), "{answer}");
    let calls = mc.calls.lock().unwrap().len();
    let render = f
        .runner
        .render_seq_for_test(&owner().session_ref().unwrap());
    assert_eq!(surface_answer(&endpoint, &value).await, (status, answer));
    assert_eq!(
        mc.calls.lock().unwrap().len(),
        calls,
        "an answered request was dispatched again"
    );
    assert_eq!(
        f.runner
            .render_seq_for_test(&owner().session_ref().unwrap()),
        render
    );
    assert_eq!(
        mc.calls_to(method).len(),
        1,
        "only the accepted attempt reached the provider"
    );
}

#[tokio::test]
async fn a_setup_route_away_step_recovers_and_replans_the_same_request() {
    away_then_ready().await;
}

/// The runner's size estimate decides nothing (compaction contract RD4): a request it
/// estimates over the model's window goes out with no ride and no refusal. A ride on a
/// model provider's length refusal that can't reach the provider refuses nothing either:
/// the request goes out with the view in force, and the refusal stays owed to the next
/// request, whose ride reaches the provider with the provider's count.
#[tokio::test]
async fn an_over_window_request_goes_out_and_an_unreached_refusal_ride_refuses_nothing() {
    let (f, endpoint, mc, mut value) = compacting_request(true).await;
    let key = owner().session_ref().unwrap();
    let (status, answer) = surface_answer(&endpoint, &value).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(answer.get("refused").is_none(), "{answer}");
    assert!(answer.get("plan").is_some(), "{answer}");
    assert!(mc.calls_to("compaction.ride").is_empty());
    assert!(f.runner.step_refusal(&key).is_none());

    let sessions = &f.runner.compaction().unwrap().sessions;
    sessions
        .keep_length_refusal(&key, Some(213_456))
        .await
        .unwrap();
    for code in ["module_warming", "unknown_module"] {
        mc.failures
            .lock()
            .unwrap()
            .insert("compaction.ride".into(), unopened(code));
        value["request_id"] = json!(uuid::Uuid::new_v4());
        let (status, answer) = surface_answer(&endpoint, &value).await;
        assert_eq!(status, StatusCode::OK, "{code}: {answer}");
        assert!(answer.get("refused").is_none(), "{code}: {answer}");
        assert!(answer.get("plan").is_some(), "{code}: {answer}");
        assert!(f.runner.step_refusal(&key).is_none(), "{code}");
        assert!(sessions.refusal_rides(&key).unwrap(), "{code}");
    }
    mc.failures.lock().unwrap().clear();
    value["request_id"] = json!(uuid::Uuid::new_v4());
    let (status, answer) = surface_answer(&endpoint, &value).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let rides = mc.calls_to("compaction.ride");
    assert_eq!(rides.len(), 1);
    assert_eq!(rides[0]["params"]["causes"], json!(["over_limit"]));
    assert_eq!(rides[0]["params"]["request_tokens"], 213_456);
    assert!(!sessions.refusal_rides(&key).unwrap());
}

async fn ends_compaction_unavailable(f: &Fixture, endpoint: &Endpoint, value: &Value) {
    let key = owner().session_ref().unwrap();
    let run = f.runner.active_run_id(&key).unwrap();
    let (status, answer) = surface_answer(endpoint, value).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["refused"], "compaction_unavailable", "{answer}");
    let refused = f.runner.step_refusal(&key).unwrap();
    assert_eq!(refused.run_id, run);
    assert_eq!(refused.reason, "compaction_unavailable");
    f.host.stop_turn(&f.host.only());
    f.observe(&key).await;
    let ended = test_store(f)
        .read(&key, |tx| tx.run::<crate::runner::RunRecord>(&run))
        .unwrap()
        .unwrap();
    assert_eq!(ended.state, "error", "{ended:?}");
    assert_eq!(
        ended.error.unwrap()["provider_code"],
        "compaction_unavailable"
    );
}

#[tokio::test]
async fn a_gone_setup_keeps_the_stored_refusal_and_run_ending() {
    let (f, endpoint, mc, value) = compacting_request(false).await;
    mc.failures
        .lock()
        .unwrap()
        .insert("compaction.setup".into(), unopened("unknown_module"));
    ends_compaction_unavailable(&f, &endpoint, &value).await;
}

#[tokio::test(start_paused = true)]
async fn an_away_setup_past_budget_keeps_the_stored_refusal_and_run_ending() {
    let (f, endpoint, mc, value) = compacting_request(false).await;
    mc.failures
        .lock()
        .unwrap()
        .insert("compaction.setup".into(), unopened("module_warming"));
    assert_eq!(
        surface_answer(&endpoint, &value).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    no_refusal_or_answer(&f, &value);
    tokio::time::advance(crate::absent::AWAY_BUDGET).await;
    ends_compaction_unavailable(&f, &endpoint, &value).await;
}

#[tokio::test]
async fn a_provider_refused_setup_is_not_an_outage() {
    let (f, endpoint, mc, value) = compacting_request(false).await;
    mc.failures.lock().unwrap().insert(
        "compaction.setup".into(),
        CallError::Refused(cortexkit_role_compaction::wire::Refusal::new(
            "unknown_preset",
            "no",
            None,
        )),
    );
    ends_compaction_unavailable(&f, &endpoint, &value).await;
}

#[tokio::test]
async fn a_provider_call_failed_after_dispatch_is_not_an_outage() {
    let (f, endpoint, mc, value) = compacting_request(false).await;
    mc.failures.lock().unwrap().insert(
        "compaction.setup".into(),
        CallError::Failed("timeout after dispatch".into()),
    );
    ends_compaction_unavailable(&f, &endpoint, &value).await;
}

#[tokio::test(start_paused = true)]
async fn a_provider_answer_starts_a_fresh_budget_for_its_next_absence() {
    let (f, endpoint, mc, mut value) = compacting_request(false).await;
    mc.failures
        .lock()
        .unwrap()
        .insert("compaction.setup".into(), unopened("module_warming"));
    assert_eq!(
        surface_answer(&endpoint, &value).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    tokio::time::advance(crate::absent::AWAY_BUDGET - std::time::Duration::from_secs(1)).await;
    mc.failures.lock().unwrap().clear();
    assert_eq!(surface_answer(&endpoint, &value).await.0, StatusCode::OK);
    f.runner
        .compaction()
        .unwrap()
        .sessions
        .setup_again(&owner().session_ref().unwrap())
        .await
        .unwrap();
    mc.failures
        .lock()
        .unwrap()
        .insert("compaction.setup".into(), unopened("module_warming"));
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    value["request_id"] = json!(uuid::Uuid::new_v4());
    assert_eq!(
        surface_answer(&endpoint, &value).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "recovering"})
        )
    );
    no_refusal_or_answer(&f, &value);
}
