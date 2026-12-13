use super::*;
use crate::native_tools::open_test_support::{refusal, Opening, Opens};
use crate::native_tools::Outcome;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

fn assert_timer_delay(actual: Duration, delay: Duration) {
    // Tokio's timer wheel rounds a sleep up to the next millisecond, even when
    // virtual time advances automatically. It must never retry before the backoff.
    assert!(
        actual >= delay && actual <= delay + Duration::from_millis(1),
        "expected {delay:?} plus at most one timer tick, got {actual:?}"
    );
}

async fn setup() -> (Hosted, Arc<Opens>) {
    let opens = Arc::new(Opens::default());
    let hosted = hosted_with(|provider| Arc::new(Opening(provider, opens.clone()))).await;
    hosted.bash_answers(json!({"content":[{"type":"text","text":"ONCE"}]}));
    (hosted, opens)
}

fn away_catalog(opens: &Opens) {
    *opens.catalog.lock().unwrap() = Some((
        "prefrontal-core".into(),
        refusal("module_warming", Value::Null),
    ));
}

#[tokio::test]
async fn keyed_catalog_away_recovers_without_recording_or_sending_twice() {
    let (hosted, opens) = setup().await;
    away_catalog(&opens);
    let call = bash("catalog-away", json!({"command":"true"}));
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    *opens.catalog.lock().unwrap() = Some((
        "prefrontal-core".into(),
        crate::native_tools::RouteRefusal {
            code: None,
            detail: Value::Null,
        },
    ));
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    assert!(hosted.record("msg_1/catalog-away").is_none());
    assert_eq!(hosted.runs("bash"), 0);
    assert_eq!(hosted.runner.plan_calls_out(&hosted.reference), 0);
    *opens.catalog.lock().unwrap() = None;
    let answer = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(hosted.execute(call).await.unwrap(), answer);
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(hosted.record("msg_1/catalog-away").unwrap().dispatches, 1);
    assert!(!hosted
        .tools
        .away
        .remaining(SESSION, "prefrontal-core")
        .is_zero());
}

#[tokio::test]
async fn catalog_gone_unkeyed_and_provider_refusals_keep_the_old_answer() {
    let (hosted, opens) = setup().await;
    let mut call = bash("catalog-old", json!({"command":"true"}));
    for refusal in [
        refusal("module_removed", Value::Null),
        refusal("target_unavailable", json!({"expected_back":false})),
    ] {
        *opens.catalog.lock().unwrap() = Some(("aft".into(), refusal));
        assert_eq!(
            hosted.execute(call.clone()).await,
            Err("tool_catalog_unavailable")
        );
    }
    away_catalog(&opens);
    call.as_object_mut().unwrap().remove("call_key");
    assert_eq!(hosted.execute(call).await, Err("tool_catalog_unavailable"));
    *opens.catalog.lock().unwrap() = None;
    for code in ["module_warming", "invalid_request"] {
        *opens.catalog_error.lock().unwrap() = Some(Outcome::ProviderError {
            code: code.into(),
            message: "catalog refused".into(),
            detail: json!({"field":"preset"}),
        });
        assert_eq!(
            hosted.execute(bash("refused", json!({}))).await,
            Err("tool_catalog_unavailable")
        );
    }
    assert!(hosted.record("msg_1/catalog-old").is_none());
    assert!(hosted.record("msg_1/refused").is_none());
    assert_eq!(hosted.runs("bash"), 0);
}

#[tokio::test]
async fn catalog_away_budget_expires_and_an_answer_restarts_it() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    away_catalog(&opens);
    let call = bash("catalog-budget", json!({"command":"true"}));
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    tokio::time::advance(crate::absent::AWAY_BUDGET).await;
    assert_eq!(
        hosted.execute(call.clone()).await,
        Err("tool_catalog_unavailable")
    );
    assert!(hosted.record("msg_1/catalog-budget").is_none());
    *opens.catalog.lock().unwrap() = Some((
        "prefrontal-core".into(),
        refusal("module_removed", Value::Null),
    ));
    assert_eq!(
        hosted.execute(call.clone()).await,
        Err("tool_catalog_unavailable")
    );
    away_catalog(&opens);
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    *opens.catalog.lock().unwrap() = None;
    assert_eq!(
        hosted.execute(call).await.unwrap()["result"]["outcome"],
        "completed"
    );
    assert_eq!(hosted.runs("bash"), 1);
}

#[tokio::test]
async fn dispatch_away_twice_then_open_sends_once_and_records_the_result() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    *opens.dispatch.lock().unwrap() = vec![refusal("module_warming", Value::Null); 2].into();
    let call = bash("dispatch-away", json!({"command":"true"}));
    let started = tokio::time::Instant::now();
    let answer = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(answer["result"]["result"]["content"][0]["text"], "ONCE");
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(hosted.execute(call).await.unwrap(), answer);
    let attempts = opens.attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0], started);
    assert_timer_delay(attempts[1] - attempts[0], Duration::from_secs(1));
    assert_timer_delay(attempts[2] - attempts[1], Duration::from_secs(2));
    let record = hosted.record("msg_1/dispatch-away").unwrap();
    assert_eq!(record.dispatches, 1);
    assert_eq!(record.outcome.as_ref(), Some(&answer["result"]));
}

#[tokio::test]
async fn dispatch_away_budget_records_unavailable_once_without_sending() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    *opens.always.lock().unwrap() = Some(refusal("module_warming", Value::Null));
    let call = bash("dispatch-budget", json!({"command":"true"}));
    let started = tokio::time::Instant::now();
    let mut answer = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(answer, json!({"pending":true}));
    assert_eq!(
        hosted.record("msg_1/dispatch-budget").unwrap().outcome,
        None
    );
    while answer["pending"] == true {
        answer = hosted
            .call_on(&hosted.tools, ToolOp::Wait, &call)
            .await
            .unwrap();
    }
    assert_timer_delay(
        tokio::time::Instant::now() - started,
        crate::absent::AWAY_BUDGET,
    );
    assert_eq!(
        answer["result"],
        json!({"outcome":"provider_unavailable",
        "provider":"aft", "message":"provider_unavailable: aft"})
    );
    let record = hosted.record("msg_1/dispatch-budget").unwrap();
    assert_eq!(record.state, CallState::Done);
    assert_eq!(record.dispatches, 1);
    assert_eq!(record.outcome, Some(answer["result"].clone()));
    assert_eq!(hosted.execute(call).await.unwrap(), answer);
    assert_eq!(hosted.runs("bash"), 0);
    let attempts = opens.attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 50);
    assert_eq!(attempts[0], started);
    for (pair, delay) in attempts
        .windows(2)
        .zip([1, 2, 4].into_iter().chain(std::iter::repeat(5)))
    {
        assert_timer_delay(pair[1] - pair[0], Duration::from_secs(delay));
    }
}

#[tokio::test]
async fn dispatch_gone_or_a_failure_after_send_is_not_retried() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    *opens.always.lock().unwrap() = Some(refusal(
        "target_unavailable",
        json!({"expected_back":false}),
    ));
    let started = tokio::time::Instant::now();
    let gone = hosted.execute(bash("gone", json!({}))).await.unwrap();
    assert_eq!(gone["result"]["outcome"], "provider_unavailable");
    assert_eq!(tokio::time::Instant::now(), started);
    assert_eq!(opens.attempts.lock().unwrap().len(), 1);
    assert_eq!(hosted.runs("bash"), 0);
    *opens.always.lock().unwrap() = None;
    hosted.provider.down.lock().unwrap().insert("aft".into());
    let call = bash("sent-failure", json!({}));
    let answer = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(
        answer["result"],
        json!({"outcome":"provider_unavailable", "provider":"aft", "message":"down"})
    );
    assert_eq!(hosted.execute(call).await.unwrap(), answer);
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(opens.attempts.lock().unwrap().len(), 2);
    assert_eq!(tokio::time::Instant::now(), started);
}

#[tokio::test]
async fn a_call_or_session_stop_interrupts_the_dispatch_backoff() {
    for session_stop in [false, true] {
        let (hosted, opens) = setup().await;
        tokio::time::pause();
        *opens.always.lock().unwrap() = Some(refusal("module_warming", Value::Null));
        let call = bash("stop-away", json!({}));
        let execute = hosted.execute(call.clone());
        tokio::pin!(execute);
        tokio::select! {
            biased;
            answer = &mut execute => panic!("call ended before Stop: {answer:?}"),
            _ = opens.attempted.notified() => {}
        }
        let stopped_at = tokio::time::Instant::now();
        if session_stop {
            let lane = hosted.tools.lanes.lock().unwrap()[SESSION].lane.clone();
            lane.close().await;
        } else {
            hosted
                .call_on(&hosted.tools, ToolOp::Cancel, &call)
                .await
                .unwrap();
        }
        let answer = execute.await.unwrap();
        assert_eq!(answer["result"]["outcome"], "cancelled", "{answer}");
        assert_eq!(tokio::time::Instant::now(), stopped_at);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(opens.attempts.lock().unwrap().len(), 1);
        assert_eq!(hosted.runs("bash"), 0);
        tokio::time::resume();
    }
}
