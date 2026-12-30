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
    // A wait also ends at the call's own deadline, so give `bash` one past every budget.
    let deadline = 2 * crate::absent::AWAY_BUDGET;
    let opens = Arc::new(Opens::default());
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Opening(provider, opens.clone())),
        |provider| {
            provider.tool_reply_max_ms.lock().unwrap().insert(
                ("aft".into(), "bash".into()),
                deadline.as_millis().try_into().unwrap(),
            );
        },
    )
    .await;
    hosted.bash_answers(json!({"content":[{"type":"text","text":"ONCE"}]}));
    (hosted, opens)
}

/// The daemon won't open a route to read `aft`'s catalog, which serves `bash`: it says
/// the module is starting.
fn away_catalog(opens: &Opens) {
    *opens.catalog.lock().unwrap() = Some(("aft".into(), refusal("module_warming", Value::Null)));
}

/// A frozen lane that left a provider out is kept for [`ABSENT_REFREEZE`]: the next call
/// after that freezes the lane again and reads the provider's catalog again.
async fn past_refreeze() {
    tokio::time::advance(ABSENT_REFREEZE).await;
}

fn knowhow(call_id: &str) -> Value {
    json!({"call_id": call_id, "call_key": format!("msg_1/{call_id}"), "tool": "knowhow",
        "args": {"query": "q"}})
}

/// How many times `module`'s catalog was read: once each time the session's lane froze.
fn catalog_reads(hosted: &Hosted, module: &str) -> usize {
    hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(target, body)| target == module && body["name"] == "tool.catalog")
        .count()
}

/// One of the session's two providers can't be reached when its tool lane opens, as when
/// the daemon is restarting it (and calls it not expected back, which a move of the
/// module to another place also does). The other provider's tools run at once; a call of
/// the unreachable provider's tool is asked again by its host until the provider
/// answers, and then runs once.
#[tokio::test]
async fn one_unreachable_provider_leaves_the_other_providers_tools_running() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "knowhow".into()),
        json!({"content":[{"type":"text","text":"KNOWN"}]}),
    );
    *opens.catalog.lock().unwrap() = Some((
        "prefrontal-core".into(),
        refusal(
            "target_unavailable",
            json!({"expected_back": false, "state": "stopped"}),
        ),
    ));
    let ran = hosted
        .execute(bash("healthy", json!({"command":"true"})))
        .await
        .unwrap();
    assert_eq!(ran["result"]["outcome"], "completed", "{ran}");
    assert_eq!(hosted.runs("bash"), 1);
    let call = knowhow("unreachable");
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    assert!(hosted.record("msg_1/unreachable").is_none());
    assert_eq!(hosted.runs("knowhow"), 0);
    // Calls in the next moments use the lane already frozen: the missing provider's
    // catalog isn't asked for on every call.
    let reads = catalog_reads(&hosted, "aft");
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    assert_eq!(
        hosted
            .execute(bash("healthy-again", json!({"command":"true"})))
            .await
            .unwrap()["result"]["outcome"],
        "completed"
    );
    assert_eq!(catalog_reads(&hosted, "aft"), reads);
    // The provider is back: once the frozen lane is due again, the call runs, once.
    *opens.catalog.lock().unwrap() = None;
    past_refreeze().await;
    let answer = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(answer["result"]["result"]["content"][0]["text"], "KNOWN");
    assert_eq!(hosted.execute(call).await.unwrap(), answer);
    assert_eq!(hosted.runs("knowhow"), 1);
    assert_eq!(hosted.record("msg_1/unreachable").unwrap().dispatches, 1);
    assert_eq!(catalog_reads(&hosted, "aft"), reads + 1);
}

#[tokio::test]
async fn keyed_catalog_away_recovers_without_recording_or_sending_twice() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    away_catalog(&opens);
    let call = bash("catalog-away", json!({"command":"true"}));
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    *opens.catalog.lock().unwrap() = Some((
        "aft".into(),
        crate::native_tools::RouteRefusal {
            code: None,
            detail: Value::Null,
        },
    ));
    past_refreeze().await;
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    assert!(hosted.record("msg_1/catalog-away").is_none());
    assert_eq!(hosted.runs("bash"), 0);
    assert_eq!(hosted.runner.plan_calls_out(&hosted.reference), 0);
    *opens.catalog.lock().unwrap() = None;
    past_refreeze().await;
    let answer = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(hosted.execute(call).await.unwrap(), answer);
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(hosted.record("msg_1/catalog-away").unwrap().dispatches, 1);
    assert!(!hosted.tools.away.remaining(SESSION, "aft").is_zero());
}

/// The answer of a call that never ran because the tools it needs couldn't be read.
fn not_run(answer: Value, message: &str) {
    assert_eq!(answer["result"]["outcome"], "provider_error", "{answer}");
    assert_eq!(answer["result"]["code"], "call_not_run", "{answer}");
    assert_eq!(answer["result"]["message"], message, "{answer}");
}

const LANE_UNAVAILABLE: &str = "The session's tools are temporarily unavailable; call again later.";
const AFT_UNAVAILABLE: &str = "Tools from aft are temporarily unavailable; call again later.";

/// A provider the daemon refuses as `target_unavailable` is waited for, whatever the
/// daemon says of its return: a module the daemon moves elsewhere is reported as not
/// expected back, and comes back within seconds. Other refusals, and a provider that
/// refuses its catalog request, still fail the whole lane, and a call without a durable
/// key can't wait. Each of those calls is told the tools are unavailable for now.
#[tokio::test]
async fn a_refused_catalog_waits_only_when_unreachable_and_failures_say_to_call_again() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    let mut call = bash("catalog-old", json!({"command":"true"}));
    *opens.catalog.lock().unwrap() = Some(("aft".into(), refusal("module_removed", Value::Null)));
    not_run(
        hosted.execute(call.clone()).await.unwrap(),
        LANE_UNAVAILABLE,
    );
    *opens.catalog.lock().unwrap() = Some((
        "aft".into(),
        refusal("target_unavailable", json!({"expected_back":false})),
    ));
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    away_catalog(&opens);
    past_refreeze().await;
    call.as_object_mut().unwrap().remove("call_key");
    not_run(hosted.execute(call).await.unwrap(), AFT_UNAVAILABLE);
    *opens.catalog.lock().unwrap() = None;
    for code in ["module_warming", "invalid_request"] {
        *opens.catalog_error.lock().unwrap() = Some(Outcome::ProviderError {
            code: code.into(),
            message: "catalog refused".into(),
            detail: json!({"field":"preset"}),
        });
        past_refreeze().await;
        not_run(
            hosted.execute(bash("refused", json!({}))).await.unwrap(),
            LANE_UNAVAILABLE,
        );
    }
    assert!(hosted.record("msg_1/catalog-old").is_none());
    assert!(hosted.record("msg_1/refused").is_none());
    assert_eq!(hosted.runs("bash"), 0);
}

/// Past the wait, a call of the unreachable provider's tool fails, telling the model to
/// call again later, while the other provider's tools keep running. An answer from the
/// provider starts a new wait for its next absence.
#[tokio::test]
async fn catalog_away_budget_expires_and_an_answer_restarts_it() {
    let (hosted, opens) = setup().await;
    tokio::time::pause();
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "knowhow".into()),
        json!({"content":[{"type":"text","text":"KNOWN"}]}),
    );
    away_catalog(&opens);
    let call = bash("catalog-budget", json!({"command":"true"}));
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    tokio::time::advance(crate::absent::AWAY_BUDGET).await;
    not_run(hosted.execute(call.clone()).await.unwrap(), AFT_UNAVAILABLE);
    assert!(hosted.record("msg_1/catalog-budget").is_none());
    let other = hosted.execute(knowhow("other")).await.unwrap();
    assert_eq!(other["result"]["outcome"], "completed", "{other}");
    *opens.catalog.lock().unwrap() = Some((
        "prefrontal-core".into(),
        refusal("module_removed", Value::Null),
    ));
    past_refreeze().await;
    not_run(
        hosted.execute(call.clone()).await.unwrap(),
        LANE_UNAVAILABLE,
    );
    away_catalog(&opens);
    assert_eq!(hosted.execute(call.clone()).await, Err("recovering"));
    *opens.catalog.lock().unwrap() = None;
    past_refreeze().await;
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
        json!({"expected_back":false,"state":"disabled"}),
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

/// A call that waits for its provider hasn't been sent, so a stop of the module ends it as
/// a call that never ran, like one that comes after the stop began. If it kept waiting for
/// the provider, it would be answered as one that may have run.
#[tokio::test]
async fn a_module_stop_ends_a_waiting_call_as_not_run() {
    use crate::drain::{Drain, Notice};
    use subc_client_rs::RouteCloseReason;
    for reason in [RouteCloseReason::DaemonShutdown, RouteCloseReason::Restart] {
        for keyed in [true, false] {
            let (hosted, opens) = setup().await;
            tokio::time::pause();
            *opens.always.lock().unwrap() = Some(refusal("module_warming", Value::Null));
            let mut call = bash("stopped-module", json!({}));
            if !keyed {
                call.as_object_mut().unwrap().remove("call_key");
            }
            let execute = hosted.execute(call.clone());
            tokio::pin!(execute);
            tokio::select! {
                biased;
                answer = &mut execute => panic!("call ended before the stop: {answer:?}"),
                _ = opens.attempted.notified() => {}
            }
            let stopped_at = tokio::time::Instant::now();
            let drain = Drain::default();
            drain.set_runner(&hosted.runner);
            let _settle = drain.on_draining(Notice {
                reason: reason.clone(),
                deadline: std::time::SystemTime::now() + Duration::from_secs(20),
                // With this word a restart is only announced, and calls go on.
                accepting: reason == RouteCloseReason::DaemonShutdown,
            });
            let answer = execute.await.unwrap();
            assert_eq!(answer["result"]["code"], "call_not_run", "{answer}");
            assert!(answer["result"]["message"]
                .as_str()
                .unwrap()
                .contains("did not run"));
            assert_eq!(tokio::time::Instant::now(), stopped_at);
            if keyed {
                let record = hosted.record("msg_1/stopped-module").unwrap();
                assert_eq!(record.state, CallState::Done);
                assert_eq!(record.outcome.as_ref(), Some(&answer["result"]));
            }
            *opens.always.lock().unwrap() = None;
            tokio::time::advance(Duration::from_secs(10)).await;
            assert_eq!(hosted.runs("bash"), 0);
            tokio::time::resume();
        }
    }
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
