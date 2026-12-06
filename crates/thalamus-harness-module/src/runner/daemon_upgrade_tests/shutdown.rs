use super::*;
use crate::runner::shutdown_tools::Counts;
use std::{sync::atomic::Ordering, time::SystemTime};
use subc_client_rs::RouteCloseReason;
use tokio::time::Instant;

const BUDGET: Duration = Duration::from_secs(2);

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_notice_refuses_new_plan_tools_as_not_run() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let drain = crate::drain::Drain::default();
    drain.set_runner(&rig.fixture.runner);
    let _control = drain.connection();
    drain.on_draining(
        RouteCloseReason::from_wire("daemon_shutdown"),
        SystemTime::now() + BUDGET,
    );
    rig.release();
    let answer = rig
        .tools
        .call(
            NoticeTarget::Host(rig.fixture.host.clone(), rig.reference.clone()),
            &rig.reference,
            &rig.session,
            ToolOp::Execute,
            &json!({"call_id":"call", "call_key":KEY,"tool":"bash","args":{}}),
        )
        .await
        .unwrap();
    assert_eq!(answer["result"]["code"], "call_not_run", "{answer}");
    assert!(answer["result"]["message"]
        .as_str()
        .unwrap()
        .contains("did not run"));
    assert!(rig.sent_keys().is_empty());
    assert!(rig
        .fixture
        .runner
        .tool_call_record(&rig.reference, KEY)
        .unwrap()
        .is_none());
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_waits_for_a_tool_and_resumes_when_its_result_is_journaled() {
    let mut rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let drain = rig.fixture.runner.begin_daemon_shutdown().unwrap();
    let mut settling = std::pin::pin!(drain.until(Instant::now() + BUDGET));
    assert!(futures_util::poll!(&mut settling).is_pending());
    rig.release();
    let answer = call.await.unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(
        settling.await,
        Counts {
            finished: 1,
            ..Counts::default()
        }
    );
    assert_eq!(rig.record().state, CallState::Done);

    // The host stores a finished tool-use step, but hasn't answered the turn yet.
    rig.fixture
        .host
        .push(json!({"id":"reply","type":"assistant",
        "time":{"created":2000,"completed":2000},"finish":"tool-calls",
        "content":[{"type":"tool","id":"call","name":"bash","state":{
            "status":"completed","input":{},"content":[{"type":"text","text":"DIRECT RESULT"}]
        }}]}));
    rig.fixture.observe(&rig.reference).await;
    assert_eq!(rig.record().state, CallState::Tombstone);
    rig.fixture.runner.shutdown().await.unwrap();
    assert!(rig
        .fixture
        .runner
        .waits_for_restart(&rig.reference)
        .unwrap());
    rig.fixture.host.stop_turn(&rig.session);
    rig.fixture.restart();
    let mut guard = Some(rig.fixture.runner.lock(&rig.reference).await);
    assert!(!rig
        .fixture
        .runner
        .try_restart_turn(&rig.reference, &mut guard)
        .await
        .unwrap());
    drop(guard);
    assert_eq!(rig.fixture.host.restart_offers.load(Ordering::SeqCst), 1);
    rig.fixture
        .host
        .answer(&rig.session, "answer after restart");
    rig.fixture.observe(&rig.reference).await;
    let result = rig
        .fixture
        .call(&owner(), "run.result", json!({"run_id":rig.run}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "answer after restart");
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_does_not_resume_a_run_with_an_unjournaled_result() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let settle = rig.fixture.runner.begin_daemon_shutdown().unwrap();
    rig.release();
    assert_eq!(call.await.unwrap()["result"]["outcome"], "completed");
    assert_eq!(settle.until(Instant::now() + BUDGET).await.finished, 1);
    rig.fixture.runner.shutdown().await.unwrap();
    assert_eq!(rig.status().await["state"], "interrupted");
    assert_eq!(rig.record().outcome.unwrap()["outcome"], "completed");
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_hands_back_an_eligible_call_at_the_bound() {
    let rig = CallRig::with_plan(ExecutionMode::Mutating, true, true).await;
    let call = rig.start(true).await;
    let drain = rig.fixture.runner.begin_daemon_shutdown().unwrap();
    let start = Instant::now();
    let counts = drain.until(start + BUDGET).await;
    assert!(Instant::now() >= start + BUDGET - Duration::from_millis(500));
    assert_eq!(
        counts,
        Counts {
            handed_back: 1,
            ..Counts::default()
        }
    );
    let answer = call.await.unwrap();
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"], "HANDED_BACK_INTERIM",
        "{answer}"
    );
    assert_eq!(rig.record().state, CallState::Done);
    assert_eq!(rig.fixture.runner.waiting_notices().unwrap().len(), 1);
    let requests = rig.fixture.provider.requests.lock().unwrap();
    let asks: Vec<_> = requests
        .iter()
        .filter(|(_, req)| req["name"] == "tool.yield")
        .map(|(_, req)| &req["arguments"])
        .collect();
    assert_eq!(asks, [&json!({"call_key":KEY,"reason":"daemon_shutdown"})]);
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_keeps_the_outcome_unknown_when_yield_goes_unanswered() {
    let rig = CallRig::with_plan(ExecutionMode::Mutating, true, true).await;
    rig.fixture
        .provider
        .undelivered_tools
        .lock()
        .unwrap()
        .insert(("aft".into(), "tool.yield".into()));
    let call = rig.start(true).await;
    let drain = rig.fixture.runner.begin_daemon_shutdown().unwrap();
    let deadline = Instant::now() + BUDGET;
    assert_eq!(
        drain.until(deadline).await,
        Counts {
            unknown: 1,
            ..Counts::default()
        }
    );
    assert_eq!(Instant::now(), deadline);
    assert_eq!(
        rig.fixture
            .provider
            .undelivered_count
            .load(Ordering::SeqCst),
        1
    );
    assert_eq!(rig.record().state, CallState::Dispatched);
    rig.fixture.runner.shutdown().await.unwrap();
    assert_eq!(rig.status().await["state"], "interrupted");
    assert_eq!(rig.record().state, CallState::Unknown);
    assert!(!call.is_finished());
    call.abort();
}
