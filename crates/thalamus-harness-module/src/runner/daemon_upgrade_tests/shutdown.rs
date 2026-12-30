use super::*;
use crate::runner::shutdown_tools::Counts;
use std::{sync::atomic::Ordering, time::SystemTime};
use subc_client_rs::RouteCloseReason;
use tokio::time::Instant;

const BUDGET: Duration = Duration::from_secs(2);

struct ShutdownLink {
    daemon: tokio::io::DuplexStream,
    replies: tokio::sync::mpsc::Receiver<subc_protocol::Frame>,
    control: tokio::task::JoinHandle<Result<(), crate::Error>>,
    drain: Arc<crate::drain::Drain>,
}

impl ShutdownLink {
    async fn new(rig: Option<&CallRig>, accepting: Option<bool>, budget: Duration) -> Self {
        Self::told(rig, "daemon_shutdown", accepting, budget).await
    }

    async fn told(
        rig: Option<&CallRig>,
        reason: &str,
        accepting: Option<bool>,
        budget: Duration,
    ) -> Self {
        let drain = Arc::new(crate::drain::Drain::default());
        drain.set_takes_reports(true);
        if let Some(rig) = rig {
            drain.set_runner(&rig.fixture.runner);
        }
        let (mut module, mut daemon) = tokio::io::duplex(8192);
        let (tx, replies) = tokio::sync::mpsc::channel(8);
        let control = tokio::spawn({
            let drain = drain.clone();
            async move {
                let (_serving, watch) = tokio::sync::watch::channel(crate::wire::Serving::Starting);
                crate::wire::serve_from(&mut module, &tx, Arc::default(), watch, &drain, None, None)
                    .await
            }
        });
        let mut link = Self {
            daemon,
            replies,
            control,
            drain,
        };
        link.notice(reason, accepting, budget).await;
        link
    }

    async fn notice(&mut self, reason: &str, accepting: Option<bool>, budget: Duration) {
        use subc_protocol::{Flags, Frame, FrameType, Priority};
        let mut notice = json!({
            "op":"module.draining", "reason":reason,
            "deadline_ms": crate::now().0 + budget.as_millis() as u64,
        });
        if let Some(accepting) = accepting {
            notice["accepting"] = json!(accepting);
        }
        let frame = Frame::build(
            FrameType::Push,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            0,
            serde_json::to_vec(&notice).unwrap(),
        )
        .unwrap();
        subc_transport::write_frame(&mut self.daemon, &frame)
            .await
            .unwrap();
        tokio::time::timeout(BUDGET, self.drain.draining())
            .await
            .unwrap();
    }

    async fn expect_ready(&mut self, within: Duration) {
        use subc_protocol::{session::ModuleDrainReady, FrameType};
        let frame = tokio::time::timeout(within, self.replies.recv())
            .await
            .expect("daemon shutdown did not send drain_ready before the expected time")
            .expect("control reader exited before drain_ready");
        assert_eq!(frame.header.ty, FrameType::Request);
        assert_eq!((frame.header.channel, frame.header.epoch), (0, 0));
        assert_ne!(frame.header.corr, 0);
        assert_eq!(
            serde_json::from_slice::<ModuleDrainReady>(&frame.body).unwrap(),
            ModuleDrainReady::Ready {}
        );
    }

    async fn expect_waiting(&mut self, duration: Duration) {
        assert!(
            tokio::time::timeout(duration, self.replies.recv())
                .await
                .is_err(),
            "daemon shutdown sent readiness before the calls settled or their budget ended"
        );
    }

    async fn disconnect(self) {
        drop(self.daemon);
        self.control.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_v2_acknowledges_immediately_without_a_runner() {
    let mut link = ShutdownLink::new(None, Some(true), Duration::from_secs(20)).await;
    link.expect_ready(Duration::from_millis(50)).await;
    link.disconnect().await;
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_v2_acknowledges_after_the_last_running_call_settles() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let mut link = ShutdownLink::new(Some(&rig), Some(true), Duration::from_secs(20)).await;
    // The provider stays reachable past the original daemon drain window (2.5 s).
    link.expect_waiting(Duration::from_secs(4)).await;
    assert_eq!(rig.record().state, CallState::Dispatched);
    rig.release();
    link.expect_ready(Duration::from_millis(50)).await;
    assert_eq!(rig.record().state, CallState::Done);
    assert_eq!(call.await.unwrap()["result"]["outcome"], "completed");
    link.disconnect().await;
    rig.fixture.runner.shutdown().await.unwrap();
    assert_eq!(rig.record().outcome.unwrap()["outcome"], "completed");
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_v2_leaves_time_for_the_full_yield_window_before_readiness() {
    let rig = CallRig::with_plan(ExecutionMode::Mutating, true, true).await;
    let call = rig.start(true).await;
    *rig.fixture.provider.yield_delay.lock().unwrap() = Duration::from_millis(4_900);

    let mut link = ShutdownLink::new(Some(&rig), Some(true), Duration::from_secs(20)).await;
    // Keep the natural completion window, then ask around 6.5 s: 12 s until unknown
    // results have to go out, less 5 s for the provider and 500 ms for its result.
    link.expect_waiting(Duration::from_millis(6_300)).await;
    assert!(!rig
        .fixture
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(_, req)| req["name"] == "tool.yield"));
    link.expect_ready(Duration::from_millis(5_400)).await;
    assert_eq!(rig.record().state, CallState::Done);
    let answer = call.await.unwrap();
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"],
        "HANDED_BACK_INTERIM"
    );
    assert_eq!(rig.sent_keys(), [KEY]);
    link.disconnect().await;
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_v2_limits_the_wait_for_a_host_to_journal_route_loss() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let mut link = ShutdownLink::new(Some(&rig), Some(true), Duration::from_secs(20)).await;
    rig.errors([route_ended()]);
    rig.release();
    link.expect_waiting(Duration::from_millis(11_800)).await;
    assert_eq!(rig.record().state, CallState::Dispatched);
    let answer = tokio::time::timeout(Duration::from_millis(400), call)
        .await
        .expect("the host must receive an answer even if the provider route was lost")
        .unwrap();
    assert_eq!(answer["result"], json!(route_ended()));
    assert_eq!(rig.record().state, CallState::Done);

    // The host never journals the answer. Wait until the readiness ceiling but
    // don't keep the daemon waiting longer for a journal entry that won't arrive.
    link.expect_waiting(Duration::from_millis(1_800)).await;
    link.expect_ready(Duration::from_millis(400)).await;
    link.disconnect().await;
    rig.fixture.runner.shutdown().await.unwrap();
    assert_eq!(rig.status().await["state"], "interrupted");
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_v2_journals_an_unknown_answer_before_readiness() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let mut link = ShutdownLink::new(Some(&rig), Some(true), Duration::from_secs(20)).await;
    link.expect_waiting(Duration::from_millis(11_800)).await;
    assert_eq!(rig.record().state, CallState::Dispatched);
    let answer = tokio::time::timeout(Duration::from_millis(400), call)
        .await
        .expect("the host must receive the unknown result without waiting for EOF")
        .unwrap();
    assert_eq!(answer["result"], json!(route_ended()));
    assert_eq!(rig.record().state, CallState::Done);
    link.expect_waiting(Duration::from_millis(100)).await;

    rig.fixture
        .host
        .push(json!({"id":"reply","type":"assistant",
        "time":{"created":2000,"completed":2000},"finish":"tool-calls",
        "content":[{"type":"tool","id":"call","name":"bash","state":{
            "status":"error","input":{},"error":WARNING
        }}]}));
    rig.fixture.observe(&rig.reference).await;
    assert_eq!(rig.record().state, CallState::Tombstone);
    link.expect_ready(Duration::from_millis(100)).await;
    link.disconnect().await;
    rig.fixture.runner.shutdown().await.unwrap();
    assert!(rig
        .fixture
        .runner
        .waits_for_restart(&rig.reference)
        .unwrap());
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_v2_without_a_budget_leaves_the_call_to_the_cut() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let mut link = ShutdownLink::new(Some(&rig), Some(true), Duration::ZERO).await;
    link.expect_ready(Duration::from_millis(50)).await;
    assert_eq!(rig.record().state, CallState::Dispatched);
    assert!(!call.is_finished());
    link.disconnect().await;
    rig.fixture.runner.shutdown().await.unwrap();
    assert_eq!(rig.record().state, CallState::Unknown);
    assert_eq!(rig.status().await["reason"], "runner_shutdown");
    call.abort();
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_v1_still_fences_and_settles_without_sending_readiness() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let mut link = ShutdownLink::new(Some(&rig), None, BUDGET).await;
    assert!(rig.fixture.runner.daemon_shutdown_fenced());
    assert!(!link.drain.notice().unwrap().accepting_shutdown());
    rig.release();
    assert_eq!(call.await.unwrap()["result"]["outcome"], "completed");
    assert_eq!(rig.record().state, CallState::Done);
    link.expect_waiting(BUDGET).await;
    link.disconnect().await;
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_notice_refuses_new_plan_tools_as_not_run() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let drain = crate::drain::Drain::default();
    drain.set_runner(&rig.fixture.runner);
    drain.on_draining(crate::drain::Notice {
        reason: RouteCloseReason::DaemonShutdown,
        deadline: SystemTime::now() + BUDGET,
        accepting: false,
    });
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
    let drain = rig.fixture.runner.begin_daemon_shutdown(false).unwrap();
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
    let settle = rig.fixture.runner.begin_daemon_shutdown(false).unwrap();
    rig.release();
    assert_eq!(call.await.unwrap()["result"]["outcome"], "completed");
    assert_eq!(settle.until(Instant::now() + BUDGET).await.finished, 1);
    rig.fixture.runner.shutdown().await.unwrap();
    assert_eq!(rig.status().await["state"], "interrupted");
    assert_eq!(rig.record().outcome.unwrap()["outcome"], "completed");
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_shutdown_hands_back_an_eligible_call_immediately_on_a_short_deadline() {
    let rig = CallRig::with_plan(ExecutionMode::Mutating, true, true).await;
    let call = rig.start(true).await;
    let drain = rig.fixture.runner.begin_daemon_shutdown(false).unwrap();
    let counts = tokio::time::timeout(
        Duration::from_millis(50),
        drain.until(Instant::now() + BUDGET),
    )
    .await
    .expect("a short notice must ask for hand-back immediately");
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
    let drain = rig.fixture.runner.begin_daemon_shutdown(false).unwrap();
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

/// The rows of the next report of what the restart waits for.
async fn waiting_for(link: &mut ShutdownLink) -> Value {
    let frame = tokio::time::timeout(BUDGET, link.replies.recv())
        .await
        .expect("no report came")
        .unwrap();
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body["op"], "module.drain_waiting", "{body}");
    body["waiting"].clone()
}

#[tokio::test]
async fn a_restart_that_nothing_waits_for_goes_on_at_once() {
    let mut link = ShutdownLink::told(None, "restart", Some(true), Duration::from_secs(600)).await;
    link.expect_ready(BUDGET).await;
    link.disconnect().await;

    // The calls of a program that goes on without the module aren't waited for, and stay as
    // they are.
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let call = rig.start(true).await;
    let mut link =
        ShutdownLink::told(Some(&rig), "restart", Some(true), Duration::from_secs(600)).await;
    link.expect_ready(BUDGET).await;
    assert_eq!(rig.record().state, CallState::Dispatched);
    rig.release();
    assert_eq!(call.await.unwrap()["result"]["outcome"], "completed");
    link.disconnect().await;
}

#[tokio::test]
async fn a_restart_waits_for_a_command_and_then_until_the_next_step_is_held() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    rig.fixture
        .host
        .ends_with_module
        .store(true, Ordering::SeqCst);
    let call = rig.start(true).await;
    let mut link =
        ShutdownLink::told(Some(&rig), "restart", Some(true), Duration::from_secs(600)).await;
    let rows = waiting_for(&mut link).await;
    assert_eq!(rows.as_array().unwrap().len(), 1, "{rows}");
    assert_eq!(
        (&rows[0]["kind"], &rows[0]["phase"]),
        (&json!("worker"), &json!("tool"))
    );
    rig.release();
    assert_eq!(call.await.unwrap()["result"]["outcome"], "completed");
    let rows = waiting_for(&mut link).await;
    assert_eq!(rows[0]["phase"], "answer", "{rows}");
    let (runner, reference) = (rig.fixture.runner.clone(), rig.reference.clone());
    let held = tokio::spawn(async move { runner.hold_before_restart(&reference).await });
    link.expect_ready(BUDGET).await;
    assert!(!held.is_finished());
    assert_eq!(rig.sent_keys(), [KEY], "the command ran once");
    link.disconnect().await;
}

#[tokio::test(start_paused = true)]
async fn restart_now_hands_a_running_command_back() {
    let rig = CallRig::with_plan(ExecutionMode::Mutating, true, true).await;
    rig.fixture
        .host
        .ends_with_module
        .store(true, Ordering::SeqCst);
    let call = rig.start(true).await;
    let mut link =
        ShutdownLink::told(Some(&rig), "restart", Some(true), Duration::from_secs(600)).await;
    waiting_for(&mut link).await;
    link.expect_waiting(Duration::from_secs(60)).await;
    assert_eq!(rig.record().state, CallState::Dispatched);
    link.notice("restart", None, Duration::from_secs(5)).await;
    let answer = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the command wasn't handed back")
        .unwrap();
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"],
        "HANDED_BACK_INTERIM"
    );
    assert_eq!(rig.sent_keys(), [KEY]);
    link.disconnect().await;
}
