use crate::bridge::shim_v4::Transport;
use crate::head_tools::{HeadTools, ToolOp};
use crate::native_tools::{NoticeTarget, Outcome};
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::store::tool_call_records::CallState;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::manifest::ExecutionMode;
use tokio::sync::Semaphore;

#[path = "daemon_upgrade_tests/shutdown.rs"]
mod shutdown;

const KEY: &str = "reply/call";
const WARNING: &str = "this call may have run; check its effects before repeating it";

pub(crate) struct CallRig {
    pub(crate) fixture: Fixture,
    tools: Arc<HeadTools>,
    pub(crate) reference: String,
    session: String,
    run: String,
    gate: Arc<Semaphore>,
}

impl CallRig {
    pub(crate) async fn new(mode: ExecutionMode, late_results: bool) -> Self {
        Self::with_plan(mode, late_results, false).await
    }

    async fn with_plan(mode: ExecutionMode, late_results: bool, yielding: bool) -> Self {
        let fixture = fixture();
        let provider = &fixture.provider;
        *provider.execution_modes.lock().unwrap() = vec![("aft".into(), "bash".into(), mode)];
        if late_results {
            provider.late_results.lock().unwrap().insert("aft".into());
        }
        provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content":[{"type":"text", "text":"DIRECT RESULT"}]}),
        );
        let gate = if yielding {
            crate::runner::tests_call_yield::waiting_bash(provider)
        } else {
            let gate = Arc::new(Semaphore::new(0));
            *provider.tool_gate.lock().unwrap() = Some(gate.clone());
            gate
        };
        let reference = owner().session_ref().unwrap();
        let mut send = crate::runner::tests::send("use the test tool", "upgrade-run");
        let plan = crate::runner::tests::worker_plan();
        send["plan"] = if yielding {
            crate::runner::tests_call_yield::yielding(plan)
        } else {
            plan
        };
        let sent = fixture.call(&owner(), "session.send", send).await.unwrap();
        fixture.handover_finished(&reference).await;
        fixture.observe(&reference).await;
        let run = sent["run_id"].as_str().unwrap().to_owned();
        let session = fixture.host.only();
        let transport = Arc::new(Transport::default());
        transport.set_ingest(fixture.runner.clone());
        let tools = HeadTools::new(
            fixture.runner.clone(),
            transport,
            fixture.ledger.clone(),
            Some(fixture.host.clone()),
        );
        Self {
            fixture,
            tools,
            reference,
            session,
            run,
            gate,
        }
    }

    pub(crate) async fn start(&self, keyed: bool) -> tokio::task::JoinHandle<Value> {
        let tools = self.tools.clone();
        let reference = self.reference.clone();
        let session = self.session.clone();
        let target = NoticeTarget::Host(self.fixture.host.clone(), reference.clone());
        let mut call = json!({"call_id":"call", "tool":"bash", "args":{}});
        if keyed {
            call["call_key"] = json!(KEY);
        }
        let task = tokio::spawn(async move {
            let mut op = ToolOp::Execute;
            loop {
                let reply = tools
                    .call(target.clone(), &reference, &session, op, &call)
                    .await
                    .unwrap();
                if reply["pending"] != true {
                    return reply;
                }
                op = ToolOp::Wait;
            }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while self.sent_keys().is_empty() {
                self.fixture.provider.requests_wake.notified().await;
            }
        })
        .await
        .expect("the first dispatch did not reach the route");
        task
    }

    pub(crate) fn sent_keys(&self) -> Vec<String> {
        self.fixture
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "bash")
            .map(|(_, body)| body["call_key"].as_str().unwrap().to_owned())
            .collect()
    }

    fn dispatch_routes(&self) -> usize {
        self.fixture
            .provider
            .opened
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, session, _)| module == "aft" && session.is_some())
            .count()
    }

    fn errors(&self, errors: impl IntoIterator<Item = Outcome>) {
        self.fixture
            .provider
            .tool_errors
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), errors.into_iter().collect());
    }

    fn release(&self) {
        self.gate.add_permits(1);
    }

    async fn status(&self) -> Value {
        self.fixture
            .call(&owner(), "run.status", json!({"run_id":self.run}))
            .await
            .unwrap()
    }

    fn record(&self) -> crate::runner::store::tool_call_records::ToolCallRecord {
        self.fixture
            .runner
            .tool_call_record(&self.reference, KEY)
            .unwrap()
            .unwrap()
    }

    async fn cut(&self, waiter: &tokio::task::JoinHandle<Value>) {
        self.fixture.runner.daemon_upgrade.raise();
        self.cut_route(waiter).await;
    }

    pub(crate) async fn cut_route(&self, waiter: &tokio::task::JoinHandle<Value>) {
        self.errors([route_ended()]);
        self.release();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let status = self.status().await;
                assert_eq!(status["state"], "active", "{status}");
                if let Some(held) = status["held_calls"]
                    .as_array()
                    .and_then(|calls| calls.first())
                {
                    assert_eq!(held["call_key"], KEY, "{held}");
                    assert_eq!(held["reason"], "daemon_upgrade", "{held}");
                    break;
                }
                assert!(
                    !waiter.is_finished(),
                    "the tool settled during daemon upgrade"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("run.status did not list the cut-off call");
        let record = self.record();
        assert_eq!(record.state, CallState::Dispatched);
        assert!(record.outcome.is_none());
        assert!(!waiter.is_finished());
        assert_eq!(self.sent_keys(), [KEY]);
    }

    pub(crate) fn publish_reply(&self) {
        self.fixture
            .provider
            .withdraw_replies
            .lock()
            .unwrap()
            .insert(
                "aft".into(),
                [Ok(json!({"answer":"already_started"}))].into(),
            );
        crate::runner::tests_call_yield::finish(&self.fixture.provider, KEY, "RETAINED RESULT");
    }
}

fn route_ended() -> Outcome {
    Outcome::unknown("provider_route_closed", json!({"cause": "route_closed"}))
}

fn reloading() -> Outcome {
    Outcome::ProviderError {
        code: "module_reloading".into(),
        message: "reloading".into(),
        detail: Value::Null,
    }
}

async fn answer(task: tokio::task::JoinHandle<Value>) -> Value {
    tokio::time::timeout(Duration::from_secs(12), task)
        .await
        .expect("tool did not settle")
        .unwrap()["result"]
        .clone()
}

#[tokio::test(start_paused = true)]
async fn daemon_upgrade_takes_up_a_mutating_call_from_the_late_feed() {
    let rig = CallRig::new(ExecutionMode::Mutating, true).await;
    let waiter = rig.start(true).await;
    rig.cut(&waiter).await;
    rig.publish_reply();
    rig.fixture.runner.daemon_upgrade.clear();
    let result = answer(waiter).await;
    assert_eq!(result["outcome"], "completed", "{result}");
    assert_eq!(result["result"]["content"][0]["text"], "RETAINED RESULT");
    assert_eq!(rig.record().outcome, Some(result));
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_upgrade_closes_an_unanswerable_call_and_the_turn_continues() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let waiter = rig.start(true).await;
    rig.cut(&waiter).await;
    rig.fixture
        .provider
        .withdraw_replies
        .lock()
        .unwrap()
        .insert(
            "aft".into(),
            [Ok(json!({"answer":"already_started"}))].into(),
        );
    rig.fixture.runner.daemon_upgrade.clear();
    let result = answer(waiter).await;
    assert_eq!(result["outcome"], "outcome_unknown", "{result}");
    assert_eq!(result["detail"]["cause"], "daemon_upgrade");
    assert_eq!(result["message"], WARNING);
    assert_eq!(rig.record().outcome, Some(result));
    assert_eq!(rig.sent_keys(), [KEY]);
    let status = rig.status().await;
    assert_eq!(status["state"], "active", "{status}");
    assert!(status["held_calls"].as_array().is_none_or(Vec::is_empty));
    // The stand-in can now publish the answer of the next model step in the same run.
    rig.fixture
        .host
        .answer(&rig.session, "continued after unknown tool outcome");
    rig.fixture.observe(&rig.reference).await;
    assert_eq!(rig.status().await["state"], "completed");
}

#[tokio::test(start_paused = true)]
async fn a_daemon_upgrade_that_never_clears_releases_the_tool_waiter() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let waiter = rig.start(true).await;
    rig.cut(&waiter).await;
    let reply = tokio::time::timeout(Duration::from_secs(121), waiter)
        .await
        .expect("the tool outlived its deadline while waiting for reconnect")
        .unwrap();
    assert_eq!(reply["result"]["outcome"], "outcome_unknown", "{reply}");
    assert_eq!(reply["result"]["detail"]["cause"], "daemon_upgrade");
    assert_eq!(rig.sent_keys(), [KEY]);
    let status = rig.status().await;
    assert_eq!(status["state"], "active", "{status}");
    assert!(status["held_calls"].as_array().is_none_or(Vec::is_empty));
}

#[tokio::test(start_paused = true)]
async fn daemon_upgrade_takes_up_a_pure_call_under_a_fresh_key() {
    let rig = CallRig::new(ExecutionMode::Pure, true).await;
    let waiter = rig.start(true).await;
    rig.cut(&waiter).await;
    let incarnation = rig.record().incarnation;
    rig.fixture.runner.daemon_upgrade.clear();
    let result = answer(waiter).await;
    assert_eq!(result["outcome"], "completed", "{result}");
    assert_eq!(rig.sent_keys(), [KEY, "reply/call#rerun-1"]);
    let record = rig.record();
    assert_eq!(record.incarnation, incarnation);
    assert_eq!(record.dispatches, 2);
    assert_eq!(record.outcome, Some(result));
}

#[tokio::test(start_paused = true)]
async fn daemon_upgrade_prefers_a_kept_withdrawal_reply_without_a_late_feed() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let waiter = rig.start(true).await;
    rig.cut(&waiter).await;
    rig.fixture
        .provider
        .withdraw_replies
        .lock()
        .unwrap()
        .insert(
            "aft".into(),
            [Ok(json!({"answer":"completed", "result_retained":true,
          "result":{"content":[{"type":"text","text":"WITHDRAWAL RESULT"}]}}))]
            .into(),
        );
    rig.fixture.runner.daemon_upgrade.clear();
    let result = answer(waiter).await;
    assert_eq!(result["outcome"], "completed", "{result}");
    assert_eq!(result["result"]["content"][0]["text"], "WITHDRAWAL RESULT");
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn daemon_upgrade_does_not_claim_custody_of_a_call_without_a_key() {
    let rig = CallRig::new(ExecutionMode::Mutating, true).await;
    let waiter = rig.start(false).await;
    rig.fixture.runner.daemon_upgrade.raise();
    rig.errors([route_ended()]);
    rig.release();
    let result = answer(waiter).await;
    assert_eq!(result["outcome"], "outcome_unknown");
    assert_eq!(result["detail"]["cause"], "daemon_upgrade");
    assert_eq!(result["message"], WARNING);
    assert_eq!(rig.sent_keys(), ["call"]);
    assert!(rig.status().await["held_calls"]
        .as_array()
        .is_none_or(Vec::is_empty));
}

#[tokio::test(start_paused = true)]
async fn daemon_upgrade_recovers_an_old_route_error_polled_after_the_clear() {
    let rig = CallRig::new(ExecutionMode::Mutating, false).await;
    let waiter = rig.start(true).await;
    rig.fixture.runner.daemon_upgrade.raise();
    rig.errors([route_ended()]);
    rig.fixture.runner.daemon_upgrade.clear();
    rig.release();
    let result = answer(waiter).await;
    assert_eq!(result["outcome"], "outcome_unknown");
    assert_eq!(result["detail"]["cause"], "daemon_upgrade", "{result}");
    assert_eq!(result["message"], WARNING);
    assert_eq!(rig.sent_keys(), [KEY]);
}

#[tokio::test(start_paused = true)]
async fn refused_module_reloading_on_an_open_route_retries_once_under_the_same_key() {
    for (errors, expected) in [
        (vec![reloading()], "completed"),
        (vec![reloading(); 2], "provider_error"),
    ] {
        let rig = CallRig::new(ExecutionMode::Mutating, false).await;
        let waiter = rig.start(true).await;
        let routes = rig.dispatch_routes();
        rig.errors(errors);
        rig.release();
        let result = answer(waiter).await;
        assert_eq!(result["outcome"], expected, "{result}");
        if expected == "provider_error" {
            assert_eq!(result["code"], "module_reloading", "{result}");
        }
        assert_eq!(rig.sent_keys(), [KEY, KEY]);
        assert_eq!(rig.dispatch_routes(), routes + 1);
        assert_eq!(rig.record().dispatches, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn unannounced_daemon_route_close_keeps_the_normal_unknown_outcome() {
    let rig = CallRig::new(ExecutionMode::Mutating, true).await;
    let waiter = rig.start(true).await;
    rig.errors([route_ended()]);
    rig.release();
    assert_eq!(
        answer(waiter).await,
        json!({"outcome":"outcome_unknown", "code":"provider_route_closed",
            "detail":{"cause":"route_closed"}, "message": WARNING})
    );
    assert_eq!(rig.record().state, CallState::Done);
    assert_eq!(rig.sent_keys(), [KEY]);
}
