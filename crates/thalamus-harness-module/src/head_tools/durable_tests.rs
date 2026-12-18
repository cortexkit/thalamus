use crate::bridge::shim_v4::Transport;
use crate::head_tools::durable::await_late;
use crate::head_tools::durable::RecordLog;
use crate::head_tools::durable::Recovery;
use crate::head_tools::durable::*;
use crate::head_tools::HeadTools;
use crate::head_tools::ToolOp;
use crate::management::SessionScope;
use crate::management::SharedLedger;
use crate::native_tools::CallLog;
use crate::native_tools::HandedBack;
use crate::native_tools::NoticeTarget;
use crate::native_tools::Outcome;
use crate::runner::plan::{HeadPlan, HeadPlanSource};
use crate::runner::store::tool_call_records::CallState;
use crate::runner::store::tool_call_records::ToolCallRecord;
use crate::runner::test_fakes::{FakeProvider, ProviderHandle};
use crate::runner::Runner;
use crate::RunnerAssembly;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::manifest::ExecutionMode;
use tokio::sync::watch;
use tokio::time::Instant;

const SESSION: &str = "outcome-commit-session";
const KEY: &str = "message/call";

struct Source;

#[async_trait::async_trait]
impl HeadPlanSource for Source {
    async fn plan(
        &self,
        _request: &crate::pi_head::OpenRequest,
    ) -> Result<HeadPlan, crate::runner::Refusal> {
        let plan = crate::pi_head::open::tests::head_plan(false, false, false);
        Ok(HeadPlan {
            plan: plan.as_object().unwrap().clone(),
            scope: SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "core".into(),
                },
                scope_ref: "outcome-commit-test".into(),
                epoch: 1,
                project_id: None,
            },
        })
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    store: Arc<cortexkit_store::SqliteStore>,
    runner: Arc<Runner>,
    ledger: SharedLedger,
    host: Arc<dyn crate::runner::host::Host>,
    transport: Arc<Transport>,
    provider: Arc<FakeProvider>,
    reference: String,
    session_key: String,
}

impl Fixture {
    async fn new(mode: ExecutionMode) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
        let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
        *provider.execution_modes.lock().unwrap() = vec![("aft".into(), "bash".into(), mode)];
        provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "provider outcome"}]}),
        );
        let runner = Runner::pi_heads_with(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger.clone(),
            host.clone(),
            Some(Arc::new(ProviderHandle(provider.clone()))),
        )
        .unwrap();
        let request = serde_json::from_value(json!({
            "session_id": SESSION, "session_file": "/unused/session.jsonl",
            "cwd": "/project", "pi_version": "1.4.0",
            "model": {"provider": "test", "id": "test-model", "context_window": 1000,
                "max_output_tokens": 200}
        }))
        .unwrap();
        let (reference, _) = runner.open_pi_head(&host, &Source, &request).await.unwrap();
        let session_key = runner.session(&reference).unwrap().unwrap().key;
        let transport = Arc::new(Transport::default());
        transport.set_ingest(runner.clone());
        Self {
            _dir: dir,
            store,
            runner,
            ledger,
            host,
            transport,
            provider,
            reference,
            session_key,
        }
    }

    fn tools(&self) -> Arc<HeadTools> {
        HeadTools::new(
            self.runner.clone(),
            self.transport.clone(),
            self.ledger.clone(),
            Some(self.host.clone()),
        )
    }

    async fn call(&self, tools: &Arc<HeadTools>, op: ToolOp) -> Value {
        tools
            .call(
                NoticeTarget::Host(self.host.clone(), self.session_key.clone()),
                &self.reference,
                SESSION,
                op,
                &json!({"call_id": "call", "call_key": KEY, "tool": "bash",
                    "args": {"command": "echo example"}}),
            )
            .await
            .unwrap()
    }

    fn record(&self) -> ToolCallRecord {
        self.runner
            .tool_call_record(&self.reference, KEY)
            .unwrap()
            .unwrap()
    }

    fn sent_keys(&self) -> Vec<String> {
        self.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "bash")
            .map(|(_, body)| body["call_key"].as_str().unwrap().to_owned())
            .collect()
    }

    fn reject_outcome(&self) {
        self.store
            .with_conn_fenced(|tx| {
                tx.execute_batch(
            "CREATE TRIGGER reject_outcome BEFORE UPDATE ON harness_runner_tool_call \
             WHEN NEW.state='done' BEGIN SELECT RAISE(ABORT,'injected outcome commit failure'); END"
        )
            })
            .unwrap();
    }

    fn allow_outcome(&self) {
        self.store
            .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_outcome"))
            .unwrap();
    }

    fn assert_completed(&self, answer: &Value, dispatches: u64) {
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        assert_eq!(
            answer["result"]["result"]["content"][0]["text"],
            "provider outcome"
        );
        let record = self.record();
        assert_eq!(
            (record.state, record.dispatches),
            (CallState::Done, dispatches)
        );
        assert_eq!(record.outcome.as_ref(), Some(&answer["result"]));
    }

    // A separate runtime owns every task of the earlier module instance. Dropping
    // it after a pending reply loses the in-memory outcome and its commit retry.
    fn stop_with_uncommitted_outcome(&self) {
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .start_paused(true)
                        .build()
                        .unwrap();
                    runtime.block_on(async {
                        let tools = self.tools();
                        let call = tokio::time::timeout(
                            Duration::from_millis(1),
                            self.call(&tools, ToolOp::Execute),
                        )
                        .await;
                        assert!(call.is_err() || call.unwrap() == json!({"pending": true}));
                        assert_eq!(self.record().state, CallState::Dispatched);
                        assert_eq!(self.sent_keys(), vec![KEY]);
                    });
                    drop(runtime);
                })
                .join()
                .unwrap();
        });
    }
}

#[tokio::test]
async fn resume_logs_inherited_held_and_unanswered_calls_by_provider() {
    let f = Fixture::new(ExecutionMode::Mutating).await;
    f.call(&f.tools(), ToolOp::Execute).await;
    let template = f.record();
    for (key, state) in [
        ("inherited-held", CallState::Held),
        ("inherited-dispatched", CallState::Dispatched),
    ] {
        let mut record = template.clone();
        record.call_key = key.into();
        record.provider_key = key.into();
        record.state = state;
        record.outcome = None;
        assert!(f.runner.record_tool_call(&f.reference, &record).unwrap());
        if state == CallState::Held {
            assert!(f
                .runner
                .tool_call_held(&f.reference, key, &record.incarnation, record.dispatches)
                .unwrap());
        }
    }
    let log = crate::native_tools::test_log::Log::default();
    let _guard = log.enter();
    let _restarted = f.tools();
    let events = log.events("plan tool calls inherited from an earlier module instance");
    assert_eq!(events.len(), 1, "{events:?}");
    let providers: Value = serde_json::from_str(events[0]["providers"].as_str().unwrap()).unwrap();
    assert_eq!(
        providers,
        json!({"aft":{"held":1,"dispatched_unanswered":1}})
    );
}

#[tokio::test(start_paused = true)]
async fn a_resumed_call_logs_a_missing_scope_or_source() {
    let f = Fixture::new(ExecutionMode::Mutating).await;
    f.call(&f.tools(), ToolOp::Execute).await;
    let mut template = f.record();
    template.state = CallState::Held;
    let log = crate::native_tools::test_log::Log::default();
    let _guard = log.enter();
    for (reference, scope, reason) in [
        (f.reference.clone(), "{}".to_owned(), "missing_scope"),
        (
            "unavailable-session".to_owned(),
            template.scope.clone(),
            "missing_source",
        ),
    ] {
        let mut record = template.clone();
        record.scope = scope;
        let (settled, _answer) = watch::channel(None);
        assert!(tokio::time::timeout(
            Duration::from_millis(1),
            await_late(
                f.runner.clone(),
                f.ledger.clone(),
                crate::MODULE_ID,
                reference.clone(),
                record,
                settled,
                Recovery::Restart,
                f.tools().notice_target(&reference),
            )
        )
        .await
        .is_err());
        let events =
            log.events("an inherited call cannot attach to its provider's late-results feed");
        let event = events
            .last()
            .expect("the missing attachment must be visible");
        assert_eq!(event["session"], reference);
        assert_eq!(event["provider"], "aft");
        assert_eq!(event["reason"], reason);
    }
    assert_eq!(
        log.events("an inherited call cannot attach to its provider's late-results feed")
            .len(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn yielded_outcome_retries_the_paired_write_before_answering() {
    let f = Fixture::new(ExecutionMode::Mutating).await;
    let tools = f.tools();
    f.call(&tools, ToolOp::Execute).await;
    let mut record = f.record();
    let key = "message/yielded";
    record.call_key = key.into();
    record.provider_key = key.into();
    record.state = CallState::Dispatched;
    record.outcome = None;
    assert!(f.runner.record_tool_call(&f.reference, &record).unwrap());
    f.store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER reject_yield BEFORE INSERT ON harness_runner_yielded_call \
         BEGIN SELECT RAISE(ABORT,'injected yielded notice commit failure'); END",
            )
        })
        .unwrap();

    let handed_back = HandedBack {
        call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(crate::MODULE_ID, key),
        provider: record.provider,
        scope: serde_json::from_str(&record.scope).unwrap(),
        tool: record.tool,
    };
    let log = RecordLog {
        runner: f.runner.clone(),
        reference: f.reference.clone(),
        key: key.into(),
        incarnation: record.incarnation,
        dispatches: record.dispatches,
        deadline: Instant::now() + Duration::from_secs(3),
        handed_back: Default::default(),
    };
    let interim = Outcome::Completed {
        result: json!({"content": []}),
    };
    let (started, writing) = tokio::sync::oneshot::channel();
    let commit = tokio::spawn(async move {
        let _ = started.send(());
        log.yielded(&handed_back, &interim.into()).await
    });
    writing.await.unwrap();
    assert!(
        !commit.is_finished(),
        "the failed write must not expose the interim answer"
    );
    assert_eq!(
        f.runner
            .tool_call_record(&f.reference, key)
            .unwrap()
            .unwrap()
            .state,
        CallState::Dispatched
    );
    assert!(f.runner.waiting_notices().unwrap().is_empty());
    f.store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_yield"))
        .unwrap();
    assert!(commit.await.unwrap().is_some());

    drop(tools);
    let _restarted = f.tools();
    let owed = f.runner.waiting_notices().unwrap();
    assert_eq!(
        owed.len(),
        1,
        "restart must find the notice even before the final result arrives"
    );
    assert_eq!(owed[0].call_key, key);
    assert_eq!(
        f.runner
            .tool_call_record(&f.reference, key)
            .unwrap()
            .unwrap()
            .state,
        CallState::Done
    );
}

#[tokio::test(start_paused = true)]
async fn failed_outcome_commit_stays_pending_until_retry_commits() {
    let f = Fixture::new(ExecutionMode::Mutating).await;
    f.reject_outcome();
    let tools = f.tools();
    let call =
        tokio::time::timeout(Duration::from_millis(1), f.call(&tools, ToolOp::Execute)).await;
    assert!(call.is_err() || call.unwrap() == json!({"pending": true}));
    assert_eq!(f.record().state, CallState::Dispatched);
    assert!(f.record().outcome.is_none());
    assert_eq!(f.sent_keys(), vec![KEY]);
    f.allow_outcome();
    let answer = f.call(&tools, ToolOp::Wait).await;
    f.assert_completed(&answer, 1);
    assert_eq!(f.call(&f.tools(), ToolOp::Execute).await, answer);
    assert_eq!(f.sent_keys(), vec![KEY]);
}

#[tokio::test(start_paused = true)]
async fn a_permanently_failing_outcome_write_returns_the_in_memory_answer() {
    let f = Fixture::new(ExecutionMode::Mutating).await;
    f.reject_outcome();
    let tools = f.tools();
    let answer = tokio::time::timeout(Duration::from_secs(1), async {
        let mut op = ToolOp::Execute;
        loop {
            let reply = f.call(&tools, op).await;
            if reply["pending"] != true {
                break reply;
            }
            op = ToolOp::Wait;
        }
    })
    .await
    .expect("the call kept waiting for its failed outcome write");
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"],
        "provider outcome"
    );
    assert_eq!(f.record().state, CallState::Dispatched);
    assert_eq!(f.call(&tools, ToolOp::Wait).await, answer);
    assert_eq!(f.sent_keys(), [KEY]);
}

struct ObserveNotice(tokio::sync::mpsc::UnboundedSender<crate::native_tools::ProviderNotice>);

#[async_trait::async_trait]
impl crate::native_tools::NoticeSender for ObserveNotice {
    async fn send(&self, _: &str, notice: &crate::native_tools::ProviderNotice) -> bool {
        self.0.send(notice.clone()).is_ok()
    }
}

#[tokio::test(start_paused = true)]
async fn an_acknowledged_late_entry_survives_the_unknown_write_and_reaches_the_session() {
    use cortexkit_role_tool_provider::late_results::LateEntry;

    let f = Fixture::new(ExecutionMode::Mutating).await;
    f.provider.late_results.lock().unwrap().insert("aft".into());
    let lost_reply = serde_json::from_value(
        json!({"outcome":"outcome_unknown", "code":"provider_route_closed"}),
    )
    .unwrap();
    f.provider
        .tool_errors
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), [lost_reply].into());
    let scope = f
        .runner
        .session(&f.reference)
        .unwrap()
        .unwrap()
        .launch
        .scope
        .unwrap();
    let subc_protocol::Principal::Reserved { module_id } = scope.owner else {
        panic!("expected a reserved owner");
    };
    let entry = LateEntry::new(
        "result",
        format!("reserved:{module_id}"),
        scope.scope_ref,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        KEY,
        "precommitted",
        100,
    )
    .with_result(json!({"content":[{"type":"text", "text":"ACKNOWLEDGED RESULT"}]}));
    // The feed stores the page before acknowledging it. The provider need not send
    // the entry again: the only copy left is the one in the ledger.
    f.ledger
        .lock()
        .unwrap()
        .store_late_page(
            "aft",
            &[("precommitted".into(), KEY.into(), json!(entry).to_string())],
            "null",
            crate::now().0,
        )
        .unwrap();
    let tools = f.tools();
    let (sent, mut notices) = tokio::sync::mpsc::unbounded_channel();
    let target = NoticeTarget::Runner(Arc::new(ObserveNotice(sent)));
    let call =
        json!({"call_id":"call", "call_key":KEY, "tool":"bash", "args":{"command":"echo example"}});
    let mut op = ToolOp::Execute;
    let answer = loop {
        let answer = tools
            .keyed_call(
                target.clone(),
                &f.reference,
                SESSION,
                op,
                "call",
                KEY,
                &call,
                None,
            )
            .await
            .unwrap();
        if answer["pending"] != true {
            break answer;
        }
        op = ToolOp::Wait;
    };
    assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
    assert_eq!(f.record().state, CallState::Done);
    assert!(f.runner.open_tool_calls().unwrap().is_empty());
    assert!(f.runner.waiting_notices().unwrap().is_empty());
    let notice = tokio::time::timeout(Duration::from_secs(1), notices.recv())
        .await
        .expect("the acknowledged late result did not reach the session")
        .unwrap();
    assert!(
        notice.text.contains("ACKNOWLEDGED RESULT"),
        "{}",
        notice.text
    );
    assert_eq!(f.call(&tools, ToolOp::Wait).await, answer);
    assert!(notices.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn failed_outcome_commit_then_stop_never_redispatches_mutating_call() {
    let f = Fixture::new(ExecutionMode::Mutating).await;
    f.reject_outcome();
    f.stop_with_uncommitted_outcome();
    f.allow_outcome();
    f.runner
        .set_tool_call_deadline_for_test(&f.reference, KEY, 0);
    // Recovery uses the original mode even if the provider changes its catalog.
    *f.provider.execution_modes.lock().unwrap() =
        vec![("aft".into(), "bash".into(), ExecutionMode::Pure)];
    let answer = f.call(&f.tools(), ToolOp::Execute).await;
    assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
    assert_eq!(answer["result"]["message"], LOST);
    assert_eq!(
        (f.record().state, f.record().dispatches),
        (CallState::Unknown, 1)
    );
    assert_eq!(f.call(&f.tools(), ToolOp::Execute).await, answer);
    assert_eq!(f.sent_keys(), vec![KEY]);
}

#[tokio::test(start_paused = true)]
async fn failed_outcome_commit_then_stop_reruns_read_only_and_commits_before_answer() {
    let f = Fixture::new(ExecutionMode::Pure).await;
    f.reject_outcome();
    f.stop_with_uncommitted_outcome();
    let tools = f.tools();
    let call =
        tokio::time::timeout(Duration::from_millis(10), f.call(&tools, ToolOp::Execute)).await;
    assert!(call.is_err() || call.unwrap() == json!({"pending": true}));
    assert_eq!(
        (f.record().state, f.record().dispatches),
        (CallState::Dispatched, 2)
    );
    assert_eq!(
        f.sent_keys(),
        vec![KEY.to_owned(), format!("{KEY}#rerun-1")]
    );
    f.allow_outcome();
    let answer = f.call(&tools, ToolOp::Wait).await;
    f.assert_completed(&answer, 2);
    assert_eq!(f.call(&f.tools(), ToolOp::Execute).await, answer);
    assert_eq!(f.sent_keys().len(), 2);
}
