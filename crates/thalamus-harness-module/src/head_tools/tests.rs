//! Plan tool calls from a host plugin, run through a session the module hosts with the
//! fake tool provider the runner tests use.
use crate::bridge::shim_v4::Transport;
use crate::head_tools::durable::KEY_CONFLICT;
use crate::head_tools::*;
use crate::management::SharedLedger;
use crate::native_tools::NoticeTarget;
use crate::native_tools::Outcome;
use crate::native_tools::{OpenedRoute, Provider};
use crate::runner::plan::{HeadPlan, HeadPlanSource};
use crate::runner::store::tool_call_records::CallState;
use crate::runner::test_fakes::{FakeProvider, ProviderHandle};
use crate::runner::Runner;
use crate::RunnerAssembly;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::manifest::ExecutionMode;

#[path = "away_tests.rs"]
mod away_tests;
#[path = "resume_withdraw_tests.rs"]
mod resume_withdraw_tests;
#[path = "tool_routes_tests.rs"]
mod tool_routes_tests;
#[path = "tool_version_tests.rs"]
mod tool_version_tests;

/// The plan every session here is opened with: the Broca worker fixture, whose `bash`
/// tool the `aft` module serves.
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
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "core".into(),
                },
                scope_ref: "head-tools-test".into(),
                epoch: 1,
                project_id: None,
            },
        })
    }
}

/// The fake provider, except that opening a route takes a moment, as a real provider's
/// does. The first call of a session freezes its lane, which opens routes, so a request
/// that arrives meanwhile finds the first one still getting ready.
struct Slow(ProviderHandle);

struct EndedHeads {
    provider: ProviderHandle,
    ended: Arc<std::sync::atomic::AtomicBool>,
}
#[async_trait::async_trait]
impl Provider for EndedHeads {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.provider.modules().await
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        self.provider.system_text_default_modules().await
    }
    async fn modules_providing(&self, capability: &str) -> Result<Vec<String>, Outcome> {
        self.provider.modules_providing(capability).await
    }
    async fn open(
        &self,
        module: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.open_detailed(module, bind, scope)
            .await
            .map_err(|error| error.outcome)
    }
    async fn open_detailed(
        &self,
        module: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, crate::native_tools::RouteOpenError> {
        if self.ended.load(std::sync::atomic::Ordering::SeqCst)
            && scope.is_some_and(|scope| scope.epoch >= 100)
        {
            return Err(crate::native_tools::RouteOpenError {
                outcome: Outcome::ProviderUnavailable {
                    provider: module.into(),
                    message: "ended scope".into(),
                },
                refusal: Some(Box::new(crate::native_tools::RouteRefusal {
                    code: Some("scope_ended".into()),
                    detail: Value::Null,
                })),
            });
        }
        self.provider.open_detailed(module, bind, scope).await
    }
}

struct EpochPlan(u64);
#[async_trait::async_trait]
impl HeadPlanSource for EpochPlan {
    async fn plan(
        &self,
        request: &crate::pi_head::OpenRequest,
    ) -> Result<HeadPlan, crate::runner::Refusal> {
        let mut plan = Source.plan(request).await?;
        plan.scope.epoch = self.0;
        Ok(plan)
    }
}

#[async_trait::async_trait]
impl Provider for Slow {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.modules().await
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.system_text_default_modules().await
    }
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        self.0.execution_modes().await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        tokio::time::sleep(Duration::from_millis(20)).await;
        self.0.open(module_id, bind, scope).await
    }

    async fn open_catalog(
        &self,
        module_id: &str,
        bind: &subc_protocol::BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, crate::native_tools::RouteOpenError> {
        tokio::time::sleep(Duration::from_millis(20)).await;
        self.0.open_catalog(module_id, bind, scope).await
    }
}

/// A session the module hosts, and the tool calls of the host serving it.
struct Hosted {
    _dir: tempfile::TempDir,
    store: Arc<cortexkit_store::SqliteStore>,
    provider: Arc<FakeProvider>,
    tools: Arc<HeadTools>,
    host: Arc<dyn crate::runner::host::Host>,
    pi_host: Arc<crate::pi_head::PiHeadHost>,
    surface: Value,
    key: String,
    reference: String,
    runner: Arc<Runner>,
    transport: Arc<Transport>,
    ledger: SharedLedger,
}

const SESSION: &str = "head-tools-session";

#[tokio::test]
async fn lane_reads_the_session_without_holding_the_shared_lane_map() {
    let hosted = hosted().await;
    let reads = std::cell::Cell::new(0);
    let read = || {
        assert!(
            hosted.tools.lanes.try_lock().is_ok(),
            "the session read must not block tool lanes of other sessions"
        );
        reads.set(reads.get() + 1);
        Ok(hosted.runner.session(&hosted.reference).unwrap().unwrap())
    };
    for expected in [2, 1] {
        reads.set(0);
        hosted
            .tools
            .lane_reading(&hosted.reference, SESSION, read)
            .await
            .unwrap();
        assert_eq!(reads.get(), expected);
    }
}

async fn hosted() -> Hosted {
    hosted_with(|provider| Arc::new(Slow(provider))).await
}

async fn hosted_with(serve: impl FnOnce(ProviderHandle) -> Arc<dyn Provider>) -> Hosted {
    hosted_with_catalog(serve, |_| {}).await
}

async fn hosted_with_catalog(
    serve: impl FnOnce(ProviderHandle) -> Arc<dyn Provider>,
    setup: impl FnOnce(&FakeProvider),
) -> Hosted {
    hosted_with_plan(serve, setup, &Source).await
}

async fn hosted_with_plan(
    serve: impl FnOnce(ProviderHandle) -> Arc<dyn Provider>,
    setup: impl FnOnce(&FakeProvider),
    source: &dyn HeadPlanSource,
) -> Hosted {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    setup(&provider);
    let runner = Runner::pi_heads_with(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        host.clone(),
        Some(serve(ProviderHandle(provider.clone()))),
    )
    .unwrap();
    let request: crate::pi_head::OpenRequest = serde_json::from_value(json!({
        "session_id": SESSION, "session_file": "/must-not-be-opened/session.jsonl",
        "cwd": "/project", "pi_version": "1.4.0",
        "model": {"provider": "test", "id": "test-model", "context_window": 1000, "max_output_tokens": 200}}))
    .unwrap();
    let (reference, surface) = runner.open_pi_head(&host, source, &request).await.unwrap();
    let key = runner.session(&reference).unwrap().unwrap().key;
    let transport = Arc::new(Transport::default());
    transport.set_ingest(runner.clone());
    let pi_host = host.clone();
    let host = host as Arc<dyn crate::runner::host::Host>;
    Hosted {
        _dir: dir,
        store,
        provider,
        tools: HeadTools::new(
            runner.clone(),
            transport.clone(),
            ledger.clone(),
            Some(host.clone()),
        ),
        host,
        pi_host,
        surface,
        key,
        reference,
        runner,
        transport,
        ledger,
    }
}

impl Hosted {
    async fn execute(&self, value: Value) -> Result<Value, &'static str> {
        self.call_on(&self.tools, ToolOp::Execute, &value).await
    }

    /// The call's answer, asked for again while its provider holds it, as each harness does.
    async fn execute_held(&self, value: Value) -> Result<Value, &'static str> {
        let mut answer = self.execute(value.clone()).await?;
        while answer["held"] == true {
            answer = self.call_on(&self.tools, ToolOp::Wait, &value).await?;
        }
        Ok(answer)
    }

    async fn call_on(
        &self,
        tools: &Arc<HeadTools>,
        op: ToolOp,
        value: &Value,
    ) -> Result<Value, &'static str> {
        tools
            .call(
                NoticeTarget::Host(self.host.clone(), self.key.clone()),
                &self.reference,
                SESSION,
                op,
                value,
            )
            .await
    }

    /// How many times the provider was asked to run `tool`.
    fn runs(&self, tool: &str) -> usize {
        self.sent_keys(tool).len()
    }

    /// The call keys the provider was sent with each request to run `tool`, in order.
    fn sent_keys(&self, tool: &str) -> Vec<String> {
        let requests = self.provider.requests.lock().unwrap();
        requests
            .iter()
            .filter(|(_, body)| body["name"] == tool)
            .map(|(_, body)| body["call_key"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    /// What `aft`'s `bash` answers when it runs.
    fn bash_answers(&self, reply: Value) {
        self.provider
            .tool_replies
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), reply);
    }

    /// The daemon's catalog declares `aft`'s `bash` `mode`.
    fn bash_is(&self, mode: subc_protocol::manifest::ExecutionMode) {
        *self.provider.execution_modes.lock().unwrap() = vec![("aft".into(), "bash".into(), mode)];
    }

    /// The call `key`'s record, if one was written.
    fn record(&self, key: &str) -> Option<crate::runner::store::tool_call_records::ToolCallRecord> {
        self.runner.tool_call_record(&self.reference, key).unwrap()
    }

    /// The module started again: a new instance serving the session's tool calls over the
    /// same store, which takes up the calls the last one left open.
    fn restarted(&self) -> Arc<HeadTools> {
        HeadTools::new(
            self.runner.clone(),
            self.transport.clone(),
            self.ledger.clone(),
            Some(self.host.clone()),
        )
    }

    /// Ask for `call` in an earlier run of the module, which ends as soon as `until`
    /// holds: its runtime stops every task it started where it is, as the end of the
    /// module's process would, so nothing the call would do next is done or recorded.
    fn earlier_run(&self, call: Value, until: impl Fn() -> bool + Send + 'static) {
        let (runner, transport, ledger) = (
            self.runner.clone(),
            self.transport.clone(),
            self.ledger.clone(),
        );
        let (host, key, reference) = (self.host.clone(), self.key.clone(), self.reference.clone());
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let tools = HeadTools::new(runner, transport, ledger, Some(host.clone()));
                tokio::spawn(async move {
                    let _ = tools
                        .call(
                            NoticeTarget::Host(host, key),
                            &reference,
                            SESSION,
                            ToolOp::Execute,
                            &call,
                        )
                        .await;
                });
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !until() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the earlier run got as far as the test needs");
            });
            drop(runtime);
        })
        .join()
        .unwrap();
    }

    /// A late result for the call the provider was sent as `key`, kept on its feed, as
    /// the provider writes one for this module and the session's scope.
    fn late_result(&self, key: &str, text: &str) {
        let mut late = self.provider.late.lock().unwrap();
        let event = format!("event-{}", late.len());
        late.push(json!({
            "kind": "result", "owner": "reserved:core", "ref": "head-tools-test",
            "scope_epoch": 1,
            // The module this process runs as carries the calls.
            "custodian": format!("reserved:{}", crate::MODULE_ID),
            "call_key": key, "event_id": event, "settled_at": 1,
            "result": {"content": [{"type": "text", "text": text}]},
        }));
    }
}

fn bash(call_id: &str, args: Value) -> Value {
    json!({"call_id": call_id, "call_key": format!("msg_1/{call_id}"), "tool": "bash", "args": args})
}

/// Two `execute` requests for one call that arrive together (the host asking again
/// while its first request is still getting the call ready) run the call once, and both
/// are answered its result.
#[tokio::test]
async fn a_call_asked_for_twice_at_once_runs_once() {
    let hosted = hosted().await;
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    let call = bash("call_1", json!({"command": "true"}));
    let (first, second) = tokio::join!(hosted.execute(call.clone()), hosted.execute(call));
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_eq!(first["result"]["outcome"], "completed", "{first}");
    assert_eq!(second, first);
    assert_eq!(hosted.runs("bash"), 1, "the provider ran the call twice");
    // Its result is still to reach the model, so the session counts the call as out
    // until it stores its next reply.
    assert_eq!(hosted.tools.runner.plan_calls_out(&hosted.reference), 1);
}

async fn cancel_during_admission(keyed: bool) {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let mut call = bash("cancel_admission", json!({"command": "true"}));
    if !keyed {
        call.as_object_mut().unwrap().remove("call_key");
    }
    let execution = hosted.call_on(&hosted.tools, ToolOp::Execute, &call);
    tokio::pin!(execution);
    // The slow provider has not opened the first tool route yet, but execute has
    // already claimed the key. Stop it before it finishes getting ready to send.
    assert!(futures_util::poll!(&mut execution).is_pending());
    assert!(hosted.tools.calling.lock().unwrap().is_empty());
    assert_eq!(
        hosted.call_on(&hosted.tools, ToolOp::Cancel, &call).await,
        Ok(json!({"accepted": true}))
    );
    let answer = execution.await.unwrap();
    assert_eq!(
        hosted.runs("bash"),
        0,
        "an accepted cancel still sent the call: {answer}"
    );
    assert_eq!(answer["result"]["outcome"], "cancelled", "{answer}");
}

#[tokio::test]
async fn a_keyed_call_cancelled_in_admission_never_reaches_the_provider() {
    cancel_during_admission(true).await;
}

#[tokio::test]
async fn an_unkeyed_call_cancelled_in_admission_never_reaches_the_provider() {
    cancel_during_admission(false).await;
}

/// A call cancelled while its tool runs leaves no call counted as out for its session,
/// before and after the call's own task sees the cancel: no result of it follows.
#[tokio::test]
async fn a_call_cancelled_mid_flight_leaves_no_call_out() {
    let hosted = hosted().await;
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    // The tool answers only once the gate opens, which it never does here.
    *hosted.provider.tool_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    let call = bash("call_3", json!({"command": "sleep 100"}));
    let runner = hosted.tools.runner.clone();
    let (answer, ()) = tokio::join!(hosted.execute(call.clone()), async {
        // Until the provider holds the call, mid-flight.
        tokio::time::timeout(Duration::from_secs(10), async {
            while hosted.runs("bash") == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the call reached its provider");
        assert_eq!(
            runner.plan_calls_out(&hosted.reference),
            1,
            "a running call is out"
        );
        let cancelled = hosted
            .tools
            .call(
                NoticeTarget::Host(hosted.host.clone(), hosted.key.clone()),
                &hosted.reference,
                SESSION,
                ToolOp::Cancel,
                &call,
            )
            .await
            .unwrap();
        assert_eq!(cancelled, json!({"accepted": true}));
        assert_eq!(runner.plan_calls_out(&hosted.reference), 0, "cancelled");
    });
    assert_eq!(
        answer.unwrap()["result"]["outcome"],
        "cancelled",
        "the call's own task saw the cancel"
    );
    assert_eq!(runner.plan_calls_out(&hosted.reference), 0);
}

/// A call with no key that can't start frees its call id: a request that came for it
/// meanwhile gets the same refusal, and the host's next `execute` of the call runs it.
/// (A keyed call asked for at once with other arguments is a conflict instead.)
#[tokio::test]
async fn a_call_that_cannot_start_answers_its_waiters_and_frees_its_key() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let (refused, waiting) = tokio::join!(
        hosted.execute(keyless("call_2", json!("not an object"))),
        hosted.execute(keyless("call_2", json!({"command": "true"}))),
    );
    assert_eq!(refused, Err("invalid_request"));
    assert_eq!(
        waiting.unwrap(),
        json!({"accepted": false, "reason": "invalid_request"})
    );
    assert_eq!(hosted.runs("bash"), 0);
    let ran = hosted
        .execute(keyless("call_2", json!({"command": "true"})))
        .await
        .unwrap();
    assert_eq!(ran["result"]["outcome"], "completed", "{ran}");
    assert_eq!(hosted.runs("bash"), 1);
}

fn keyless(call_id: &str, args: Value) -> Value {
    json!({"call_id": call_id, "tool": "bash", "args": args})
}

/// A keyed call refused before it was sent leaves no record, so the host's next
/// `execute` of its key is checked afresh and runs it.
#[tokio::test]
async fn a_keyed_call_refused_before_it_was_sent_leaves_no_record() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let refused = hosted.execute(bash("call_4", json!("not an object"))).await;
    assert_eq!(refused, Err("invalid_request"));
    assert_eq!(hosted.record("msg_1/call_4"), None);
    let ran = hosted
        .execute(bash("call_4", json!({"command": "true"})))
        .await
        .unwrap();
    assert_eq!(ran["result"]["outcome"], "completed", "{ran}");
    assert_eq!(hosted.runs("bash"), 1);
}

/// The answer to a keyed call's first `execute` is lost after the call ran: the host's
/// next `execute` of it, to this run of the module or the next, is answered the same
/// outcome from the call's record, and the provider ran the call once.
#[tokio::test]
async fn a_lost_reply_is_answered_from_the_record_and_the_call_runs_once() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let call = bash("call_5", json!({"command": "date"}));
    let first = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(first["result"]["outcome"], "completed", "{first}");
    // The host never read `first`, and asks again.
    let again = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(again, first);
    let restarted = hosted.restarted();
    let after_restart = hosted
        .call_on(&restarted, ToolOp::Execute, &call)
        .await
        .unwrap();
    assert_eq!(after_restart, first);
    assert_eq!(hosted.runs("bash"), 1, "the provider ran the call again");
    let record = hosted.record("msg_1/call_5").expect("the call's record");
    assert_eq!(record.dispatches, 1);
    // `wait` reads the record too.
    assert_eq!(
        hosted
            .call_on(&restarted, ToolOp::Wait, &call)
            .await
            .unwrap(),
        first
    );
}

/// A lost answer is served from the call's record even after the session's tool was
/// removed, its provider's catalog changed and became unreachable, and the session
/// ended: the record is read before any of that is checked.
#[tokio::test]
async fn a_lost_reply_outlives_tool_removal_a_catalog_change_and_session_end() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let call = bash("call_6", json!({"command": "date"}));
    let first = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(first["result"]["outcome"], "completed", "{first}");
    // The tool is gone and its provider's catalog moved on, out of reach.
    hosted.provider.tool_replies.lock().unwrap().clear();
    hosted
        .provider
        .catalog_salt
        .lock()
        .unwrap()
        .insert("aft".into(), "-changed".into());
    hosted.provider.down.lock().unwrap().insert("aft".into());
    hosted.tools.forget(SESSION);
    hosted.runner.end_session_for_test(&hosted.reference);
    // A new call is refused now, which shows the checks it skips would refuse it.
    assert_eq!(
        hosted
            .execute(bash("call_7", json!({"command": "date"})))
            .await
            .unwrap()["result"]["code"],
        "call_not_run"
    );
    assert_eq!(hosted.execute(call.clone()).await.unwrap(), first);
    let restarted = hosted.restarted();
    assert_eq!(
        hosted
            .call_on(&restarted, ToolOp::Execute, &call)
            .await
            .unwrap(),
        first
    );
    assert_eq!(hosted.runs("bash"), 1);
}

/// A key names one call: an `execute` naming it with other arguments, or another tool,
/// is refused `call_key_conflict` and runs nothing, whether the first call is still
/// running or done.
#[tokio::test]
async fn a_reused_key_with_other_arguments_is_refused() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let call = bash("call_8", json!({"command": "date"}));
    let other = bash("call_8", json!({"command": "rm -rf /"}));
    let (first, ()) = tokio::join!(hosted.execute(call.clone()), async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while hosted.runs("bash") == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the call reached its provider");
        assert_eq!(hosted.execute(other.clone()).await, Err(KEY_CONFLICT));
        gate.add_permits(1);
    });
    assert_eq!(first.unwrap()["result"]["outcome"], "completed");
    assert_eq!(hosted.execute(other).await, Err(KEY_CONFLICT));
    let mut renamed = call.clone();
    renamed["tool"] = json!("read");
    assert_eq!(hosted.execute(renamed).await, Err(KEY_CONFLICT));
    // The same call again is answered from its record.
    assert_eq!(
        hosted.execute(call).await.unwrap()["result"]["outcome"],
        "completed"
    );
    assert_eq!(hosted.runs("bash"), 1);
}

/// A call with no key keeps today's behaviour: nothing is recorded, an answer once
/// collected is forgotten, so the host's next `execute` runs the call again, and a
/// `wait` for it then finds no call.
#[tokio::test]
async fn keyless_calls_keep_no_record() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let call = keyless("call_9", json!({"command": "date"}));
    let first = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(first["result"]["outcome"], "completed", "{first}");
    assert_eq!(hosted.record("call_9"), None);
    assert_eq!(
        hosted
            .call_on(&hosted.tools, ToolOp::Wait, &call)
            .await
            .unwrap(),
        json!({"accepted": false, "reason": "unknown_call"})
    );
    assert_eq!(hosted.execute(call).await.unwrap(), first);
    assert_eq!(hosted.runs("bash"), 2);
    // The provider is sent the call id as the call's key, as before.
    assert_eq!(hosted.sent_keys("bash"), vec!["call_9", "call_9"]);
}

/// A keyed `wait` or `cancel` for a key no call was recorded under finds no call.
#[tokio::test]
async fn wait_and_cancel_of_an_unrecorded_key_find_no_call() {
    let hosted = hosted().await;
    let call = bash("call_10", json!({"command": "date"}));
    for op in [ToolOp::Wait, ToolOp::Cancel] {
        assert_eq!(
            hosted.call_on(&hosted.tools, op, &call).await.unwrap(),
            json!({"accepted": false, "reason": "unknown_call"})
        );
    }
}

/// A host that got no answer to a call ends its turn and cancels the call, while its plugin
/// repeats it. The cancel can overtake the call.
#[tokio::test]
async fn a_call_that_comes_after_its_cancel_never_reaches_the_provider() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let cancelled = bash("call_late", json!({"command": "deploy"}));
    hosted
        .call_on(&hosted.tools, ToolOp::Cancel, &cancelled)
        .await
        .unwrap();
    let answer = hosted
        .call_on(&hosted.tools, ToolOp::Execute, &cancelled)
        .await
        .unwrap();
    assert_eq!(answer["result"]["code"], "call_not_run", "{answer}");
    assert_eq!(hosted.runs("bash"), 0);

    let other = bash("call_other", json!({"command": "date"}));
    hosted
        .call_on(&hosted.tools, ToolOp::Execute, &other)
        .await
        .unwrap();
    assert_eq!(
        hosted.runs("bash"),
        1,
        "only the cancelled call is held off"
    );
}

/// The module restarts while its provider holds a call: the new run waits for the
/// call's late result on the provider's feed, under the scope the call was sent with,
/// and the host's `execute` after the restart is answered that result. The provider ran
/// the call once, and the feed's entry is taken in the same write as the outcome.
#[tokio::test]
async fn a_held_call_survives_a_module_restart() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}));
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let call = bash("call_11", json!({"command": "deploy"}));
    let (runner, reference) = (hosted.runner.clone(), hosted.reference.clone());
    hosted.earlier_run(call.clone(), move || {
        runner
            .tool_call_record(&reference, "msg_1/call_11")
            .unwrap()
            .is_some_and(|record| record.state == CallState::Held)
    });
    let restarted = hosted.restarted();
    hosted.late_result("msg_1/call_11", "DEPLOYED");
    // The new run waits for the call from its start, before the host asks again: the
    // late result is recorded with no request in flight.
    tokio::time::timeout(Duration::from_secs(30), async {
        while hosted.record("msg_1/call_11").unwrap().state != CallState::Done {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the new run took the late result");
    let answer = hosted
        .call_on(&restarted, ToolOp::Execute, &call)
        .await
        .unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"], "DEPLOYED",
        "{answer}"
    );
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(
        hosted.record("msg_1/call_11").unwrap().state,
        CallState::Done
    );
    let stored = hosted
        .ledger
        .lock()
        .unwrap()
        .late_entries("aft", "msg_1/call_11")
        .unwrap();
    assert!(
        stored.is_empty(),
        "the late result was left in the feed's store"
    );
}

/// A restarted module must keep reading while the provider still runs a held call,
/// not just read once at startup. No sockets are used, so the clock can cover a long
/// provider execution without making the test wait in real time.
#[tokio::test(start_paused = true)]
async fn a_restarted_held_call_keeps_the_waiting_pace_until_its_result_exists() {
    check_restarted_held_call_waiting_pace(false, false).await;
}

#[tokio::test(start_paused = true)]
async fn a_restarted_held_call_keeps_the_waiting_pace_after_feed_read_errors() {
    check_restarted_held_call_waiting_pace(true, false).await;
}

#[tokio::test(start_paused = true)]
async fn a_restarted_unanswered_dispatch_keeps_the_waiting_pace_until_its_result_exists() {
    check_restarted_held_call_waiting_pace(false, true).await;
}

#[tokio::test(start_paused = true)]
async fn an_inherited_call_is_not_delayed_by_fifty_attached_heads_with_ended_scopes() {
    let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hosted = hosted_with(|provider| {
        Arc::new(EndedHeads {
            provider,
            ended: ended.clone(),
        })
    })
    .await;
    for epoch in 100..150 {
        let request = serde_json::from_value(json!({
            "session_id":format!("old-head-{epoch}"), "session_file":"/not-opened/session.jsonl",
            "cwd":"/project", "pi_version":"1.4.0",
            "model":{"provider":"test","id":"test-model","context_window":1000,"max_output_tokens":200}
        })).unwrap();
        let (reference, _) = hosted
            .runner
            .open_pi_head(&hosted.pi_host, &EpochPlan(epoch), &request)
            .await
            .unwrap();
        let record = hosted.runner.session(&reference).unwrap().unwrap();
        assert!(record.head && record.host.is_some() && record.expired_at.is_none());
        assert!(
            record.ended_reason.is_none(),
            "the session stays recorded after its scope ends"
        );
    }
    hosted.bash_answers(
        json!({"content": [{"type": "text", "text": "Waiting."}], "held":{"reason":"running"}}),
    );
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let key = "msg_1/call_ended_heads";
    let call = bash("call_ended_heads", json!({"command":"sleep 60"}));
    let (runner, reference) = (hosted.runner.clone(), hosted.reference.clone());
    hosted.earlier_run(call.clone(), move || {
        runner
            .tool_call_record(&reference, key)
            .unwrap()
            .is_some_and(|record| record.state == CallState::Held)
    });
    crate::native_tools::end_late_feeds(&hosted.ledger);
    tokio::task::yield_now().await;
    ended.store(true, std::sync::atomic::Ordering::SeqCst);
    let restarted = hosted.restarted();
    // The real scheduling pass offers all recorded, unexpired heads as feed sources.
    hosted.runner.sweep().await;
    let answer = async {
        loop {
            let answer = hosted
                .call_on(&restarted, ToolOp::Wait, &call)
                .await
                .unwrap();
            if answer["pending"] != true {
                break answer;
            }
        }
    };
    tokio::pin!(answer);
    tokio::select! {
        answer = &mut answer => panic!("no result is available yet: {answer}"),
        _ = tokio::time::sleep(Duration::from_secs(45)) => {}
    }
    hosted.late_result(key, "AFTER DEAD HEADS");
    let answer = tokio::time::timeout(Duration::from_millis(4002), answer)
        .await
        .expect("recorded heads whose scopes ended must not starve a waiting call");
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"],
        "AFTER DEAD HEADS"
    );
    assert_eq!(hosted.record(key).unwrap().dispatches, 1);
    assert_eq!(hosted.runs("bash"), 1);
}

async fn check_restarted_held_call_waiting_pace(reads_fail: bool, unanswered: bool) {
    let hosted = hosted_with(|provider| Arc::new(provider)).await;
    hosted.bash_answers(
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "running"}}),
    );
    if unanswered {
        hosted.bash_is(ExecutionMode::Mutating);
        hosted.bash_answers(json!({"content":[{"type":"text","text":"not returned"}]}));
        *hosted.provider.tool_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
        hosted
            .provider
            .late_results
            .lock()
            .unwrap()
            .insert("aft".into());
        hosted
            .provider
            .withdraw_replies
            .lock()
            .unwrap()
            .insert("aft".into(), [Ok(json!({"answer":"unknown_call"}))].into());
    }
    let outstanding = if unanswered {
        CallState::Dispatched
    } else {
        CallState::Held
    };
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let call = bash("call_delayed", json!({"command": "sleep 60"}));
    let key = "msg_1/call_delayed";
    let (runner, reference) = (hosted.runner.clone(), hosted.reference.clone());
    let provider = hosted.provider.clone();
    hosted.earlier_run(call.clone(), move || {
        runner
            .tool_call_record(&reference, key)
            .unwrap()
            .is_some_and(|record| record.state == outstanding)
            && provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(_, body)| body["name"] == "bash")
    });
    crate::native_tools::end_late_feeds(&hosted.ledger);
    tokio::task::yield_now().await;
    let reads = || {
        hosted
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "late_results")
            .count()
    };
    let reads_before = reads();
    let opened_before = hosted.provider.opened.lock().unwrap().len();
    if reads_fail {
        hosted.provider.down.lock().unwrap().insert("aft".into());
    }
    let restarted = hosted.restarted();
    let answer = async {
        let mut op = ToolOp::Execute;
        loop {
            let answer = hosted.call_on(&restarted, op, &call).await.unwrap();
            if answer["pending"] != true {
                break answer;
            }
            op = ToolOp::Wait;
        }
    };
    tokio::pin!(answer);
    // The host asks again as soon as it reconnects, while the command is still
    // running. An empty startup read cannot collect a result published 45 s later.
    tokio::select! {
        answer = &mut answer => panic!("the provider has no result yet: {answer}"),
        _ = tokio::time::sleep(Duration::from_secs(45)) => {}
    }
    assert_eq!(hosted.record(key).unwrap().state, outstanding);
    assert!(
        reads() >= reads_before + 12,
        "the feed must keep reading at least every four seconds while the call waits"
    );
    let scope: crate::management::SessionScope =
        serde_json::from_str(&hosted.record(key).unwrap().scope).unwrap();
    assert!(hosted.provider.opened.lock().unwrap()[opened_before..]
        .iter()
        .any(|(module, bind, opened_scope)| {
            module == "aft" && bind.as_deref() == Some(SESSION) && *opened_scope == scope
        }));
    let available_at = tokio::time::Instant::now();
    hosted.late_result(key, "FINISHED AFTER RESTART");
    hosted.provider.down.lock().unwrap().remove("aft");
    // After empty reads the waiting pace backs off to at most four seconds; the
    // idle pace would take a minute. Allow only the timer's millisecond rounding.
    let waiting_bound = Duration::from_secs(4) + Duration::from_millis(2);
    let answer = tokio::time::timeout(waiting_bound, answer)
        .await
        .expect("an inherited held call must collect a newly available result at the waiting pace");
    assert!(available_at.elapsed() <= waiting_bound);
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"], "FINISHED AFTER RESTART",
        "{answer}"
    );
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(hosted.record(key).unwrap().dispatches, 1);
    assert!(!hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(_, body)| body["name"] == "tool.withdraw"));
    // Replaying a completed call still reads the durable answer, not the provider.
    assert_eq!(
        hosted.call_on(&restarted, ToolOp::Execute, &call).await,
        Ok(answer)
    );
    assert_eq!(hosted.runs("bash"), 1);
}

/// A lost read-only call is retried once under a fresh key, only after the host asks again.
#[tokio::test(start_paused = true)]
async fn a_lost_pure_call_waits_for_the_host_before_retrying_under_a_derived_key() {
    let hosted = hosted().await;
    hosted.bash_is(ExecutionMode::Pure);
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "READ"}]}));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let call = bash("call_12", json!({"command": "cat notes"}));
    let provider = hosted.provider.clone();
    hosted.earlier_run(call.clone(), move || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash")
    });
    gate.add_permits(10);
    let restarted = hosted.restarted();
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(hosted.sent_keys("bash"), ["msg_1/call_12"]);
    let inherited = hosted.record("msg_1/call_12").unwrap();
    assert_eq!(
        (inherited.dispatches, inherited.state),
        (1, CallState::Dispatched)
    );
    assert_eq!(inherited.outcome, None);
    let answer = hosted
        .call_on(&restarted, ToolOp::Execute, &call)
        .await
        .unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(answer["result"]["result"]["content"][0]["text"], "READ");
    assert_eq!(
        hosted.sent_keys("bash"),
        vec!["msg_1/call_12", "msg_1/call_12#rerun-1"]
    );
    let record = hosted.record("msg_1/call_12").unwrap();
    assert_eq!((record.dispatches, record.state), (2, CallState::Done));
    assert_eq!(record.provider_key, "msg_1/call_12#rerun-1");
    assert_eq!(record.execution_mode.as_deref(), Some("pure"));
    // Asked again, after another restart, it is answered from the record.
    let again = hosted
        .call_on(&hosted.restarted(), ToolOp::Execute, &call)
        .await
        .unwrap();
    assert_eq!(again, answer);
    assert_eq!(hosted.runs("bash"), 2);
}

/// One module hosts several harnesses over one store, each with tool calls of its own.
/// When the module starts again, a host's tools take up only the calls of their own
/// host's sessions: another host's tools leave a lost pure call alone, so it is sent
/// again once, by its own host's tools, and never twice.
#[tokio::test]
async fn another_hosts_tools_leave_a_lost_call_alone_at_start() {
    let hosted = hosted().await;
    hosted.bash_is(ExecutionMode::Pure);
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "READ"}]}));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let call = bash("call_40", json!({"command": "cat notes"}));
    let provider = hosted.provider.clone();
    hosted.earlier_run(call.clone(), move || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash")
    });
    // The other host's tools start first, over the same store.
    let other: Arc<dyn crate::runner::host::Host> =
        Arc::new(crate::pi_head::PiHeadHost::new(hosted.ledger.clone()).unwrap());
    let _other = HeadTools::new(
        hosted.runner.clone(),
        hosted.transport.clone(),
        hosted.ledger.clone(),
        Some(other),
    );
    let resent = tokio::time::timeout(Duration::from_millis(500), async {
        while hosted.runs("bash") < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(resent.is_err(), "another host's tools sent the call again");
    gate.add_permits(10);
    let restarted = hosted.restarted();
    let answer = hosted
        .call_on(&restarted, ToolOp::Execute, &call)
        .await
        .unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(
        hosted.sent_keys("bash"),
        vec!["msg_1/call_40", "msg_1/call_40#rerun-1"]
    );
}

/// A catalog read that fails while a session's first call is sent counts that call as
/// mutating, but isn't kept: the session's next call reads the catalog again and records
/// the mode the provider declares.
#[tokio::test]
async fn a_failed_catalog_read_is_asked_again_by_the_next_call() {
    let hosted = hosted().await;
    hosted.bash_is(ExecutionMode::Pure);
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "READ"}]}));
    hosted
        .provider
        .execution_modes_failing
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let first = bash("call_31", json!({"command": "cat one"}));
    hosted.execute(first).await.unwrap();
    assert_eq!(hosted.record("msg_1/call_31").unwrap().execution_mode, None);
    let second = bash("call_32", json!({"command": "cat two"}));
    hosted.execute(second).await.unwrap();
    assert_eq!(
        hosted
            .record("msg_1/call_32")
            .unwrap()
            .execution_mode
            .as_deref(),
        Some("pure"),
        "a failed catalog read was kept for the session"
    );
}

/// A lost pure call whose provider kept the first sending's result on its late-results
/// feed is answered that result at the next start, and isn't sent again.
#[tokio::test]
async fn a_lost_pure_call_takes_a_kept_late_result_instead_of_running_again() {
    let hosted = hosted().await;
    hosted.bash_is(ExecutionMode::Pure);
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "READ AGAIN"}]}));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let call = bash("call_13", json!({"command": "cat notes"}));
    let provider = hosted.provider.clone();
    hosted.earlier_run(call.clone(), move || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash")
    });
    gate.add_permits(10);
    hosted.late_result("msg_1/call_13", "READ ONCE");
    let restarted = hosted.restarted();
    let answer = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let answer = hosted
                .call_on(&restarted, ToolOp::Execute, &call)
                .await
                .unwrap();
            if answer != json!({"pending": true}) {
                return answer;
            }
        }
    })
    .await
    .expect("the call was answered");
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"], "READ ONCE",
        "{answer}"
    );
    assert_eq!(hosted.sent_keys("bash"), vec!["msg_1/call_13"]);
    assert_eq!(hosted.record("msg_1/call_13").unwrap().dispatches, 1);
}

/// A lost call of a tool that isn't declared pure (here it declares it mutates) is,
/// once its answer is overdue, answered that it may have run, and never sent again.
#[tokio::test]
async fn a_lost_mutating_call_is_answered_outcome_unknown_and_never_sent_again() {
    let hosted = hosted().await;
    hosted.bash_is(ExecutionMode::Mutating);
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "WROTE"}]}));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let call = bash("call_14", json!({"command": "echo x >> notes"}));
    let provider = hosted.provider.clone();
    hosted.earlier_run(call.clone(), move || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash")
    });
    gate.add_permits(10);
    // The provider declares the tool pure by now: the mode recorded when the call was
    // sent decides, not the catalog's.
    hosted.bash_is(ExecutionMode::Pure);
    // Its answer is overdue.
    hosted
        .runner
        .set_tool_call_deadline_for_test(&hosted.reference, "msg_1/call_14", 0);
    let restarted = hosted.restarted();
    let answer = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let answer = hosted
                .call_on(&restarted, ToolOp::Execute, &call)
                .await
                .unwrap();
            if answer != json!({"pending": true}) {
                return answer;
            }
        }
    })
    .await
    .expect("the call was answered");
    assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
    assert_eq!(
        answer["result"]["message"],
        crate::head_tools::durable::LOST
    );
    let record = hosted.record("msg_1/call_14").unwrap();
    assert_eq!((record.state, record.dispatches), (CallState::Unknown, 1));
    assert_eq!(record.execution_mode.as_deref(), Some("mutating"));
    let again = hosted
        .call_on(&hosted.restarted(), ToolOp::Execute, &call)
        .await
        .unwrap();
    assert_eq!(again, answer);
    assert_eq!(
        hosted.runs("bash"),
        1,
        "a lost mutating call was sent again"
    );
}

/// Once the host's history holds a call's result, the call's record keeps only that it
/// ran: a late `execute` of its key is told the result is no longer held, and the call
/// isn't run again.
#[tokio::test]
async fn a_call_whose_result_the_history_holds_is_not_answered_again() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let call = bash("call_15", json!({"command": "date"}));
    let first = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(first["result"]["outcome"], "completed", "{first}");
    hosted.runner.results_stored_for_test(
        &hosted.reference,
        &json!({"type": "message", "id": "e2", "parentId": "msg_1",
            "timestamp": "2026-11-06T00:00:00.000Z",
            "message": {"role": "toolResult", "toolCallId": "call_15", "content": []}}),
    );
    assert_eq!(
        hosted.record("msg_1/call_15").unwrap().state,
        CallState::Tombstone
    );
    assert_eq!(
        hosted.execute(call).await.unwrap(),
        json!({"accepted": false, "reason": crate::head_tools::durable::NO_LONGER_HELD})
    );
    assert_eq!(hosted.runs("bash"), 1);
}

/// A held call's late result reaches the run that sent it: it is recorded as the
/// call's outcome, and the copy stored from the provider's late-results feed is dropped in
/// the same store write, before the host is answered.
#[tokio::test]
async fn a_held_calls_late_result_is_recorded_before_it_is_answered() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}));
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let call = bash("call_16", json!({"command": "deploy"}));
    let (answer, ()) = tokio::join!(hosted.execute_held(call.clone()), async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while hosted
                .record("msg_1/call_16")
                .is_none_or(|record| record.state != CallState::Held)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the provider held the call");
        hosted.late_result("msg_1/call_16", "CONSENTED");
    });
    let answer = answer.unwrap();
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"], "CONSENTED",
        "{answer}"
    );
    let record = hosted.record("msg_1/call_16").unwrap();
    assert_eq!(record.state, CallState::Done);
    assert_eq!(record.outcome, Some(answer["result"].clone()));
    assert!(hosted
        .ledger
        .lock()
        .unwrap()
        .late_entries("aft", "msg_1/call_16")
        .unwrap()
        .is_empty());
    assert_eq!(hosted.execute(call).await.unwrap(), answer);
    assert_eq!(hosted.runs("bash"), 1);
}

/// A lost call of a tool its provider declares nothing about counts as mutating: once its
/// answer is overdue it is answered that it may have run, and never sent again.
#[tokio::test]
async fn a_lost_call_of_a_tool_with_no_declared_mode_counts_as_mutating() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "WROTE"}]}));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let call = bash("call_17", json!({"command": "echo y >> notes"}));
    let provider = hosted.provider.clone();
    hosted.earlier_run(call.clone(), move || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash")
    });
    gate.add_permits(10);
    hosted
        .runner
        .set_tool_call_deadline_for_test(&hosted.reference, "msg_1/call_17", 0);
    let restarted = hosted.restarted();
    let answer = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let answer = hosted
                .call_on(&restarted, ToolOp::Execute, &call)
                .await
                .unwrap();
            if answer != json!({"pending": true}) {
                return answer;
            }
        }
    })
    .await
    .expect("the call was answered");
    assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
    let record = hosted.record("msg_1/call_17").unwrap();
    assert_eq!((record.state, record.dispatches), (CallState::Unknown, 1));
    assert_eq!(record.execution_mode, None);
    assert_eq!(
        hosted.runs("bash"),
        1,
        "a call of unknown mode was sent again"
    );
}

/// The host stops a call its provider holds (it waits on a person's approval, say): the
/// held reply ended the request, so the call is withdrawn with `tool.withdraw`, and the
/// provider's answer is recorded with the call. `withdrawn` means it never ran, and the
/// call ends `cancelled`.
#[tokio::test]
async fn a_stopped_held_call_is_withdrawn_and_the_answer_recorded() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}));
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "tool.withdraw".into()),
        json!({"answer": "withdrawn"}),
    );
    let call = bash("call_18", json!({"command": "deploy"}));
    let (answer, ()) = tokio::join!(hosted.execute_held(call.clone()), async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while hosted
                .record("msg_1/call_18")
                .is_none_or(|record| record.state != CallState::Held)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the provider held the call");
        let cancelled = hosted
            .call_on(&hosted.tools, ToolOp::Cancel, &call)
            .await
            .unwrap();
        assert_eq!(cancelled, json!({"accepted": true}));
    });
    assert_eq!(answer.unwrap()["result"]["outcome"], "cancelled");
    let withdrawals: Vec<Value> = hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "tool.withdraw")
        .map(|(_, body)| body.clone())
        .collect();
    assert_eq!(withdrawals.len(), 1, "{withdrawals:?}");
    assert_eq!(withdrawals[0]["arguments"]["call_key"], "msg_1/call_18");
    assert!(
        withdrawals[0].get("call_key").is_none(),
        "{:?}",
        withdrawals[0]
    );
    let record = hosted.record("msg_1/call_18").unwrap();
    assert_eq!(record.withdrawal, Some(json!({"answer": "withdrawn"})));
    assert_eq!(record.state, CallState::Done);
    assert_eq!(record.outcome, Some(json!({"outcome": "cancelled"})));
}

/// The withdrawals that reached `aft`, each as its arguments.
fn withdrawals(hosted: &Hosted) -> Vec<Value> {
    let requests = hosted.provider.requests.lock().unwrap();
    requests
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "tool.withdraw")
        .map(|(_, body)| body["arguments"].clone())
        .collect()
}

/// After a restart of the module the route of a held call is gone. A stop of its run still
/// reaches the provider, and says whether a person stopped it.
#[tokio::test]
async fn a_stop_after_a_restart_withdraws_the_call_and_says_who_stopped_it() {
    for person in [true, false] {
        let hosted = hosted().await;
        hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "consent"}}));
        hosted
            .provider
            .result_formats
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
        let call = bash("call_19", json!({"command": "deploy"}));
        let (runner, reference) = (hosted.runner.clone(), hosted.reference.clone());
        hosted.earlier_run(call.clone(), move || {
            runner
                .tool_call_record(&reference, "msg_1/call_19")
                .unwrap()
                .is_some_and(|record| record.state == CallState::Held)
        });
        if person {
            let session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
            let run = json!({"run_id": "stopped", "send_id": "send", "lineage": session.lineage,
                "state": "cancelled", "cancel_requested": true, "stopped_by_person": true});
            hosted
                .runner
                .store
                .write(&hosted.reference, |tx| tx.put_run("stopped", &run))
                .unwrap();
        }
        let cancelled = hosted
            .call_on(&hosted.restarted(), ToolOp::Cancel, &call)
            .await
            .unwrap();
        assert_eq!(cancelled, json!({"accepted": true}));
        let sent = withdrawals(&hosted);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0]["call_key"], "msg_1/call_19");
        let reason = if person {
            json!("person_stopped")
        } else {
            Value::Null
        };
        assert_eq!(sent[0]["reason"], reason);
    }
}

/// A withdrawal's answer decides how a stopped held call ends: the call ran
/// (`completed`) and its result is its outcome; it had started, with no outcome known
/// (`already_started`, `unknown`); or no answer came, which proves nothing about whether
/// it stopped. Each answer, or its absence, is recorded with the call.
#[tokio::test]
async fn a_withdrawal_that_finds_the_call_ran_or_gets_no_answer_does_not_claim_it_stopped() {
    for (n, (reply, outcome)) in [
        (
            Some(json!({"answer": "completed", "result_retained": true,
                "result": {"content": [{"type": "text", "text": "APPROVED AND RAN"}]}})),
            json!({"outcome": "completed",
                "result": {"content": [{"type": "text", "text": "APPROVED AND RAN"}]}}),
        ),
        (
            Some(json!({"answer": "already_started", "outcome": "unknown"})),
            json!({"outcome": "outcome_unknown", "code": "withdraw_already_started",
                "message": crate::head_tools::durable::LOST}),
        ),
        (
            None,
            json!({"outcome": "outcome_unknown", "code": "withdraw_unanswered",
                "detail": {"cause": "withdraw_unanswered"}, "message": crate::head_tools::durable::LOST}),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let hosted = hosted().await;
        hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}));
        hosted
            .provider
            .result_formats
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
        if let Some(reply) = &reply {
            hosted
                .provider
                .tool_replies
                .lock()
                .unwrap()
                .insert(("aft".into(), "tool.withdraw".into()), reply.clone());
        }
        let key = format!("msg_1/call_w{n}");
        let call = json!({"call_id": format!("call_w{n}"), "call_key": key, "tool": "bash",
            "args": {"command": "deploy"}});
        let (answer, ()) = tokio::join!(hosted.execute_held(call.clone()), async {
            tokio::time::timeout(Duration::from_secs(10), async {
                while hosted
                    .record(&key)
                    .is_none_or(|record| record.state != CallState::Held)
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the provider held the call");
            if reply.is_none() {
                // The provider can no longer be reached, on the call's route or another.
                hosted.provider.down.lock().unwrap().insert("aft".into());
            }
            hosted
                .call_on(&hosted.tools, ToolOp::Cancel, &call)
                .await
                .unwrap();
        });
        assert_eq!(answer.unwrap()["result"], outcome, "case {n}");
        let record = hosted.record(&key).unwrap();
        assert_eq!(record.outcome, Some(outcome), "case {n}");
        match reply {
            Some(reply) => assert_eq!(record.withdrawal, Some(reply), "case {n}"),
            None => assert!(
                record
                    .withdrawal
                    .as_ref()
                    .is_some_and(|w| w.get("unanswered").is_some()),
                "case {n}: {:?}",
                record.withdrawal
            ),
        }
    }
}

/// A stop of a call reaches the lane the call runs in, even after a plan change replaced
/// the session's lane: the call ends cancelled, keyed or not, and the stop freezes no
/// new lane.
#[tokio::test]
async fn a_stop_reaches_a_call_whose_lane_a_plan_change_replaced() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    // The tool answers only once the gate opens, which it never does here.
    *hosted.provider.tool_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    for (n, call) in [
        keyless("call_s1", json!({"command": "sleep 100"})),
        bash("call_s2", json!({"command": "sleep 100"})),
    ]
    .into_iter()
    .enumerate()
    {
        let (answer, ()) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(10), hosted.execute(call.clone())),
            async {
                tokio::time::timeout(Duration::from_secs(10), async {
                    while hosted.runs("bash") <= n {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the call reached its provider");
                // A verified plan change: the session's next call freezes a new lane.
                hosted.tools.forget(SESSION);
                let opened = hosted.provider.opened.lock().unwrap().len();
                assert_eq!(
                    hosted
                        .call_on(&hosted.tools, ToolOp::Cancel, &call)
                        .await
                        .unwrap(),
                    json!({"accepted": true})
                );
                assert_eq!(
                    hosted.provider.opened.lock().unwrap().len(),
                    opened,
                    "the stop froze a new lane"
                );
            }
        );
        let answer = answer.expect("the stop never reached the call").unwrap();
        assert_eq!(
            answer["result"]["outcome"], "cancelled",
            "case {n}: {answer}"
        );
    }
}

/// The lane of a session the runner no longer serves is let go: forgotten and closed, so
/// its routes to its providers close. A lane with a call still running stays until the
/// call ends, and a served session's lane stays.
#[tokio::test]
async fn an_ended_sessions_lane_is_let_go_once_its_calls_end() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let ran = hosted
        .execute(keyless("call_l1", json!({"command": "date"})))
        .await
        .unwrap();
    assert_eq!(ran["result"]["outcome"], "completed", "{ran}");
    let lane = hosted.tools.lanes.lock().unwrap()[SESSION].lane.clone();
    hosted.tools.let_go().await;
    assert!(
        hosted.tools.lanes.lock().unwrap().contains_key(SESSION),
        "a served session's lane was let go"
    );
    // A call still runs when the session ends.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let call = keyless("call_l2", json!({"command": "sleep 100"}));
    let (answer, ()) = tokio::join!(hosted.execute(call), async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while hosted.runs("bash") < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the call reached its provider");
        hosted.runner.end_session_for_test(&hosted.reference);
        hosted.tools.let_go().await;
        assert!(
            hosted.tools.lanes.lock().unwrap().contains_key(SESSION),
            "a lane was let go while a call ran in it"
        );
        gate.add_permits(1);
    });
    assert_eq!(answer.unwrap()["result"]["outcome"], "completed");
    hosted.tools.let_go().await;
    assert!(
        !hosted.tools.lanes.lock().unwrap().contains_key(SESSION),
        "an ended session's lane was kept"
    );
    // The lane was closed, not only forgotten: it takes no call any more.
    let outcome = lane
        .execute(
            NoticeTarget::Host(hosted.host.clone(), hosted.key.clone()),
            hosted
                .runner
                .session(&hosted.reference)
                .unwrap()
                .unwrap()
                .host
                .unwrap(),
            "bash",
            "call_l3",
            json!({"command": "date"}),
        )
        .await;
    assert_eq!(outcome, Outcome::Cancelled);
}

/// A tool provider's notice for a session whose plan doesn't name the provider as a
/// sender yet, sent through the runner as the tool lane sends it.
mod plan_wait {
    use crate::head_tools::notices::{RunnerNotices, PLAN_POLL, PLAN_WAIT};
    use crate::native_tools::{NoticeSender, ProviderNotice};
    use crate::runner::stand_in::{fixture, owner, Fixture};
    use serde_json::{json, Value};
    use std::sync::Arc;

    /// A handed-back call's terminal notice under its stable call key.
    fn completed(task: &str) -> ProviderNotice {
        ProviderNotice {
            send_id: format!("call_yield:{task}"),
            text: format!("HANDED-BACK CALL FINISHED: {task}: ok"),
            wakes: true,
        }
    }

    /// Core's worker plan, naming `senders` as the session's senders.
    fn plan_naming(senders: Value) -> Value {
        let mut plan = crate::pi_head::open::tests::head_plan(false, false, false);
        plan["senders"] = senders;
        plan
    }

    /// The fixture's session, idle after its first turn, under a plan that names `peer`
    /// as its only sender, and the send path the tool lane gives its providers' notices.
    async fn idle_without_aft(f: &Fixture) -> (String, Arc<RunnerNotices>) {
        let reference = owner().session_ref().unwrap();
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "first", "send_id": "first",
                "plan": plan_naming(json!([{"module": "peer"}]))}),
        )
        .await
        .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;
        assert!(!f.host.session(|s| s.busy), "the first turn still runs");
        let notices = Arc::new(RunnerNotices {
            runner: f.runner.clone(),
            reference: reference.clone(),
            unnamed: Arc::default(),
        });
        (reference, notices)
    }

    /// The session's plan changes, as core's plan refresh changes it, to one that also
    /// names `aft` as a sender that may start runs.
    async fn plan_names_aft(f: &Fixture, reference: &str) {
        let senders = json!([{"module": "peer"}, {"module": "aft", "idle_start": true}]);
        let accepted = f
            .call(
                &owner(),
                "session.refresh",
                json!({"plan": plan_naming(senders), "policy": "immediately", "generation": 1}),
            )
            .await
            .unwrap();
        assert_eq!(accepted["accepted_generation"], 1, "{accepted}");
        let record = f.runner.session(reference).unwrap().unwrap();
        assert!(
            record.senders.iter().any(|sender| sender.module == "aft"),
            "the accepted plan's senders aren't the session's yet"
        );
    }

    /// Where the host holds a message with `notice`'s text, if it holds one.
    fn landed(f: &Fixture, notice: &ProviderNotice) -> Option<usize> {
        f.host.session(|s| {
            s.rows
                .iter()
                .position(|row| row["text"].as_str() == Some(notice.text.as_str()))
        })
    }

    /// Send `notices` one after another as `aft`'s, as a route sends its notices, and
    /// answer whether the runner took each.
    fn sending(
        sender: &Arc<RunnerNotices>,
        notices: Vec<ProviderNotice>,
    ) -> tokio::task::JoinHandle<Vec<bool>> {
        let sender = sender.clone();
        tokio::spawn(async move {
            let mut taken = Vec::new();
            for notice in &notices {
                taken.push(sender.send("aft", notice).await);
            }
            taken
        })
    }

    /// A notice waits while the session's plan doesn't name its provider, and is sent,
    /// starting a run on the idle session, once the plan does.
    #[tokio::test(start_paused = true)]
    async fn a_notice_waits_until_the_plan_names_its_provider() {
        let f = fixture();
        let (reference, sender) = idle_without_aft(&f).await;
        let notice = completed("bgb-1");
        let sent = sending(&sender, vec![notice.clone()]);
        tokio::time::sleep(PLAN_POLL * 12).await;
        assert!(
            !sent.is_finished(),
            "the notice was given up while it waited"
        );
        assert_eq!(landed(&f, &notice), None);
        assert!(!f.host.session(|s| s.busy), "a run started");
        plan_names_aft(&f, &reference).await;
        let taken = tokio::time::timeout(PLAN_POLL * 2, sent)
            .await
            .expect("the notice wasn't sent soon after the plan named its provider")
            .unwrap();
        assert_eq!(taken, [true]);
        assert!(landed(&f, &notice).is_some(), "the host holds no notice");
        assert!(f.host.session(|s| s.busy), "the notice started no run");
        assert!(
            sender.unnamed.lock().unwrap().is_empty(),
            "a plan naming the provider left its gap open"
        );
    }

    /// A notice no plan of the session names its provider for in [`PLAN_WAIT`] is
    /// dropped then, not before, and a plan naming the provider later doesn't bring it
    /// back.
    #[tokio::test(start_paused = true)]
    async fn a_notice_is_dropped_once_the_wait_is_over() {
        let f = fixture();
        let (reference, sender) = idle_without_aft(&f).await;
        let notice = completed("bgb-1");
        let started = tokio::time::Instant::now();
        let sent = sending(&sender, vec![notice.clone()]);
        tokio::time::sleep(PLAN_WAIT - PLAN_POLL).await;
        assert!(
            !sent.is_finished(),
            "the notice was dropped before the wait was over"
        );
        assert_eq!(sent.await.unwrap(), [false]);
        let waited = started.elapsed();
        assert!(
            waited >= PLAN_WAIT && waited < PLAN_WAIT + PLAN_POLL,
            "waited {waited:?}"
        );
        plan_names_aft(&f, &reference).await;
        tokio::time::sleep(PLAN_POLL * 2).await;
        assert_eq!(landed(&f, &notice), None);
        assert!(!f.host.session(|s| s.busy), "a run started");
    }

    /// A gap's bound holds however many notices meet it. Notices waiting in one gap, one
    /// after another as a route sends them and from a second route meanwhile, are all
    /// answered within [`PLAN_WAIT`] plus [`PLAN_POLL`] of the first one's start, rather than
    /// each waiting a whole bound of its own.
    #[tokio::test(start_paused = true)]
    async fn every_notice_in_a_gap_ends_with_the_gaps_bound() {
        let f = fixture();
        let (_reference, sender) = idle_without_aft(&f).await;
        let notices = ["bgb-1", "bgb-2", "bgb-3"].map(completed);
        let started = tokio::time::Instant::now();
        let route = sending(&sender, notices[..2].to_vec());
        tokio::time::sleep(PLAN_WAIT / 3).await;
        let other = sending(&sender, notices[2..].to_vec());
        let (route, other) = tokio::join!(route, other);
        assert_eq!(route.unwrap(), [false, false]);
        assert_eq!(other.unwrap(), [false]);
        let waited = started.elapsed();
        assert!(waited <= PLAN_WAIT + PLAN_POLL, "waited {waited:?}");
        for notice in &notices {
            assert_eq!(landed(&f, notice), None);
        }
    }

    /// A gap no notice has met for a whole wait is over: a notice much later waits again,
    /// rather than being dropped at once, and is sent once the plan names its provider.
    #[tokio::test(start_paused = true)]
    async fn a_much_later_gap_gets_a_wait_of_its_own() {
        let f = fixture();
        let (reference, sender) = idle_without_aft(&f).await;
        let dropped = sending(&sender, vec![completed("bgb-1")]);
        assert_eq!(dropped.await.unwrap(), [false]);
        tokio::time::sleep(PLAN_WAIT).await;
        let notice = completed("bgb-2");
        let sent = sending(&sender, vec![notice.clone()]);
        tokio::time::sleep(PLAN_POLL * 12).await;
        assert!(
            !sent.is_finished(),
            "the notice was dropped without waiting"
        );
        plan_names_aft(&f, &reference).await;
        let taken = tokio::time::timeout(PLAN_POLL * 2, sent)
            .await
            .expect("the notice wasn't sent soon after the plan named its provider")
            .unwrap();
        assert_eq!(taken, [true]);
        assert!(landed(&f, &notice).is_some(), "the host holds no notice");
    }

    /// Notices sent one after another, as a route sends them, keep their order across
    /// the wait: the later one waits behind the first, and both land, the first first.
    #[tokio::test(start_paused = true)]
    async fn notices_keep_their_order_across_the_wait() {
        let f = fixture();
        let (reference, sender) = idle_without_aft(&f).await;
        let (first, second) = (completed("bgb-1"), completed("bgb-2"));
        let sent = sending(&sender, vec![first.clone(), second.clone()]);
        tokio::time::sleep(PLAN_POLL * 12).await;
        assert!(
            !sent.is_finished(),
            "the notices were given up while they waited"
        );
        assert_eq!((landed(&f, &first), landed(&f, &second)), (None, None));
        plan_names_aft(&f, &reference).await;
        let taken = tokio::time::timeout(PLAN_POLL * 2, sent)
            .await
            .expect("the notices weren't sent soon after the plan named their provider")
            .unwrap();
        assert_eq!(taken, [true, true]);
        f.host.answer(&f.host.only(), "seen");
        f.observe(&reference).await;
        let rows = f.host.session(|s| s.rows.clone());
        match (landed(&f, &first), landed(&f, &second)) {
            (Some(first), Some(second)) => assert!(first < second, "{rows:?}"),
            landed => panic!("the host doesn't hold both notices ({landed:?}): {rows:?}"),
        }
    }

    /// A session that ends while its notice waits ends the wait at its next look, not
    /// at the end of the wait: a notice only ever joins the session its command ran in.
    #[tokio::test(start_paused = true)]
    async fn a_session_ending_ends_the_wait() {
        let f = fixture();
        let (reference, sender) = idle_without_aft(&f).await;
        let notice = completed("bgb-1");
        let sent = sending(&sender, vec![notice.clone()]);
        tokio::time::sleep(PLAN_POLL * 12).await;
        assert!(
            !sent.is_finished(),
            "the notice was given up while it waited"
        );
        f.runner.end_session_for_test(&reference);
        let taken = tokio::time::timeout(PLAN_POLL * 2, sent)
            .await
            .expect("the wait outlived the session")
            .unwrap();
        assert_eq!(taken, [false]);
        assert_eq!(landed(&f, &notice), None);
    }
}
