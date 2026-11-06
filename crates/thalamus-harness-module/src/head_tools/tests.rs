//! Plan tool calls from a host plugin, run through a session the module hosts with the
//! fake tool provider the runner tests use.
use super::*;
use crate::native_tools::{OpenedRoute, Provider};
use crate::runner::plan::{HeadPlan, HeadPlanSource};
use crate::runner::test_fakes::{FakeProvider, ProviderHandle};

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

#[async_trait::async_trait]
impl Provider for Slow {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.modules().await
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.system_text_default_modules().await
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
}

/// A session the module hosts, and the tool calls of the host serving it.
struct Hosted {
    _dir: tempfile::TempDir,
    provider: Arc<FakeProvider>,
    tools: HeadTools,
    host: Arc<dyn crate::runner::host::Host>,
    key: String,
    reference: String,
}

const SESSION: &str = "head-tools-session";

async fn hosted() -> Hosted {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    let runner = Runner::pi_heads_with(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        host.clone(),
        Some(Arc::new(Slow(ProviderHandle(provider.clone())))),
    )
    .unwrap();
    let request: crate::pi_head::OpenRequest = serde_json::from_value(json!({
        "session_id": SESSION, "session_file": "/must-not-be-opened/session.jsonl",
        "cwd": "/project", "pi_version": "1.4.0",
        "model": {"provider": "test", "id": "test-model", "context_window": 1000, "max_output_tokens": 200}}))
    .unwrap();
    let (reference, _) = runner.open_pi_head(&host, &Source, &request).await.unwrap();
    let key = runner.session(&reference).unwrap().unwrap().key;
    let transport = Arc::new(Transport::default());
    transport.set_ingest(runner.clone());
    Hosted {
        _dir: dir,
        provider,
        tools: HeadTools::new(runner, transport, ledger),
        host,
        key,
        reference,
    }
}

impl Hosted {
    async fn execute(&self, value: Value) -> Result<Value, &'static str> {
        self.tools
            .call(
                NoticeTarget::Host(self.host.clone(), self.key.clone()),
                &self.reference,
                SESSION,
                ToolOp::Execute,
                &value,
            )
            .await
    }

    /// How many times the provider was asked to run `tool`.
    fn runs(&self, tool: &str) -> usize {
        let requests = self.provider.requests.lock().unwrap();
        requests
            .iter()
            .filter(|(_, body)| body["name"] == tool)
            .count()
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

/// A call that can't start frees its key: a request that came for it meanwhile gets the
/// same refusal, and the host's next `execute` of the call runs it.
#[tokio::test]
async fn a_call_that_cannot_start_answers_its_waiters_and_frees_its_key() {
    let hosted = hosted().await;
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    let (refused, waiting) = tokio::join!(
        hosted.execute(bash("call_2", json!("not an object"))),
        hosted.execute(bash("call_2", json!({"command": "true"}))),
    );
    assert_eq!(refused, Err("invalid_request"));
    assert_eq!(
        waiting.unwrap(),
        json!({"accepted": false, "reason": "invalid_request"})
    );
    assert_eq!(hosted.runs("bash"), 0);
    let ran = hosted
        .execute(bash("call_2", json!({"command": "true"})))
        .await
        .unwrap();
    assert_eq!(ran["result"]["outcome"], "completed", "{ran}");
    assert_eq!(hosted.runs("bash"), 1);
}
