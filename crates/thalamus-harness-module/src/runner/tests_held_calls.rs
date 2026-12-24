//! A call that its tool provider holds, on the real programs: the run waits for it as every
//! surface tells (llm-runner `held_calls`, `run_awaits`), and goes on with the provider's
//! late answer, or with the message that lets the call go (`held_release`). Claude Code's and
//! Antigravity's chats are beside their own hand-back tests and share these checks.
use crate::runner::tests::fakes::FakeProvider;
use crate::runner::tests_call_yield::{bash_call_key, finish, with_urgent_owner, yielding};
use serde_json::{json, Value};
use std::time::Duration;

/// The held call's result once its provider answers by itself.
const APPROVED: &str = "APPROVED_AND_RAN";
/// The held call's result once its provider let it go for a message.
const RELEASED: &str = "RELEASED_TO_BACKGROUND";
pub(crate) const MESSAGE: &str = "HELD_MESSAGE: look at this first.";

/// What ends the hold.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Ends {
    /// The provider's own late result.
    Answer,
    /// The person's message.
    Person,
    /// An urgent message of the plan's owner.
    Urgent,
}

impl Ends {
    pub(crate) fn plan(self, plan: Value, owner: &str) -> Value {
        match self {
            Self::Urgent => with_urgent_owner(yielding(plan), owner),
            _ => yielding(plan),
        }
    }

    /// The module that sends the message, and the send.
    pub(crate) fn message(self, owner: &'static str) -> Option<(&'static str, Value)> {
        let send = json!({"prompt": MESSAGE, "send_id": "message", "delivery": "steer"});
        match self {
            Self::Answer => None,
            Self::Person => Some(("app", send)),
            Self::Urgent => {
                let mut send = send;
                send["yield"] = json!(true);
                send["notice"] = json!(true);
                Some((owner, send))
            }
        }
    }
}

/// Have `aft` hold each `bash` call, as for a person's consent.
pub(crate) fn hold_bash(provider: &FakeProvider) {
    let bash = ("aft".to_owned(), "bash".to_owned());
    *provider.tool_gate.lock().unwrap() = None;
    provider.yield_replies.lock().unwrap().clear();
    provider
        .result_formats
        .lock()
        .unwrap()
        .insert(bash.clone(), "tool-result/v1".into());
    provider.modules.lock().unwrap().insert("aft".into());
    provider.late_results.lock().unwrap().insert("aft".into());
    provider.call_yield.lock().unwrap().insert("aft".into());
    provider.held_release.lock().unwrap().insert(
        "aft".into(),
        json!({"content": [{"type": "text", "text": RELEASED}]}),
    );
    provider.tool_replies.lock().unwrap().insert(
        bash,
        json!({"content": [{"type": "text", "text": "HELD_INTERIM"}],
            "held": {"reason": "consent"}}),
    );
}

/// Wait until run `run` waits for the held `bash` call, check that every surface says so,
/// and answer the call's key. `call` asks the runner as the session's owner.
pub(crate) async fn until_held<F: std::future::Future<Output = Value>>(
    provider: &FakeProvider,
    run: &str,
    call: impl Fn(&'static str, Value) -> F,
) -> String {
    let key = bash_call_key(provider).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let status = loop {
        let status = call("run.status", json!({"run_id": run})).await;
        if status["held_calls"].is_array() {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "never held: {status}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let [held] = status["held_calls"].as_array().unwrap().as_slice() else {
        panic!("{status}")
    };
    let since = &held["held_at_ms"];
    assert_eq!(
        *held,
        json!({"call_key": key, "tool": "bash", "provider": "aft", "reason": "consent",
            "held_at_ms": since})
    );
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(status["reason"], "tool_held", "{status}");
    assert_eq!(
        status["awaits"],
        json!({"party": "runner", "reason": "tool_held", "since_ms": since})
    );
    let head = call("session.head", json!({})).await;
    for member in ["state", "reason", "awaits"] {
        assert_eq!(head["last_run_state"][member], status[member], "{head}");
    }
    key
}

/// End the hold of call `key` as `ends` says, when no message does.
pub(crate) fn answer(provider: &FakeProvider, key: &str, ends: Ends) {
    if ends == Ends::Answer {
        finish(provider, key, APPROVED);
    }
}

/// The run ended with `status` after the hold, and `requests` are the model's requests in
/// order. The call's result went out in one of them, with the message beside it.
pub(crate) fn check_continued(
    provider: &FakeProvider,
    key: &str,
    status: &Value,
    requests: &[String],
    ends: Ends,
) {
    assert_eq!(status["state"], "completed", "{status}");
    for member in ["held_calls", "awaits", "reason"] {
        assert!(status.get(member).is_none(), "{member}: {status}");
    }
    let asks: Vec<Value> = provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "tool.yield")
        .map(|(_, body)| body["arguments"].clone())
        .collect();
    let (result, reason) = match ends {
        Ends::Answer => (APPROVED, None),
        Ends::Person => (RELEASED, Some("person_message")),
        Ends::Urgent => (RELEASED, Some("urgent_notice")),
    };
    let expected: Vec<Value> = reason
        .into_iter()
        .map(|reason| json!({"call_key": key, "reason": reason}))
        .collect();
    assert_eq!(asks, expected);
    let next = requests
        .iter()
        .find(|text| text.contains(result))
        .unwrap_or_else(|| panic!("no request carries the call's result: {requests:#?}"));
    if ends != Ends::Answer {
        assert!(
            next.contains(MESSAGE),
            "the message didn't join the run at its next step: {next}"
        );
    }
    for text in requests {
        assert!(!text.contains("HELD_INTERIM"), "{text}");
        assert!(!text.contains("HANDED-BACK CALL FINISHED"), "{text}");
        assert!(!text.contains("LATE TOOL RESULT"), "{text}");
    }
}

fn texts(captures: Vec<Value>) -> Vec<String> {
    captures
        .iter()
        .map(|request| request["body"].to_string())
        .collect()
}

/// A call that an earlier run of the module left held is let go for a message too: the
/// request goes out once more, and the answer is the call's result, with no notice.
#[tokio::test]
async fn a_message_after_a_restart_lets_an_inherited_held_call_go() {
    use crate::runner::stand_in::{binding_as, fixture, owner};
    use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
    let f = fixture();
    hold_bash(&f.provider);
    let reference = owner().session_ref().unwrap();
    let plan = Ends::Person.plan(crate::runner::tests::worker_plan(), "prefrontal-core");
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "work on it", "send_id": "first", "plan": plan}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    let scope = serde_json::to_string(&session.launch.scope.unwrap()).unwrap();
    for (key, releasable) in [("msg_1/a", true), ("msg_1/b", false)] {
        let record = ToolCallRecord {
            tool_route: None,
            call_key: key.into(),
            tool_call_id: key.into(),
            incarnation: "earlier".into(),
            provider: "aft".into(),
            tool: "bash".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: scope.clone(),
            deadline_at: 1,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        assert!(f.runner.record_tool_call(&reference, &record).unwrap());
        assert!(f
            .runner
            .hold_tool_call(&reference, key, "earlier", 1, Some(("consent", releasable)))
            .unwrap());
    }
    let _tools = crate::head_tools::HeadTools::new(
        f.runner.clone(),
        std::sync::Arc::new(crate::bridge::shim_v4::Transport::default()),
        f.ledger.clone(),
        Some(f.host.clone() as std::sync::Arc<dyn crate::runner::host::Host>),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (module, send) = Ends::Person.message("prefrontal-core").unwrap();
    f.call(&binding_as(module), "session.send", send)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let settled = loop {
        let record = f.runner.tool_call_record(&reference, "msg_1/a").unwrap();
        let record = record.unwrap();
        if record.state != CallState::Held {
            break record;
        }
        assert!(tokio::time::Instant::now() < deadline, "never let go");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(settled.outcome.unwrap().to_string().contains(RELEASED));
    let asks: Vec<Value> = (f.provider.requests.lock().unwrap().iter())
        .filter(|(_, body)| body["name"] == "tool.yield")
        .map(|(_, body)| body["arguments"].clone())
        .collect();
    assert_eq!(
        asks,
        [json!({"call_key": "msg_1/a", "reason": "person_message"})]
    );
    assert!(f.runner.waiting_notices().unwrap().is_empty());
}

async fn opencode2(ends: Ends) {
    use crate::runner::tests_opencode2_real::{model, plan, Rig};
    let rig = Rig::start("real-opencode2-held-call").await;
    hold_bash(&rig.provider);
    let binding = rig.binding("ses_held");
    let plan = ends.plan(plan(&["aft", "prefrontal-core"]), "prefrontal-core");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN, then go on.", "send_id": "start",
                "model": model(), "plan": plan}),
        )
        .await;
    let run = started["run_id"].as_str().unwrap();
    let key = until_held(&rig.provider, run, |method, params| {
        rig.call(&binding, method, params)
    })
    .await;
    if let Some((module, send)) = ends.message("prefrontal-core") {
        let mut sender = binding.clone();
        sender.principal = Some(subc_protocol::Principal::Reserved {
            module_id: module.into(),
        });
        rig.call(&sender, "session.send", send).await;
    }
    answer(&rig.provider, &key, ends);
    let run = &started["run_id"];
    let status = crate::runner::tests::settle(&rig.runner, &binding, run, 120).await;
    check_continued(&rig.provider, &key, &status, &texts(rig.captures()), ends);
}

async fn pi(ends: Ends) {
    use crate::pi_head::open::tests as pi;
    let (f, real, core) =
        crate::runner::tests_call_yield::pi_head_with_plan(|plan| ends.plan(plan, "core")).await;
    let runner = pi::runner(&f);
    let provider = pi::provider(&f);
    hold_bash(&provider);
    let started = pi::went_out(
        &runner,
        &core,
        &json!({"send_id": "start", "prompt": "TOOL_TURN, then go on."}),
    )
    .await;
    let run = started["run_id"].as_str().unwrap();
    let key = until_held(&provider, run, |method, params| {
        let (runner, core) = (&runner, &core);
        async move { pi::call_as(runner, core, method, params).await.unwrap() }
    })
    .await;
    if let Some((module, send)) = ends.message("core") {
        let sender = pi::head_binding(&real.session, module);
        pi::call_as(&runner, &sender, "session.send", send)
            .await
            .unwrap();
    }
    answer(&provider, &key, ends);
    let status = crate::runner::tests::settle(&runner, &core, &started["run_id"], 120).await;
    let requests = texts(pi::captures(real.port));
    check_continued(&provider, &key, &status, &requests, ends);
    drop(real);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_held_call_waits_for_its_late_answer() {
    opencode2(Ends::Answer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_message_lets_a_held_call_go() {
    opencode2(Ends::Person).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_urgent_message_lets_a_held_call_go() {
    opencode2(Ends::Urgent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_a_held_call_waits_for_its_late_answer() {
    pi(Ends::Answer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_a_message_lets_a_held_call_go() {
    pi(Ends::Person).await;
    pi(Ends::Urgent).await;
}
