//! What a chat's first send allows its model: no tools, and replies of a given length.
use super::*;

/// The agent's own request for a chat's title has this system text.
const TITLE: &str = "You are a conversation title generator";

/// The model requests of the chats' turns, also those without tools.
fn turns_from(rig: &Rig, from: usize) -> Vec<Value> {
    rig.requests()
        .into_iter()
        .skip(from)
        .filter(|request| !is_title(request))
        .collect()
}

fn is_title(request: &Value) -> bool {
    request["systemInstruction"]["parts"][0]["text"]
        .as_str()
        .is_some_and(|text| text.starts_with(TITLE))
}

/// A send that starts a chat with `members`.
fn opening(id: &str, prompt: &str, members: Value) -> Value {
    let mut send = json!({"send_id": id, "prompt": prompt, "plan": plan(),
        "model": {"provider": "google", "model": AGENT_MODEL}});
    send.as_object_mut()
        .unwrap()
        .extend(members.as_object().unwrap().clone());
    send
}

async fn completed(module: &Module, binding: &Binding, send: Value) -> (Value, Value) {
    let run = module.start_run_with(binding, send).await;
    let status = settle(&module.runner, binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    (run, status)
}

fn no_tools_in(requests: &[Value]) {
    assert!(!requests.is_empty());
    for request in requests {
        for member in ["tools", "toolConfig"] {
            assert!(request.get(member).is_none(), "{member}: {request}");
        }
    }
}

/// The results the last request of the chat gives for calls of `tool`.
fn answers_to(rig: &Rig, tool: &str) -> Vec<Value> {
    turns_from(rig, 0).last().unwrap()["contents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|item| item["parts"].as_array().unwrap())
        .map(|part| part["functionResponse"].clone())
        .filter(|answer| answer["name"] == tool)
        .collect()
}

/// A chat started with `tools: []` under a plan with a tool. No request of it, from the first
/// on and after a restart, names a tool, neither the plan's nor the three the agent declares
/// by itself. A model that calls one all the same gets an error and nothing runs. The list
/// can't be sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_chat_without_tools_offers_and_runs_none() {
    let rig = Rig::new();
    let mut module = rig.start().await;
    let owner = rig.binding();
    let first = opening("first", "Just answer.", json!({"tools": []}));
    completed(&module, &owner, first).await;
    for (at, tool) in [
        "list_resources",
        "read_resource",
        "manage_task",
        "mcp_thalamus_echo",
    ]
    .into_iter()
    .enumerate()
    {
        if at == 2 {
            module.stop().await;
            module = rig.start().await;
            module.runner.background_recovery().await;
        }
        let send = json!({"send_id": tool, "prompt": format!("ANTIGRAVITY_CALLS:{tool}")});
        let (run, _) = completed(&module, &owner, send).await;
        let answers = answers_to(&rig, tool);
        assert_eq!(answers.len(), 1, "{tool}: {answers:?}");
        assert!(
            answers[0]["response"]["error"].is_string(),
            "{tool} ran: {answers:?}"
        );
        // The agent has the two resource tools only beside a plan's tools.
        let refused = if tool == "manage_task" {
            "manage_task is disabled; there are no tools in this plan"
        } else {
            "unknown tool"
        };
        assert!(answers[0].to_string().contains(refused), "{answers:?}");
        let calls = module
            .call(&owner, "run.tool_calls", json!({"run_id": run}))
            .await;
        for call in calls["calls"].as_array().unwrap() {
            assert_ne!(call["outcome"], "succeeded", "{calls}");
        }
    }
    assert_eq!(echo_calls(&rig), 0);
    no_tools_in(&rig.requests());
    let again = refused(
        &module,
        &owner,
        "session.send",
        json!({"send_id": "again", "prompt": "Once more.", "tools": []}),
    )
    .await;
    assert_eq!(again.code, "invalid_params", "{again:?}");
    assert_eq!(again.detail.unwrap()["field"], "tools");
    module.stop().await;
}

/// Structured output in `submit_tool` mode needs one tool. As on OpenCode 2 and Claude Code, a
/// chat without tools is offered `submit_result` for a run that asks for it, and that alone.
/// The agent then has its resource tools too, which the model isn't told of and can't run. The
/// next run is offered nothing again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_chat_without_tools_can_still_hand_in_its_output() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let asks = json!({"tools": [], "structured_output": structured("submit_tool")});
    let prompt = "ANTIGRAVITY_CALLS:list_resources, then ANTIGRAVITY_SUBMIT";
    let send = opening("submit", prompt, asks);
    let (_, status) = completed(&module, &owner, send).await;
    let output = &status["structured_output"];
    assert_eq!(output["validation"], "passed", "{status}");
    assert_eq!(output["value"], json!({"n": 42}), "{status}");
    let sent = turns_from(&rig, 0);
    assert_eq!(sent.len(), 2, "{sent:?}");
    for request in &sent {
        let names: Vec<_> = request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|group| group["functionDeclarations"].as_array().unwrap())
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["mcp_thalamus_submit_result"]);
    }
    let refused = answers_to(&rig, "list_resources");
    assert!(
        refused[0]
            .to_string()
            .contains("list_resources is disabled; use the plan's tools: submit_result"),
        "{refused:?}"
    );
    let from = rig.requests().len();
    let send = json!({"send_id": "plain", "prompt": "Just answer."});
    completed(&module, &owner, send).await;
    no_tools_in(&turns_from(&rig, from));
    module.stop().await;
}

/// Magic Context's summaries run in chats of their own. A module that hosts Antigravity alone
/// names it for them in the compaction Setup, and such a chat, sent as Magic Context sends it,
/// starts without tools, answers within its limits and is erased when it is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_writes_a_chats_summary_itself() {
    let rig = Rig::new();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let owner = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let run = module
        .start_run_planned(&owner, "chat", "A long talk.", managed)
        .await;
    settle(&module.runner, &owner, &run, 45).await;
    let setup = mc.calls_to("compaction.setup").pop().unwrap();
    assert_eq!(setup["params"]["child_harness"], HARNESS, "{setup}");

    let mut child = rig.binding();
    child.identity = BindIdentity::new(HARNESS, "antigravity-summary");
    let limits = json!({"tools": [], "generation": {"max_output_tokens": 32_000},
        "stop_when": {"max_steps": 1}});
    let from = rig.requests().len();
    let send = opening("summary", "ANTIGRAVITY_SAYS:They talked at length.", limits);
    let (run, status) = completed(&module, &child, send).await;
    assert_eq!(status["finish"], "stop", "{status}");
    let result = module
        .call(&child, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(
        result["final_message"]["text"], "They talked at length.",
        "{result}"
    );
    let sent = turns_from(&rig, from);
    assert_eq!(sent.len(), 1, "{sent:?}");
    no_tools_in(&sent);
    assert_eq!(sent[0]["generationConfig"]["maxOutputTokens"], 32_000);
    let folder = module
        .host
        .open_session(&child.session_ref().unwrap())
        .unwrap()
        .folder
        .clone();
    module.call(&child, "session.release", json!({})).await;
    until("the summary's chat is erased", async || {
        (!folder.exists()).then_some(())
    })
    .await;
    module.stop().await;
}

fn output_limits(requests: &[Value]) -> Vec<Value> {
    requests
        .iter()
        .map(|request| request["generationConfig"]["maxOutputTokens"].clone())
        .collect()
}

/// Every reply of a chat is held to the limit of its first send, in each step and after a
/// restart, but never to more than the agent asks for itself. The agent's request for a title
/// stays as it is. When routing names a lower limit with the run's account, that one holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_no_reply_may_be_longer_than_the_send_allows() {
    let rig = Rig::new();
    let mut module = rig.start().await;
    let owner = rig.binding();
    let zero = json!({"generation": {"max_output_tokens": 0}});
    let bad = refused(
        &module,
        &owner,
        "session.send",
        opening("zero", "Go.", zero),
    )
    .await;
    assert_eq!(bad.detail.unwrap()["field"], "generation.max_output_tokens");
    let limit = json!({"generation": {"max_output_tokens": 300}});
    completed(&module, &owner, opening("steps", PROMPT, limit)).await;
    module.stop().await;
    module = rig.start().await;
    module.runner.background_recovery().await;
    let next = json!({"send_id": "next", "prompt": "Go on."});
    completed(&module, &owner, next).await;
    assert_eq!(output_limits(&turns_from(&rig, 0)), [300, 300, 300]);
    let titles: Vec<_> = rig.requests().into_iter().filter(is_title).collect();
    assert!(!titles.is_empty(), "the agent asked for no title");
    // Newer versions of the agent limit a title themselves.
    let limits = output_limits(&titles);
    assert!(limits.iter().all(|limit| *limit != 300), "{limits:?}");

    let mut generous = rig.binding();
    generous.identity = BindIdentity::new(HARNESS, "antigravity-generous");
    let from = rig.requests().len();
    let limit = json!({"generation": {"max_output_tokens": 100_000}});
    completed(&module, &generous, opening("generous", "Go.", limit)).await;
    assert_eq!(output_limits(&turns_from(&rig, from)), [65_536]);
    module.stop().await;

    let vault = FakeResolver::new(
        (0..12).map(|_| credential(37, Some("fixture-project"), "stand-in-token")),
    );
    let module = rig.start_with_vault(Some(vault)).await;
    let routes = crate::routing::tests::Fake::new();
    *routes.answer.lock().unwrap() = Ok(json!({
        "account": {"account_id": "fixture-account", "credential_id": "fixture-credential"},
        "limits": {"output_tokens": 200, "source": {"output_tokens": {"from": "catalog"}}}}));
    module
        .runner
        .set_routing(crate::routing::Relay::new(routes));
    let from = rig.requests().len();
    let routed = json!({"send_id": "routed", "prompt": "Go on."});
    completed(&module, &owner, routed).await;
    assert_eq!(output_limits(&turns_from(&rig, from)), [200]);
    module.stop().await;
}

/// A send's temperature is in each request of its own run, and in none of the next run's nor in
/// the agent's own request for a title.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_sends_temperature_reaches_its_own_run_only() {
    let temperatures = |requests: &[Value]| -> Vec<Value> {
        requests
            .iter()
            .map(|request| request["generationConfig"]["temperature"].clone())
            .collect()
    };
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let warm = json!({"generation": {"temperature": 0.2}});
    completed(&module, &owner, opening("warm", PROMPT, warm)).await;
    let own = turns_from(&rig, 0);
    assert_eq!(temperatures(&own), [0.2, 0.2]);
    let from = rig.requests().len();
    completed(
        &module,
        &owner,
        json!({"send_id": "next", "prompt": "Go on."}),
    )
    .await;
    let next = turns_from(&rig, from);
    assert_eq!(next.len(), 1);
    assert!(temperatures(&next).iter().all(|value| *value != 0.2));
    let titles: Vec<_> = rig.requests().into_iter().filter(is_title).collect();
    assert!(temperatures(&titles).iter().all(|value| *value != 0.2));
    module.stop().await;
}

/// Google ends a reply at its output limit after its first words. The agent alone would throw
/// it away and ask again; the gateway tells it that the reply ended, so the words stay: live,
/// in every read, in the next request and after a restart. The run is `completed` and says
/// `length`. A call that came whole before the cut runs, and the run goes on with its result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_keeps_a_reply_cut_at_its_limit() {
    const WORDS: &str = "The first words of a long ans";
    let rig = Rig::new();
    let mut module = rig.start().await;
    let owner = rig.binding();
    let prompt = "ANTIGRAVITY_ENDS:MAX_TOKENS:thought,text:always";
    let limit = json!({"generation": {"max_output_tokens": 300}});
    let run = module
        .start_run_with(&owner, opening("cut", prompt, limit))
        .await;
    let mut subscription = module
        .runner
        .subscribe(&owner, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames: Vec<Value> = Vec::new();
    until("the cut run's end in the feed", async || {
        frames.extend(module.runner.poll_later(&mut subscription).await.unwrap());
        frames
            .iter()
            .any(|frame| frame["event"]["type"] == "run_finished")
            .then_some(())
    })
    .await;
    drop(subscription);
    let live: String = frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "text_delta")
        .map(|frame| frame["event"]["delta"].as_str().unwrap())
        .collect();
    assert_eq!(live, WORDS, "{frames:#?}");
    assert!(
        !frames
            .iter()
            .any(|frame| frame["event"]["type"] == "display_reset"),
        "the words were taken back: {frames:#?}"
    );
    assert_eq!(turns_from(&rig, 0).len(), 1, "the agent asked again");

    for restarted in [false, true] {
        if restarted {
            module.stop().await;
            module = rig.start().await;
            module.runner.background_recovery().await;
        }
        for method in ["run.status", "run.result"] {
            let answer = module.call(&owner, method, json!({"run_id": run})).await;
            assert_eq!(answer["state"], "completed", "{method}: {answer}");
            assert_eq!(answer["finish"], "length", "{method}: {answer}");
            if method == "run.result" {
                assert_eq!(answer["final_message"]["text"], WORDS, "{answer}");
            }
        }
        let read = module.call(&owner, "session.read", json!({})).await;
        assert!(read.to_string().contains(WORDS), "{read}");
        let id = format!("after-{restarted}");
        let send = json!({"send_id": id, "prompt": "Go on."});
        completed(&module, &owner, send).await;
        let next = items(turns_from(&rig, 0).last().unwrap());
        assert_eq!(next[1], format!("model: {WORDS}"), "{next:?}");
    }

    let from = rig.requests().len();
    let send = json!({"send_id": "call", "prompt": "ANTIGRAVITY_ENDS:MAX_TOKENS:text,call"});
    let (run, status) = completed(&module, &owner, send).await;
    assert_eq!(status["finish"], "stop", "{status}");
    assert_eq!(echo_calls(&rig), 1);
    assert_eq!(turns_from(&rig, from).len(), 2);
    let result = module
        .call(&owner, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(
        result["final_message"]["text"], "Stand-in final response.",
        "{result}"
    );
    module.stop().await;
}

/// A reply that Google cuts while the model still thinks has no words to keep, and neither has
/// an empty one. The agent (1.6.1) treats both alike: it stores the reply as failed, tells the
/// model "A response attempt was discarded because its combined reasoning and output exceeded
/// the output token limit" and asks again, up to four times. A later reply that comes whole is
/// the run's answer. If all five are cut, the agent ends its turn without an answer, and the
/// run ends `error` with `finish: "length"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_asks_again_after_a_reply_cut_before_its_first_word() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let open = opening("open", "Hello.", json!({}));
    completed(&module, &owner, open).await;
    for (id, holds) in [("thinking", "thought"), ("empty", "")] {
        let from = rig.requests().len();
        let prompt = format!("ANTIGRAVITY_ENDS:MAX_TOKENS:{holds}");
        let send = json!({"send_id": id, "prompt": prompt});
        let (_, status) = completed(&module, &owner, send).await;
        assert_eq!(status["finish"], "stop", "{id}: {status}");
        let sent = turns_from(&rig, from);
        assert_eq!(sent.len(), 2, "{id}: {sent:?}");
        let note = items(&sent[1]).pop().unwrap();
        assert!(
            note.starts_with("user: Error: A response attempt was discarded"),
            "{id}: {note}"
        );
    }
    let from = rig.requests().len();
    let send = json!({"send_id": "never", "prompt": "ANTIGRAVITY_ENDS:MAX_TOKENS:thought:always"});
    let run = module.start_run_with(&owner, send).await;
    let status = settle(&module.runner, &owner, &run, 90).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["finish"], "length", "{status}");
    assert_eq!(turns_from(&rig, from).len(), 5);
    module.stop().await;
}
