//! Real Claude Code tests of the run limits a Claude Code session honours, all held
//! by the module rather than by Claude Code: the step limit (`stop_when.max_steps`) at the
//! MCP gate and the gateway, the output cap (`generation.max_output_tokens`) as each
//! request's `max_tokens`, and `tools: []` as a session offered no tool. They use the
//! parent module's rig.
use super::groups::reply_as;
use super::live::Watch;
use super::rendering::{default_text_plan, system_texts, DEFAULT_TEXT};
use super::*;

/// Wait until `run.tool_calls` lists `count` calls of `run`, none still `indeterminate`
/// (the step that made a call, and its result, are taken in from the session file after
/// the run's end is reported), and return them.
async fn listed(
    rig: &Rig,
    binding: &super::super::Binding,
    run: &Value,
    count: usize,
) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let page = rig
            .call(binding, "run.tool_calls", json!({"run_id": run}))
            .await;
        let calls = page["calls"].as_array().cloned().unwrap_or_default();
        if calls.len() == count && calls.iter().all(|call| call["outcome"] != "indeterminate") {
            return calls;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run {run}'s calls never all settled: {page}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// The bodies of the model requests the gateway's stand-in provider received, in order.
fn received(routed: &Routed) -> Vec<Value> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|got| serde_json::from_slice(&got.body).ok())
        .collect()
}

/// A 429 the provider asks Claude Code to retry at once.
fn retried_429() -> crate::claude_code::gateway::tests::Reply {
    let mut retry = refusal(429, "rate_limit_error", &[]);
    retry.headers.retain(|(name, _)| *name != "x-should-retry");
    retry.headers.push(("x-should-retry", "true".into()));
    retry.headers.push(("retry-after", "0".into()));
    retry
}

/// A session admitted with a step limit of two by a run that only answers (which
/// completes after one step) then runs a turn whose model keeps calling `echo`. That run
/// takes exactly two model steps, one of whose requests the provider refused with a 429
/// that Claude Code retried: the first step's call runs, the second step's is refused unrun
/// at the MCP gate,
/// and the request after it never reaches the provider. The run ends `max_steps`, and a
/// subscriber sees its end once and last. The refused call reads `not_executed` (the live
/// frame's `denied`) with no schema pin on `run.tool_calls`, `session.history`, the display
/// facts and the live frames. The next run's first request carries the rows Claude Code
/// wrote for the stopped turn as it wrote them, and that run counts its own steps: its
/// text answer completes it after one step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_ends_a_run_at_its_step_limit() {
    let rig = Rig::start("real-claude-code-max-steps").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-max-steps");
    // The session is admitted with its step limit by a run that only answers.
    routed.answer([reply_as("msg_steps_ready", "Ready.")]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "get ready", "send_id": "steps-0", "model": model(),
                "plan": plan(), "stop_when": {"max_steps": 2}}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let before = received(&routed).len();
    let mut watch = Watch::live(&rig, &binding).await;
    routed.answer([
        echo_call_reply("msg_step_one", "toolu_step_one"),
        retried_429(),
        echo_call_reply("msg_step_two", "toolu_step_two"),
    ]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "call echo as often as you can", "send_id": "steps-1"}),
        )
        .await;
    watch.until_ended(&rig, &run).await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "max_steps", "{status}");
    watch.each_once_and_ended_last(&run);
    // Two steps went to the provider, one of them twice; nothing after them.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let sent = received(&routed);
    assert_eq!(
        sent.len() - before,
        3,
        "{:#?}",
        sent[before..]
            .iter()
            .map(|body| &body["messages"])
            .collect::<Vec<_>>()
    );
    assert_eq!(rig.echo_keys(), ["msg_step_one/toolu_step_one"]);
    assert_eq!(
        rig.call(&binding, "run.status", json!({"run_id": run}))
            .await["usage"]["steps"],
        2
    );

    // The next run's first request carries the stopped turn's rows as Claude Code wrote
    // them, and the run completes on its one answer.
    routed.answer([reply_as("msg_steps_next", "The next run.")]);
    let next_run = rig
        .start_run(
            &binding,
            json!({"prompt": "now just answer", "send_id": "steps-2"}),
        )
        .await;
    let next = settle(&rig.runner, &binding, &next_run, 120).await;
    assert_eq!(next["state"], "completed", "{next}");
    let sent = received(&routed);
    assert_eq!(sent.len() - before, 4, "the next run took one request");
    let carried = sent[before + 3]["messages"].to_string();
    assert!(
        carried.contains("toolu_step_two")
            && carried.contains(crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT),
        "the next run's request lost the refused call: {carried}"
    );
    assert_eq!(
        rig.call(&binding, "run.status", json!({"run_id": next_run}))
            .await["usage"]["steps"],
        1
    );

    // The refused call on each surface: never run, no pin.
    let calls = listed(&rig, &binding, &run, 2).await;
    assert_eq!(
        calls[0]["call_key"], "msg_step_one/toolu_step_one",
        "{calls:?}"
    );
    assert_eq!(calls[0]["outcome"], "succeeded", "{calls:?}");
    let refused = &calls[1];
    assert_eq!(
        refused["call_key"], "msg_step_two/toolu_step_two",
        "{refused}"
    );
    assert_eq!(refused["outcome"], "not_executed", "{refused}");
    assert!(refused["dispatched_to"].is_null(), "{refused}");
    assert!(refused.get("schema_pin").is_none(), "{refused}");
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    assert!(
        history
            .to_string()
            .contains(crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT),
        "the refusal isn't served: {history}"
    );
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await;
    let times: Vec<Value> = entries(&read)
        .iter()
        .flat_map(|entry| entry["tool_times"].as_array().cloned().unwrap_or_default())
        .filter(|time| time["tool_call_id"] == "toolu_step_two")
        .collect();
    assert_eq!(times.len(), 1, "{read}");
    assert_eq!(
        times[0]["call_key"], "msg_step_two/toolu_step_two",
        "{read}"
    );
    assert!(times[0]["schema_pin"].is_null(), "{read}");
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await;
    let parts: Vec<Value> = entries(&display)
        .iter()
        .flat_map(|entry| {
            entry["row"]["parts"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|part| part["type"] == "tool_call" && part["tool_call_id"] == "toolu_step_two")
        .collect();
    assert_eq!(parts.len(), 1, "{display}");
    assert!(parts[0]["schema_pin"].is_null(), "{display}");
    let finished: Vec<&Value> = watch
        .events()
        .iter()
        .filter(|event| {
            event["type"] == "tool_finished" && event["tool_call_id"] == "toolu_step_two"
        })
        .collect();
    assert_eq!(finished.len(), 1, "{:#?}", watch.events());
    assert_eq!(finished[0]["outcome"], "denied", "{}", finished[0]);
    assert!(finished[0]["schema_pin"].is_null(), "{}", finished[0]);
}

/// A run whose step limit is one and whose only step answers in words completes, as does
/// one whose limit is three: neither is stopped, and no request follows the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_completes_a_run_that_answers_within_its_step_limit() {
    let rig = Rig::start("real-claude-code-max-steps-text").await;
    let routed = rig.route_through_gateway().await;
    for (session, max) in [("cc-steps-text-at", 1), ("cc-steps-text-before", 3)] {
        let before = received(&routed).len();
        routed.answer([text_reply("In words.")]);
        let binding = rig.binding(session);
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "answer in words", "send_id": format!("{session}-1"),
                    "model": model(), "plan": plan(), "stop_when": {"max_steps": max}}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{session}: {status}");
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert_eq!(received(&routed).len(), before + 1, "{session}");
    }
}

/// A session admitted with an output cap and a provider's default plan text sends every
/// model request with that cap as its `max_tokens` and that text as its one plan-text
/// system block, through the module's gateway, on a fresh launch and after a module
/// restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_caps_each_request_at_the_sessions_output_cap() {
    let mut rig = Rig::start("real-claude-code-output-cap").await;
    let _gateway = rig.through_gateway().await;
    rig.provider
        .system_text_default
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), DEFAULT_TEXT.to_owned());
    let binding = rig.binding("cc-output-cap");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "cap-1",
                "model": model(), "plan": default_text_plan(),
                "generation": {"max_output_tokens": 300}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let first = rig.requests();
    assert_eq!(first.len(), 2, "one request per step");
    rig.restart().await;
    let _gateway = rig.through_gateway().await;
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] after the restart", "send_id": "cap-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let all = rig.requests();
    assert_eq!(all.len(), 3, "the restarted run took one request");
    for (index, request) in all.iter().enumerate() {
        assert_eq!(request["max_tokens"], 300, "request {index}");
        let texts = system_texts(request);
        assert_eq!(
            texts.iter().filter(|text| *text == DEFAULT_TEXT).count(),
            1,
            "request {index}: {texts:?}"
        );
    }
}

/// A send's temperature is in each request of its own run, and in none of the next run's. A
/// model that Claude Code lets think in every request gets none, and its run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_sends_temperature_reaches_its_own_run_only() {
    let rig = Rig::start("real-claude-code-temperature").await;
    let _gateway = rig.through_gateway().await;
    for (session, model, thinks) in [
        ("cc-warm", "claude-3-5-haiku-20241022", false),
        ("cc-thinks", "claude-haiku-5-5", true),
    ] {
        let from = rig.requests().len();
        let binding = rig.binding(session);
        let first = json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "first",
            "model": {"provider": "anthropic", "model": model}, "plan": default_text_plan(),
            "generation": {"temperature": 0.2}});
        let second = json!({"prompt": "[[script:plain]] SECOND_RUN", "send_id": "second"});
        for send in [first, second] {
            let status = rig.turn(&binding, send).await;
            assert_eq!(status["state"], "completed", "{session}: {status}");
        }
        let requests = &rig.requests()[from..];
        assert_eq!(requests.len(), 3, "{session}");
        for (index, request) in requests.iter().enumerate() {
            let thinking = !matches!(
                request["thinking"]["type"].as_str(),
                None | Some("disabled")
            );
            assert_eq!(
                thinking, thinks,
                "{session} {index}: {}",
                request["thinking"]
            );
            let carries = request["temperature"] == 0.2;
            assert_eq!(carries, !thinks && index < 2, "{session} {index}");
        }
    }
}

/// A session admitted with `tools: []` is offered no tool: two runs in a row and a run
/// after a module restart each go to the model (the gateway refuses none of them) with
/// no tool, and complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_offers_a_no_tools_session_no_tool() {
    let mut rig = Rig::start("real-claude-code-no-tools").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-no-tools");
    let sends = [
        json!({"prompt": "[[script:plain]] first", "send_id": "bare-1", "model": model(),
            "plan": plan(), "tools": []}),
        json!({"prompt": "[[script:plain]] second", "send_id": "bare-2"}),
        json!({"prompt": "[[script:plain]] after the restart", "send_id": "bare-3"}),
    ];
    for (index, send) in sends.into_iter().enumerate() {
        if index == 2 {
            rig.restart().await;
        }
        let _gateway = if index == 2 {
            Some(rig.through_gateway().await)
        } else {
            None
        };
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "run {index}: {status}");
    }
    // The stand-in labels a request offering no tools a side request; only the main
    // thread's requests get through the gateway, so every one it received is one.
    let requests: Vec<Value> = std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| {
            entry["path"]
                .as_str()
                .is_some_and(|path| path.starts_with("/v1/messages?") || path == "/v1/messages")
        })
        .filter_map(|entry| serde_json::from_str(entry["body"].as_str()?).ok())
        .collect();
    assert_eq!(requests.len(), 3, "one request per run");
    for (index, request) in requests.iter().enumerate() {
        let offered = request["tools"].as_array().cloned().unwrap_or_default();
        assert!(offered.is_empty(), "request {index} offered {offered:?}");
    }
    assert!(rig.echo_keys().is_empty());
}

fn incomplete_reply(label: &str) -> crate::claude_code::gateway::tests::Reply {
    let mut reply = super::structured_output::tool_reply(label, &[("echo", json!({"text":"hi"}))]);
    let body = String::from_utf8(reply.body).unwrap();
    let prefix = serde_json::to_string("{\"text\":\"hi").unwrap();
    let full = serde_json::to_string("{\"text\":\"hi\"}").unwrap();
    assert!(body.contains(&full), "{body}");
    reply.body = body
        .replace(&full, &prefix)
        .replace(
            "\"stop_reason\":\"tool_use\"",
            "\"stop_reason\":\"max_tokens\"",
        )
        .into_bytes();
    reply
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN; loopback stand-in model"]
async fn real_claude_code_cut_call_continues_and_three_cut_steps_end_run() {
    for cuts in [1, 3] {
        let rig = Rig::start("real-claude-code-length-cut-call").await;
        let routed = rig.route_through_gateway().await;
        let binding = rig.binding(&format!("length-cut-{cuts}"));
        routed.answer(
            (0..cuts)
                .map(|i| incomplete_reply(&format!("cut_{i}")))
                .chain([reply_as("msg_limit_continuation", "PROBE_DONE")]),
        );
        let mut send = json!({"prompt":"Use the scripted tool.","send_id":"cut-calls","model":model(),"plan":plan()});
        if cuts == 1 {
            send["generation"] = json!({"max_output_tokens":19});
        }
        let run = rig.start_run(&binding, send).await;
        let status = settle(&rig.runner, &binding, &run, 40).await;
        if cuts == 1 {
            assert_eq!(status["state"], "completed", "{status}");
            assert_eq!(status["finish"], "stop", "{status}");
        } else {
            assert_eq!(status["state"], "error", "{status}");
            assert_eq!(status["error"]["provider_code"], "output_limit", "{status}");
            assert_eq!(status["error"]["class"], "permanent", "{status}");
        }
        let requests = received(&routed);
        assert_eq!(
            requests.len(),
            if cuts == 1 { 2 } else { 3 },
            "{requests:?}"
        );
        assert!(rig.echo_keys().is_empty());
        for (i, call) in listed(&rig, &binding, &run, cuts).await.iter().enumerate() {
            assert_eq!(call["outcome"], "not_executed", "{call}");
            assert!(call.get("dispatched_to").is_none(), "{call}");
            assert_eq!(
                call["reason"].as_str(),
                (cuts == 1 || i < 2).then_some("arguments_incomplete"),
                "{call}"
            );
        }
    }
}
