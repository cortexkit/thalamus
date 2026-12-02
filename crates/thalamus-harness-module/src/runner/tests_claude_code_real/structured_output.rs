use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_provider_step_pair() {
    let rig = Rig::start("cc-provider-step-pair").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-provider-step-pair");
    routed.answer([
        tool_reply(
            "provider_step_pair",
            &[
                ("echo", json!({"text":"first"})),
                ("echo", json!({"text":"second"})),
            ],
        ),
        named_reply("msg_provider_step_final", "Done."),
    ]);
    let run = rig
        .start_run(
            &binding,
            json!({"send_id":"steps", "prompt":"Use both calls.","plan":plan(),"model":model()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 20).await;
    assert_eq!(status["state"], "completed", "{status}");
    let calls: Vec<_> = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "echo")
        .map(|(_, body)| body.clone())
        .collect();
    assert_eq!(calls.len(), 2, "{calls:?}");
    let mid = "msg_provider_step_pair";
    let read = rig
        .call(&binding, "session.read", json!({"from_ordinal":1}))
        .await;
    assert!(
        read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["mid"] == mid),
        "{read}"
    );
    assert_eq!(
        calls[0]["step"],
        json!({"message_id":mid,"index":0,"earlier":[],"done":[]})
    );
    assert_eq!(
        calls[1]["step"],
        json!({"message_id":mid,"index":1,"earlier":[0],"done":[0]})
    );
    eprintln!("CLAUDE_CODE_PROVIDER_STEP_BODY {}", calls[1]);
}

use crate::claude_code::gateway::tests::Reply;

fn member(mode: &str) -> Value {
    json!({"mode": mode, "schema": {"type":"object", "properties":{"n":{"type":"integer"}}, "required":["n"], "additionalProperties":false}})
}

pub(super) fn tool_reply(label: &str, calls: &[(&str, Value)]) -> Reply {
    let mut events = vec![
        json!({"type":"message_start", "message":{"id":format!("msg_{label}"),
        "type":"message", "role":"assistant", "model":"claude-haiku-5-5", "content":[],
        "stop_reason":null, "usage":{"input_tokens":10,"output_tokens":1}}}),
    ];
    for (index, (name, args)) in calls.iter().enumerate() {
        events.extend([
            json!({"type":"content_block_start", "index":index, "content_block":{
                "type":"tool_use", "id":format!("toolu_{label}_{index}"), "name":name, "input":{}}}),
            json!({"type":"content_block_delta", "index":index, "delta":{
                "type":"input_json_delta", "partial_json":args.to_string()}}),
            json!({"type":"content_block_stop", "index":index}),
        ]);
    }
    events.extend([
        json!({"type":"message_delta", "delta":{"stop_reason":"tool_use", "stop_sequence":null}, "usage":{"output_tokens":12}}),
        json!({"type":"message_stop"}),
    ]);
    Reply {
        status: 200,
        headers: vec![
            ("content-type", "text/event-stream".into()),
            ("anthropic-ratelimit-unified-status", "allowed".into()),
        ],
        body: events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>()
            .into_bytes(),
    }
}

pub(super) fn sample(name: &str, status: &Value, result: &Value) {
    let Some(folder) = std::env::var_os("THALAMUS_CC_STRUCTURED_OUTPUT_VECTORS") else {
        return;
    };
    let folder = PathBuf::from(folder);
    std::fs::create_dir_all(&folder).unwrap();
    let mut bytes =
        serde_json::to_vec_pretty(&json!({"run_status":status,"run_result":result})).unwrap();
    bytes.push(b'\n');
    std::fs::write(folder.join(format!("{name}.json")), bytes).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_structured_submit_ends_without_another_model_request() {
    let rig = Rig::start("real-cc-structured-submit").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-structured-submit");
    routed.answer([tool_reply(
        "structured_submit",
        &[("submit_result", json!({"n":1}))],
    )]);
    let run = rig
        .start_run(
            &binding,
            json!({"send_id":"submit", "prompt":"Submit one.",
        "plan":plan(), "model":model(), "structured_output":member("submit_tool")}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 12).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        status["structured_output"]["value"],
        json!({"n":1}),
        "{status}"
    );
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 1);
    let result = rig
        .call(&binding, "run.result", json!({"run_id":run}))
        .await;
    assert_eq!(status["structured_output"], result["structured_output"]);
    sample("submit-passed", &status, &result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_structured_submit_takes_precedence_at_the_step_limit() {
    let rig = Rig::start("cc-submit-at-limit").await;
    let routed = rig.route_through_gateway().await;
    for (label, calls, ending) in [
        (
            "cc_ordinary_limit",
            vec![("echo", json!({"text":"ordinary"}))],
            "max_steps",
        ),
        (
            "cc_submit_limit",
            vec![
                ("echo", json!({"text":"before"})),
                ("submit_result", json!({"n":42})),
                ("echo", json!({"text":"after"})),
            ],
            "completed",
        ),
    ] {
        let binding = rig.binding(label);
        routed.answer([tool_reply(label, &calls)]);
        let run = rig
            .start_run(
                &binding,
                json!({"send_id":label, "prompt":"Use one model step.",
                    "plan":plan(), "model":model(), "structured_output":member("submit_tool"),
                    "stop_when":{"max_steps":1}}),
            )
            .await;
        let status = settle(&rig.runner, &binding, &run, 20).await;
        assert_eq!(status["state"], ending, "{status}");
        if ending == "completed" {
            let output = &status["structured_output"];
            assert_eq!(output["value"], json!({"n":42}), "{output}");
            let siblings = output["skipped_siblings"].as_array().unwrap();
            assert_eq!(siblings.len(), 1, "{output}");
            assert_eq!(siblings[0]["tool_call_id"], "toolu_cc_submit_limit_2");
        }
        assert!(rig.echo_keys().is_empty(), "a final-step echo ran");
    }
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 2);
}

async fn run_case(
    rig: &Rig,
    binding: &super::super::Binding,
    send: Value,
    expected: &str,
) -> (Value, Value) {
    let run = rig.start_run(binding, send).await;
    let status = settle(&rig.runner, binding, &run, 20).await;
    assert_eq!(status["state"], "completed", "{status}");
    let result = rig.call(binding, "run.result", json!({"run_id":run})).await;
    assert_eq!(
        status["structured_output"]["validation"], expected,
        "{status}"
    );
    assert_eq!(status["structured_output"], result["structured_output"]);
    (status, result)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_structured_submit_gates_plain_and_read_only_siblings() {
    for (label, read_only) in [("siblings_plain", false), ("siblings_read_only", true)] {
        let rig = Rig::start(label).await;
        let routed = rig.route_through_gateway().await;
        let binding = rig.binding(label);
        let reference = binding.session_ref().unwrap();
        let held = Arc::new(tokio::sync::Notify::new());
        if read_only {
            mcp::READ_ONLY_LISTINGS
                .lock()
                .unwrap()
                .insert(reference.clone());
            mcp::STRUCTURED_REPLY_HOLDS
                .lock()
                .unwrap()
                .insert(format!("toolu_{label}_1"), held.clone());
        }
        routed.answer([tool_reply(
            label,
            &[
                ("echo", json!({"text":"before"})),
                ("submit_result", json!({"n":2})),
                ("echo", json!({"text":"after"})),
                ("submit_result", json!({"n":99})),
            ],
        )]);
        let run = rig
            .start_run(
                &binding,
                json!({"send_id":"siblings", "prompt":"Submit and test siblings.",
            "plan":plan(), "model":model(), "structured_output":member("submit_tool")}),
            )
            .await;
        if read_only {
            // The counted MCP response is still held: see the later call actually enter
            // the server before letting the submit answer go back to Claude Code.
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                loop {
                    if mcp::DISPATCH_TIMES
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|(id, _)| id == &format!("toolu_{label}_2"))
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("read-only sibling must arrive before the held submit reply");
            held.notify_one();
        }
        let status = settle(&rig.runner, &binding, &run, 20).await;
        assert_eq!(status["state"], "completed", "{status}");
        let output = &status["structured_output"];
        assert_eq!(output["value"], json!({"n":2}), "{status}");
        let skipped = output["skipped_siblings"]
            .as_array()
            .expect("skipped siblings");
        assert_eq!(skipped.len(), 2, "{output}");
        assert_eq!(skipped[0]["tool_call_id"], format!("toolu_{label}_2"));
        assert_eq!(skipped[1]["tool_call_id"], format!("toolu_{label}_3"));
        assert_eq!(rig.echo_keys(), [format!("msg_{label}/toolu_{label}_0")]);
        assert_eq!(routed.upstream.received.lock().unwrap().len(), 1);
        let result = rig
            .call(&binding, "run.result", json!({"run_id":run}))
            .await;
        assert_eq!(output, &result["structured_output"]);
        if read_only {
            sample("submit-skipped", &status, &result);
            mcp::READ_ONLY_LISTINGS.lock().unwrap().remove(&reference);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_structured_submit_failed_absent_and_follow_up() {
    let mut rig = Rig::start("real-cc-structured-follow").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-structured-follow");
    routed.answer([tool_reply(
        "structured_invalid",
        &[("submit_result", json!({"n":"wrong"}))],
    )]);
    let (status, result) = run_case(
        &rig,
        &binding,
        json!({"send_id":"invalid", "prompt":"Submit an invalid value.",
        "plan":plan(), "model":model(), "structured_output":member("submit_tool")}),
        "failed",
    )
    .await;
    assert!(!status["structured_output"]["errors"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 1);
    sample("submit-failed", &status, &result);
    let submitted_run = result["run_id"].clone();
    let submitted_output = result["structured_output"].clone();

    routed.answer([named_reply("msg_follow", "Revising.")]);
    let (status, result) = run_case(
        &rig,
        &binding,
        json!({"send_id":"follow", "prompt":"Revise the answer.",
        "structured_output":member("submit_tool")}),
        "absent",
    )
    .await;
    sample("submit-absent", &status, &result);
    let assert_follow = |routed: &Routed| {
        let requests = routed.upstream.received.lock().unwrap();
        let request: Value = serde_json::from_slice(&requests.last().unwrap().body).unwrap();
        let history = request["messages"].to_string();
        assert!(history.contains("toolu_structured_invalid_0"), "{history}");
        assert!(
            !history.contains("[Request interrupted by user]"),
            "{history}"
        );
    };
    assert_follow(&routed);

    rig.restart().await;
    let read = rig
        .call(&binding, "run.result", json!({"run_id": submitted_run}))
        .await;
    assert_eq!(read["state"], "completed", "{read}");
    assert_eq!(read["structured_output"], submitted_output);
    let routed = rig.route_through_gateway().await;
    routed.answer([named_reply(
        "msg_follow_restarted",
        "Revision after restart.",
    )]);
    let status = rig
        .turn(
            &binding,
            json!({"send_id":"after-restart", "prompt":"Revise again."}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_follow(&routed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_structured_final_text_uses_per_run_system_text() {
    let rig = Rig::start("real-cc-structured-text").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-structured-text");
    let reference = binding.session_ref().unwrap();
    routed.answer([
        named_reply("msg_text_passed", r#"{"n":3}"#),
        named_reply("msg_text_failed", r#"{"n":"no"}"#),
        named_reply("msg_text_plain", "Unstructured."),
    ]);
    let (status, result) = run_case(
        &rig,
        &binding,
        json!({"send_id":"pass", "prompt":"Return three.",
        "plan":plan(), "model":model(), "tools":[], "structured_output":member("final_text")}),
        "passed",
    )
    .await;
    assert_eq!(status["structured_output"]["value"], json!({"n":3}));
    sample("final-text-passed", &status, &result);
    let (status, result) = run_case(
        &rig,
        &binding,
        json!({"send_id":"fail", "prompt":"Return an invalid value.",
        "structured_output":member("final_text")}),
        "failed",
    )
    .await;
    sample("final-text-failed", &status, &result);
    let status = rig
        .turn(
            &binding,
            json!({"send_id":"plain", "prompt":"Reply in text."}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["structured_output"].is_null());
    assert_eq!(rig.host.process_starts(&reference), 1);
    let requests = routed.upstream.received.lock().unwrap();
    assert_eq!(requests.len(), 3);
    let systems = requests
        .iter()
        .map(|req| serde_json::from_slice::<Value>(&req.body).unwrap()["system"].to_string())
        .collect::<Vec<_>>();
    assert!(systems[0].contains("Return only a JSON value matching this JSON Schema"));
    assert_eq!(systems[0], systems[1]);
    assert!(!systems[2].contains("Return only a JSON value matching this JSON Schema"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_without_structured_output_preserves_request_bytes() {
    let rig = Rig::start("real-cc-structured-unchanged").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-structured-unchanged");
    routed.answer([named_reply("msg_baseline", "No structured output.")]);
    let status = rig
        .turn(
            &binding,
            json!({"send_id":"ordinary", "prompt":"Reply normally.",
        "plan":plan(), "model":model(), "tools":[]}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let recorded = crate::claude_code::gateway::FORWARDED.lock().unwrap();
    let mut forwarded = recorded
        .iter()
        .filter(|(session, _, _)| session == &reference);
    let (_, written, sent) = forwarded.next().expect("the main request was forwarded");
    assert!(forwarded.next().is_none());
    assert!(std::str::from_utf8(written)
        .unwrap()
        .contains("\"cache_control\""));
    assert_eq!(sent, written);
    let requests = routed.upstream.received.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(&requests[0].body, written);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_structured_submit_recovers_from_the_journal() {
    use crate::claude_code::host::PAUSED_PASSES;
    let mut rig = Rig::start("real-cc-structured-recover").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-structured-recover");
    let reference = binding.session_ref().unwrap();
    let [release] = routed.upstream.hold_next_stream([1]);
    routed.answer([tool_reply(
        "structured_recover",
        &[("submit_result", json!({"n":17}))],
    )]);
    let run = rig
        .start_run(
            &binding,
            json!({"send_id":"recover", "prompt":"Submit before restart.",
        "plan":plan(), "model":model(), "structured_output":member("submit_tool")}),
        )
        .await;
    rig.wait_started(&binding, "recover").await;
    PAUSED_PASSES.lock().unwrap().insert(reference.clone());
    release.notify_one();
    let session = super::media::session_file(&rig, &reference);
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            if std::fs::read_to_string(&session)
                .is_ok_and(|file| file.contains("[Request interrupted by user]"))
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the native journal must contain the submit and its interrupt");
    let before = rig
        .call(&binding, "run.status", json!({"run_id":run}))
        .await;
    assert_eq!(before["state"], "active", "{before}");
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 1);
    rig.host.shutdown().await;
    rig.watcher.abort();
    PAUSED_PASSES.lock().unwrap().remove(&reference);
    rig.restart().await;
    let status = settle(&rig.runner, &binding, &run, 15).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        status["structured_output"]["value"],
        json!({"n":17}),
        "{status}"
    );
}
