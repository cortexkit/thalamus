//! A summarizer-shaped child created by `session.send`, without a compaction provider.

use super::*;

/// Plain conversation text, accepting the empty system messages the agent-session
/// injection test accepts, but never a tool or a non-text content block.
fn plain_messages(request: &Value) -> Vec<(Value, String)> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| {
            let text = match &message["content"] {
                Value::String(text) => text.clone(),
                Value::Array(blocks) => blocks
                    .iter()
                    .map(|block| {
                        assert_eq!(block["type"], "text", "{block}");
                        block["text"].as_str().unwrap()
                    })
                    .collect(),
                content => panic!("not plain text: {content}"),
            };
            if message["role"] == "system" {
                assert!(text.trim().is_empty(), "{message}");
                None
            } else {
                Some((message["role"].clone(), text))
            }
        })
        .collect()
}

/// A real tool-free child answers a long summary and a reconciliation prompt in the
/// same session. The gateway's stand-in streams one approximately 30,000-token text
/// reply with `end_turn`, not `max_tokens`: the host must store all of it, offer no
/// tools, and forward only the plan text and conversation, apart from Claude Code's
/// two fixed system blocks already accepted by the agent-session injection test.
/// Requires the pinned binary and python3; the model and credentials are stand-ins.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_free_child_answers_two_plain_turns_with_a_long_reply() {
    let rig = Rig::start("real-claude-code-tool-free-child").await;
    let routed = rig.route_through_gateway().await;
    // A common one-token word repeated about 30,000 times, with a distinct tail to
    // expose truncation. Usage is scripted, not measured by a provider tokenizer.
    let long_answer = format!("{} END_OF_CHILD_REPLY.", " cat".repeat(30_000));
    const FIRST: &str = "Summarize this history as plain text.";
    const SECOND: &str = "Reconcile the facts in that summary as plain text.";
    const RECONCILED: &str = "The summary's facts are reconciled.";
    routed.answer([
        stopped_reply(
            "msg_child_summary",
            None,
            Some(&long_answer),
            None,
            "end_turn",
            30_000,
        ),
        named_reply("msg_child_reconciled", RECONCILED),
    ]);
    let binding = rig.binding("cc-tool-free-child");
    let child_plan = plan();
    assert!(child_plan.get("compaction_item").is_none());
    // Match the OpenCode 2 summarizer's send shape: tools is a send-level limit,
    // not a change to the plan's tool composition.
    let send = json!({"prompt": FIRST, "send_id": "child-summary", "model": model(),
        "plan": child_plan, "tools": [], "generation": {"max_output_tokens": 32000}});
    let sent_at = tokio::time::Instant::now();
    let (first_run, startup) = tokio::join!(rig.start_run(&binding, send), async {
        let deadline = sent_at + std::time::Duration::from_secs(60);
        loop {
            if !received(&routed).is_empty() {
                break sent_at.elapsed();
            }
            assert!(tokio::time::Instant::now() < deadline, "no first request");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    });
    eprintln!("CHILD process_start_ms={}", startup.as_millis());
    let first_status = settle(&rig.runner, &binding, &first_run, 120).await;
    let first_result = rig
        .call(&binding, "run.result", json!({"run_id": first_run}))
        .await;
    let second_run = rig
        .start_run(
            &binding,
            json!({"prompt": SECOND, "send_id": "child-reconcile"}),
        )
        .await;
    let second_status = settle(&rig.runner, &binding, &second_run, 120).await;
    let second_result = rig
        .call(&binding, "run.result", json!({"run_id": second_run}))
        .await;
    let requests = received(&routed);
    // Print every observation before checking it so a failed assertion still leaves
    // both run endings and both forwarded requests available to the investigation.
    eprintln!("CHILD first_status={first_status} second_status={second_status}");
    for (index, request) in requests.iter().enumerate() {
        eprintln!(
            "CHILD request={index} tools={} system={} max_tokens={}",
            request["tools"], request["system"], request["max_tokens"]
        );
        for (role, text) in plain_messages(request) {
            eprintln!(
                "CHILD request={index} role={role} bytes={} head={:?} tail={:?}",
                text.len(),
                text.chars().take(80).collect::<String>(),
                text.chars()
                    .rev()
                    .take(80)
                    .collect::<String>()
                    .chars()
                    .rev()
                    .collect::<String>()
            );
        }
    }
    let stored = first_result["final_message"]["text"]
        .as_str()
        .unwrap_or_default();
    eprintln!(
        "CHILD first_finish={} first_usage={} expected_bytes={} stored_bytes={} stored_exact={} second_reply={}",
        first_result["finish"], first_result["usage"], long_answer.len(), stored.len(),
        stored == long_answer, second_result["final_message"]["text"]
    );
    assert_eq!(first_status["state"], "completed", "{first_status}");
    assert_eq!(second_status["state"], "completed", "{second_status}");
    assert!(
        stored == long_answer,
        "the stored first reply was changed or cut"
    );
    assert_eq!(second_result["final_message"]["text"], RECONCILED);
    assert_eq!(requests.len(), 2, "one request per turn, no continuation");
    for (index, request) in requests.iter().enumerate() {
        assert!(
            request.get("tools").is_none()
                || request["tools"].as_array().is_some_and(Vec::is_empty),
            "request {index} offered tools: {}",
            request["tools"]
        );
        // The same fixed-block allowance as the agent-session injection test, with
        // the pinned billing version and SDK line checked as in the empty-plan test.
        let system = system_texts(request);
        assert_eq!(system.len(), 3, "{system:?}");
        assert!(
            system[0].starts_with(&format!(
                "x-anthropic-billing-header: cc_version={}.",
                crate::claude_code::process::PINNED_VERSION
            )),
            "{system:?}"
        );
        assert_eq!(
            system[1],
            "You are a Claude agent, built on Anthropic's Claude Agent SDK."
        );
        assert_eq!(system[2], SYSTEM);
        assert_eq!(request["max_tokens"], 32000, "request {index}");
    }
    assert_eq!(
        plain_messages(&requests[0]),
        [(json!("user"), FIRST.to_owned())]
    );
    assert!(
        plain_messages(&requests[1])
            == [
                (json!("user"), FIRST.to_owned()),
                (json!("assistant"), long_answer),
                (json!("user"), SECOND.to_owned()),
            ],
        "the second request must carry exactly the first prompt, answer, and second prompt"
    );
    assert!(rig.echo_keys().is_empty(), "no plan tool may run");
}
