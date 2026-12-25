//! A reply that names the output of a tool by the number the model saw before it.
use super::*;
use crate::runner::output_ref_samples::{check, number_before, Cited, NEVER_SHOWN};
use crate::runner::test_providers::{attach_to_runner, Mc};

/// The app gets the output of the call that the number named in the reply's own request, as the
/// tool gave it. The stand-in's replies are fixed before the chat starts, so this one names every
/// number that the short chat can have, and each must mean what the request showed under it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_shows_the_output_that_a_reply_names() {
    let words = "The tool said this";
    let numbers: Vec<String> = (1..=12)
        .chain([NEVER_SHOWN])
        .map(|number| format!("$$tc({number})"))
        .collect();
    let plans = json!({
        "make-call": [
            {"text": "I will echo it.", "tools": [{"name": "mcp__thalamus__echo", "input": {"text": "sample"}}]},
            {"text": "Echoed."},
        ],
        "cite-call": [{"text": format!("{words}: {}", numbers.join(" "))}],
    });
    let rig = Rig::start_with("real-claude-code-output-refs", None, &plans).await;
    let result = "REFERENCED_OUTPUT";
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content": [{"type": "text", "text": result}]}),
    );
    attach_to_runner(&rig.runner, &rig.store, &Arc::new(Mc::default()));
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-output-refs");
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let asked = "Please echo a sample.";
    for send in [
        json!({"prompt": format!("[[script:make-call]] {asked}"), "send_id": "call",
            "plan": managed, "model": model()}),
        json!({"prompt": "[[script:cite-call]] What did it say?", "send_id": "cite"}),
    ] {
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let request = std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| entry["kind"] == "main")
        .map(|entry| serde_json::from_str::<Value>(entry["body"].as_str().unwrap()).unwrap())
        .find(|request| request.to_string().contains("What did it say?"))
        .expect("the citing request reached the model");
    let messages = &request["messages"];
    let cited = Cited {
        harness: crate::runner::host::CLAUDE_CODE,
        words,
        output: number_before(messages, result),
        prompt: number_before(messages, &format!("[[script:make-call]] {asked}")),
        result,
    };
    assert!(cited.output <= 12, "{messages}");
    let reader = async |method: &'static str, params| rig.call(&binding, method, params).await;
    check(reader, cited).await;
    rig.host.shutdown().await;
}
