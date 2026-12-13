use super::*;
use crate::tests::say_live;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.331 in THALAMUS_CLAUDE_CODE_BIN; loopback stand-in model"]
async fn real_claude_code_say_live_and_read() {
    let script = json!({"cc-say-live": [
        {"tools": [{"name": "mcp__thalamus__say",
            "input": {"text": "The build passed.", "reply_to": "handoff_1"}}]},
        {"text": say_live::CLOSING_TEXT}
    ]});
    let rig = Rig::start_with("real-claude-code-say-live", None, &script).await;
    let binding = rig.binding("cc-say-live");
    let plan = say_live::plan(&rig.provider);
    let live = rig.runner.subscribe(&binding, &json!({})).await.unwrap();
    let send = json!({"prompt": "[[script:cc-say-live]] Report the build result.",
        "send_id": "say-live", "model": model(), "plan": plan});
    let (status, frames) = tokio::join!(
        Box::pin(rig.turn(&binding, send)),
        say_live::through_run_end(&rig.runner, live)
    );
    assert_eq!(status["state"], "completed", "{status}");
    let call = say_live::LiveCall::check(&frames);

    let read = rig
        .call(&binding, "session.read", json!({"from_ordinal": 1}))
        .await;
    let messages = read["messages"].as_array().unwrap();
    let holder = messages
        .iter()
        .position(|entry| entry["mid"] == call.started["mid"])
        .unwrap_or_else(|| panic!("no stored tool call: {read}"));
    let id = &call.started["tool_call_id"];
    let stored = messages[holder]["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "tool_use" && part["id"] == *id)
        .unwrap_or_else(|| panic!("the assistant message has no matching call: {read}"));
    assert_eq!(stored["name"], "say", "{stored}");
    assert_eq!(stored["input"], say_live::input(), "{stored}");
    let (result_at, result) = messages
        .iter()
        .enumerate()
        .skip(holder + 1)
        .find_map(|(at, entry)| {
            entry["message"]["content"]
                .as_array()?
                .iter()
                .find(|part| part["type"] == "tool_result" && part["tool_use_id"] == *id)
                .map(|result| (at, result))
        })
        .unwrap_or_else(|| panic!("no matching result after the call: {read}"));
    assert_ne!(result["is_error"], true, "{result}");
    let content = &result["content"];
    assert!(
        *content == "sent" || *content == json!([{"type": "text", "text": "sent"}]),
        "{result}"
    );
    say_live::check_closing(&messages[result_at + 1..]);

    if !rig.runner.block_order_on(crate::runner::host::CLAUDE_CODE) {
        let facts = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "include_display_facts": true}),
            )
            .await;
        say_live::check_off_switch_read(&read, &facts);
    }

    call.record("claude-code", &read);
    call.check_output_bytes();
}
