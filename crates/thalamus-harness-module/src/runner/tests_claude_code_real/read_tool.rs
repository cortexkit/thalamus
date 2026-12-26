use super::*;
use crate::tests::read_tool;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN; loopback stand-in model"]
async fn real_claude_code_read_tool_session_read() {
    let script = json!({"cc-read-tool": [
        {"tools": [{"name": "mcp__thalamus__read", "input": read_tool::input(false)}]},
        {"tools": [{"name": "mcp__thalamus__read", "input": read_tool::input(true)}]},
        {"text": read_tool::CLOSING}
    ]});
    let rig = Rig::start_with("real-claude-code-read-tool", None, &script).await;
    let binding = rig.binding("cc-read-tool");
    rig.provider.modules.lock().unwrap().insert("aft".into());
    let plan = read_tool::plan(&rig.provider);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-read-tool]] Read the source lines.",
        "send_id": "read-tool", "model": model(), "plan": plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let body = read_tool::page(&rig.runner, &binding, 1).await;
    let page: Value = serde_json::from_str(&body).unwrap();
    let mut parts = read_tool::parts(&page["messages"])
        .flat_map(|entry| read_tool::parts(&entry["message"]["content"]));
    for failed in [false, true] {
        let call = parts
            .find(|part| part["type"] == "tool_use")
            .unwrap_or_else(|| panic!("missing read call (failed: {failed}): {page}"));
        assert_eq!(call["name"], "read", "{call}");
        assert_eq!(call["input"], read_tool::input(failed), "{call}");
        let result = parts
            .find(|part| part["type"] == "tool_result" && part["tool_use_id"] == call["id"])
            .unwrap_or_else(|| panic!("missing result for {call}: {page}"));
        assert_eq!(result["is_error"] == true, failed, "{result}");
        if failed {
            assert!(
                result["content"].to_string().contains(read_tool::ERROR),
                "{result}"
            );
        } else {
            read_tool::check_source(&result["content"]);
        }
    }
    assert!(
        parts.any(|part| part["type"] == "text" && part["text"] == read_tool::CLOSING),
        "{page}"
    );
    read_tool::record("claude-code", &body);
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN; loopback stand-in model"]
async fn real_claude_code_read_png_tool_media_refs() {
    use crate::tests::tool_media_refs;
    let script = json!({"cc-read-png": [
        {"tools": [{"name": "mcp__thalamus__read", "input": tool_media_refs::image_input()}]},
        {"tools": [{"name": "mcp__thalamus__read", "input": read_tool::input(false)}]},
        {"text": read_tool::CLOSING}
    ]});
    let rig = Rig::start_with("real-claude-code-read-png", None, &script).await;
    let binding = rig.binding("cc-read-png");
    rig.provider.modules.lock().unwrap().insert("aft".into());
    let (plan, png) = tool_media_refs::plan(&rig.provider);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-read-png]] Read the fixture PNG and source lines.",
            "send_id": "read-png", "model": model(), "plan": plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    tool_media_refs::check_and_record(
        &rig.runner,
        &binding,
        "claude-code",
        cortexkit_role_llm_runner::serializer_profile::ANTHROPIC_MESSAGES,
        1,
        &png,
    )
    .await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN; loopback stand-in model"]
async fn real_claude_code_hands_on_the_webp_of_a_tool_as_it_is() {
    use crate::tests::tool_media_refs;
    let script = json!({"cc-read-webp": [
        {"tools": [{"name": "mcp__thalamus__read", "input": tool_media_refs::image_input()}]},
        {"text": read_tool::CLOSING}
    ]});
    let rig = Rig::start_with("real-claude-code-read-webp", None, &script).await;
    let binding = rig.binding("cc-read-webp");
    rig.provider.modules.lock().unwrap().insert("aft".into());
    let plan = tool_media_refs::webp_plan(&rig.provider);
    let send = json!({"prompt": "[[script:cc-read-webp]] Read the picture.",
        "send_id": "read-webp", "model": model(), "plan": plan});
    let status = rig.turn(&binding, send).await;
    assert_eq!(status["state"], "completed", "{status}");
    tool_media_refs::check_webp_reached(&rig.requests());
}
