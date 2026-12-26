use super::*;
use crate::tests::read_tool;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_read_tool_session_read() {
    let rig = Rig::start("real-opencode2-read-tool").await;
    let binding = rig.binding("ses_readtool000001");
    let plan = read_tool::plan(&rig.provider);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "READ_TOOL_SAMPLE", "send_id": "read-tool", "model": model(), "plan": plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let body = read_tool::page(&rig.runner, &binding, 1).await;
    let page: Value = serde_json::from_str(&body).unwrap();
    let mut assistant = read_tool::parts(&page["messages"])
        .filter(|entry| entry["role"] == "assistant")
        .flat_map(|entry| read_tool::parts(&entry["message"]["content"]));
    // OpenCode keeps the result alongside the input in the assistant's tool block.
    for failed in [false, true] {
        let call = assistant
            .find(|part| part["type"] == "tool")
            .unwrap_or_else(|| panic!("missing read call (failed: {failed}): {page}"));
        assert_eq!(call["name"], "read", "{call}");
        let state = &call["state"];
        assert_eq!(state["input"], read_tool::input(failed), "{call}");
        if failed {
            assert_eq!(state["status"], "error", "{call}");
            assert!(state.to_string().contains(read_tool::ERROR), "{call}");
        } else {
            assert_eq!(state["status"], "completed", "{call}");
            read_tool::check_source(&state["content"]);
        }
    }
    assert!(
        assistant.any(|part| part["type"] == "text" && part["text"] == read_tool::CLOSING),
        "{page}"
    );
    read_tool::record("opencode2", &body);
    rig.running.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_read_png_tool_media_refs() {
    use crate::tests::tool_media_refs;
    let rig = Rig::start("real-opencode2-read-png").await;
    let binding = rig.binding("ses_readpng000001");
    let (plan, png) = tool_media_refs::plan(&rig.provider);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_MEDIA_SAMPLE", "send_id": "read-png", "model": model(), "plan": plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    tool_media_refs::check_and_record(
        &rig.runner,
        &binding,
        "opencode2",
        cortexkit_role_llm_runner::serializer_profile::OPENCODE_V2,
        1,
        &png,
    )
    .await;
    rig.running.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_hands_on_the_webp_of_a_tool_as_it_is() {
    use crate::tests::tool_media_refs;
    let rig = Rig::start("real-opencode2-read-webp").await;
    let binding = rig.binding("ses_readwebp00001");
    let plan = tool_media_refs::webp_plan(&rig.provider);
    let send = json!({"prompt": "TOOL_MEDIA_SAMPLE", "send_id": "read-webp", "model": model(), "plan": plan});
    let status = rig.turn(&binding, send).await;
    assert_eq!(status["state"], "completed", "{status}");
    tool_media_refs::check_webp_reached(&rig.captures());
    rig.running.shutdown().await;
}
