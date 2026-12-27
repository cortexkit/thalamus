use super::*;
use crate::tests::read_tool;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_read_tool_session_read() {
    let rig = rig_with_commit("012345678".into()).await;
    let plan = read_tool::plan(&open_tests::provider(&rig.f));
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let before = open_tests::call_as(&runner, &core, "session.read", json!({"from_ordinal": 1}))
        .await
        .unwrap();
    // Pi starts with an imported session; record only the turn the script drives.
    let from = read_tool::parts(&before["messages"])
        .last()
        .map_or(1, |entry| entry["ordinal"].as_u64().unwrap() + 1);
    let send = json!({"send_id": "read-tool", "prompt": "READ_TOOL_SAMPLE"});
    let turn = open_tests::went_out(&runner, &core, &send).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");

    let body = read_tool::page(&runner, &core, from).await;
    let page: Value = serde_json::from_str(&body).unwrap();
    let mut messages =
        read_tool::parts(&page["messages"]).map(|entry| &entry["message"]["message"]);
    for failed in [false, true] {
        let call = messages
            .by_ref()
            .filter(|message| message["role"] == "assistant")
            .flat_map(|message| read_tool::parts(&message["content"]))
            .find(|part| part["type"] == "toolCall")
            .unwrap_or_else(|| panic!("missing read call (failed: {failed}): {page}"));
        assert_eq!(call["name"], "read", "{call}");
        assert_eq!(call["arguments"], read_tool::input(failed), "{call}");
        let result = messages
            .find(|message| message["role"] == "toolResult" && message["toolCallId"] == call["id"])
            .unwrap_or_else(|| panic!("missing result for {call}: {page}"));
        assert_eq!(result["toolName"], "read", "{result}");
        assert_eq!(result["isError"], failed, "{result}");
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
        messages
            .filter(|message| message["role"] == "assistant")
            .flat_map(|message| read_tool::parts(&message["content"]))
            .any(|part| part["type"] == "text" && part["text"] == read_tool::CLOSING),
        "{page}"
    );
    read_tool::record("pi", &body);
    hosted.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_read_png_tool_media_refs() {
    use crate::tests::tool_media_refs;
    let rig = rig_with_commit("012345678".into()).await;
    let (plan, png) = tool_media_refs::plan(&open_tests::provider(&rig.f));
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let before = open_tests::call_as(&runner, &core, "session.read", json!({"from_ordinal": 1}))
        .await
        .unwrap();
    let from = read_tool::parts(&before["messages"])
        .last()
        .map_or(1, |entry| entry["ordinal"].as_u64().unwrap() + 1);
    let send = json!({"send_id": "read-png", "prompt": "TOOL_MEDIA_SAMPLE"});
    let turn = open_tests::went_out(&runner, &core, &send).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    tool_media_refs::check_and_record(
        &runner,
        &core,
        "pi",
        cortexkit_role_llm_runner::serializer_profile::PI,
        from,
        &png,
    )
    .await;
    hosted.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_hands_on_the_webp_of_a_tool_as_it_is() {
    use crate::tests::tool_media_refs;
    let rig = rig_with_commit("012345678".into()).await;
    let plan = tool_media_refs::webp_plan(&open_tests::provider(&rig.f));
    open_tests::set_attach_plan(&rig.f, plan.clone());
    std::fs::write(
        agent_folder(&rig.data, "demo").join("models.json"),
        super::media_only::seeing_models(rig.mock.1).to_string(),
    )
    .unwrap();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let send = json!({"send_id": "read-webp", "prompt": "TOOL_MEDIA_SAMPLE"});
    let turn = open_tests::went_out(&runner, &core, &send).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    tool_media_refs::check_webp_reached(&open_tests::captures(rig.mock.1));
    hosted.shutdown().await;
}
