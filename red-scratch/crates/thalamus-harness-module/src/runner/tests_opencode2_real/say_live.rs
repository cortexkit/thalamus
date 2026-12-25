use super::*;
use crate::tests::say_live;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_say_live_and_read() {
    let rig = Rig::start("real-opencode2-say-live").await;
    let binding = rig.binding("ses_saylive000001");
    let plan = say_live::plan(&rig.provider);
    let live = rig.runner.subscribe(&binding, &json!({})).await.unwrap();
    let send =
        json!({"prompt": "SAY_LIVE_TURN", "send_id": "say-live", "model": model(), "plan": plan});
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
    let stored = messages[holder]["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "tool" && part["id"] == call.started["tool_call_id"])
        .unwrap_or_else(|| panic!("the assistant message has no matching call: {read}"));
    // OpenCode stores the call and its completed result in one content block.
    assert_eq!(stored["name"], "say", "{stored}");
    assert_eq!(stored["state"]["input"], say_live::input(), "{stored}");
    assert_eq!(stored["state"]["status"], "completed", "{stored}");
    assert_eq!(
        stored["state"]["content"],
        json!([{"type": "text", "text": "sent"}]),
        "{stored}"
    );
    say_live::check_closing(&messages[holder + 1..]);

    if !rig.runner.block_order_on(crate::runner::host::OPENCODE2) {
        let facts = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "include_display_facts": true}),
            )
            .await;
        say_live::check_off_switch_read(&read, &facts);
    }

    call.record("opencode2", &read);
    rig.running.shutdown().await;
    call.check_output_bytes();
}
