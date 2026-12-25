use super::*;
use crate::tests::say_live;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_say_live_and_read() {
    let rig = rig().await;
    let plan = say_live::plan(&open_tests::provider(&rig.f));
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let before = open_tests::call_as(&runner, &core, "session.read", json!({"from_ordinal": 1}))
        .await
        .unwrap();
    // The rig starts with a Pi session imported from disk; record only the new turn.
    let from = before["messages"]
        .as_array()
        .unwrap()
        .last()
        .map_or(1, |entry| entry["ordinal"].as_u64().unwrap() + 1);
    let live = runner.subscribe(&core, &json!({})).await.unwrap();
    let send = json!({"send_id": "say-live", "prompt": "SAY_LIVE_TURN"});
    let (turn, frames) = tokio::join!(
        Box::pin(open_tests::went_out(&runner, &core, &send)),
        say_live::through_run_end(&runner, live)
    );
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let call = say_live::LiveCall::check(&frames);

    let read = open_tests::call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": from}),
    )
    .await
    .unwrap();
    call.record("pi", &read);
    let messages = read["messages"].as_array().unwrap();
    let holder = messages
        .iter()
        .position(|entry| entry["mid"] == call.started["mid"])
        .unwrap_or_else(|| panic!("no stored tool call: {read}"));
    let id = &call.started["tool_call_id"];
    let stored = messages[holder]["message"]["message"]["content"]
        .as_array()
        .unwrap_or_else(|| panic!("no content in the stored assistant message: {read}"))
        .iter()
        .find(|part| part["type"] == "toolCall" && part["id"] == *id)
        .unwrap_or_else(|| panic!("the assistant message has no matching call: {read}"));
    assert_eq!(stored["name"], "say", "{stored}");
    assert_eq!(stored["arguments"], say_live::input(), "{stored}");
    let (result_at, result) = messages
        .iter()
        .enumerate()
        .skip(holder + 1)
        .map(|(at, entry)| (at, &entry["message"]["message"]))
        .find(|(_, message)| message["role"] == "toolResult" && message["toolCallId"] == *id)
        .unwrap_or_else(|| panic!("no matching result after the call: {read}"));
    assert_eq!(result["toolName"], "say", "{result}");
    assert_eq!(result["isError"], false, "{result}");
    assert_eq!(
        result["content"],
        json!([{"type": "text", "text": "sent"}]),
        "{result}"
    );
    let closing = messages[result_at + 1..].iter().any(|entry| {
        let message = &entry["message"]["message"];
        message["role"] == "assistant"
            && message["content"].as_array().is_some_and(|parts| {
                parts
                    .iter()
                    .any(|part| part["type"] == "text" && part["text"] == say_live::CLOSING_TEXT)
            })
    });
    assert!(
        closing,
        "no closing assistant text after the result: {read}"
    );

    hosted.shutdown().await;
    call.check_output_bytes();
}
