use super::*;
use crate::tests::say_live;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs pinned OpenCode 2 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_answer_check_aborts_the_native_retry_before_ending() {
    let rig = Rig::start("oc2-answer-check-retry").await;
    let binding = rig.binding("ses_answer_check_retry");
    let mut plan = say_live::plan(&rig.provider);
    say_live::answer_check(&mut plan, "say", "RETRY_ONCE_TURN");
    let run = rig
        .start_run_within(
            &binding,
            json!({
                "prompt":"The question", "send_id":"question", "model":model(), "plan":plan
            }),
            45,
        )
        .await;
    let ended = settle(&rig.runner, &binding, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    say_live::native_turn_over(&rig.runner, &binding).await;
    assert_eq!(
        rig.captures()
            .iter()
            .filter(|request| request["body"]["messages"]
                .to_string()
                .contains("RETRY_ONCE_TURN"))
            .count(),
        1
    );
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs pinned OpenCode 2 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_answer_check_an_older_say_does_not_answer_the_steer() {
    let rig = Rig::start("oc2-answer-check-steer").await;
    let binding = rig.binding("ses_answer_check_steer");
    let mut plan = say_live::plan(&rig.provider);
    let reminder = "Check whether the latest question received a reply.";
    say_live::answer_check(&mut plan, "say", reminder);
    rig.model_hold(true);
    let run = rig.start_run_within(&binding, json!({
        "prompt":"SAY_LIVE_TURN first question", "send_id":"earlier", "model":model(), "plan":plan
    }), 45).await;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !rig.captures().iter().any(|r| {
            r["body"]["messages"]
                .to_string()
                .contains("SAY_LIVE_TURN first question")
        }) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the request held by the model did not arrive");
    let steer = rig
        .call(
            &binding,
            "session.send",
            json!({
                "send_id":"new-question", "prompt":"The question changed.", "delivery":"steer"
            }),
        )
        .await;
    assert_eq!(steer["run_id"], run, "{steer}");
    rig.model_hold(false);
    let result = settle(&rig.runner, &binding, &run, 45).await;
    assert_eq!(result["state"], "completed", "{result}");
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run}))
        .await;
    assert_eq!(calls["calls"][0]["name"], "say", "{calls}");
    assert_eq!(calls["calls"][0]["outcome"], "succeeded", "{calls}");
    assert!(
        rig.captures()
            .iter()
            .any(|r| r["body"]["messages"].to_string().contains(reminder)),
        "the old say did not answer the steer, so the model needs a reminder"
    );
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 2 in THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_answer_check_prompts_say_in_the_same_run() {
    let rig = Rig::start("oc2-answer-check").await;
    let binding = rig.binding("ses_answer_check");
    let mut plan = say_live::plan(&rig.provider);
    say_live::answer_check(&mut plan, "say", "SAY_LIVE_TURN");
    let run = rig
        .start_run_within(
            &binding,
            json!({"prompt":"The question", "send_id":"question", "model":model(), "plan":plan}),
            45,
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id": run}))
        .await;
    assert_eq!(calls["calls"][0]["name"], "say", "{calls}");
    rig.running.shutdown().await;
}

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
