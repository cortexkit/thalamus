//! Antigravity: a reply in which the model goes on as the other side.
use super::*;

/// Nothing that the model made up after its answer reaches the agent: not the message, not
/// the call it made for it. The turn ends with the answer, and the next request holds only
/// that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_stores_no_message_that_the_model_made_up() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    for (id, prompt) in [
        ("first", "ANTIGRAVITY_GOES_ON"),
        ("second", "ANTIGRAVITY_AFTER"),
    ] {
        let run = module.start_run_planned(&binding, id, prompt, plan()).await;
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
    }
    let sent = planners_from(&rig, 0);
    assert_eq!(sent.len(), 2, "a request went out for a made-up message");
    let next = sent[1]["contents"].to_string();
    assert!(next.contains("Noted."), "{next}");
    assert!(!next.contains("MADE_UP"), "{next}");

    let all = json!({"from_ordinal": 1, "limit": 50});
    let read = module.call(&binding, "session.read", all).await;
    let text = read.to_string();
    assert!(
        !text.contains("MADE_UP") && !text.contains("made up"),
        "{text}"
    );
    let answers: Vec<&str> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| &entry["message"])
        .filter(|message| message["role"] == "model")
        .filter_map(|message| message["parts"][0]["text"].as_str())
        .collect();
    assert_eq!(answers, ["Noted.", "Stand-in final response."], "{read}");
    module.stop().await;
}
