//! The order in which readers learn of a message that joins a turn and of the reply after it.

use serde_json::{json, Value};

use super::*;
use crate::runner::stand_in::{fixture, owner};

/// OpenCode stores a message that joins a turn between two steps. Its event only makes the driver
/// read the chat, so the next reply's start can be known first.
#[tokio::test]
async fn a_reply_starts_for_readers_after_the_message_that_joined_before_it() {
    let fixture = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = json!({"prompt": "first", "send_id": "first",
        "model": {"provider": "anthropic", "model": "claude-opus-5"}});
    let sent = fixture.call(&binding, "session.send", first).await;
    sent.unwrap();
    fixture.handover_finished(&reference).await;
    let hosted = TestDriver::hosting(&fixture.runner, &reference);
    let (driver, native) = (&hosted.driver, hosted.native.as_str());
    let rows = json!({"data": [
        {"id": "msg_next_reply", "type": "assistant", "content": [], "time": {"created": 4}},
        {"id": "msg_joined", "type": "user", "text": "one more thing", "time": {"created": 3}},
    ]});
    let server = super::super::prompt_tests::server_replying(6, false, false, move |request| {
        if request.contains("/message?") {
            (200, rows.clone())
        } else {
            (200, json!({"data": {}}))
        }
    });
    let server = server.await;
    assert!(driver.event_client.set(server.client.clone()).is_ok());
    let told = || -> Vec<(String, String)> {
        let events = fixture.runner.store.events_after(&reference, None, 200);
        let named = |(_, event): (_, Value)| {
            let mid = event["event"]["mid"].as_str().or(event["mid"].as_str())?;
            let joined = ["msg_joined", "msg_next_reply"].contains(&mid);
            joined.then(|| (event["event"].to_string(), mid.to_owned()))
        };
        events.unwrap().into_iter().filter_map(named).collect()
    };

    let reading = driver.hold_pass_for_test(native).await;
    let event = |kind: &str, data: Value| json!({"type": kind, "data": data});
    driver.event(native, &event("session.inbox.delivered", json!({})));
    let start = json!({"assistantMessageID": "msg_next_reply"});
    driver.event(native, &event("session.step.started", start));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(told(), [], "the joined message isn't stored yet");

    drop(reading);
    let both = async {
        while !told().iter().any(|(_, mid)| mid == "msg_next_reply") {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(10), both).await;
    let told = told();
    assert!(waited.is_ok(), "{told:?}");
    let mids: Vec<&str> = told.iter().map(|(_, mid)| mid.as_str()).collect();
    let reply = mids.iter().position(|mid| *mid == "msg_next_reply");
    let joined = mids.iter().rposition(|mid| *mid == "msg_joined");
    assert!(joined < reply, "{told:?}");
    driver.forget(native);
}
