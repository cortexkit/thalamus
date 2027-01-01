//! A subscription to the control lane alone.
use super::super::stand_in::{fixture, owner, Fixture};
use super::*;
use crate::bridge::shim_v4::WindowIngest as _;
use std::time::Duration;

const CONTROL_ONLY: &str = r#"{"from": "live", "lanes": ["control"]}"#;

async fn running() -> (Fixture, String) {
    let f = fixture();
    let request = json!({"prompt":"hello","send_id":"live",
        "model":{"provider":"anthropic","model":"claude-opus-5"}});
    f.call(&owner(), "session.send", request).await.unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    (f, reference)
}

async fn attach(f: &Fixture, request: &str) -> Subscription {
    let request = serde_json::from_str(request).unwrap();
    f.runner.subscribe(&owner(), &request).await.unwrap()
}

async fn report(f: &Fixture, reference: &str, batch: Vec<Value>) {
    let batch = crate::bridge::shim_v4::EventBatch { batch, gap: false };
    f.runner.events(reference, batch).await.unwrap();
}

fn started() -> Value {
    json!({"kind":"control","role":"assistant",
        "event":{"type":"message_started","mid":"m_reply","unless_stored":true}})
}

fn words(delta: &str) -> Value {
    json!({"kind":"display","event":{"type":"text_delta","mid":"m_reply","part":"p1",
        "delta":delta}})
}

fn types(frames: &[Value]) -> Vec<&str> {
    let kind = |frame: &Value| frame["event"]["type"].as_str().is_some();
    assert!(frames.iter().all(kind), "{frames:?}");
    let types = frames
        .iter()
        .filter_map(|frame| frame["event"]["type"].as_str());
    types.collect()
}

#[tokio::test]
async fn the_control_lane_has_every_start_and_end_and_no_words() {
    let (f, reference) = running().await;
    let mut before = attach(&f, CONTROL_ONLY).await;
    let mut both = attach(&f, r#"{"from": "live", "lanes": ["control", "display"]}"#).await;
    report(&f, &reference, vec![started(), words("Hel"), words("lo")]).await;
    assert_eq!(
        types(&f.runner.poll(&mut before).unwrap()),
        ["message_started"]
    );
    // Words that came with a start can follow in the next page.
    let mut shown = f.runner.poll(&mut both).unwrap();
    shown.extend(f.runner.poll(&mut both).unwrap());
    assert!(types(&shown).contains(&"text_delta"), "{shown:?}");

    // In the middle of the step: its controls again, and no picture of the words so far.
    let mut mid_step = attach(&f, CONTROL_ONLY).await;
    let replayed = f.runner.poll(&mut mid_step).unwrap();
    assert_eq!(types(&replayed), ["message_started"]);

    f.host.push(json!({"id":"m_reply","type":"assistant",
        "time":{"created":1230,"completed":1240},"finish":"stop",
        "content":[{"type":"text","text":"Hello"}]}));
    f.observe(&reference).await;
    for subscription in [&mut before, &mut mid_step] {
        let ended = f.runner.poll(subscription).unwrap();
        assert!(types(&ended).contains(&"message_finished"), "{ended:?}");
        assert!(
            ended.iter().all(|frame| frame["kind"] == "control"),
            "{ended:?}"
        );
    }
}

#[tokio::test]
async fn words_wake_only_who_follows_them() {
    let (f, reference) = running().await;
    report(&f, &reference, vec![started()]).await;
    let mut quiet = attach(&f, CONTROL_ONLY).await;
    f.runner.poll(&mut quiet).unwrap();
    let waiting = f.runner.next_events(&mut quiet);
    tokio::pin!(waiting);
    let soon = Duration::from_millis(50);
    assert!(tokio::time::timeout(soon, &mut waiting).await.is_err());
    let reads = f.runner.store.event_reads();
    report(&f, &reference, vec![words("Hel")]).await;
    assert!(tokio::time::timeout(soon, &mut waiting).await.is_err());
    assert_eq!(f.runner.store.event_reads(), reads);

    let finished = json!({"kind":"control","role":"assistant",
        "event":{"type":"message_finished","mid":"m_reply"}});
    report(&f, &reference, vec![finished]).await;
    let events = tokio::time::timeout(Duration::from_secs(60), waiting).await;
    assert_eq!(types(&events.unwrap().unwrap()), ["message_finished"]);
}

/// The only sign that this subscription can't go on.
#[tokio::test]
async fn an_undone_chat_ends_the_control_lane_with_a_gap() {
    let (f, reference) = running().await;
    let mut subscription = attach(&f, CONTROL_ONLY).await;
    f.runner.poll(&mut subscription).unwrap();
    let undone = (f.runner.store).write(&reference, |tx| tx.raise_history_version(1));
    assert!(undone.unwrap());
    assert_eq!(
        types(&f.runner.poll(&mut subscription).unwrap()),
        ["display_gap"]
    );
    assert!(f.runner.poll(&mut subscription).is_err());
}

#[tokio::test]
async fn lanes_that_no_reader_can_use_are_refused() {
    let (f, _) = running().await;
    for lanes in [
        json!([]),
        json!("control"),
        json!(["display"]),
        json!(["control", "control"]),
        json!(["control", "words"]),
        json!(["control", 1]),
    ] {
        let request = json!({"from": "live", "lanes": lanes});
        let refused = f.runner.subscribe(&owner(), &request).await.unwrap_err();
        assert_eq!(refused.code, "invalid_params", "{lanes}");
        assert_eq!(refused.detail.unwrap()["field"], "lanes");
    }
}
