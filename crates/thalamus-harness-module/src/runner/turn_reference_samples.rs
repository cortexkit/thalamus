use super::Binding;
use crate::session_events::{Notice, Publisher, STEP_FINISHED};
use serde_json::Value;
use std::time::Duration;
use thalamus_harness::session_events::{SessionRef, TurnToken};

pub(crate) async fn turn_end(
    publisher: &Publisher,
    binding: &Binding,
    run: &Value,
) -> (Notice, Vec<Notice>) {
    let reference = SessionRef::try_from(binding.session_ref().unwrap()).unwrap();
    let turn = TurnToken::derive(&reference, run.as_str().unwrap());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let queued = publisher.pending_for_test(0).await;
            if let Some(notice) = queued.iter().find(|notice| {
                notice.event_name == "turn_ended"
                    && serde_json::from_str::<Value>(&notice.body).unwrap()["turn_id"]
                        == turn.as_str()
            }) {
                return (notice.clone(), queued);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("run {run} did not publish turn_ended"))
}

pub(crate) fn assert_references(
    notice: &Notice,
    queued: &[Notice],
    binding: &Binding,
    run: &Value,
    page: &Value,
) -> Value {
    let body: Value = serde_json::from_str(&notice.body).unwrap();
    let entries = page["messages"].as_array().unwrap();
    let entry = |role: &str| {
        entries
            .iter()
            .find(|entry| &entry["run"]["run_id"] == run && entry["role"] == role)
            .unwrap_or_else(|| panic!("no {role} for run {run} in {page}"))
    };
    assert_eq!(body["outcome"], "completed", "{body}");
    assert_eq!(body["session"], binding.identity.session);
    assert_ne!(body["session"], body["session_ref"]);
    assert!(body["start_message"].is_string(), "{body}");
    assert_eq!(body["start_message"], entry("user")["mid"], "{body}");
    let reply = entry("assistant");
    assert!(body["first_reply"].is_string(), "{body}");
    assert_eq!(body["first_reply"], reply["mid"], "{body}");
    let hint = queued
        .iter()
        .filter(|notice| notice.event_name == STEP_FINISHED)
        .map(|notice| serde_json::from_str::<Value>(&notice.body).unwrap())
        .find(|hint| &hint["run_id"] == run)
        .expect("the run did not publish a step hint");
    assert_eq!(body["first_reply"], hint["message_id"], "{hint}");
    reply.clone()
}

pub(crate) fn record(name: &str, notice: &Notice) {
    if let Some(dir) = std::env::var_os("THALAMUS_RUN_REFERENCES_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), &notice.body).unwrap();
    }
}
