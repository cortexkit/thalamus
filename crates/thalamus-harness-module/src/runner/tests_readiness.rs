//! A committed entry cannot be exposed until its counted parts are numbered and the
//! session's exposed bound covers those numbers.
use super::compaction_tests::{hosted, Hosted};
use super::*;
use crate::bridge::shim::Edit;
use crate::compaction::service::StepOutcome;

fn sql(h: &Hosted, statement: &str) {
    h.f.store
        .with_conn_fenced(|conn| conn.execute_batch(statement))
        .unwrap();
}

fn parent(h: &Hosted) -> Value {
    h.f.host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone())
}

fn assistant(h: &Hosted, mid: &str, parts: Value) {
    h.f.host.push_raw(
        &json!({"info":{"id":mid,"role":"assistant","parentID":parent(h),
        "finish":"tool-calls","time":{"created":12,"completed":13}},"parts":parts})
        .to_string(),
    );
}

fn fail_review_tags(h: &Hosted) {
    sql(
        h,
        "CREATE TRIGGER review_tag_failure BEFORE UPDATE ON runner_tag_session
        BEGIN SELECT RAISE(ABORT, 'review transient tag failure'); END;",
    );
}

fn sent(outcome: StepOutcome) -> Vec<Edit> {
    let StepOutcome::Send(rendered) = outcome else {
        panic!("step was refused: {outcome:?}")
    };
    rendered.edits
}

#[tokio::test]
async fn read_refuses_a_committed_but_untagged_part() {
    let mut h = hosted();
    h.admit().await;
    assistant(
        &h,
        "msg_review",
        json!([{"type":"text","text":"must have a tag"}]),
    );
    fail_review_tags(&h);
    let result = h.f.call(&owner(), "session.read", json!({})).await;
    assert!(
        h.f.history().iter().any(|raw| raw.contains("msg_review")),
        "entry never committed"
    );
    if let Ok(page) = result {
        let entry = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["mid"] == "msg_review")
            .expect("successful read omitted a committed entry");
        assert!(
            entry["tags"][0]["tag"].is_string(),
            "served committed text as untagged: {}",
            entry["tags"]
        );
    } else {
        assert_eq!(
            result.unwrap_err().code,
            errors::TRANSIENT,
            "tag catch-up failure must produce a retryable refusal"
        );
    }
    sql(&h, "DROP TRIGGER review_tag_failure");
    h.read().await;
    h.restart();
    let page = h.read().await;
    assert!(page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["mid"] == "msg_review" && m["tags"][0]["tag"].is_string()));
}

#[tokio::test]
async fn catchup_does_not_freeze_an_assistant_untagged() {
    let mut h = hosted();
    h.admit().await;
    assistant(
        &h,
        "msg_review",
        json!([{"type":"text","text":"assistant bytes"}]),
    );
    fail_review_tags(&h);
    assert!(matches!(
        h.step().await,
        StepOutcome::Unavailable("tag_numbering_not_ready")
    ));
    sql(&h, "DROP TRIGGER review_tag_failure");
    let page = h.read().await;
    let entry = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_review")
        .unwrap();
    let tag = entry["tags"][0]["tag"]
        .as_str()
        .expect("catch-up did not assign the tag")
        .to_owned();
    h.restart();
    sent(h.step().await);
    let next =
        h.f.call(
            &owner(),
            "session.read",
            json!({"lineage_id":page["lineage_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(
        next["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["mid"] == "msg_review")
            .unwrap()["tags"][0]["tag"],
        tag
    );
}
