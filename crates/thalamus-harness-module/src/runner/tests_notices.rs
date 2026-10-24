//! Notice creation survives checkpoint and broker acknowledgement failures.
use super::compaction_tests::{hosted, Hosted};
use super::*;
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

#[tokio::test]
async fn notice_checkpoint_retry_reuses_the_recorded_sequence() {
    let mut h = hosted();
    h.admit().await;
    h.read().await;
    h.bus.down.store(true, Ordering::SeqCst);
    assistant(
        &h,
        "msg_notice",
        json!([{"type":"text","text":"one change"}]),
    );
    // Reject the progress checkpoint after the notice and its sequence have committed.
    sql(
        &h,
        "CREATE TRIGGER review_notice_checkpoint BEFORE UPDATE ON harness_compaction_state
        WHEN json_extract(NEW.state,'$.noticed') > json_extract(OLD.state,'$.noticed')
        BEGIN SELECT RAISE(ABORT, 'review checkpoint write failed'); END;",
    );
    h.read().await;
    let pending = h
        .compaction()
        .engine(&h.session_ref())
        .unwrap()
        .unpublished()
        .unwrap();
    assert_eq!(
        pending.len(),
        1,
        "did not reach the post-notice/pre-checkpoint boundary"
    );
    sql(&h, "DROP TRIGGER review_notice_checkpoint");
    h.restart();
    h.read().await;
    let replay = h
        .compaction()
        .engine(&h.session_ref())
        .unwrap()
        .unpublished()
        .unwrap();
    assert!(replay
        .iter()
        .all(|n| n.through_digest == pending[0].through_digest
            && n.through_ordinal == pending[0].through_ordinal));
    assert_eq!(
        replay.iter().map(|n| n.seq).collect::<Vec<_>>(),
        vec![pending[0].seq],
        "one unchanged entry was announced with distinct notice sequences"
    );
}

#[tokio::test]
async fn marker_only_change_announces_without_new_entries() {
    let mut h = hosted();
    h.admit().await;
    let view = h.summary_view(1, 0, true).await;
    assert_eq!(h.deliver(&view).await, 1);
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    let before = h.f.history().len();
    h.read().await;
    h.restart();
    let page = h.read().await;
    assert_eq!(page["messages"].as_array().unwrap().len(), before);
    let notices = h.bus.notices.lock().unwrap();
    let announced = notices
        .iter()
        .filter(|n| {
            n.events
                .iter()
                .any(|e| e.token() == "marker_outcome:applied:cut1")
        })
        .collect::<Vec<_>>();
    assert_eq!(announced.len(), 1);
    assert_eq!(announced[0].first_ordinal, Some(1));
    let last = page["messages"].as_array().unwrap().last().unwrap()["ordinal"]
        .as_u64()
        .unwrap();
    assert_eq!(last, 1);
    assert_eq!(announced[0].through_ordinal, last);
}

#[tokio::test]
async fn lost_broker_ack_replays_the_same_notice_id_and_headers() {
    let mut h = hosted();
    h.admit().await;
    h.read().await;
    h.bus.notices.lock().unwrap().clear();
    sql(&h, "CREATE TRIGGER lose_broker_ack BEFORE DELETE ON runner_compaction_notice BEGIN SELECT RAISE(ABORT, 'lost broker acknowledgement'); END;");
    assistant(
        &h,
        "msg_ack",
        json!([{"type":"text","text":"tagged even during publication failure"}]),
    );
    let page = h.read().await;
    assert!(page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["mid"] == "msg_ack" && m["tags"][0]["tag"].is_string()));
    let recorded = h
        .compaction()
        .engine(&h.session_ref())
        .unwrap()
        .unpublished()
        .unwrap();
    assert_eq!(recorded.len(), 1);
    let attempts = h.bus.notices.lock().unwrap().len();
    assert!(attempts >= 1);
    assert!(h
        .bus
        .notices
        .lock()
        .unwrap()
        .iter()
        .all(|notice| notice.message_id() == recorded[0].message_id()
            && notice.to_headers() == recorded[0].to_headers()));
    sql(&h, "DROP TRIGGER lose_broker_ack");
    h.restart();
    h.f.runner.compaction_republish().await;
    let notices = h.bus.notices.lock().unwrap();
    assert_eq!(notices.len(), attempts + 1);
    assert_eq!(notices[0].message_id(), notices[1].message_id());
    assert_eq!(notices[0].to_headers(), notices[1].to_headers());
    assert_eq!(notices[1].to_headers(), recorded[0].to_headers());
    assert!(h
        .compaction()
        .engine(&h.session_ref())
        .unwrap()
        .unpublished()
        .unwrap()
        .is_empty());
}
