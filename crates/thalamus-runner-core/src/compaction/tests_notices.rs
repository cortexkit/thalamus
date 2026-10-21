//! Notice batches survive service checkpoint loss independently of publication.
use super::*;

#[test]
fn notice_batch_retry_after_publication_reuses_recorded_headers() {
    let dir = scratch();
    let db = open(dir.path());
    let message = json!({"role":"user","content":"same entry"});
    let input = || NoticeInput {
        lineage: "lineage",
        descent: None,
        through_ordinal: 0,
        message: &message,
        est_tokens: 12,
        model: "model",
        window: None,
        last_usage: None,
    };
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let first = engine.record_notice_once("batch-one", input()).unwrap();
    engine.published(first.seq).unwrap();
    drop(engine);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    assert_eq!(
        engine.record_notice_once("batch-one", input()).unwrap(),
        first
    );
    assert_eq!(
        engine
            .record_notice_once("lost-service-checkpoint", input())
            .unwrap(),
        first
    );
    assert!(engine.unpublished().unwrap().is_empty());
    assert_eq!(engine.seq(), first.seq);
    engine.queue_event(Event::ModelChange, false).unwrap();
    assert!(engine.notice_due().unwrap());
    let event = engine.record_notice_once("event-only", input()).unwrap();
    assert_eq!(event.seq, first.seq + 1);
    assert_eq!(event.through_ordinal, first.through_ordinal);
    assert!(event.events.contains(&Event::ModelChange));
    assert!(!engine.notice_due().unwrap());
    assert_eq!(
        engine.record_notice_once("event-only", input()).unwrap(),
        event
    );
}
