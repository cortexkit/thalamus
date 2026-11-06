//! The live lane, durable replay, and finished-window recovery use the public attach path.
use super::*;
use crate::bridge::shim_v4::{Batch, EventBatch, Message, WindowIngest};

/// An event row that isn't JSON doesn't stop the store from opening when the lineage
/// index is built over an existing log, and the start is still found past it.
#[test]
fn an_event_that_is_not_json_does_not_stop_the_lineage_index() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = crate::tests::open(&dir.path().join("store.db"));
    thalamus_harness::ledger::llm_runner::enable(&db).unwrap();
    db.with_conn(|conn| {
        conn.execute(
            "INSERT INTO harness_runner_event VALUES ('s',1,0,'{not json')",
            [],
        )?;
        conn.execute(
            "INSERT INTO harness_runner_event VALUES ('s',2,0,?1)",
            [json!({"event":"lineage_changed","lineage_id":"l"}).to_string()],
        )
    })
    .unwrap();
    let opened = store::Store::open(db).unwrap();
    let start = opened.lineage_cursor("s", "l").unwrap().unwrap();
    assert_eq!((start.wal_seq, start.sub_index), (2, 0));
}
