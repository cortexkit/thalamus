//! The live lane, durable replay, and finished-window recovery use the public attach path.
use super::*;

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

/// A session whose first run is under way, its prompt stored.
async fn active() -> Fixture {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "live"))
        .await
        .unwrap();
    f.observe(&owner().session_ref().unwrap()).await;
    f
}

/// Where the current history line began is found through the event log's lineage
/// index, never by parsing every event the session logged: a subscription reads it on
/// each attach, and a long-running session's log holds over a hundred thousand events.
#[test]
fn the_lineage_start_is_read_through_its_index() {
    let f = fixture();
    let plan: Vec<String> = f
        .store
        .with_read(|conn| {
            let mut statement =
                conn.prepare(&format!("EXPLAIN QUERY PLAN {}", store::LINEAGE_START))?;
            let rows =
                statement.query_map(rusqlite::params!["s", "l"], |row| row.get::<_, String>(3))?;
            rows.collect()
        })
        .unwrap();
    let plan = plan.join(" | ");
    assert!(
        plan.contains("USING INDEX harness_runner_event_lineage (session_ref=? AND <expr>=?)"),
        "{plan}"
    );
    assert!(!plan.contains("SCAN"), "{plan}");
}

/// The runner's reads use the store's read connections. While something holds the
/// writer (a long write, or a read that waits on the harness), a session's reads and a
/// subscription's event reads still complete; on the writer they would wait for it.
#[tokio::test]
async fn reads_complete_while_the_writer_is_held() {
    let f = active().await;
    let key = owner().session_ref().unwrap();
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    let (held, holding) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let db = f.store.clone();
    let holder = std::thread::spawn(move || {
        db.with_conn(|_| {
            held.send(()).unwrap();
            let _ = released.recv();
            Ok(())
        })
        .unwrap();
    });
    holding.recv().unwrap();
    let runner_store = f.runner.store.clone();
    let (done, finished) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let read = runner_store
            .read(&key, |tx| tx.session::<SessionRecord>())
            .unwrap()
            .is_some();
        let snapshot = runner_store
            .snapshot(&key, |tx| tx.entry_catalog(&lineage))
            .unwrap()
            .end;
        let events = runner_store.events_after(&key, None, 10).unwrap().len();
        let last = runner_store.last_cursor(&key).unwrap().is_some();
        let first = runner_store
            .lineage_cursor(&key, &lineage)
            .unwrap()
            .is_some();
        let sessions = runner_store.session_refs().unwrap().len();
        let _ = done.send((read, snapshot, events, last, first, sessions));
    });
    let outcome = finished.recv_timeout(std::time::Duration::from_secs(10));
    release.send(()).unwrap();
    holder.join().unwrap();
    reader.join().unwrap();
    let (read, snapshot, events, last, first, sessions) =
        outcome.expect("a read waited for the writer");
    assert!(read && snapshot > 0 && events > 0 && last && first && sessions == 1);
}
