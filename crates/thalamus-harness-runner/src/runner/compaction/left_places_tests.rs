use std::cell::Cell;

use rusqlite::{
    params,
    trace::{TraceEvent, TraceEventCodes},
    Connection,
};

use super::*;

const LINE: (&str, u64) = ("line", 1);

fn store() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    for (_, chain) in crate::store_schema::CHAINS {
        for migration in chain {
            db.execute_batch(migration.statements).unwrap();
        }
    }
    db
}

fn add(db: &Connection, lineage: &str, ordinal: u64, mid: &str) {
    db.execute(
        "INSERT INTO harness_runner_entry(session_ref,lineage,ordinal,mid,written_at,role,
            origin,host_semantic_digest,entry_digest,tag_rendered,raw_bytes)
         VALUES ('s',?1,?2,?3,?2,'user','host','','',0,1)",
        params![lineage, ordinal as i64, mid],
    )
    .unwrap();
}

fn mid(at: u64) -> String {
    format!("msg_{at:08}")
}

/// Left behind right after entry `at`.
fn left(at: u64) -> String {
    format!("{}x", mid(at))
}

fn before(places: &mut LeftPlaces, tx: &Tx<'_>, line: (&str, u64), mids: &[String]) -> Vec<u64> {
    let kept: Vec<_> = places.place(tx, "s", line, mids).unwrap();
    let fresh = LeftPlaces::default().place(tx, "s", line, mids).unwrap();
    assert_eq!(kept, fresh, "a kept place differs from a new lookup");
    kept.iter().map(|(at, _)| at.before).collect()
}

#[test]
fn kept_places_follow_appended_swapped_and_replaced_entries() {
    let mut db = store();
    let tx = db.transaction().unwrap();
    let mids = [left(3), left(9)];
    let mut places = LeftPlaces::default();
    {
        let reader = Tx::detached(&tx, "s");
        assert_eq!(before(&mut places, &reader, LINE, &mids), [1, 1]);
        // A session moved in from another host keeps ids that sort above every later one.
        add(&tx, "line", 1, "msg_z");
        for at in 2..=5 {
            add(&tx, "line", at, &mid(at));
        }
        assert_eq!(before(&mut places, &reader, LINE, &mids), [4, 6]);
        // An id stored later than a greater one moves only the message it sorts below.
        add(&tx, "line", 6, &mid(12));
        add(&tx, "line", 7, &mid(8));
        assert_eq!(before(&mut places, &reader, LINE, &mids), [4, 8]);
        // The index took one in after all.
        add(&tx, "line", 8, &left(9));
        assert_eq!(before(&mut places, &reader, LINE, &mids), [4]);

        // The history was rewritten: on another line, then on the same one.
        add(&tx, "undone", 1, &mid(4));
        assert_eq!(before(&mut places, &reader, ("undone", 2), &mids), [1, 2]);
        tx.execute(
            "DELETE FROM harness_runner_entry WHERE lineage='undone'",
            [],
        )
        .unwrap();
        for at in 1..=3 {
            add(&tx, "undone", at, &mid(at));
        }
        assert_eq!(before(&mut places, &reader, ("undone", 3), &mids), [4, 4]);
    }
}

#[test]
fn a_later_lookup_reads_only_the_entries_stored_since_the_last_one() {
    thread_local! { static STEPS: Cell<i32> = const { Cell::new(0) }; }
    fn count(event: TraceEvent<'_>) {
        if let TraceEvent::Profile(stmt, _) = event {
            STEPS.set(STEPS.get() + stmt.get_status(rusqlite::StatementStatus::VmStep));
        }
    }
    let cost = |entries: u64| {
        let mut db = store();
        db.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(count))
            .unwrap();
        let tx = db.transaction().unwrap();
        for at in 1..=entries {
            add(&tx, "line", at, &mid(at));
        }
        let reader = Tx::detached(&tx, "s");
        let mids: Vec<_> = (1..=10).map(|at| left(at * entries / 10)).collect();
        let mut places = LeftPlaces::default();
        let first = places.place(&reader, "s", LINE, &mids).unwrap();
        add(&tx, "line", entries + 1, &mid(entries + 1));
        // SQLite counts instructions over a statement's lifetime, including cache hits.
        tx.flush_prepared_statement_cache();
        STEPS.set(0);
        let second = places.place(&reader, "s", LINE, &mids).unwrap();
        assert_eq!(first.len(), 10);
        assert_eq!(first[..9], second[..9]);
        STEPS.get()
    };
    let short = cost(100);
    assert!(short > 0);
    assert_eq!(cost(5_000), short);
}
