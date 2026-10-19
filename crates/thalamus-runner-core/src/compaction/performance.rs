use super::tests::{open, scratch, Host, SESSION};
use super::{
    contract::{
        lineage::MessageRef,
        notice::ViewReady,
        view::{CompactionView, PartEdit, ViewRange},
    },
    plan::{Part, Transcript},
    store::{Boundary, Engine, Step},
    SignedPolicy,
};
use crate::{NewPart, PartKind, TagLedger};
use cortexkit_store::SqliteStore;
use rusqlite::params;
use std::{sync::Arc, time::Instant};

fn entry(ordinal: u64) -> Transcript {
    Transcript {
        ordinal,
        mid: format!("{:x}", ordinal),
        role: "assistant".into(),
        completed_turn: true,
        parts: vec![
            Part {
                key: "a".into(),
                bytes: "text a".into(),
            },
            Part {
                key: "b".into(),
                bytes: "text b".into(),
            },
        ],
    }
}
fn seed(db: &SqliteStore, count: usize) {
    db.with_conn_fenced(|conn| {
        conn.execute(
            "INSERT INTO runner_tag_session(session_id,high_water,next_ordinal) VALUES (?1,?2,?3)",
            params![SESSION, (count * 2) as i64, count as i64],
        )?;
        let mut messages = conn.prepare("INSERT INTO runner_tag_message VALUES (?1,?2,?3,?4)")?;
        let mut parts =
            conn.prepare("INSERT INTO runner_tag_part VALUES (?1,?2,?3,?4,?5,?6,?7)")?;
        for n in 0..count {
            let mid = format!("{n:x}");
            messages.execute(params![SESSION, mid, n as i64, "lineage"])?;
            for part in 0..2 {
                parts.execute(params![
                    SESSION,
                    mid,
                    part,
                    (n * 2 + part + 1) as i64,
                    "text",
                    "fixture-digest",
                    if part == 0 { "text a" } else { "text b" }
                ])?;
            }
        }
        Ok(())
    })
    .unwrap();
}
fn ingest(ledger: &TagLedger, entry: &Transcript) {
    for (at, part) in entry.parts.iter().enumerate() {
        ledger
            .assign(
                SESSION,
                "lineage",
                NewPart {
                    mid: &entry.mid,
                    part: at as u32,
                    kind: &PartKind::new("text").unwrap(),
                    digest: &crate::part_digest(&part.bytes),
                    content: &part.bytes,
                },
            )
            .unwrap();
    }
}
fn view(count: usize, edits: usize) -> CompactionView {
    CompactionView::new(
        SESSION,
        1,
        "lineage",
        MessageRef {
            ordinal: (count - 1) as u64,
            mid: format!("{:x}", count - 1),
        },
        vec![
            ViewRange::replace(0, 1, "[{\"text\":\"history\"}]"),
            ViewRange::keep_with_edits(
                1,
                count as u64,
                (1..=edits)
                    .map(|n| PartEdit::drop(n as u64, format!("{n:x}"), "a"))
                    .collect(),
            ),
        ],
    )
}
fn step(engine: &Engine, ledger: &TagLedger, transcript: &[Transcript]) -> Boundary {
    engine
        .step(Step {
            lineage: "lineage",
            transcript,
            ledger,
            render_tags: true,
            provider: "anthropic",
            render_assistant_text_tags: true,
            harness: &Host::default(),
            signed_policy: SignedPolicy::StripCompletedOrDefer,
            revert_below: transcript.len() as u64,
        })
        .unwrap()
}

#[derive(Clone, Copy, Default, Debug)]
struct Writes {
    rows: u64,
    bytes: u64,
    max_row: u64,
}
/// Triggers observe actual row values written by engine statements, including
/// unexpected writes to an immutable view. Counts are logical payload bytes, not
/// filesystem WAL pages or writes made by this test's own instrumentation.
fn observe_writes(db: &SqliteStore) {
    db.with_conn_fenced(|conn| {
        conn.execute_batch("CREATE TABLE write_probe(bytes INTEGER NOT NULL)")?;
        let tables:Vec<String>={let mut stmt=conn.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'runner_compaction_%'")?;let rows=stmt.query_map([],|r|r.get(0))?;rows.collect::<rusqlite::Result<_>>()?};
        for table in tables {
            let columns:Vec<String>={let mut stmt=conn.prepare(&format!("PRAGMA table_info({table})"))?;let rows=stmt.query_map([],|r|r.get(1))?;rows.collect::<rusqlite::Result<_>>()?};
            for (action,source) in [("INSERT","NEW"),("UPDATE","NEW"),("DELETE","OLD")] {
                let bytes=columns.iter().map(|c|format!("COALESCE(length(CAST({source}.\"{c}\" AS BLOB)),0)")).collect::<Vec<_>>().join("+");
                conn.execute_batch(&format!("CREATE TEMP TRIGGER observe_{table}_{action} AFTER {action} ON {table} BEGIN INSERT INTO write_probe VALUES ({bytes}); END;"))?;
            }
        }Ok(())
    }).unwrap();
}
fn take_writes(db: &SqliteStore) -> Writes {
    db.with_conn_fenced(|conn| {
        let stats = conn.query_row(
            "SELECT count(*),COALESCE(sum(bytes),0),COALESCE(max(bytes),0) FROM write_probe",
            [],
            |r| {
                Ok(Writes {
                    rows: r.get(0)?,
                    bytes: r.get(1)?,
                    max_row: r.get(2)?,
                })
            },
        )?;
        conn.execute("DELETE FROM write_probe", [])?;
        Ok(stats)
    })
    .unwrap()
}

#[test]
fn step_write_bound_is_constant_for_one_new_message() {
    let mut measured = Vec::new();
    for count in [16, 4096] {
        let dir = scratch();
        let db = open(dir.path());
        let ledger = crate::test_support::ledger(db.clone()).unwrap();
        seed(&db, count);
        let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
        let mut transcript: Vec<_> = (0..count as u64).map(entry).collect();
        let view = view(count, count / 2);
        engine
            .intake(
                &ViewReady::for_view(&view),
                &view,
                "lineage",
                &transcript,
                count as u64,
            )
            .unwrap();
        let before = step(&engine, &ledger, &transcript);
        observe_writes(&db);
        ledger.take_read_queries();
        transcript.push(entry(count as u64));
        ingest(&ledger, transcript.last().unwrap());
        let after = step(&engine, &ledger, &transcript);
        let writes = take_writes(&db);
        assert_eq!(
            ledger.take_read_queries(),
            1,
            "one batched ledger query, never one query per old message"
        );
        assert_eq!(
            writes.rows, 2,
            "only the two new assistant choices may be written: {writes:?}"
        );
        assert!(
            writes.max_row <= 1024 && writes.bytes < 8192,
            "new-message writes must be small: {writes:?}"
        );
        let _unchanged = step(&engine, &ledger, &transcript);
        assert_eq!(
            ledger.take_read_queries(),
            0,
            "an unchanged history needs no ledger read"
        );
        assert_eq!(
            take_writes(&db).rows,
            0,
            "an unchanged history needs no state rewrite"
        );
        let Boundary::View { plan: old, .. } = before else {
            panic!()
        };
        let Boundary::View { plan: new, .. } = after else {
            panic!()
        };
        assert_eq!(
            new.edits.len(),
            old.edits.len() + 2,
            "a held snapshot must keep its old prefix"
        );
        measured.push(writes.rows);
    }
    assert_eq!(measured, [2, 2]);
}

#[test]
fn reopened_plan_is_byte_identical_and_uses_one_full_batch() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    seed(&db, 128);
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let mut transcript: Vec<_> = (0..128).map(entry).collect();
    transcript[100].parts[1].bytes = "signed".into();
    db.with_conn_fenced(|conn| {conn.execute("UPDATE runner_tag_part SET kind='reasoning',content='signed',digest=?1 WHERE session_id=?2 AND mid=?3 AND part=1",params![crate::part_digest("signed"),SESSION,format!("{:x}",100)])?;Ok(())}).unwrap();
    let view = view(128, 50);
    engine
        .intake(
            &ViewReady::for_view(&view),
            &view,
            "lineage",
            &transcript,
            128,
        )
        .unwrap();
    let Boundary::View { plan: before, .. } = step(&engine, &ledger, &transcript) else {
        panic!()
    };
    let before = serde_json::to_vec(&before).unwrap();
    drop(engine);
    drop(ledger);
    drop(db);
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let Boundary::View { plan: after, .. } = step(&engine, &ledger, &transcript) else {
        panic!()
    };
    assert_eq!(serde_json::to_vec(&after).unwrap(), before);
    assert_eq!(ledger.take_read_queries(), 1);
}

#[test]
#[ignore = "release-only 175k-message boundary benchmark"]
fn long_session_boundary_benchmark() {
    let mode = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    assert_eq!(mode, "release", "run this benchmark with --release");
    let dir = scratch();
    let db: Arc<SqliteStore> = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    seed(&db, 175_000);
    let mut transcript: Vec<_> = (0..175_000).map(entry).collect();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let view = view(175_000, 50_000);
    view.check().unwrap();
    let encoded = serde_json::to_vec(&view).unwrap();
    // A compaction view arrives after the history has already been rendered.
    // Report the cold initial render separately rather than attributing all of its
    // first-render decision inserts to the later view application.
    let start = Instant::now();
    let initial_snapshot = engine
        .prepare_initial(
            Step {
                lineage: "lineage",
                transcript: &transcript,
                ledger: &ledger,
                render_tags: true,
                provider: "anthropic",
                render_assistant_text_tags: true,
                harness: &Host::default(),
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 175_000,
            },
            super::Plan::default(),
        )
        .unwrap();
    let initial_ms = start.elapsed().as_secs_f64() * 1000.;
    let start = Instant::now();
    engine
        .intake(
            &ViewReady::for_view(&view),
            &view,
            "lineage",
            &transcript,
            175_000,
        )
        .unwrap();
    let intake_ms = start.elapsed().as_secs_f64() * 1000.;
    let start = Instant::now();
    let held_snapshot = step(&engine, &ledger, &transcript);
    let apply_ms = start.elapsed().as_secs_f64() * 1000.;
    observe_writes(&db);
    let mut times = Vec::new();
    let mut bytes = Vec::new();
    for n in 175_000..175_100 {
        transcript.push(entry(n));
        ingest(&ledger, transcript.last().unwrap());
        ledger.take_read_queries();
        let start = Instant::now();
        let boundary = step(&engine, &ledger, &transcript);
        times.push(start.elapsed().as_secs_f64() * 1000.);
        drop(boundary);
        let writes = take_writes(&db);
        bytes.push(writes.bytes);
        assert_eq!(ledger.take_read_queries(), 1);
        assert!(writes.max_row <= 1024);
    }
    times.sort_by(f64::total_cmp);
    bytes.sort_unstable();
    drop(held_snapshot);
    drop(initial_snapshot);
    drop(engine);
    let start = Instant::now();
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let open_ms = start.elapsed().as_secs_f64() * 1000.;
    let start = Instant::now();
    let _first = step(&engine, &ledger, &transcript);
    let restart_ms = start.elapsed().as_secs_f64() * 1000.;
    println!("BUILD MODE: {mode}; messages=175000; parts/message=2; view_part_edits=50000; view_bytes={}; steps=100",encoded.len());
    println!("cold_initial_render_ms={initial_ms:.3}; intake_ms={intake_ms:.3}; view_apply_ms={apply_ms:.3}; step_p50_ms={:.3}; step_p99_ms={:.3}; logical_bytes_p50={}; logical_bytes_p99={}; logical_bytes_max={}; open_ms={open_ms:.3}; first_step_after_restart_ms={restart_ms:.3}",times[49],times[98],bytes[49],bytes[98],bytes[99]);
    assert!(times[98] < 5., "per-step p99 target: {times:?}");
    assert!(bytes[99] < 8192, "per-step logical write target: {bytes:?}");
    assert!(apply_ms < 500., "view apply target: {apply_ms:.3} ms");
}
