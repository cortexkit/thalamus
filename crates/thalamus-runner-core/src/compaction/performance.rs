use super::tests::{open, scratch, stream, Host, SESSION};
use super::{
    contract::{
        lineage::MessageRef,
        notice::ViewReady,
        view::{CompactionView, PartEdit, ViewRange},
    },
    plan::{Part, TagRender, Transcript},
    store::{Boundary, Engine, Step},
    SignedPolicy,
};
use crate::computed::{AnchorSource, Basis, Tagger};
use cortexkit_store::SqliteStore;
use std::{sync::Arc, time::Instant};

fn entry(ordinal: u64) -> Transcript {
    Transcript {
        ordinal,
        mid: format!("{:x}", ordinal),
        role: "assistant".into(),
        completed_turn: true,
        keep_signed: false,
        tag_rendered: false,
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
/// Bring the session's numbering up to date with `transcript`, as a runner does after
/// it stores new entries.
fn ingest(tagger: &mut Tagger, transcript: &[Transcript]) {
    let basis = Basis::new(
        SESSION,
        "lineage",
        AnchorSource::Stored {
            checkpoint: 0,
            cut: None,
        },
    );
    tagger.observe(basis, &stream(transcript), true).unwrap();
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
fn step(engine: &Engine, tagger: &Tagger, transcript: &[Transcript]) -> Boundary {
    engine
        .step(Step {
            lineage: "lineage",
            transcript,
            tags: TagRender::Render(&tagger.head().unwrap()),
            provider: "anthropic",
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
        let mut tagger = Tagger::new();
        let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
        let mut transcript: Vec<_> = (0..count as u64).map(entry).collect();
        ingest(&mut tagger, &transcript);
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
        let before = step(&engine, &tagger, &transcript);
        observe_writes(&db);
        transcript.push(entry(count as u64));
        ingest(&mut tagger, &transcript);
        let after = step(&engine, &tagger, &transcript);
        let writes = take_writes(&db);
        assert_eq!(
            writes.rows, 0,
            "numbers are computed, so a new message writes nothing: {writes:?}"
        );
        let _unchanged = step(&engine, &tagger, &transcript);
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
    assert_eq!(measured, [0, 0]);
}

#[test]
fn reopened_plan_is_byte_identical() {
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let mut transcript: Vec<_> = (0..128).map(entry).collect();
    transcript[100].parts[1].bytes = "signed".into();
    let mut tagger = Tagger::new();
    ingest(&mut tagger, &transcript);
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
    let Boundary::View { plan: before, .. } = step(&engine, &tagger, &transcript) else {
        panic!()
    };
    let before = serde_json::to_vec(&before).unwrap();
    drop(engine);
    drop(tagger);
    drop(db);
    let db = open(dir.path());
    let mut tagger = Tagger::new();
    ingest(&mut tagger, &transcript);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let Boundary::View { plan: after, .. } = step(&engine, &tagger, &transcript) else {
        panic!()
    };
    assert_eq!(serde_json::to_vec(&after).unwrap(), before);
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
    let mut transcript: Vec<_> = (0..175_000).map(entry).collect();
    let mut tagger = Tagger::new();
    ingest(&mut tagger, &transcript);
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    let view = view(175_000, 50_000);
    view.check().unwrap();
    let encoded = serde_json::to_vec(&view).unwrap();
    // A compaction view arrives after the history has already been rendered.
    // Report the cold initial render separately rather than attributing its cost to
    // the later view application.
    let start = Instant::now();
    let initial_snapshot = engine
        .prepare_initial(
            Step {
                lineage: "lineage",
                transcript: &transcript,
                tags: TagRender::Render(&tagger.head().unwrap()),
                provider: "anthropic",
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
    let held_snapshot = step(&engine, &tagger, &transcript);
    let apply_ms = start.elapsed().as_secs_f64() * 1000.;
    observe_writes(&db);
    let mut times = Vec::new();
    let mut bytes = Vec::new();
    for n in 175_000..175_100 {
        transcript.push(entry(n));
        ingest(&mut tagger, &transcript);
        let start = Instant::now();
        let boundary = step(&engine, &tagger, &transcript);
        times.push(start.elapsed().as_secs_f64() * 1000.);
        drop(boundary);
        let writes = take_writes(&db);
        bytes.push(writes.bytes);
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
    let _first = step(&engine, &tagger, &transcript);
    let restart_ms = start.elapsed().as_secs_f64() * 1000.;
    println!("BUILD MODE: {mode}; messages=175000; parts/message=2; view_part_edits=50000; view_bytes={}; steps=100",encoded.len());
    println!("cold_initial_render_ms={initial_ms:.3}; intake_ms={intake_ms:.3}; view_apply_ms={apply_ms:.3}; step_p50_ms={:.3}; step_p99_ms={:.3}; logical_bytes_p50={}; logical_bytes_p99={}; logical_bytes_max={}; open_ms={open_ms:.3}; first_step_after_restart_ms={restart_ms:.3}",times[49],times[98],bytes[49],bytes[98],bytes[99]);
    assert!(times[98] < 5., "per-step p99 target: {times:?}");
    assert!(bytes[99] < 8192, "per-step logical write target: {bytes:?}");
    assert!(apply_ms < 500., "view apply target: {apply_ms:.3} ms");
}
