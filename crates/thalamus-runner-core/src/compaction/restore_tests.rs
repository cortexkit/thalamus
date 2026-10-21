//! Restoring an older copy of a runner's store, end to end: the tag ledger and the
//! compaction engine on a real leased store, copied mid-run with SQLite's online backup
//! API the way Engram captures `store.db`, and installed by renaming it over the store.

use super::{
    contract::{notice::ViewReady, view::ViewDisposition},
    store::Error,
    tests::{kept, notice, open, scratch, step, transcript, Host, SESSION},
    Boundary, Engine, SignedPolicy,
};
use crate::high_water::{settle_lost_sessions, LostSession, RunnerStateLost, NOTICES, TAGS};
use crate::test_support::open_high_water;
use crate::{part_digest, NewPart, PartKind, TagError, TagLedger};
use cortexkit_store::SqliteStore;
use std::path::Path;
use std::sync::Arc;
use thalamus_high_water::{sidecar_path, Case, Deficit, HighWater, Raise};

/// A second session, begun only after the backup was taken.
const FRESH: &str = "0123456789abcdef0123456789abcdef";

struct Run {
    db: Arc<SqliteStore>,
    high_water: Arc<HighWater>,
    ledger: TagLedger,
    engine: Engine,
    fresh: Engine,
}

fn start(dir: &Path) -> Run {
    let db = open(dir);
    let high_water = open_high_water(&db);
    Run {
        ledger: TagLedger::from_shared(db.clone(), high_water.clone()).unwrap(),
        engine: Engine::open(db.clone(), high_water.clone(), SESSION).unwrap(),
        fresh: Engine::open(db.clone(), high_water.clone(), FRESH).unwrap(),
        high_water,
        db,
    }
}

/// Tag part 0 of message `mid`.
fn tag(ledger: &TagLedger, session: &str, mid: &str) -> Result<u64, TagError> {
    let kind = PartKind::new(PartKind::TEXT).unwrap();
    let content = format!("text of {mid}");
    ledger
        .assign(
            session,
            "lineage",
            NewPart {
                mid,
                part: 0,
                kind: &kind,
                digest: &part_digest(&content),
                content: &content,
            },
        )
        .map(|tag| tag.number())
}

fn backup(dir: &Path, to: &Path) {
    let source = rusqlite::Connection::open(dir.join("store.db")).unwrap();
    let mut copy = rusqlite::Connection::open(to).unwrap();
    // One step copies every page under one read lock: a consistent snapshot even while
    // another process keeps writing.
    rusqlite::backup::Backup::new(&source, &mut copy)
        .unwrap()
        .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
        .unwrap();
}

/// Install `copy` as the store the way a restore must: rename it over `store.db` and
/// remove the write-ahead log and shared-memory files beside it. Those belong to the
/// old file, and they outlive even a clean stop, because cortexkit-store's read-only
/// pool connections close after the writer and a read-only connection never removes
/// them. Left in place, SQLite would replay the old file's log onto the copy.
fn install(dir: &Path, copy: &Path) {
    std::fs::rename(copy, dir.join("store.db")).unwrap();
    for leftover in ["store.db-wal", "store.db-shm"] {
        let _ = std::fs::remove_file(dir.join(leftover));
    }
}

fn deficit(high_water: &HighWater, family: &str) -> Deficit {
    high_water
        .report()
        .families
        .iter()
        .find(|line| line.family == family)
        .unwrap()
        .deficit
}

/// Stands in for the module in these tests: it records each session the scrub reports as
/// having lost runner state, and can be told to fail the next report the way an
/// unavailable host would.
#[derive(Default)]
struct Transition {
    lost: Vec<LostSession>,
    fail_next: bool,
}

impl RunnerStateLost for Transition {
    type Error = &'static str;
    fn runner_state_lost(&mut self, lost: &LostSession) -> Result<(), Self::Error> {
        if std::mem::take(&mut self.fail_next) {
            return Err("host unavailable");
        }
        self.lost.push(lost.clone());
        Ok(())
    }
}

/// What the first run handed out, before and after the backup point.
struct HandedOut {
    tags: u64,
    fresh_tags: u64,
    seq: u64,
    fresh_seq: u64,
}

/// Run one module lifetime that takes a backup mid-run and keeps allocating after it.
/// `under_running` installs the copy while the module still runs, after which it keeps
/// writing to the file it opened.
fn first_run(dir: &Path, copy: &Path, under_running: bool) -> HandedOut {
    let run = start(dir);
    for n in 0..3 {
        assert_eq!(tag(&run.ledger, SESSION, &format!("m{n}")).unwrap(), n + 1);
    }
    let view = kept(1);
    assert_eq!(
        run.engine
            .intake(
                &ViewReady::for_view(&view),
                &view,
                "lineage",
                &transcript(),
                2
            )
            .unwrap(),
        ViewDisposition::Apply
    );
    let applied = step(
        &run.engine,
        &run.ledger,
        &transcript(),
        &Host::default(),
        SignedPolicy::StripCompletedOrDefer,
    );
    assert!(matches!(applied, Boundary::View { version: 1, .. }));
    assert_eq!(notice(&run.engine).seq, 1);
    backup(dir, copy);

    let mut tags = 0;
    for n in 3..7 {
        tags = tag(&run.ledger, SESSION, &format!("m{n}")).unwrap();
    }
    if under_running {
        // A rename over the path: the running process keeps its open file, and its
        // open log, so it goes on writing to the old store.
        install(dir, copy);
    }
    for n in 7..10 {
        tags = tag(&run.ledger, SESSION, &format!("m{n}")).unwrap();
    }
    let mut fresh_tags = 0;
    for n in 0..3 {
        fresh_tags = tag(&run.ledger, FRESH, &format!("f{n}")).unwrap();
    }
    let mut seq = 0;
    for _ in 0..3 {
        seq = notice(&run.engine).seq;
    }
    let fresh_seq = (0..2).map(|_| notice(&run.fresh).seq).last().unwrap();
    run.high_water.close().unwrap();
    HandedOut {
        tags,
        fresh_tags,
        seq,
        fresh_seq,
    }
}

/// The second run, on the restored copy: every number continues above everything the
/// first run handed out, the applied view is gone, and the deficit is reported exactly.
fn assert_restore_repaired(dir: &Path, handed: HandedOut) {
    assert_eq!((handed.tags, handed.fresh_tags), (10, 3));
    assert_eq!((handed.seq, handed.fresh_seq), (4, 2));
    let run = start(dir);
    let report = run.high_water.report();
    assert_eq!(report.case, Case::Replaced);
    assert!(report.scrubbed);
    assert_eq!(report.reason_codes(), ["rewind_exact"]);
    // Seven tags in SESSION and three in FRESH after the backup; three notices in
    // SESSION and two in FRESH.
    assert_eq!(deficit(&run.high_water, TAGS.name), Deficit::Exact(10));
    assert_eq!(deficit(&run.high_water, NOTICES.name), Deficit::Exact(5));

    // Tags: parts the restored store holds keep their numbers; new parts and a session
    // the store never saw are numbered above every tag handed out.
    assert_eq!(tag(&run.ledger, SESSION, "m0").unwrap(), 1);
    let next = tag(&run.ledger, SESSION, "m3").unwrap();
    assert_eq!(next, 3 + 10 + 1);
    assert!(next > handed.tags);
    let fresh = tag(&run.ledger, FRESH, "f0").unwrap();
    assert!(fresh > handed.fresh_tags && fresh > handed.tags, "{fresh}");

    // Notices: the restored unpublished notice is dropped, and every new one carries a
    // sequence number the bus and the provider have not seen.
    assert!(run.engine.unpublished().unwrap().is_empty());
    let next = notice(&run.engine);
    assert!(next.seq > handed.seq, "{}", next.seq);
    assert_eq!(next.applied_view_version, None);
    assert!(notice(&run.fresh).seq > handed.fresh_seq);

    // The view the model may have seen past is discarded: Setup's initial message.
    assert_eq!(
        step(
            &run.engine,
            &run.ledger,
            &transcript(),
            &Host::default(),
            SignedPolicy::StripCompletedOrDefer,
        ),
        Boundary::Initial
    );

    // The session the store knew must continue under a new lineage, once.
    let mut transition = Transition {
        fail_next: true,
        ..Transition::default()
    };
    assert!(settle_lost_sessions(&run.db, &run.high_water, &mut transition).is_err());
    assert_eq!(
        settle_lost_sessions(&run.db, &run.high_water, &mut transition).unwrap(),
        1
    );
    assert_eq!(transition.lost.len(), 1);
    assert_eq!(transition.lost[0].session, SESSION);
    // Tags: the repaired 13 plus the one new part tagged above it. Notices: the
    // repaired 6 plus the one notice recorded since.
    assert_eq!(transition.lost[0].tag_floor, 14);
    assert_eq!(transition.lost[0].notice_seq_floor, 7);
    assert_eq!(
        settle_lost_sessions(&run.db, &run.high_water, &mut transition).unwrap(),
        0
    );
}

#[test]
fn a_backup_restored_over_a_stopped_store_keeps_every_number_unused() {
    let dir = scratch();
    let copy = dir.path().join("copy.db");
    let handed = first_run(dir.path(), &copy, false);
    install(dir.path(), &copy);
    assert_restore_repaired(dir.path(), handed);
}

#[test]
fn a_backup_renamed_over_a_running_store_keeps_every_number_unused() {
    let dir = scratch();
    let copy = dir.path().join("copy.db");
    let handed = first_run(dir.path(), &copy, true);
    // A restore done under a running module must also clear whatever log files that
    // module leaves at those paths when it stops, before the next start opens the copy.
    for leftover in ["store.db-wal", "store.db-shm"] {
        let _ = std::fs::remove_file(dir.path().join(leftover));
    }
    assert_restore_repaired(dir.path(), handed);
}

#[test]
fn a_restart_after_a_clean_stop_repairs_nothing() {
    let dir = scratch();
    {
        let run = start(dir.path());
        tag(&run.ledger, SESSION, "m0").unwrap();
        notice(&run.engine);
        run.high_water.close().unwrap();
    }
    let run = start(dir.path());
    assert_eq!(run.high_water.report().case, Case::CleanRestart);
    assert!(!run.high_water.report().scrubbed);
    assert_eq!(tag(&run.ledger, SESSION, "m1").unwrap(), 2);
    assert_eq!(notice(&run.engine).seq, 2);
    assert_eq!(
        settle_lost_sessions(&run.db, &run.high_water, &mut Transition::default()).unwrap(),
        0
    );
}

#[test]
fn an_unbounded_scrub_jumps_tags_by_a_million_and_notices_to_the_wall_clock() {
    let dir = scratch();
    {
        let run = start(dir.path());
        for n in 0..3 {
            tag(&run.ledger, SESSION, &format!("m{n}")).unwrap();
        }
        notice(&run.engine);
        run.high_water.close().unwrap();
    }
    std::fs::remove_file(sidecar_path(&dir.path().join("store.db"))).unwrap();
    let before = thalamus_high_water::now_ms();
    let run = start(dir.path());
    assert_eq!(run.high_water.report().case, Case::SidecarLost);
    assert_eq!(deficit(&run.high_water, TAGS.name), Deficit::Unbounded);
    let raise = |family: &str| {
        run.high_water
            .report()
            .families
            .iter()
            .find(|line| line.family == family)
            .unwrap()
            .raise
    };
    assert_eq!(raise(TAGS.name), Raise::By(1_000_000));
    assert!(matches!(raise(NOTICES.name), Raise::AtLeast(at) if at >= before));
    assert_eq!(tag(&run.ledger, SESSION, "m3").unwrap(), 1_000_004);
    assert_eq!(tag(&run.ledger, FRESH, "f0").unwrap(), 1_000_004);
    assert!(notice(&run.engine).seq > before);
    assert!(notice(&run.fresh).seq > before);
}

#[test]
fn a_failing_sidecar_write_refuses_the_tag_and_the_notice_and_commits_nothing() {
    let dir = scratch();
    let run = start(dir.path());
    // Bring both clocks to the end of their first reservation, so the next number of
    // each needs a new block.
    run.db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE high_water_clock SET value = ?2 WHERE family = ?1",
                rusqlite::params![TAGS.name, TAGS.block as i64],
            )?;
            tx.execute(
                "UPDATE high_water_clock SET value = ?2 WHERE family = ?1",
                rusqlite::params![NOTICES.name, NOTICES.block as i64],
            )?;
            Ok(())
        })
        .unwrap();
    // A directory where the sidecar belongs makes its rename fail, even for root.
    let sidecar = sidecar_path(&dir.path().join("store.db"));
    std::fs::remove_file(&sidecar).unwrap();
    std::fs::create_dir(&sidecar).unwrap();
    std::fs::write(sidecar.join("occupied"), b"x").unwrap();

    assert!(matches!(
        tag(&run.ledger, SESSION, "m0"),
        Err(TagError::Store(_))
    ));
    assert_eq!(run.ledger.high_water(SESSION).unwrap(), 0);
    assert!(run.ledger.message_rows(SESSION, "m0").unwrap().is_empty());
    assert!(matches!(
        run.engine.record_notice(super::NoticeInput {
            lineage: "lineage",
            descent: None,
            through_ordinal: 2,
            message: &serde_json::json!({"role":"assistant","content":"m2"}),
            est_tokens: 12,
            model: "model",
            window: Some(100),
            last_usage: None,
        }),
        Err(Error::HighWater(thalamus_high_water::Error::Sidecar { .. }))
    ));
    assert!(run.engine.unpublished().unwrap().is_empty());
    let clocks: Vec<i64> = run
        .db
        .with_read(|conn| {
            let mut query = conn.prepare("SELECT value FROM high_water_clock ORDER BY family")?;
            let rows = query.query_map([], |row| row.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(clocks, [NOTICES.block as i64, TAGS.block as i64]);

    std::fs::remove_dir_all(&sidecar).unwrap();
    assert_eq!(tag(&run.ledger, SESSION, "m0").unwrap(), 1);
    assert_eq!(notice(&run.engine).seq, 1);
}

#[test]
fn a_ledger_or_engine_on_a_handle_without_their_family_is_refused() {
    let dir = scratch();
    let db = open(dir.path());
    let path = crate::test_support::store_path(&db);
    let config = thalamus_high_water::Config::new("runner-core-tests", &path, &[]);
    let empty = thalamus_high_water::check(&db, &config)
        .unwrap()
        .finish(db.clone(), |_, _| Ok(()))
        .unwrap();
    assert!(matches!(
        TagLedger::from_shared(db.clone(), empty.clone()),
        Err(TagError::TagsNotCounted)
    ));
    assert!(Engine::open(db, empty, SESSION).is_err());
}
