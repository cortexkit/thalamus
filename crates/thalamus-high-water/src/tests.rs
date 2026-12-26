//! Each case of the open check against a real leased store, including a genuine
//! `kill -9` of a child process and restores of copies taken with SQLite's online
//! backup API, the way Engram captures `store.db`.

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_store::{Isolation, Migration, SqliteStore, StorageBackend, StorageDescriptor};
use rusqlite::{params, OptionalExtension};

use super::*;
use crate::sidecar::{self, Found, State};

/// Stands in for a family whose numbers a model reads, like the real modules' tag
/// numbers: when the loss can't be bounded, its counters jump by a fixed amount.
const TAGS: Family = Family {
    name: "tags",
    block: 8,
    unbounded: Unbounded::Jump(1_000),
};
/// Stands in for a family whose readers tolerate gaps, like event sequence numbers: when
/// the loss can't be bounded, its counters move to a floor taken from the wall clock.
const SEQ: Family = Family {
    name: "seq",
    block: 16,
    unbounded: Unbounded::WallClock,
};
const FAMILIES: &[Family] = &[TAGS, SEQ];
const MODULE: &str = "high-water-tests";
const OWNER: &str = "demo";

/// A per-session counter standing in for a module's real ones, such as tag numbers.
const DEMO: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE demo_counter (session TEXT PRIMARY KEY, value INTEGER NOT NULL);",
}];

fn store_path(dir: &Path) -> PathBuf {
    dir.join("store.db")
}

fn open_store(dir: &Path) -> Arc<SqliteStore> {
    let store = cortexkit_store::open_sqlite(&StorageDescriptor {
        module_id: MODULE.into(),
        storage_namespace: MODULE.into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: store_path(dir).to_string_lossy().into_owned(),
        },
    })
    .unwrap();
    store.migrate("demo", DEMO).unwrap();
    Arc::new(store)
}

fn config(path: &Path) -> Config<'_> {
    let mut config = Config::new(MODULE, path, FAMILIES);
    config.boot = Some("boot-a".into());
    config.now_ms = 1_700_000_000_000;
    config
}

/// The module's repair: every counter of a family that lost numbers moves past them,
/// the floor covers sessions the store does not know, and each session is marked for
/// its owner.
fn repair(tx: &rusqlite::Transaction<'_>, scrub: &Scrub) -> rusqlite::Result<()> {
    let highest: i64 = tx.query_row(
        "SELECT COALESCE(MAX(value), 0) FROM demo_counter",
        [],
        |row| row.get(0),
    )?;
    let raise = scrub.raise(TAGS.name);
    let mut query = tx.prepare("SELECT session, value FROM demo_counter")?;
    let rows: Vec<(String, i64)> = query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (session, value) in rows {
        tx.execute(
            "UPDATE demo_counter SET value = ?2 WHERE session = ?1",
            params![session, raise.apply(value as u64) as i64],
        )?;
        scrub.mark_affected(tx, OWNER, &session)?;
    }
    scrub.lift_floor(tx, TAGS.name, highest as u64)?;
    Ok(())
}

fn open_with(dir: &Path, config: Config<'_>) -> (Arc<SqliteStore>, Arc<HighWater>) {
    let store = open_store(dir);
    let opening = check(&store, &config).unwrap();
    let handle = opening.finish(store.clone(), repair).unwrap();
    (store, handle)
}

fn open(dir: &Path) -> (Arc<SqliteStore>, Arc<HighWater>) {
    let path = store_path(dir);
    open_with(dir, config(&path))
}

/// Hand out the session's next number, counting it on the `tags` clock in the same
/// transaction, starting a new session at the floor.
fn allocate(store: &SqliteStore, handle: &HighWater, session: &str) -> Result<u64, Error> {
    let mut failure = None;
    let outcome = store.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT OR IGNORE INTO demo_counter (session, value) VALUES (?1, ?2)",
            params![session, handle.floor(TAGS.name) as i64],
        )?;
        let value: i64 = tx.query_row(
            "SELECT value FROM demo_counter WHERE session = ?1",
            [session],
            |row| row.get(0),
        )?;
        if let Err(error) = handle.admit(tx, TAGS.name, 1) {
            failure = Some(error);
            return Err(rusqlite::Error::InvalidQuery);
        }
        tx.execute(
            "UPDATE demo_counter SET value = ?2 WHERE session = ?1",
            params![session, value + 1],
        )?;
        Ok(value as u64 + 1)
    });
    match (outcome, failure) {
        (_, Some(error)) => Err(error),
        (outcome, None) => Ok(outcome.unwrap()),
    }
}

fn counter(store: &SqliteStore, session: &str) -> Option<u64> {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT value FROM demo_counter WHERE session = ?1",
                [session],
                |row| row.get::<_, i64>(0),
            )
            .optional()
        })
        .unwrap()
        .map(|value| value as u64)
}

fn clock(store: &SqliteStore, family: &str) -> u64 {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT value FROM high_water_clock WHERE family = ?1",
                [family],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap() as u64
}

fn sidecar_body(dir: &Path) -> sidecar::Body {
    match sidecar::read(&sidecar_path(&store_path(dir)), MODULE) {
        Ok(Found::Usable(body)) => body,
        other => panic!("sidecar not usable: {other:?}"),
    }
}

/// A copy of the live store taken while the store is open, the way an Engram capture
/// takes one: a consistent snapshot read under one read lock.
fn backup(dir: &Path, to: &Path) {
    let source = rusqlite::Connection::open(store_path(dir)).unwrap();
    let mut copy = rusqlite::Connection::open(to).unwrap();
    // One step copies every page under one read lock: a consistent snapshot even while
    // another process keeps writing.
    rusqlite::backup::Backup::new(&source, &mut copy)
        .unwrap()
        .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
        .unwrap();
}

/// Install `copy` as the store the way a restore does: a rename over `store.db`. A
/// stopped store has no WAL left beside it; one left by a killed process belongs to
/// the old file and is removed with it.
fn install(dir: &Path, copy: &Path) {
    for leftover in ["store.db-wal", "store.db-shm"] {
        let _ = std::fs::remove_file(dir.join(leftover));
    }
    std::fs::rename(copy, store_path(dir)).unwrap();
}

/// Write `copy`'s bytes into `store.db` itself, keeping the file's identity, as `cp`
/// over a stopped store does. Any write-ahead log beside it belongs to the old contents.
fn overwrite_in_place(dir: &Path, copy: &Path) {
    for leftover in ["store.db-wal", "store.db-shm"] {
        let _ = std::fs::remove_file(dir.join(leftover));
    }
    let before = sidecar::FileId::of(&store_path(dir)).unwrap();
    std::fs::write(store_path(dir), std::fs::read(copy).unwrap()).unwrap();
    assert_eq!(sidecar::FileId::of(&store_path(dir)).unwrap(), before);
}

fn deficit(handle: &HighWater, family: &str) -> Deficit {
    handle
        .report()
        .families
        .iter()
        .find(|line| line.family == family)
        .unwrap()
        .deficit
}

#[cfg(unix)]
#[test]
fn first_run_writes_an_owner_only_sidecar_and_scrubs_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::FirstRun);
    assert!(!handle.report().scrubbed);
    assert_eq!(handle.report().generation, 1);
    let path = sidecar_path(&store_path(dir.path()));
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&path), 0o600);
    assert_eq!(mode(dir.path()), 0o700);
    let body = sidecar_body(dir.path());
    assert_eq!(body.state, State::Open);
    assert_eq!(body.families["tags"].reserved_end, TAGS.block);
    assert_eq!(allocate(&store, &handle, "s").unwrap(), 1);
    assert_eq!(clock(&store, "tags"), 1);
}

#[test]
fn clean_restart_finds_nothing_and_raises_the_generation() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (store, handle) = open(dir.path());
        for _ in 0..20 {
            allocate(&store, &handle, "s").unwrap();
        }
        handle.close().unwrap();
        assert!(matches!(allocate(&store, &handle, "s"), Err(Error::Closed)));
        let body = sidecar_body(dir.path());
        assert_eq!(body.state, State::Closed);
        assert_eq!(body.families["tags"].closed_value, Some(20));
    }
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::CleanRestart);
    assert!(!handle.report().scrubbed);
    assert_eq!(handle.report().generation, 2);
    assert_eq!(deficit(&handle, "tags"), Deficit::Exact(0));
    assert_eq!(allocate(&store, &handle, "s").unwrap(), 21);
}

#[test]
fn a_store_rewritten_in_place_after_a_clean_stop_loses_exactly_what_was_handed_out() {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy.db");
    {
        let (store, handle) = open(dir.path());
        for _ in 0..5 {
            allocate(&store, &handle, "s").unwrap();
        }
        backup(dir.path(), &copy);
        for _ in 0..7 {
            allocate(&store, &handle, "s").unwrap();
        }
        handle.close().unwrap();
    }
    overwrite_in_place(dir.path(), &copy);
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::CleanRestart);
    assert_eq!(deficit(&handle, "tags"), Deficit::Exact(7));
    assert_eq!(handle.report().reason_codes(), ["rewind_exact"]);
    assert!(handle.report().scrubbed);
    assert_eq!(counter(&store, "s"), Some(12));
    assert_eq!(allocate(&store, &handle, "s").unwrap(), 13);
}

#[test]
fn a_copy_renamed_over_a_stopped_store_loses_exactly_what_was_handed_out() {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy.db");
    {
        let (store, handle) = open(dir.path());
        for _ in 0..5 {
            allocate(&store, &handle, "s").unwrap();
        }
        backup(dir.path(), &copy);
        for _ in 0..30 {
            allocate(&store, &handle, "s").unwrap();
        }
        handle.close().unwrap();
    }
    install(dir.path(), &copy);
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::Replaced);
    assert_eq!(deficit(&handle, "tags"), Deficit::Exact(30));
    assert_eq!(counter(&store, "s"), Some(35));
    assert_eq!(handle.floor("tags"), 35);
    // A session that began after the backup is unknown to the store and starts above
    // every number the family could have handed out.
    assert_eq!(allocate(&store, &handle, "new").unwrap(), 36);
    let scrub: (i64, String) = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT generation, reason FROM high_water_scrub",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(
        scrub,
        (handle.report().generation as i64, "rewind_exact".into())
    );
    assert_eq!(
        handle.report().last_scrub_generation,
        handle.report().generation
    );
}

#[test]
fn a_copy_of_the_latest_state_is_reported_and_not_scrubbed() {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy.db");
    {
        let (store, handle) = open(dir.path());
        for _ in 0..5 {
            allocate(&store, &handle, "s").unwrap();
        }
        handle.close().unwrap();
        backup(dir.path(), &copy);
    }
    install(dir.path(), &copy);
    let (_store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::Replaced);
    assert!(!handle.report().scrubbed);
    assert_eq!(handle.report().reason_codes(), ["replaced_nothing_lost"]);
}

#[test]
fn a_process_crash_keeps_every_commit_and_scrubs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (store, handle) = open(dir.path());
        for _ in 0..20 {
            allocate(&store, &handle, "s").unwrap();
        }
        // No close: the sidecar stays open, as after a crash.
    }
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::ProcessCrash);
    assert!(!handle.report().scrubbed);
    assert_eq!(allocate(&store, &handle, "s").unwrap(), 21);
}

#[test]
fn a_crash_and_a_reboot_take_the_bound_of_the_reservation() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (store, handle) = open(dir.path());
        for _ in 0..10 {
            allocate(&store, &handle, "s").unwrap();
        }
    }
    let reserved_end = sidecar_body(dir.path()).families["tags"].reserved_end;
    let path = store_path(dir.path());
    let mut rebooted = config(&path);
    rebooted.boot = Some("boot-b".into());
    let (store, handle) = open_with(dir.path(), rebooted);
    assert_eq!(handle.report().case, Case::MachineCrash);
    assert_eq!(deficit(&handle, "tags"), Deficit::Bound(reserved_end - 10));
    assert_eq!(counter(&store, "s"), Some(reserved_end));
}

#[test]
fn a_clock_below_the_reservation_on_the_same_file_counts_as_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy.db");
    {
        let (store, handle) = open(dir.path());
        allocate(&store, &handle, "s").unwrap();
        backup(dir.path(), &copy);
        // Past one block, so the latest reservation records a clock above the copy's.
        for _ in 0..12 {
            allocate(&store, &handle, "s").unwrap();
        }
    }
    let record = sidecar_body(dir.path()).families["tags"];
    assert!(record.reserved_at > 1, "{record:?}");
    overwrite_in_place(dir.path(), &copy);
    let (_store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::ReplacedAfterCrash);
    assert_eq!(
        deficit(&handle, "tags"),
        Deficit::Bound(record.reserved_end - 1)
    );
}

#[test]
fn an_in_place_copy_from_an_earlier_run_is_caught_by_the_generation() {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy.db");
    {
        let (store, handle) = open(dir.path());
        for _ in 0..3 {
            allocate(&store, &handle, "s").unwrap();
        }
        handle.close().unwrap();
        backup(dir.path(), &copy);
    }
    {
        // The next run starts its reservation at the copy's clock and dies inside its
        // first block, so neither the file nor the reservation shows the rewind.
        let (store, handle) = open(dir.path());
        for _ in 0..4 {
            allocate(&store, &handle, "s").unwrap();
        }
    }
    overwrite_in_place(dir.path(), &copy);
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::ReplacedAfterCrash);
    assert!(matches!(deficit(&handle, "tags"), Deficit::Bound(n) if n >= 4));
    assert!(allocate(&store, &handle, "s").unwrap() > 7);
}

#[test]
fn a_deleted_sidecar_beside_a_marked_store_takes_the_unbounded_scrub() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (store, handle) = open(dir.path());
        for _ in 0..3 {
            allocate(&store, &handle, "s").unwrap();
        }
        handle.close().unwrap();
    }
    std::fs::remove_file(sidecar_path(&store_path(dir.path()))).unwrap();
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::SidecarLost);
    assert_eq!(handle.report().sidecar_problem, Some("missing"));
    assert_eq!(handle.report().reason_codes(), ["rewind_unbounded"]);
    assert_eq!(deficit(&handle, "tags"), Deficit::Unbounded);
    let line = |family: &str| {
        handle
            .report()
            .families
            .iter()
            .find(|line| line.family == family)
            .unwrap()
            .raise
    };
    assert_eq!(line("tags"), Raise::By(1_000));
    assert_eq!(line("seq"), Raise::AtLeast(1_700_000_000_000));
    assert_eq!(counter(&store, "s"), Some(1_003));
    assert_eq!(handle.floor("tags"), 1_003);
    assert_eq!(clock(&store, "tags"), 1_003);
    assert_eq!(clock(&store, "seq"), 1_700_000_000_000);
    assert_eq!(
        handle.affected(OWNER).unwrap(),
        [Affected {
            subject: "s".into(),
            generation: handle.report().generation
        }]
    );
}

#[test]
fn a_store_without_the_marker_and_without_a_sidecar_is_a_first_run() {
    let dir = tempfile::tempdir().unwrap();
    {
        // A store that ran before this check existed: counters, no marker.
        let store = open_store(dir.path());
        store
            .with_conn_fenced(|tx| {
                tx.execute("INSERT INTO demo_counter VALUES ('s', 40)", [])?;
                Ok(())
            })
            .unwrap();
    }
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::FirstRun);
    assert!(!handle.report().scrubbed);
    assert_eq!(counter(&store, "s"), Some(40));
}

fn tear(bytes: &mut Vec<u8>) {
    bytes.truncate(bytes.len() / 2);
}

/// Make the file claim the module is still running, keeping it valid JSON.
fn reopen_by_hand(bytes: &mut Vec<u8>) {
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert!(text.contains("\"closed\""));
    *bytes = text.replacen("\"closed\"", "\"open\"", 1).into_bytes();
}

/// A way to damage the sidecar's bytes, with a name for the failure message.
type Damage = (&'static str, fn(&mut Vec<u8>));

#[test]
fn a_torn_or_edited_sidecar_is_not_trusted() {
    let damages: [Damage; 2] = [("torn", tear), ("edited", reopen_by_hand)];
    for (label, damage) in damages {
        let dir = tempfile::tempdir().unwrap();
        {
            let (store, handle) = open(dir.path());
            allocate(&store, &handle, "s").unwrap();
            handle.close().unwrap();
        }
        let path = sidecar_path(&store_path(dir.path()));
        let mut bytes = std::fs::read(&path).unwrap();
        damage(&mut bytes);
        std::fs::write(&path, bytes).unwrap();
        let (_store, handle) = open(dir.path());
        assert_eq!(handle.report().case, Case::SidecarLost, "{label}");
        assert!(handle.report().sidecar_problem.is_some(), "{label}");
    }
}

#[test]
fn another_stores_or_another_modules_sidecar_is_not_trusted() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    {
        let (_store, handle) = open(dir.path());
        handle.close().unwrap();
        let (_store, handle) = open(other.path());
        handle.close().unwrap();
    }
    let ours = sidecar_path(&store_path(dir.path()));
    std::fs::copy(sidecar_path(&store_path(other.path())), &ours).unwrap();
    let (_store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::SidecarLost);
    assert_eq!(handle.report().sidecar_problem, Some("other_store"));
    drop(handle);
    drop(_store);
    let path = store_path(dir.path());
    let mut config = config(&path);
    config.module_id = "another-module";
    let store = open_store(dir.path());
    let opening = check(&store, &config).unwrap();
    let handle = opening.finish(store.clone(), repair).unwrap();
    assert_eq!(handle.report().case, Case::SidecarLost);
    assert_eq!(handle.report().sidecar_problem, Some("other_module"));
}

#[test]
fn a_store_older_than_the_check_installed_under_a_sidecar_is_bounded_by_it() {
    let dir = tempfile::tempdir().unwrap();
    let older = tempfile::tempdir().unwrap();
    {
        let (store, handle) = open(dir.path());
        for _ in 0..9 {
            allocate(&store, &handle, "s").unwrap();
        }
        handle.close().unwrap();
        // A pre-upgrade store: counters, but no high_water tables at all.
        let old = open_store(older.path());
        old.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO demo_counter VALUES ('s', 4)", [])?;
            Ok(())
        })
        .unwrap();
    }
    install(dir.path(), &store_path(older.path()));
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::PreFeatureStore);
    assert_eq!(deficit(&handle, "tags"), Deficit::Exact(9));
    assert_eq!(counter(&store, "s"), Some(13));
}

#[test]
fn a_failing_sidecar_write_at_a_block_boundary_fails_the_allocation_and_commits_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (store, handle) = open(dir.path());
    for _ in 0..TAGS.block {
        allocate(&store, &handle, "s").unwrap();
    }
    // A directory where the sidecar belongs makes the rename fail, even for root.
    let path = sidecar_path(&store_path(dir.path()));
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("occupied"), b"x").unwrap();
    assert!(matches!(
        allocate(&store, &handle, "s"),
        Err(Error::Sidecar { .. })
    ));
    assert_eq!(counter(&store, "s"), Some(TAGS.block));
    assert_eq!(clock(&store, "tags"), TAGS.block);
    std::fs::remove_dir_all(&path).unwrap();
    assert_eq!(allocate(&store, &handle, "s").unwrap(), TAGS.block + 1);
    assert_eq!(
        sidecar_body(dir.path()).families["tags"].reserved_end,
        2 * TAGS.block
    );
}

#[test]
fn a_reservation_is_durable_before_the_number_is_committed() {
    let dir = tempfile::tempdir().unwrap();
    let (store, handle) = open(dir.path());
    for expected in 1..=3 * TAGS.block + 1 {
        allocate(&store, &handle, "s").unwrap();
        let record = sidecar_body(dir.path()).families["tags"];
        assert!(
            record.reserved_end >= expected,
            "number {expected} committed beyond the reservation {record:?}"
        );
    }
}

#[test]
fn top_up_reserves_ahead_past_three_quarters_of_a_block() {
    let dir = tempfile::tempdir().unwrap();
    let (store, handle) = open(dir.path());
    for _ in 0..5 {
        allocate(&store, &handle, "s").unwrap();
    }
    assert!(!handle.top_up().unwrap());
    allocate(&store, &handle, "s").unwrap();
    assert!(handle.top_up().unwrap());
    let record = sidecar_body(dir.path()).families["tags"];
    assert_eq!((record.reserved_end, record.reserved_at), (16, 6));
}

#[test]
fn top_up_does_not_overflow_with_the_largest_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = store_path(dir.path());
    let families = [Family {
        block: u64::MAX,
        ..TAGS
    }];
    let (store, handle) = open_with(dir.path(), Config::new(MODULE, &path, &families));
    allocate(&store, &handle, "s").unwrap();
    assert!(!handle.top_up().unwrap());
    assert_eq!(
        sidecar_body(dir.path()).families["tags"].reserved_end,
        u64::MAX
    );
}

#[test]
fn a_lower_writer_fence_than_the_sidecar_saw_is_reported_only() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (store, handle) = open(dir.path());
        allocate(&store, &handle, "s").unwrap();
        handle.close().unwrap();
    }
    {
        let conn = rusqlite::Connection::open(store_path(dir.path())).unwrap();
        conn.execute("UPDATE cortexkit_fence SET epoch = 0", [])
            .unwrap();
    }
    let (_store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::CleanRestart);
    assert!(!handle.report().scrubbed);
    assert_eq!(handle.report().reason_codes(), ["lease_epoch_disagrees"]);
}

#[test]
fn an_affected_subject_stays_listed_until_settled_for_its_own_scrub() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (store, handle) = open(dir.path());
        allocate(&store, &handle, "s").unwrap();
        handle.close().unwrap();
    }
    std::fs::remove_file(sidecar_path(&store_path(dir.path()))).unwrap();
    let first = {
        let (_store, handle) = open(dir.path());
        handle.affected(OWNER).unwrap().remove(0)
    };
    // A crash before the owner settled: the next open still lists it.
    let (_store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::ProcessCrash);
    assert_eq!(
        handle.affected(OWNER).unwrap(),
        std::slice::from_ref(&first)
    );
    handle.settle(OWNER, &first).unwrap();
    assert!(handle.affected(OWNER).unwrap().is_empty());
}

/// The child half of the `kill -9` tests: allocate forever, printing each committed
/// number, until the parent kills this process.
fn child_allocates_until_killed(dir: &Path) -> ! {
    let (store, handle) = open(dir);
    let mut out = std::io::stdout();
    loop {
        let number = allocate(&store, &handle, "s").unwrap();
        use std::io::Write;
        writeln!(out, "allocated {number}").unwrap();
        out.flush().unwrap();
    }
}

const CHILD_DIR: &str = "THALAMUS_HIGH_WATER_TEST_CHILD_DIR";

/// Run the named test in a child process that allocates, wait until it has committed
/// `ready` numbers, call `during` while it keeps running, then `kill -9` it once it has
/// committed a number above the one `during` returns. Returns the highest number the
/// child reported committed.
fn run_and_kill(test: &str, dir: &Path, ready: u64, during: impl FnOnce() -> u64) -> u64 {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture", "--test-threads=1"])
        .env(CHILD_DIR, dir)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let mut committed = 0;
    let mut during = Some(during);
    let mut until = None;
    while until.is_none_or(|until| committed <= until) {
        let line = lines.next().expect("the child kept running").unwrap();
        if let Some(number) = line.strip_prefix("allocated ") {
            committed = number.parse().unwrap();
            if committed >= ready {
                if let Some(during) = during.take() {
                    until = Some(during());
                }
            }
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    committed
}

fn child_mode() -> Option<PathBuf> {
    std::env::var_os(CHILD_DIR).map(PathBuf::from)
}

#[test]
fn kill_dash_nine_keeps_every_commit_and_scrubs_nothing() {
    if let Some(dir) = child_mode() {
        child_allocates_until_killed(&dir);
    }
    let dir = tempfile::tempdir().unwrap();
    let committed = run_and_kill(
        "tests::kill_dash_nine_keeps_every_commit_and_scrubs_nothing",
        dir.path(),
        40,
        || 40,
    );
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::ProcessCrash);
    assert!(!handle.report().scrubbed);
    let clock = clock(&store, "tags");
    assert!(
        clock >= committed,
        "clock {clock} lost a commit at or below {committed}"
    );
    assert_eq!(counter(&store, "s"), Some(clock));
    assert_eq!(allocate(&store, &handle, "s").unwrap(), clock + 1);
}

#[test]
fn kill_dash_nine_then_an_older_copy_jumps_at_most_one_block() {
    if let Some(dir) = child_mode() {
        child_allocates_until_killed(&dir);
    }
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy.db");
    let value_in = |path: &Path| -> u64 {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.query_row(
            "SELECT value FROM demo_counter WHERE session = 's'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap() as u64
    };
    // Keep the child allocating well past the copy, across several reservations.
    run_and_kill(
        "tests::kill_dash_nine_then_an_older_copy_jumps_at_most_one_block",
        dir.path(),
        10,
        || {
            backup(dir.path(), &copy);
            value_in(&copy) + 5 * TAGS.block
        },
    );
    // Everything the killed process committed, read before the copy goes in.
    let handed_out = value_in(&store_path(dir.path()));
    let restored = value_in(&copy);
    assert!(
        restored + 5 * TAGS.block < handed_out,
        "{restored} {handed_out}"
    );
    install(dir.path(), &copy);
    let (store, handle) = open(dir.path());
    assert_eq!(handle.report().case, Case::ReplacedAfterCrash);
    assert!(matches!(deficit(&handle, "tags"), Deficit::Bound(_)));
    let next = allocate(&store, &handle, "s").unwrap();
    assert!(
        next > handed_out,
        "{next} reuses a number at or below {handed_out}"
    );
    assert!(
        next - 1 - handed_out <= TAGS.block,
        "jumped {} past the last number handed out",
        next - 1 - handed_out
    );
}

#[test]
fn a_failed_directory_sync_after_close_rename_still_seals_the_handle() {
    let dir = tempfile::tempdir().unwrap();
    let (store, handle) = open(dir.path());
    assert_eq!(allocate(&store, &handle, "s").unwrap(), 1);
    let before = handle.sidecar_replacements();
    handle.fail_next_directory_sync();
    assert!(
        matches!(handle.close(), Err(Error::Sidecar { source, .. }) if source.to_string() == "injected directory sync failure")
    );
    assert_eq!(handle.sidecar_replacements(), before + 1);
    let body = sidecar_body(dir.path());
    assert_eq!(
        body.state,
        State::Closed,
        "the failed directory sync followed the rename"
    );
    assert_eq!(body.families[TAGS.name].closed_value, Some(1));
    assert!(
        matches!(allocate(&store, &handle, "s"), Err(Error::Closed)),
        "no in-flight caller may allocate after a closed value becomes visible"
    );
    assert_eq!(clock(&store, TAGS.name), 1);
    assert_eq!(counter(&store, "s"), Some(1));
    assert!(!handle.top_up().unwrap());
}

#[test]
fn a_transaction_crossing_two_families_counts_both_replacements() {
    use crate::sidecar::FileId;
    let dir = tempfile::tempdir().unwrap();
    let (store, handle) = open(dir.path());
    let path = sidecar_path(&store_path(dir.path()));
    let before = handle.sidecar_replacements();
    let identity = FileId::of(&path).unwrap();
    store
        .with_conn_fenced(|tx| {
            handle.admit(tx, TAGS.name, TAGS.block + 1).unwrap();
            let first = FileId::of(&path).unwrap();
            assert_ne!(first, identity);
            handle.admit(tx, SEQ.name, SEQ.block + 1).unwrap();
            assert_ne!(FileId::of(&path).unwrap(), first);
            Ok(())
        })
        .unwrap();
    assert_eq!(handle.sidecar_replacements() - before, 2);
}
