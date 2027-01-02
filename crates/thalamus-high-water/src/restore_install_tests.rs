//! `restore-install` against real stores in private temporary directories: every
//! refusal leaves the live directory as it was (the lease file's epoch aside), a
//! failure after the old files moved puts them back, a successful install moves them
//! aside and leaves the sidecar alone, and the next open detects the restore.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_store::{
    Isolation, Migration, RemovalRecord, RemovalsHandler, SqliteOpenOptions, SqliteStore,
    StorageBackend, StorageDescriptor,
};
use rusqlite::{params, Transaction};

use crate::restore_install::{self, Fault, Module, Refusal, Request, VerifyError};
use crate::{check, Config, Family, HighWater, Scrub, Unbounded, SIDECAR_FILE};

const MODULE: &str = "restore-tests";
const TAGS: Family = Family {
    name: "tags",
    block: 8,
    unbounded: Unbounded::Jump(1_000),
};
const FAMILIES: &[Family] = &[TAGS];
/// The module's own chain: its presence is what marks a store as this module's.
const DEMO: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE demo_counter (session TEXT PRIMARY KEY, value INTEGER NOT NULL);",
}];

fn migrate(store: Arc<SqliteStore>) -> Result<(), VerifyError> {
    restore_install::apply(&store, "demo", DEMO)?;
    restore_install::apply(&store, crate::NAMESPACE, crate::MIGRATIONS)
}

fn module(default_dir: &Path) -> Module<'static> {
    Module {
        binary: "ck-test",
        module_id: MODULE,
        high_water_module_id: MODULE,
        default_namespace: MODULE,
        default_dir: default_dir.to_path_buf(),
        identifying_namespaces: &["demo"],
        check_versions: None,
        chains: vec![("demo".into(), 1), (crate::NAMESPACE.into(), 1)],
        migrate: &migrate,
        check_placement: None,
        ask_run: None,
        confirm: None,
        undo_files: None,
        removals: None,
        chats: None,
        carry: None,
        payer: None,
        closed_history_local: &[],
    }
}

fn descriptor(dir: &Path, module_id: &str, namespace: &str) -> StorageDescriptor {
    StorageDescriptor {
        module_id: module_id.into(),
        storage_namespace: namespace.into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.join("store.db").to_string_lossy().into_owned(),
        },
    }
}

/// The module's normal open: the leased store, its chain, then the high-water check
/// and scrub against the sidecar beside it.
fn open(dir: &Path) -> (Arc<SqliteStore>, Arc<HighWater>) {
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor(dir, MODULE, MODULE)).unwrap());
    store.migrate("demo", DEMO).unwrap();
    let path = dir.join("store.db");
    let mut config = Config::new(MODULE, &path, FAMILIES);
    config.boot = Some("boot-a".into());
    let handle = check(&store, &config)
        .unwrap()
        .finish(store.clone(), repair)
        .unwrap();
    (store, handle)
}

fn repair(tx: &rusqlite::Transaction<'_>, scrub: &Scrub) -> rusqlite::Result<()> {
    let raise = scrub.raise(TAGS.name);
    let rows: Vec<(String, i64)> = tx
        .prepare("SELECT session, value FROM demo_counter")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut highest = 0;
    for (session, value) in rows {
        highest = highest.max(value as u64);
        tx.execute(
            "UPDATE demo_counter SET value = ?2 WHERE session = ?1",
            params![session, raise.apply(value as u64) as i64],
        )?;
    }
    scrub.lift_floor(tx, TAGS.name, highest)?;
    Ok(())
}

/// Hand out the session's next number, counted on the family's clock in the same
/// transaction.
fn allocate(store: &SqliteStore, handle: &HighWater, session: &str) -> u64 {
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO demo_counter (session, value) VALUES (?1, ?2)",
                params![session, handle.floor(TAGS.name) as i64],
            )?;
            let value: i64 = tx.query_row(
                "SELECT value FROM demo_counter WHERE session = ?1",
                [session],
                |row| row.get(0),
            )?;
            handle
                .admit(tx, TAGS.name, 1)
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            tx.execute(
                "UPDATE demo_counter SET value = ?2 WHERE session = ?1",
                params![session, value + 1],
            )?;
            Ok(value as u64 + 1)
        })
        .unwrap()
}

/// A copy taken with SQLite's online backup API, the way Engram captures `store.db`.
fn backup(dir: &Path, to: &Path) {
    let source = rusqlite::Connection::open(dir.join("store.db")).unwrap();
    let mut copy = rusqlite::Connection::open(to).unwrap();
    rusqlite::backup::Backup::new(&source, &mut copy)
        .unwrap()
        .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
        .unwrap();
    drop(copy);
    for suffix in ["-wal", "-shm", "-journal"] {
        assert!(
            !journal(to, suffix).exists(),
            "an Engram restore is a plain file; the fixture must be one too"
        );
    }
}

fn journal(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// A live data directory whose module ran, handed out numbers 1 and 2 to session
/// `s`, and stopped cleanly. Returns the directories and a backup taken at that point.
struct Rig {
    _root: tempfile::TempDir,
    live: PathBuf,
    restored: PathBuf,
}

fn rig() -> Rig {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join("data");
    std::fs::create_dir(&live).unwrap();
    std::fs::create_dir(root.path().join("engram")).unwrap();
    let restored = root.path().join("engram").join("store.db");
    {
        let (store, handle) = open(&live);
        assert_eq!(allocate(&store, &handle, "s"), 1);
        assert_eq!(allocate(&store, &handle, "s"), 2);
        backup(&live, &restored);
        handle.close().unwrap();
    }
    Rig {
        _root: root,
        live,
        restored,
    }
}

fn request(rig: &Rig) -> Request {
    Request {
        scratch: rig.restored.clone(),
        into: rig.live.clone(),
    }
}

/// Every file and directory under `dir`, with each file's bytes. A lease file is
/// listed by name only: taking the lease raises the epoch written in it, which is
/// the lease's own bookkeeping and the one change a refusal after the lease makes. So is a
/// `-shm`, SQLite's index of the `-wal` beside it: whoever reads the store may write it.
fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut out = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(dir).unwrap().to_path_buf();
            if path.is_dir() {
                out.insert(relative, None);
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "lease")
                || path.to_string_lossy().ends_with("-shm")
            {
                out.insert(relative, Some(Vec::new()));
            } else {
                out.insert(relative, Some(std::fs::read(&path).unwrap()));
            }
        }
    }
    out
}

/// Fail naming each path that differs, rather than printing two directories of bytes.
fn assert_same(
    after: &BTreeMap<PathBuf, Option<Vec<u8>>>,
    before: &BTreeMap<PathBuf, Option<Vec<u8>>>,
    why: &str,
) {
    let differ: Vec<&PathBuf> = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .collect();
    assert!(differ.is_empty(), "{why}; these differ: {differ:?}");
}

fn refused(rig: &Rig, request: &Request) -> Refusal {
    let before = snapshot(&rig.live);
    let refusal =
        restore_install::install_with_marker(&module(&rig.live), request, Fault::None, |_| {
            Ok(None)
        })
        .expect_err("the install must be refused");
    assert_same(
        &snapshot(&rig.live),
        &before,
        &format!("a refusal ({refusal:?}) must leave the live directory as it was"),
    );
    refusal
}

/// Leave a `-wal` holding committed rows beside the live store, as a module that died
/// without a clean close does. The connection closes without its checkpoint, so no open
/// file is left behind: Windows can't move a database that a connection still has open.
fn leave_wal(dir: &Path) {
    let conn = rusqlite::Connection::open(dir.join("store.db")).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    conn.execute(
        "INSERT INTO demo_counter (session, value) VALUES ('only-in-the-wal', 7)",
        [],
    )
    .unwrap();
    conn.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .unwrap();
    conn.close().unwrap();
    assert!(journal(&dir.join("store.db"), "-wal").exists());
}

#[test]
fn refused_while_the_module_holds_the_store() {
    let rig = rig();
    let (_store, _handle) = open(&rig.live);
    let refusal = refused(&rig, &request(&rig));
    assert!(
        matches!(refusal, Refusal::ModuleRunning(_)),
        "a running module must be found through its lease: {refusal:?}"
    );
}

#[test]
fn refused_when_the_restored_file_is_missing() {
    let rig = rig();
    let mut request = request(&rig);
    request.scratch = rig.restored.with_file_name("absent.db");
    assert!(matches!(
        refused(&rig, &request),
        Refusal::ScratchMissing(_)
    ));
}

#[test]
fn refused_when_a_wal_sits_beside_the_restored_file() {
    let rig = rig();
    std::fs::write(journal(&rig.restored, "-wal"), b"not ours").unwrap();
    assert!(matches!(
        refused(&rig, &request(&rig)),
        Refusal::ScratchHasJournal(_)
    ));
}

#[test]
fn refused_when_the_restored_file_is_not_sqlite() {
    let rig = rig();
    std::fs::write(&rig.restored, b"definitely not a database").unwrap();
    assert!(matches!(
        refused(&rig, &request(&rig)),
        Refusal::NotSqlite(_)
    ));
}

/// Zero an index's root page: the file still opens and its other tables still read,
/// so only the integrity check stands between it and the live directory.
fn corrupt_an_index(path: &Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("CREATE TABLE padding (x TEXT); CREATE INDEX padding_x ON padding (x);")
        .unwrap();
    for i in 0..400 {
        conn.execute(
            "INSERT INTO padding (x) VALUES (?1)",
            [format!("row {i} {}", "x".repeat(40))],
        )
        .unwrap();
    }
    let root: i64 = conn
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name = 'padding_x'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .unwrap();
    conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
    drop(conn);
    let mut bytes = std::fs::read(path).unwrap();
    let start = ((root - 1) * page_size) as usize;
    bytes[start..start + page_size as usize].fill(0);
    std::fs::write(path, bytes).unwrap();
}

/// Every lease file in `dir` with its bytes, epoch included.
fn lease_files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "lease"))
        .map(|path| {
            let bytes = std::fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect()
}

/// The integrity check is the first look inside the file and runs on the file alone:
/// a corrupt copy is refused before the lease is taken and before anything is copied.
/// The verify step checks the migrated copy's integrity again, but by then the lease
/// epoch has moved and a copy has been made, so only this early check passes here.
#[test]
fn refused_when_the_restored_file_fails_its_integrity_check() {
    let rig = rig();
    corrupt_an_index(&rig.restored);
    let leases = lease_files(&rig.live);
    assert!(
        !leases.is_empty(),
        "the module ran, so its lease file exists"
    );
    let refusal = refused(&rig, &request(&rig));
    assert!(
        !rig.live.join(restore_install::UNDO_DIR).exists(),
        "nothing may be copied for a corrupt file"
    );
    assert_eq!(
        lease_files(&rig.live),
        leases,
        "the lease must be neither created nor taken for a corrupt file"
    );
    assert_eq!(
        refusal.code(),
        "integrity-check-failed",
        "a corrupt file must be refused by the early integrity check: {refusal:?}"
    );
}

#[test]
fn refused_when_the_restored_file_is_another_modules_store() {
    let rig = rig();
    let other = rig.restored.with_file_name("other");
    std::fs::create_dir(&other).unwrap();
    let store =
        cortexkit_store::open_sqlite(&descriptor(&other, "someone-else", "default")).unwrap();
    store.migrate("their_chain", DEMO).unwrap();
    drop(store);
    let mut request = request(&rig);
    request.scratch = other.join("store.db");
    let refusal = refused(&rig, &request);
    assert!(
        matches!(refusal, Refusal::ForeignStore(_)),
        "another module's store must be refused: {refusal:?}"
    );
}

#[test]
fn refused_when_the_owner_row_names_another_module() {
    let rig = rig();
    let conn = rusqlite::Connection::open(&rig.restored).unwrap();
    conn.execute("UPDATE cortexkit_owner SET module_id = 'someone-else'", [])
        .unwrap();
    drop(conn);
    assert!(matches!(
        refused(&rig, &request(&rig)),
        Refusal::ForeignStore(_)
    ));
}

#[test]
fn refused_when_a_namespace_is_ahead_of_this_binary() {
    let rig = rig();
    let conn = rusqlite::Connection::open(&rig.restored).unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix) VALUES ('demo', 2, 0)",
        [],
    )
    .unwrap();
    drop(conn);
    assert_eq!(
        refused(&rig, &request(&rig)),
        Refusal::NamespaceAhead {
            namespace: "demo".into(),
            recorded: 2,
            chain: 1
        }
    );
}

#[test]
fn refused_when_the_restored_file_is_a_different_store_of_this_module() {
    let rig = rig();
    let elsewhere = rig.restored.with_file_name("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    {
        let (_store, handle) = open(&elsewhere);
        handle.close().unwrap();
    }
    let mut request = request(&rig);
    request.scratch = elsewhere.join("store.db");
    assert!(matches!(
        refused(&rig, &request),
        Refusal::StoreIdMismatch { .. }
    ));
}

#[test]
fn an_unknown_flag_is_refused_before_anything_is_read() {
    let rig = rig();
    let before = snapshot(&rig.live);
    let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
    let restored = rig.restored.to_string_lossy().into_owned();
    for bad in [
        args(&[&restored, "--into", rig.live.to_str().unwrap(), "--force"]),
        args(&["--force", &restored]),
        args(&[]),
        args(&[&restored, "second.db"]),
        args(&[&restored, "--into"]),
    ] {
        assert_eq!(
            restore_install::command_with_marker(&module(&rig.live), bad.clone(), |_| Ok(None)),
            2,
            "{bad:?}"
        );
    }
    assert_same(
        &snapshot(&rig.live),
        &before,
        "a usage refusal must touch nothing",
    );
    assert_eq!(
        restore_install::parse(args(&[&restored]), &rig.live).unwrap(),
        restore_install::Parsed::Install(Request {
            scratch: rig.restored.clone(),
            into: rig.live.clone(),
        }),
        "--into defaults to the module's data directory"
    );
}

#[test]
fn install_moves_the_old_files_aside_keeps_the_sidecar_and_the_next_open_detects_the_restore() {
    let rig = rig();
    // Handed out after the backup: the restored copy has never heard of it.
    let lost = {
        let (store, handle) = open(&rig.live);
        let lost = allocate(&store, &handle, "s");
        handle.close().unwrap();
        lost
    };
    leave_wal(&rig.live);
    let old_store = std::fs::read(rig.live.join("store.db")).unwrap();
    let old_wal = std::fs::read(rig.live.join("store.db-wal")).unwrap();
    let sidecar = std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap();
    std::fs::write(rig.live.join("engram-catalog.json"), b"{}").unwrap();

    let placed = restore_install::install_with_marker(
        &module(&rig.live),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();

    assert_eq!(placed.store, rig.live.join("store.db"));
    assert!(placed.undo.starts_with(rig.live.join("restore-undo")));
    assert_eq!(
        std::fs::read(placed.undo.join("store.db")).unwrap(),
        old_store
    );
    assert_eq!(
        std::fs::read(placed.undo.join("store.db-wal")).unwrap(),
        old_wal,
        "the old store's -wal must leave with it"
    );
    for leftover in ["store.db-wal", "store.db-shm", "store.db-journal"] {
        assert!(
            !rig.live.join(leftover).exists(),
            "{leftover} would replay the old store onto the restored copy"
        );
    }
    assert!(!placed.undo.join(restore_install::PLACING_FILE).exists());
    assert!(!placed.undo.join("incoming").exists());
    assert_eq!(
        std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap(),
        sidecar,
        "the sidecar is the record a restore is detected against"
    );
    assert_eq!(
        std::fs::read(rig.live.join("engram-catalog.json")).unwrap(),
        b"{}"
    );

    let (store, handle) = open(&rig.live);
    assert!(
        handle.report().scrubbed,
        "the next open must detect the restore: {:?}",
        handle.report()
    );
    let next = allocate(&store, &handle, "s");
    assert!(
        next > lost,
        "{next} reuses a number handed out after the backup ({lost})"
    );
}

#[test]
fn a_failure_after_the_undo_move_puts_the_previous_files_back() {
    let rig = rig();
    leave_wal(&rig.live);
    let before = snapshot(&rig.live);
    let refusal = restore_install::install_with_marker(
        &module(&rig.live),
        &request(&rig),
        Fault::FailAfterUndo,
        |_| Ok(None),
    )
    .unwrap_err();
    assert!(
        matches!(
            refusal,
            Refusal::PlaceFailed {
                rolled_back: true,
                ..
            }
        ),
        "{refusal:?}"
    );
    assert_same(
        &snapshot(&rig.live),
        &before,
        "a failed install must put every moved file back",
    );
}

#[test]
fn a_crash_after_the_undo_move_is_recovered_by_the_next_run() {
    let rig = rig();
    let lost = {
        let (store, handle) = open(&rig.live);
        let lost = allocate(&store, &handle, "s");
        handle.close().unwrap();
        lost
    };
    leave_wal(&rig.live);
    let before = snapshot(&rig.live);
    let crashed = restore_install::install_with_marker(
        &module(&rig.live),
        &request(&rig),
        Fault::CrashAfterUndo,
        |_| Ok(None),
    )
    .unwrap_err();
    assert!(matches!(
        crashed,
        Refusal::PlaceFailed {
            rolled_back: false,
            ..
        }
    ));
    assert!(!rig.live.join("store.db").exists());
    let undo: Vec<PathBuf> = std::fs::read_dir(rig.live.join("restore-undo"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(undo.len(), 1);
    assert!(
        undo[0].join("store.db").exists() && undo[0].join("store.db-wal").exists(),
        "the previous store must be in the undo folder while the directory has none"
    );

    // The next run puts the files back under the lease before anything else. Making it
    // fail and roll back as well shows the directory is exactly as before the crash.
    let refusal = restore_install::install_with_marker(
        &module(&rig.live),
        &request(&rig),
        Fault::FailAfterUndo,
        |_| Ok(None),
    )
    .unwrap_err();
    assert!(matches!(
        refusal,
        Refusal::PlaceFailed {
            rolled_back: true,
            ..
        }
    ));
    assert_same(
        &snapshot(&rig.live),
        &before,
        "recovery and rollback must leave the directory as it was before the crash",
    );

    restore_install::install_with_marker(&module(&rig.live), &request(&rig), Fault::None, |_| {
        Ok(None)
    })
    .unwrap();
    let (store, handle) = open(&rig.live);
    assert!(handle.report().scrubbed);
    assert!(allocate(&store, &handle, "s") > lost);
}

/// The restored files of closed messages, as Engram leaves them, and the live ones.
fn closed_history(rig: &Rig) -> PathBuf {
    let restored = rig.restored.with_file_name("restored-files");
    std::fs::create_dir_all(restored.join("heads/one")).unwrap();
    std::fs::create_dir_all(restored.join("leases")).unwrap();
    std::fs::write(restored.join("heads/one/head"), b"from the backup").unwrap();
    std::fs::write(restored.join("leases/old"), b"another computer").unwrap();
    let live = rig.live.join(restore_install::CLOSED_HISTORY);
    std::fs::create_dir_all(live.join("heads/two")).unwrap();
    std::fs::write(live.join("heads/two/head"), b"live").unwrap();
    restored
}

fn install_with_tree(
    rig: &Rig,
    from: &Path,
    fault: Fault,
) -> Result<restore_install::Placed, Refusal> {
    restore_install::install_with_marker(&module(&rig.live), &request(rig), fault, |incoming| {
        restore_install::stage_tree(incoming, from, &["leases"])?;
        Ok(None)
    })
}

#[test]
fn a_restored_folder_replaces_the_live_one_together_with_the_store() {
    let rig = rig();
    let from = closed_history(&rig);
    let placed = install_with_tree(&rig, &from, Fault::None).unwrap();
    assert!(placed.closed_history);
    let live = rig.live.join(restore_install::CLOSED_HISTORY);
    assert_eq!(
        std::fs::read(live.join("heads/one/head")).unwrap(),
        b"from the backup"
    );
    assert!(!live.join("heads/two").exists());
    assert!(
        !live.join("leases").exists(),
        "this belongs to the computer"
    );
    assert_eq!(
        std::fs::read(placed.undo.join("closed-history/heads/two/head")).unwrap(),
        b"live",
        "the previous files are kept beside the previous store"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&live), 0o700);
        assert_eq!(mode(&live.join("heads/one")), 0o700);
        assert_eq!(mode(&live.join("heads/one/head")), 0o600);
    }
}

#[test]
fn a_restored_folder_is_never_in_place_without_its_store() {
    let rig = rig();
    let from = closed_history(&rig);
    let before = snapshot(&rig.live);
    let refusal = install_with_tree(&rig, &from, Fault::FailBeforeStore).unwrap_err();
    assert!(
        matches!(
            refusal,
            Refusal::PlaceFailed {
                rolled_back: true,
                ..
            }
        ),
        "{refusal:?}"
    );
    assert_same(&snapshot(&rig.live), &before, "both are the old ones again");

    // Killed with the folder in place and no store: the next run, which here brings no
    // folder and fails too, puts both back.
    for had_live in [true, false] {
        if !had_live {
            std::fs::remove_dir_all(rig.live.join(restore_install::CLOSED_HISTORY)).unwrap();
        }
        let before = snapshot(&rig.live);
        install_with_tree(&rig, &from, Fault::CrashBeforeStore).unwrap_err();
        assert!(rig.live.join("closed-history/heads/one/head").exists());
        assert!(!rig.live.join("store.db").exists());
        restore_install::install_with_marker(
            &module(&rig.live),
            &request(&rig),
            Fault::FailAfterUndo,
            |_| Ok(None),
        )
        .unwrap_err();
        assert_same(
            &snapshot(&rig.live),
            &before,
            "recovery must take the restored folder out again",
        );
    }
}

#[test]
fn a_backup_without_the_folder_leaves_the_live_one() {
    let rig = rig();
    closed_history(&rig);
    let placed = restore_install::install_with_marker(
        &module(&rig.live),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert!(!placed.closed_history);
    assert_eq!(
        std::fs::read(rig.live.join("closed-history/heads/two/head")).unwrap(),
        b"live"
    );
}

#[test]
fn the_undo_stamp_is_utc() {
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_779_000_000);
    assert_eq!(restore_install::utc_stamp(at), "20260517T064000Z");
    assert_eq!(
        restore_install::utc_stamp(std::time::UNIX_EPOCH),
        "19700101T000000Z"
    );
}

/// A second store of this module, opened once and stopped cleanly, beside the rig.
fn another_store(rig: &Rig) -> PathBuf {
    let elsewhere = rig.restored.with_file_name("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    let (_store, handle) = open(&elsewhere);
    handle.close().unwrap();
    elsewhere
}

/// The sidecar, not the live store, is what a restored copy is compared with: it is
/// what the next open compares the copy with. A sidecar naming another store refuses
/// even when the live store itself carries the copy's store id, and leaves the sidecar
/// as it was.
#[test]
fn a_sidecar_naming_another_store_refuses_even_when_the_live_store_matches() {
    let rig = rig();
    let elsewhere = another_store(&rig);
    std::fs::copy(elsewhere.join(SIDECAR_FILE), rig.live.join(SIDECAR_FILE)).unwrap();
    let sidecar = std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap();
    let refusal = refused(&rig, &request(&rig));
    let Refusal::StoreIdMismatch { source, .. } = &refusal else {
        panic!("{refusal:?}");
    };
    assert_eq!(source, SIDECAR_FILE);
    assert!(
        refusal
            .to_string()
            .contains("move store.db and store.high-water out of"),
        "the refusal must say what to do when the live store is a fresh one: {refusal}"
    );
    assert_eq!(std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap(), sidecar);
}

/// With no live `store.db`, the sidecar still holds the store id the next open
/// compares with: another store's copy refuses, and the store's own copy places.
#[test]
fn a_missing_live_store_is_still_compared_with_the_sidecar() {
    let rig = rig();
    let elsewhere = another_store(&rig);
    std::fs::remove_file(rig.live.join("store.db")).unwrap();
    let mut foreign = request(&rig);
    foreign.scratch = elsewhere.join("store.db");
    let refusal = refused(&rig, &foreign);
    assert!(
        matches!(&refusal, Refusal::StoreIdMismatch { source, .. } if source == SIDECAR_FILE),
        "{refusal:?}"
    );

    let sidecar = std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap();
    let placed = restore_install::install_with_marker(
        &module(&rig.live),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert!(placed.moved.is_empty());
    assert_eq!(std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap(), sidecar);
    let (store, handle) = open(&rig.live);
    allocate(&store, &handle, "s");
}

/// A live store that cannot be read is what a restore is for: the install places the
/// copy, says the live store could not be read, and keeps its files in the undo folder.
#[test]
fn a_corrupt_live_store_with_a_matching_sidecar_is_placed() {
    let rig = rig();
    std::fs::write(rig.live.join("store.db"), b"this store was damaged").unwrap();
    let sidecar = std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap();
    let placed = restore_install::install_with_marker(
        &module(&rig.live),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert!(
        placed.live_unreadable.is_some(),
        "the operator must be told the live store could not be read"
    );
    assert_eq!(
        std::fs::read(placed.undo.join("store.db")).unwrap(),
        b"this store was damaged"
    );
    assert_eq!(std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap(), sidecar);
    let (store, handle) = open(&rig.live);
    allocate(&store, &handle, "s");
}

/// Open `dir` `times` times, each time handing out one number through a fenced write,
/// so the store's writer fence ends at the lease epoch of the last open.
fn raise_the_fence(dir: &Path, times: usize) {
    for _ in 0..times {
        let (store, handle) = open(dir);
        allocate(&store, &handle, "s");
        handle.close().unwrap();
    }
}

/// The writer fence travels inside `store.db`; the lease epoch it is compared with
/// lives in the lease file beside it. A copy placed where that lease file does not
/// exist, as on a new machine or in a recreated data folder, carries a fence above
/// any epoch a fresh lease starts at. Its next normal open must still write.
#[test]
fn a_copy_placed_in_a_fresh_directory_opens_and_writes() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("old-machine");
    std::fs::create_dir(&source).unwrap();
    raise_the_fence(&source, 5);
    let restored = root.path().join("restored.db");
    backup(&source, &restored);
    let fresh = root.path().join("new-machine");
    restore_install::install_with_marker(
        &module(&fresh),
        &Request {
            scratch: restored,
            into: fresh.clone(),
        },
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    let (store, handle) = open(&fresh);
    allocate(&store, &handle, "s");
}

/// The same over an existing install whose lease file is behind the copy's fence: a
/// store opened once (lease epoch 1, no sidecar yet), then a copy whose fence is 5.
#[test]
fn a_copy_placed_over_an_install_with_a_lower_lease_epoch_opens_and_writes() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    std::fs::create_dir(&source).unwrap();
    raise_the_fence(&source, 5);
    let restored = root.path().join("restored.db");
    backup(&source, &restored);
    let existing = root.path().join("existing");
    std::fs::create_dir(&existing).unwrap();
    {
        let store = cortexkit_store::open_sqlite(&descriptor(&existing, MODULE, MODULE)).unwrap();
        store.migrate("demo", DEMO).unwrap();
        store.with_conn_fenced(|_| Ok(())).unwrap();
    }
    restore_install::install_with_marker(
        &module(&existing),
        &Request {
            scratch: restored,
            into: existing.clone(),
        },
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    let (store, handle) = open(&existing);
    allocate(&store, &handle, "s");
}

// ---- Stores that keep a removals journal --------------------------------------
//
// A module that keeps a removals journal records each deletion in
// `<dir>/removals/journal`, outside `store.db`. A backup of `store.db` taken before a
// deletion still holds the deleted rows, so restore-install must replay the live
// journal onto the copy before placing it.

/// The demo module's removals: a record of kind `demo_session` deletes those
/// sessions' counters.
struct DemoRemovals {
    /// Fail every replay, as a module whose erase hits an error would.
    fail: bool,
}

impl RemovalsHandler for DemoRemovals {
    fn replay(&self, tx: &Transaction<'_>, record: &RemovalRecord) -> rusqlite::Result<()> {
        if self.fail {
            return Err(rusqlite::Error::InvalidQuery);
        }
        erase_demo(tx, record)
    }
}

/// The one erase both the live removal and the replay run. The replay runs before the
/// module's migrations, so a copy without the table has nothing to erase.
fn erase_demo(tx: &Transaction<'_>, record: &RemovalRecord) -> rusqlite::Result<()> {
    assert_eq!(record.kind, "demo_session");
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'demo_counter')",
        [],
        |row| row.get(0),
    )?;
    if exists {
        for id in &record.ids {
            tx.execute("DELETE FROM demo_counter WHERE session = ?1", [id])?;
        }
    }
    Ok(())
}

static REPLAY: DemoRemovals = DemoRemovals { fail: false };
static FAILING_REPLAY: DemoRemovals = DemoRemovals { fail: true };

fn journaled_module(default_dir: &Path) -> Module<'static> {
    Module {
        removals: Some(&REPLAY),
        ..module(default_dir)
    }
}

/// The module's normal open for a store that keeps a journal: the journal is replayed
/// (and, on the first open, created) before the chain and the high-water check run.
fn open_journaled(dir: &Path) -> (Arc<SqliteStore>, Arc<HighWater>) {
    let store = Arc::new(
        cortexkit_store::open_sqlite_with_removals(
            &descriptor(dir, MODULE, MODULE),
            SqliteOpenOptions::default(),
            &REPLAY,
        )
        .unwrap(),
    );
    store.migrate("demo", DEMO).unwrap();
    let path = dir.join("store.db");
    let mut config = Config::new(MODULE, &path, FAMILIES);
    config.boot = Some("boot-a".into());
    let handle = check(&store, &config)
        .unwrap()
        .finish(store.clone(), repair)
        .unwrap();
    (store, handle)
}

fn remove_session(store: &SqliteStore, session: &str) {
    store.remove("demo_session", [session], erase_demo).unwrap();
}

fn live_journal(dir: &Path) -> PathBuf {
    cortexkit_store::RemovalJournal::path(&descriptor(dir, MODULE, MODULE)).unwrap()
}

/// Sessions `s` and `t` each hold a number; the backup is taken while both exist, and
/// `t` is removed through the journal after it.
fn journaled_rig() -> Rig {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join("data");
    std::fs::create_dir(&live).unwrap();
    std::fs::create_dir(root.path().join("engram")).unwrap();
    let restored = root.path().join("engram").join("store.db");
    {
        let (store, handle) = open_journaled(&live);
        allocate(&store, &handle, "s");
        allocate(&store, &handle, "t");
        backup(&live, &restored);
        remove_session(&store, "t");
        handle.close().unwrap();
    }
    assert_eq!(
        sessions(&restored),
        ["s", "t"],
        "the backup predates the removal"
    );
    Rig {
        _root: root,
        live,
        restored,
    }
}

/// The sessions a store file holds, read without opening it as a store.
fn sessions(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare("SELECT session FROM demo_counter ORDER BY session")
        .unwrap();
    let rows = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<String>>>()
        .unwrap();
    rows
}

fn refused_by(module: &Module<'_>, rig: &Rig, request: &Request) -> Refusal {
    let before = snapshot(&rig.live);
    let refusal = restore_install::install_with_marker(module, request, Fault::None, |_| Ok(None))
        .expect_err("the install must be refused");
    assert_same(
        &snapshot(&rig.live),
        &before,
        &format!("a refusal ({refusal:?}) must leave the live directory as it was"),
    );
    refusal
}

#[test]
fn a_restored_copy_does_not_bring_back_what_the_live_journal_removed() {
    let rig = journaled_rig();
    let placed = restore_install::install_with_marker(
        &journaled_module(&rig.live),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert_eq!(
        sessions(&placed.store),
        ["s"],
        "the removal journaled after the backup must be replayed onto the copy before it is placed"
    );
    // The module's own open afterwards has nothing left to replay and serves the same.
    let (store, handle) = open_journaled(&rig.live);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    handle.close().unwrap();
    drop(store);
    assert_eq!(sessions(&rig.live.join("store.db")), ["s"]);
}

#[test]
fn a_copy_ahead_of_the_live_journal_is_refused_by_name() {
    let rig = journaled_rig();
    // An older journal in the live directory: the copy below has applied one more
    // record than it holds.
    let older = std::fs::read(live_journal(&rig.live)).unwrap();
    {
        let (store, handle) = open_journaled(&rig.live);
        remove_session(&store, "s");
        backup(&rig.live, &rig.restored);
        handle.close().unwrap();
    }
    std::fs::write(live_journal(&rig.live), older).unwrap();

    let refusal = refused_by(&journaled_module(&rig.live), &rig, &request(&rig));
    assert_eq!(refusal.code(), "copy-ahead-of-removals");
    assert_eq!(
        refusal,
        Refusal::CopyAheadOfRemovals {
            journal_seq: 1,
            copy_seq: 2
        }
    );
}

#[test]
fn a_failed_replay_refuses_and_leaves_the_live_store_in_place() {
    let rig = journaled_rig();
    let failing = Module {
        removals: Some(&FAILING_REPLAY),
        ..module(&rig.live)
    };
    let refusal = refused_by(&failing, &rig, &request(&rig));
    assert_eq!(refusal.code(), "verify-failed", "{refusal:?}");
    assert!(!rig.live.join(restore_install::UNDO_DIR).exists());
}

#[test]
fn a_module_without_a_replay_refuses_a_store_that_keeps_a_journal() {
    let rig = journaled_rig();
    let refusal = refused_by(&module(&rig.live), &rig, &request(&rig));
    assert_eq!(refusal, Refusal::RemovalsHandlerRequired);
    assert_eq!(refusal.code(), "removals-handler-required");
}

#[test]
fn a_copy_that_applied_removals_is_refused_when_the_live_journal_is_gone() {
    let rig = journaled_rig();
    {
        let (store, handle) = open_journaled(&rig.live);
        backup(&rig.live, &rig.restored);
        handle.close().unwrap();
        drop(store);
    }
    std::fs::remove_dir_all(rig.live.join("removals")).unwrap();
    let refusal = refused_by(&journaled_module(&rig.live), &rig, &request(&rig));
    assert_eq!(refusal.code(), "removals-journal-missing", "{refusal:?}");
    assert!(matches!(
        refusal,
        Refusal::RemovalsJournalMissing { copy_seq: 1, .. }
    ));
}

#[test]
fn a_damaged_live_journal_is_refused_by_name() {
    let rig = journaled_rig();
    {
        let (store, handle) = open_journaled(&rig.live);
        remove_session(&store, "s");
        handle.close().unwrap();
    }
    // Damage the first record, which is not the journal's last line: that is never a
    // torn append, so the open must refuse rather than drop it.
    let path = live_journal(&rig.live);
    let text = std::fs::read_to_string(&path).unwrap();
    let damaged = text.replacen("demo_session", "demo_sessiox", 1);
    assert_ne!(damaged, text);
    std::fs::write(&path, damaged).unwrap();
    let refusal = refused_by(&journaled_module(&rig.live), &rig, &request(&rig));
    assert_eq!(refusal.code(), "removals-journal-unreadable", "{refusal:?}");
}

#[test]
fn a_live_journal_naming_another_owner_is_refused_by_name() {
    let rig = journaled_rig();
    let path = live_journal(&rig.live);
    let text = std::fs::read_to_string(&path).unwrap();
    let foreign = text.replacen(MODULE, "someone-else", 1);
    assert_ne!(foreign, text);
    std::fs::write(&path, foreign).unwrap();
    let refusal = refused_by(&journaled_module(&rig.live), &rig, &request(&rig));
    assert_eq!(refusal.code(), "removals-owner-mismatch", "{refusal:?}");
}

#[path = "restore_install/backup_tests.rs"]
mod backup;
