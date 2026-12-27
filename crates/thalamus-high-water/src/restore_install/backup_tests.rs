//! Taking a whole backup into use, also on a computer whose store is another one, and the
//! way back. The demo module's chats are the sessions of its counter table.

use super::*;
use crate::restore_install::{tree_size, Backup, Companion, Seen};

const PAYER: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE payer_record (seq INTEGER PRIMARY KEY AUTOINCREMENT, row TEXT);
                 CREATE TABLE payer_session (session TEXT PRIMARY KEY);",
}];

fn whole_module(default_dir: &Path) -> Module<'static> {
    Module {
        chats: Some(|conn, _| {
            conn.query_row("SELECT count(*) FROM demo_counter", [], |row| {
                row.get::<_, i64>(0)
            })
            .map(i64::unsigned_abs)
        }),
        carry: Some(|files, _| {
            let merge = || -> rusqlite::Result<()> {
                let db = rusqlite::Connection::open(files.staged)?;
                db.execute("ATTACH ?1 AS local", [files.live_copy.to_str().unwrap()])?;
                db.execute(
                    "INSERT OR IGNORE INTO main.demo_counter SELECT * FROM local.demo_counter",
                    [],
                )?;
                Ok(())
            };
            merge().map_err(|error| Refusal::VerifyFailed(error.to_string()))?;
            Ok(0)
        }),
        payer: Some(Companion {
            namespace: "restore-tests-payer",
            identifying_namespaces: &["demo_payer"],
            chains: vec![("demo_payer".into(), 1)],
        }),
        closed_history_local: &["leases"],
        ..journaled_module(default_dir)
    }
}

/// A computer: its data directory after one start, with `sessions` as its chats, and files
/// that say whose they are.
fn computer(root: &Path, name: &str, sessions: &[&str]) -> PathBuf {
    let dir = root.join(name);
    std::fs::create_dir(&dir).unwrap();
    let (store, handle) = open_journaled(&dir);
    for session in sessions {
        allocate(&store, &handle, session);
    }
    handle.close().unwrap();
    drop(store);
    std::fs::create_dir_all(dir.join("closed-history/heads")).unwrap();
    std::fs::write(dir.join("closed-history/heads/head"), name).unwrap();
    std::fs::create_dir(dir.join("payer")).unwrap();
    let mut payer = descriptor(&dir, MODULE, "restore-tests-payer");
    payer.backend = StorageBackend::Sqlite {
        path: dir.join("payer/payer.db").to_string_lossy().into_owned(),
    };
    let store = cortexkit_store::open_sqlite(&payer).unwrap();
    store.migrate("demo_payer", PAYER).unwrap();
    store
        .with_conn_fenced(|tx| tx.execute("INSERT INTO payer_record(row) VALUES (?1)", [name]))
        .unwrap();
    std::fs::write(dir.join("logs"), name).unwrap();
    dir
}

struct Restored {
    store: PathBuf,
    backup: Backup,
}

fn copy_database(from: &Path, to: &Path) {
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    rusqlite::Connection::open(from)
        .unwrap()
        .execute("VACUUM INTO ?1", [to.to_str().unwrap()])
        .unwrap();
}

/// The folder that the backup service restored `dir`'s files to.
fn back_up(dir: &Path) -> Restored {
    let folder = dir.with_extension("backup");
    let store = folder.join("store.db");
    copy_database(&dir.join("store.db"), &store);
    let payer = folder.join("payer.db");
    copy_database(&dir.join("payer/payer.db"), &payer);
    for (name, file) in [
        ("removals", "journal"),
        ("closed-history", "heads/head"),
        ("closed-history", "leases/old"),
    ] {
        let to = folder.join(name).join(file);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        let bytes = std::fs::read(dir.join(name).join(file)).unwrap_or_default();
        std::fs::write(to, bytes).unwrap();
    }
    Restored {
        store,
        backup: Backup {
            removals: Some(folder.join("removals")),
            closed_history: Some(folder.join("closed-history")),
            payer: Some(payer),
            ..Backup::default()
        },
    }
}

fn take_over(
    into: &Path,
    restored: &Restored,
    fault: Fault,
) -> (Result<Option<restore_install::Placed>, Refusal>, Seen) {
    let mut seen = Seen::default();
    let request = Request {
        scratch: restored.store.clone(),
        into: into.to_path_buf(),
    };
    let done = restore_install::restore(
        &whole_module(into),
        &request,
        &restored.backup,
        &mut seen,
        fault,
        &restore_install::progress::silent(),
        |_| Ok(Some(b"{}".to_vec())),
    );
    (done, seen)
}

/// Whose files `dir` holds: its chats, its closed messages and its payer rows.
fn whose(dir: &Path) -> (Vec<String>, String, String) {
    (
        sessions(&dir.join("store.db")),
        std::fs::read_to_string(dir.join("closed-history/heads/head")).unwrap(),
        billing(&dir.join("payer/payer.db")),
    )
}

fn billing(db: &Path) -> String {
    rusqlite::Connection::open(db)
        .unwrap()
        .query_row("SELECT group_concat(row) FROM payer_record", [], |row| {
            row.get(0)
        })
        .unwrap()
}

fn carried(dir: &Path) -> Vec<(i64, String)> {
    restore_install::pending_payer_carries(&dir.join("payer/carried"))
        .unwrap()
        .into_iter()
        .map(|(_, path)| {
            let marker: restore_install::PayerCarry =
                serde_json::from_slice(&std::fs::read(path.join("from.json")).unwrap()).unwrap();
            (marker.after_seq, billing(&path.join("payer.db")))
        })
        .collect()
}

fn owned(sessions: &[&str], name: &str) -> (Vec<String>, String, String) {
    (
        sessions.iter().map(|s| s.to_string()).collect(),
        name.into(),
        name.into(),
    )
}

fn assert_refused(into: &Path, restored: &Restored) -> (Refusal, Seen) {
    let before = snapshot(into);
    let (refusal, seen) = take_over(into, restored, Fault::None);
    let refusal = refusal.expect_err("the backup must be refused");
    assert_same(&snapshot(into), &before, "a refusal must change nothing");
    (refusal, seen)
}

#[test]
fn an_empty_directory_gets_everything_of_the_backup() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let restored = back_up(&old);
    let size = |path: &Path| tree_size(path, &[]).unwrap();
    let folder = restored.store.parent().unwrap();
    // The other computer's lease stays behind, so it takes no room.
    std::fs::write(folder.join("closed-history/leases/old"), "a lease").unwrap();
    let room: u64 = ["store.db", "payer.db", "removals", "closed-history/heads"]
        .iter()
        .map(|name| size(&folder.join(name)))
        .sum();
    let new = root.path().join("new");
    std::fs::create_dir(&new).unwrap();
    let (placed, seen) = take_over(&new, &restored, Fault::None);
    let placed = placed.unwrap().unwrap();
    assert!(placed.moved.is_empty(), "{:?}", placed.moved);
    assert_eq!((seen.comes_back, seen.here_now), (Some(2), Some(0)));
    assert_eq!(seen.needs_bytes, Some(room));
    assert_eq!(whose(&new), owned(&["a", "b"], "old"));
    assert!(new.join("removals/journal").exists());
    assert!(new.join("restore-from-backup").exists());
    assert!(!new.join("closed-history/leases").exists());
    assert!(!new.join(SIDECAR_FILE).exists());
}

/// The module has started once on the new computer, which made an empty store there.
#[test]
fn a_store_without_chats_goes_to_the_undo_folder_with_everything_of_it() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let restored = back_up(&old);
    let new = computer(root.path(), "new", &[]);
    let (placed, seen) = take_over(&new, &restored, Fault::None);
    let placed = placed.unwrap().unwrap();
    assert_eq!((seen.comes_back, seen.here_now), (Some(2), Some(0)));
    assert_eq!(whose(&new), owned(&["a", "b"], "old"));
    assert_eq!(whose(&placed.undo), owned(&[], "new"));
    assert!(placed.undo.join(SIDECAR_FILE).exists());
    assert!(placed.undo.join("removals/journal").exists());
    assert_eq!(std::fs::read_to_string(new.join("logs")).unwrap(), "new");

    let (store, handle) = open_journaled(&new);
    let report = handle.report();
    assert_eq!(report.case, crate::Case::SidecarLost, "{report:?}");
    assert!(
        allocate(&store, &handle, "a") > 1_000,
        "without a sidecar nothing says how many numbers were handed out since"
    );
}

/// Without the backup's journal the copy is judged by itself, never by the journal of the
/// store that was here: its records are about other chats.
#[test]
fn a_missing_journal_of_the_backup_is_refused_only_if_the_copy_needs_it() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let new = computer(root.path(), "new", &["a"]);
    {
        let (store, handle) = open_journaled(&new);
        remove_session(&store, "a");
        handle.close().unwrap();
    }
    let mut restored = back_up(&old);
    restored.backup.removals = None;
    let (placed, _) = take_over(&new, &restored, Fault::None);
    placed.unwrap();
    assert_eq!(whose(&new), owned(&["a", "b"], "old"));
    assert!(!new.join("removals").exists());

    {
        let (store, handle) = open_journaled(&old);
        remove_session(&store, "a");
        handle.close().unwrap();
    }
    std::fs::remove_dir_all(root.path().join("old.backup")).unwrap();
    let mut restored = back_up(&old);
    restored.backup.removals = None;
    let third = computer(root.path(), "third", &[]);
    let (refusal, _) = assert_refused(&third, &restored);
    assert_eq!(refusal.code(), "removals-journal-missing");
    restored.backup.removals = Some(root.path().join("old.backup/removals"));
    take_over(&third, &restored, Fault::None).0.unwrap();
    assert_eq!(whose(&third), owned(&["b"], "old"));
}

#[test]
fn a_store_with_chats_carries_them_into_the_backup() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let restored = back_up(&old);
    let new = computer(root.path(), "new", &["x"]);
    let (placed, seen) = take_over(&new, &restored, Fault::None);
    let placed = placed.unwrap().unwrap();
    assert_eq!((seen.comes_back, seen.here_now), (Some(2), Some(0)));
    assert_eq!(whose(&new), owned(&["a", "b", "x"], "old"));
    assert_eq!(whose(&placed.undo), owned(&["x"], "new"));
    assert_eq!(carried(&new), [(0, "new".into())]);
}

/// A stop without a clean close leaves the newest chats beside the store's file.
#[test]
fn chats_that_only_the_wal_holds_are_carried() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let new = computer(root.path(), "new", &[]);
    leave_wal(&new);
    take_over(&new, &back_up(&old), Fault::None).0.unwrap();
    assert_eq!(sessions(&new.join("store.db")).len(), 2);
}

#[test]
fn payer_rows_that_only_the_wal_holds_are_carried_and_counted() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let restored = back_up(&old);
    let new = computer(root.path(), "new", &[]);
    let payer = new.join("payer/payer.db");
    {
        use rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE;
        let db = rusqlite::Connection::open(&payer).unwrap();
        db.pragma_update(None, "journal_mode", "WAL").unwrap();
        db.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
            .unwrap();
        db.execute("INSERT INTO payer_record(row) VALUES ('only in WAL')", [])
            .unwrap();
    }
    let base = root.path().join("only-main.db");
    std::fs::copy(&payer, &base).unwrap();
    assert_eq!(billing(&base), "new");
    let mut trial = back_up_for_check(&restored);
    let parked = root.path().join("parked-payer");
    std::fs::rename(new.join("payer"), &parked).unwrap();
    let (would, without) = take_over(&new, &trial, Fault::None);
    assert!(would.unwrap().is_none());
    std::fs::rename(parked, new.join("payer")).unwrap();
    let scratch = std::fs::metadata(&payer).unwrap().len()
        + std::fs::metadata(journal(&payer, "-wal")).unwrap().len();
    let before = snapshot(&new);
    restore_install::check_payer_here(&whole_module(&new), &new).unwrap();
    assert_same(
        &snapshot(&new),
        &before,
        "reading the payer WAL left no trace",
    );
    let (would, checked) = take_over(&new, &trial, Fault::None);
    assert!(would.unwrap().is_none());
    assert_same(
        &snapshot(&new),
        &before,
        "WAL and payer files unchanged by --check",
    );
    trial.backup.check = false;
    let (placed, seen) = take_over(&new, &trial, Fault::None);
    placed.unwrap().unwrap();
    assert_eq!(carried(&new), [(0, "new,only in WAL".into())]);
    assert_eq!(checked.needs_bytes, seen.needs_bytes);
    assert_eq!(
        seen.needs_bytes.unwrap() - without.needs_bytes.unwrap(),
        scratch + tree_size(&new.join("payer/carried"), &[]).unwrap()
    );
}

fn back_up_for_check(restored: &Restored) -> Restored {
    Restored {
        store: restored.store.clone(),
        backup: Backup {
            check: true,
            ..restored.backup.clone()
        },
    }
}

/// Nobody knows how many chats such a store has, so it isn't set aside unasked.
#[test]
fn a_store_that_cant_be_read_and_named_is_treated_as_one_with_chats() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let new = computer(root.path(), "new", &[]);
    std::fs::write(new.join("store.db"), b"this store was damaged").unwrap();
    let mut restored = back_up(&old);
    let (refusal, seen) = assert_refused(&new, &restored);
    assert!(matches!(refusal, Refusal::HereUnreadable(_)));
    assert_eq!(seen.here_now, None);
    restored.backup.replace = true;
    let placed = take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
    assert!(placed.live_unreadable.is_some());
    assert_eq!(whose(&new), owned(&["a"], "old"));
}

/// On the computer the backup was made on, everything but the store and its closed messages
/// is newer than the backup and stays.
#[test]
fn the_backups_own_store_is_replaced_as_a_single_file_is() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let restored = back_up(&old);
    {
        let (store, handle) = open_journaled(&old);
        remove_session(&store, "b");
        allocate(&store, &handle, "later");
        handle.close().unwrap();
    }
    let kept = |dir: &Path| {
        let mut files = snapshot(dir);
        files.retain(|path, _| {
            ["store.high-water", "removals", "payer", "logs"]
                .iter()
                .any(|kept| path.starts_with(kept))
        });
        files
    };
    let before = kept(&old);
    let placed = take_over(&old, &restored, Fault::None).0.unwrap().unwrap();
    assert_eq!(placed.moved, ["store.db", "closed-history"]);
    assert!(carried(&old).is_empty());
    assert_eq!(
        sessions(&old.join("store.db")),
        ["a", "later"],
        "the live journal removes b and the chat newer than the backup stays"
    );
    assert_same(&kept(&old), &before, "the rest stays");
    let (_store, handle) = open_journaled(&old);
    assert_eq!(handle.report().case, crate::Case::Replaced);
}

#[test]
fn a_store_without_its_journal_gets_the_backups() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    {
        let (store, handle) = open_journaled(&old);
        remove_session(&store, "b");
        handle.close().unwrap();
    }
    let mut restored = back_up(&old);
    std::fs::remove_dir_all(old.join("removals")).unwrap();
    let removals = restored.backup.removals.take();
    let (refusal, _) = assert_refused(&old, &restored);
    assert_eq!(refusal.code(), "removals-journal-missing");
    restored.backup.removals = removals;
    take_over(&old, &restored, Fault::None).0.unwrap();
    let (store, handle) = open_journaled(&old);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    handle.close().unwrap();
}

#[test]
fn a_damaged_or_newer_payer_copy_keeps_everything_out() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let restored = back_up(&old);
    let payer = restored.backup.payer.clone().unwrap();
    let good = std::fs::read(&payer).unwrap();
    let new = computer(root.path(), "new", &[]);

    corrupt_an_index(&payer);
    let (refusal, _) = assert_refused(&new, &restored);
    assert_eq!(refusal.code(), "integrity-check-failed");

    std::fs::write(&payer, &good).unwrap();
    std::fs::write(journal(&payer, "-wal"), b"not ours").unwrap();
    let (refusal, _) = assert_refused(&new, &restored);
    assert_eq!(refusal.code(), "restored-file-has-journal");
    std::fs::remove_file(journal(&payer, "-wal")).unwrap();

    rusqlite::Connection::open(&payer)
        .unwrap()
        .execute(
            "INSERT INTO cortexkit_schema_version(namespace,version,applied_at_unix) VALUES ('demo_payer',2,0)",
            [],
        )
        .unwrap();
    let (refusal, _) = assert_refused(&new, &restored);
    assert_eq!(refusal.code(), "namespace-ahead");

    std::fs::copy(&restored.store, &payer).unwrap();
    let (refusal, _) = assert_refused(&new, &restored);
    assert_eq!(refusal.code(), "foreign-store");

    std::fs::write(&payer, &good).unwrap();
    take_over(&new, &restored, Fault::None).0.unwrap();
}

#[test]
fn unreadable_live_billing_records_cannot_be_set_aside_even_with_replace() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let mut restored = back_up(&old);
    let new = computer(root.path(), "new", &["x"]);
    std::fs::write(new.join("payer/payer.db"), b"not SQLite").unwrap();
    let before = snapshot(&new);
    let refusal = restore_install::check_payer_here(&whole_module(&new), &new).unwrap_err();
    assert!(matches!(refusal, Refusal::PayerUnreadable(_)));
    assert_eq!(refusal.code(), "here_unreadable");
    assert_same(&snapshot(&new), &before, "the payer preflight is read-only");
    restored.backup.replace = true;
    let (refusal, _) = assert_refused(&new, &restored);
    assert!(matches!(refusal, Refusal::PayerUnreadable(_)));
}

/// Killed after any one of the renames, the next run ends with the backup in place and the
/// files from before in one undo folder.
#[test]
fn a_crash_after_any_rename_is_settled_by_the_next_run() {
    let mut renames = 0;
    loop {
        renames += 1;
        let root = tempfile::tempdir().unwrap();
        let old = computer(root.path(), "old", &["a"]);
        let mut restored = back_up(&old);
        restored.backup.replace = true;
        let new = computer(root.path(), "new", &["x"]);
        let before = snapshot(&new);
        let (crashed, _) = take_over(&new, &restored, Fault::CrashAfterRename(renames));
        if crashed.is_ok() {
            break;
        }
        // A trial run refuses the interrupted placement and leaves the directory unchanged.
        let cut = snapshot(&new);
        restored.backup.check = true;
        let (refusal, _) = take_over(&new, &restored, Fault::None);
        assert_eq!(refusal.unwrap_err().code(), "interrupted-install");
        assert_same(&snapshot(&new), &cut, "a trial run changes nothing");
        restored.backup.check = false;

        let settled = take_over(&new, &restored, Fault::FailAfterUndo).0;
        assert_eq!(settled.unwrap_err().code(), "place-failed");
        if new.join("restore-undo").exists() {
            // Every rename had happened, so the crashed run counts as done.
            assert_eq!(whose(&new), owned(&["a", "x"], "old"), "{renames}");
        } else {
            assert_same(&snapshot(&new), &before, &format!("rename {renames}"));
        }
        take_over(&new, &restored, Fault::None).0.unwrap();
        assert_eq!(whose(&new), owned(&["a", "x"], "old"), "{renames}");
        assert_eq!(carried(&new), [(0, "new".into())], "{renames}");
        // The last run found the backup's own store when the crashed one counted as done. It
        // then left the payer store in place, so its undo folder has none.
        let undone = std::fs::read_dir(new.join("restore-undo"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|undo| undo.join("store.db").exists() && undo.join("payer/payer.db").exists())
            .any(|undo| whose(&undo) == owned(&["x"], "new"));
        assert!(undone, "{renames}");
    }
    assert!(renames > 8, "only {renames} renames were tried");
}

#[test]
fn a_trial_run_does_every_check_and_leaves_no_trace() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let mut restored = back_up(&old);
    restored.backup.check = true;
    let new = computer(root.path(), "new", &[]);
    let before = snapshot(&new);
    let (would, seen) = take_over(&new, &restored, Fault::None);
    assert_eq!(would.unwrap(), None);
    assert_eq!((seen.comes_back, seen.here_now), (Some(2), Some(0)));
    assert_same(&snapshot(&new), &before, "a trial run changes nothing");
    // A fault that only the staged copy shows.
    {
        let (store, handle) = open_journaled(&old);
        remove_session(&store, "a");
        handle.close().unwrap();
    }
    std::fs::remove_dir_all(root.path().join("old.backup")).unwrap();
    let mut restored = back_up(&old);
    restored.backup.check = true;
    restored.backup.removals = None;
    let (refusal, _) = assert_refused(&new, &restored);
    assert_eq!(refusal.code(), "removals-journal-missing");
}

#[test]
fn a_confirmation_refusal_discards_placement_and_undo_staging() {
    for caller in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let old = computer(root.path(), "old", &["a"]);
        let mut restored = back_up(&old);
        let new = computer(root.path(), "new", &["x"]);
        let folder = root.path().join("caller-undo");
        if caller {
            std::fs::create_dir(&folder).unwrap();
            restored.backup.undo_dir = Some(folder.clone());
        }
        let calls = std::cell::Cell::new(0);
        let refuse = || {
            calls.set(calls.get() + 1);
            Err(Refusal::RunUnknown("the run stopped".into()))
        };
        let module = Module {
            confirm: Some(&refuse),
            ..whole_module(&new)
        };
        let report = restore_install::progress::silent();
        let request = Request {
            scratch: restored.store.clone(),
            into: new.clone(),
        };
        let place = |backup: &Backup| {
            restore_install::restore(
                &module,
                &request,
                backup,
                &mut Seen::default(),
                Fault::None,
                &report,
                |_| Ok(None),
            )
        };
        let before = snapshot(root.path());
        assert!(place(&Backup {
            check: true,
            ..restored.backup.clone()
        })
        .unwrap()
        .is_none());
        assert_eq!(calls.get(), 0, "--check does not confirm an exchange");
        assert_eq!(place(&restored.backup).unwrap_err().code(), "run_unknown");
        assert_eq!(calls.get(), 1);
        assert_same(
            &snapshot(root.path()),
            &before,
            "a declined placement leaves no trace",
        );

        let placed = take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
        let db = rusqlite::Connection::open(new.join("payer/payer.db")).unwrap();
        db.execute(
            "INSERT INTO payer_record(row) VALUES ('billed on restored store')",
            [],
        )
        .unwrap();
        drop(db);
        let before = snapshot(root.path());
        assert_eq!(
            restore_install::undo(
                &module,
                &new,
                &placed.undo,
                &mut Seen::default(),
                Fault::None,
                &report,
            )
            .unwrap_err()
            .code(),
            "run_unknown"
        );
        assert_eq!(calls.get(), 2);
        assert_same(
            &snapshot(root.path()),
            &before,
            "a declined undo leaves no payer snapshots or exchange markers",
        );
    }
}

fn go_back(dir: &Path, folder: &Path, fault: Fault) -> Result<restore_install::Placed, Refusal> {
    restore_install::undo(
        &whole_module(dir),
        dir,
        folder,
        &mut Seen::default(),
        fault,
        &restore_install::progress::silent(),
    )
    .and_then(|outcome| match outcome {
        restore_install::UndoOutcome::Undone(placed) => Ok(placed),
        restore_install::UndoOutcome::Nothing => {
            Err(Refusal::UndoFolderUnknown(folder.to_path_buf()))
        }
    })
}

/// Compare the exchanged files byte-for-byte, apart from the new billing snapshots
/// that undo intentionally adds. Lease files and undo folders are not exchanged.
fn exchanged(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut files = snapshot(dir);
    files.retain(|path, _| {
        !path.starts_with("restore-undo")
            && !path.starts_with("payer/carried")
            && path.extension().is_none_or(|ext| ext != "lease")
    });
    files
}

#[test]
fn the_way_back_puts_everything_from_before_in_place_again() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let mut restored = back_up(&old);
    restored.backup.replace = true;
    let new = computer(root.path(), "new", &["x"]);
    let before = exchanged(&new);
    let placed = take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
    // The module started on the backup, which wrote a sidecar of its own.
    {
        let (store, handle) = open_journaled(&new);
        allocate(&store, &handle, "later");
        handle.close().unwrap();
    }
    let back = go_back(&new, &placed.undo, Fault::None).unwrap();
    assert_same(&exchanged(&new), &before, "everything is as before");
    assert_eq!(whose(&back.undo).0, ["a", "later", "x"]);

    let used = go_back(&new, &placed.undo, Fault::None).unwrap_err();
    assert_eq!(used.code(), "undo-folder-used");
    for (folder, why) in [
        (new.join("payer"), "not an undo folder"),
        (new.join("restore-undo/absent"), "not there"),
        (old.clone(), "another place"),
    ] {
        let refusal = go_back(&new, &folder, Fault::None).unwrap_err();
        assert_eq!(refusal.code(), "undo-folder-unknown", "{why}");
    }
    // And forward again.
    go_back(&new, &back.undo, Fault::None).unwrap();
    assert_eq!(whose(&new).0, ["a", "later", "x"]);
}

/// A restore of the store's own backup leaves the removals journal and the payer store in
/// place. Once another store has taken their place, the first way back would join the first
/// store with the other one's.
#[test]
fn a_way_back_past_another_stores_restore_is_refused_until_that_is_undone() {
    let root = tempfile::tempdir().unwrap();
    let mine = computer(root.path(), "mine", &["a"]);
    let own = back_up(&mine);
    let mut other = back_up(&computer(root.path(), "other", &["x"]));
    other.backup.replace = true;
    let before = whose(&mine);

    let first = take_over(&mine, &own, Fault::None).0.unwrap().unwrap();
    let second = take_over(&mine, &other, Fault::None).0.unwrap().unwrap();
    let there = exchanged(&mine);
    let refusal = go_back(&mine, &first.undo, Fault::None).unwrap_err();
    assert_eq!(refusal.code(), "undo-folder-out-of-order");
    // The same with an undo folder that doesn't name the store it belongs to.
    let record = first.undo.join("PLACED");
    let mut plan: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&record).unwrap()).unwrap();
    assert!(plan.as_object_mut().unwrap().remove("kept_for").is_some());
    std::fs::write(&record, plan.to_string()).unwrap();
    let refusal = go_back(&mine, &first.undo, Fault::None).unwrap_err();
    assert_eq!(refusal.code(), "undo-folder-out-of-order");
    assert_same(&exchanged(&mine), &there, "a refusal must change nothing");

    // Nor when the store that is here can't say which one it is: it was never started after
    // it was placed, and its database is damaged.
    let database = std::fs::read(mine.join("store.db")).unwrap();
    let sidecar = std::fs::read(mine.join(SIDECAR_FILE)).ok();
    let _ = std::fs::remove_file(mine.join(SIDECAR_FILE));
    std::fs::write(mine.join("store.db"), "damaged").unwrap();
    let refusal = go_back(&mine, &first.undo, Fault::None).unwrap_err();
    assert_eq!(refusal.code(), "undo-folder-out-of-order");
    std::fs::write(mine.join("store.db"), database).unwrap();
    if let Some(sidecar) = sidecar {
        std::fs::write(mine.join(SIDECAR_FILE), sidecar).unwrap();
    }

    go_back(&mine, &second.undo, Fault::None).unwrap();
    let back = go_back(&mine, &first.undo, Fault::None).unwrap();
    assert_eq!(whose(&mine), before);
    // The files are the same store's again, so this one can be taken back as well, also when
    // the store was made under another name than the one a new store gets.
    let module = Module {
        default_namespace: "default",
        ..whole_module(&mine)
    };
    let seen = &mut Seen::default();
    restore_install::undo(
        &module,
        &mine,
        &back.undo,
        seen,
        Fault::None,
        &restore_install::progress::silent(),
    )
    .unwrap();
}

/// Where nothing was before, nothing is afterwards: not the backup's files, and not what the
/// module wrote beside them.
#[test]
fn the_way_back_to_an_empty_directory_leaves_none_of_the_stores_files() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let new = root.path().join("new");
    std::fs::create_dir(&new).unwrap();
    let placed = take_over(&new, &back_up(&old), Fault::None).0.unwrap();
    {
        let (_store, handle) = open_journaled(&new);
        handle.close().unwrap();
    }
    go_back(&new, &placed.unwrap().undo, Fault::None).unwrap();
    assert_eq!(exchanged(&new), BTreeMap::new());
}

#[test]
fn a_way_back_cut_off_after_any_rename_is_finished_by_the_same_call() {
    let mut renames = 0;
    loop {
        renames += 1;
        let root = tempfile::tempdir().unwrap();
        let old = computer(root.path(), "old", &["a"]);
        let mut restored = back_up(&old);
        restored.backup.replace = true;
        let new = computer(root.path(), "new", &["x"]);
        let before = exchanged(&new);
        let placed = take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
        if go_back(&new, &placed.undo, Fault::CrashAfterRename(renames)).is_ok() {
            break;
        }
        let back = go_back(&new, &placed.undo, Fault::None).unwrap();
        assert_same(&exchanged(&new), &before, &format!("rename {renames}"));
        assert!(!carried(&new).is_empty(), "rename {renames}");
        assert!(
            carried(&new).iter().all(|row| row == &(0, "new".into())),
            "rename {renames}"
        );
        assert_eq!(whose(&back.undo), owned(&["a", "x"], "old"));
        assert_eq!(
            go_back(&new, &placed.undo, Fault::None).unwrap_err().code(),
            "undo-folder-used"
        );
    }
    assert!(renames > 8, "only {renames} renames were tried");
}

#[test]
fn the_way_back_waits_for_the_module_to_stop() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let new = computer(root.path(), "new", &[]);
    let placed = take_over(&new, &back_up(&old), Fault::None).0.unwrap();
    let undo = placed.unwrap().undo;
    let running = open_journaled(&new);
    let refusal = go_back(&new, &undo, Fault::None).unwrap_err();
    assert_eq!(refusal.code(), "module-running");
    drop(running);
    go_back(&new, &undo, Fault::None).unwrap();
}

/// `restore.json` named an empty folder `U` outside the data directory: the replaced
/// files and `incoming` belong there, and the answer's `undo` names `U`.
#[test]
fn replaced_files_go_to_the_caller_named_undo_folder_and_nothing_is_left_elsewhere() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let mut restored = back_up(&old);
    let new = computer(root.path(), "new", &["x"]);
    restored.backup.replace = true;
    let caller_undo = root.path().join("caller-undo");
    std::fs::create_dir(&caller_undo).unwrap();
    restored.backup.undo_dir = Some(caller_undo.clone());

    let placed = take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
    assert_eq!(placed.undo, caller_undo);
    assert!(
        !new.join("restore-undo").exists(),
        "no undo folder made in the data directory"
    );
    assert_eq!(whose(&new), owned(&["a", "b", "x"], "old"));
    assert_eq!(whose(&caller_undo), owned(&["x"], "new"));
    assert!(
        caller_undo.join(SIDECAR_FILE).exists(),
        "sidecar of the replaced store"
    );
    assert!(caller_undo.join("payer/payer.db").is_file());
    assert!(caller_undo.join("removals/journal").is_file());
    assert!(caller_undo.join("PLACED").is_file());
    assert!(!caller_undo.join("incoming").exists());
    assert!(
        caller_undo.join("CALLER").is_file(),
        "readable mark of a caller's folder"
    );
    assert!(!new.join(restore_install::EXTERNAL_UNDO_FILE).exists());
    assert!(!restore_install::is_interrupted(&new));
}

#[test]
fn undo_of_an_empty_caller_folder_answers_nothing_and_changes_nothing() {
    let root = tempfile::tempdir().unwrap();
    let dir = computer(root.path(), "live", &["a"]);
    let before = exchanged(&dir);
    let empty = root.path().join("empty-caller-undo");
    std::fs::create_dir(&empty).unwrap();

    let outcome = restore_install::undo(
        &whole_module(&dir),
        &dir,
        &empty,
        &mut Seen::default(),
        Fault::None,
        &restore_install::progress::silent(),
    )
    .unwrap();
    assert!(
        matches!(outcome, restore_install::UndoOutcome::Nothing),
        "{outcome:?}"
    );
    assert_eq!(
        std::fs::read_dir(&empty).unwrap().count(),
        0,
        "empty folder stays empty"
    );
    assert_same(&exchanged(&dir), &before, "data files unchanged");
    assert!(!dir.join("restore-undo").exists());

    // A folder holding only `incoming` (cut while staging): `incoming` goes, `nothing` again.
    let partial = root.path().join("partial-caller-undo");
    std::fs::create_dir_all(partial.join("incoming/deep")).unwrap();
    std::fs::write(partial.join("incoming/store.db"), b"half copied").unwrap();
    let outcome = restore_install::undo(
        &whole_module(&dir),
        &dir,
        &partial,
        &mut Seen::default(),
        Fault::None,
        &restore_install::progress::silent(),
    )
    .unwrap();
    assert!(matches!(outcome, restore_install::UndoOutcome::Nothing));
    assert_eq!(
        std::fs::read_dir(&partial).unwrap().count(),
        0,
        "incoming cleaned away"
    );
    assert_same(&exchanged(&dir), &before, "unchanged after partial cleanup");

    // For our own undo folders inside `restore-undo/` the refusals of today stay.
    let own_empty = dir.join("restore-undo/empty-own");
    std::fs::create_dir_all(&own_empty).unwrap();
    let refusal = restore_install::undo(
        &whole_module(&dir),
        &dir,
        &own_empty,
        &mut Seen::default(),
        Fault::None,
        &restore_install::progress::silent(),
    )
    .unwrap_err();
    assert_eq!(refusal.code(), "undo-folder-unknown");
}

#[test]
fn a_caller_undo_folder_works_twice_and_our_own_refuses_the_second_time() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let mut restored = back_up(&old);
    let new = computer(root.path(), "new", &["x"]);
    let before = exchanged(&new);
    restored.backup.replace = true;
    let caller_undo = root.path().join("caller-undo-full");
    std::fs::create_dir(&caller_undo).unwrap();
    restored.backup.undo_dir = Some(caller_undo.clone());

    take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
    let back = go_back(&new, &caller_undo, Fault::None).unwrap();
    assert_same(&exchanged(&new), &before, "the files from before are back");

    // Second `--undo` on the caller's folder: `nothing`, not a refusal.
    let again = restore_install::undo(
        &whole_module(&new),
        &new,
        &caller_undo,
        &mut Seen::default(),
        Fault::None,
        &restore_install::progress::silent(),
    )
    .unwrap();
    assert!(matches!(again, restore_install::UndoOutcome::Nothing));

    // What the undo took back lies beside it, and can be put in place once more.
    assert_eq!(back.undo, caller_undo.join("taken-back"));
    let own = go_back(&new, &back.undo, Fault::None).unwrap().undo;
    assert_eq!(whose(&new), owned(&["a", "b", "x"], "old"));
    // That one made a folder of our own: a first undo of it works, a second refuses.
    go_back(&new, &own, Fault::None).unwrap();
    let used = go_back(&new, &own, Fault::None).unwrap_err();
    assert_eq!(used.code(), "undo-folder-used");
}

/// Cut between renames (and after the last one): `--undo` puts back exactly the file
/// set from before the cut, and a second `--undo` answers `nothing`.
#[test]
fn undo_after_a_cut_between_renames_leaves_the_files_that_were_there_before() {
    let mut tried = 0;
    for rename in 1..20 {
        let root = tempfile::tempdir().unwrap();
        let old = computer(root.path(), "old", &["a", "b"]);
        let mut restored = back_up(&old);
        let new = computer(root.path(), "new", &["x"]);
        restored.backup.replace = true;
        let before = exchanged(&new);
        let caller_undo = root.path().join("caller-undo-cut");
        std::fs::create_dir(&caller_undo).unwrap();
        restored.backup.undo_dir = Some(caller_undo.clone());

        let crashed = take_over(&new, &restored, Fault::CrashAfterRename(rename)).0;
        if crashed.is_ok() {
            assert!(tried >= 4, "only {tried} cuts happened");
            return;
        }
        tried += 1;
        assert!(
            matches!(
                crashed.unwrap_err(),
                Refusal::PlaceFailed {
                    rolled_back: false,
                    ..
                }
            ),
            "cut must stop like a power loss"
        );
        assert!(
            restore_install::is_interrupted(&new),
            "cut exchange is unfinished"
        );
        assert!(
            caller_undo.join("PLACING").exists(),
            "PLACING is in the caller's folder"
        );
        assert!(
            !new.join("restore-undo").exists(),
            "no staging in the data folder's restore-undo"
        );

        let outcome = restore_install::undo(
            &whole_module(&new),
            &new,
            &caller_undo,
            &mut Seen::default(),
            Fault::None,
            &restore_install::progress::silent(),
        )
        .unwrap();
        assert!(
            matches!(outcome, restore_install::UndoOutcome::Undone(_)),
            "{outcome:?}"
        );
        assert_same(&exchanged(&new), &before, "cut {rename} followed by --undo");
        assert!(!restore_install::is_interrupted(&new));
        assert!(!new.join(restore_install::EXTERNAL_UNDO_FILE).exists());

        let second = restore_install::undo(
            &whole_module(&new),
            &new,
            &caller_undo,
            &mut Seen::default(),
            Fault::None,
            &restore_install::progress::silent(),
        )
        .unwrap();
        assert!(matches!(second, restore_install::UndoOutcome::Nothing));
    }
    panic!("never ran past the renames of an exchange: tried {tried}");
}

/// `--undo` never opens the store file in place in `dir`: even bytes that are not
/// SQLite are only renamed away.
#[test]
fn undo_does_not_open_the_files_currently_in_the_data_folder() {
    for caller in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let old = computer(root.path(), "old", &["a", "b"]);
        let mut restored = back_up(&old);
        let new = computer(root.path(), "new", &["x"]);
        restored.backup.replace = true;
        let folder = if caller {
            let u = root.path().join("caller-undo-unopened");
            std::fs::create_dir(&u).unwrap();
            restored.backup.undo_dir = Some(u.clone());
            u
        } else {
            // Filled in after the restore for our own undo folder.
            PathBuf::new()
        };
        let placed = take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
        let undo_folder = if caller { folder } else { placed.undo };

        let garbage = b"not a database; converted by a newer module\0\xff";
        std::fs::write(new.join("store.db"), garbage).unwrap();
        std::fs::write(new.join("payer/payer.db"), garbage).unwrap();
        std::fs::remove_file(new.join(SIDECAR_FILE)).ok();

        let outcome = restore_install::undo(
            &whole_module(&new),
            &new,
            &undo_folder,
            &mut Seen::default(),
            Fault::None,
            &restore_install::progress::silent(),
        )
        .unwrap();
        let restore_install::UndoOutcome::Undone(back) = outcome else {
            panic!("undo must go through without opening new files");
        };
        assert_eq!(std::fs::read(back.undo.join("store.db")).unwrap(), garbage);
        assert_eq!(
            std::fs::read(back.undo.join("payer/payer.db")).unwrap(),
            garbage
        );
        assert_eq!(
            carried(&new),
            [(0, "new".into())],
            "readable pending bills still come back"
        );
        assert_eq!(
            sessions(&new.join("store.db")),
            vec!["x".to_string()],
            "the files from before the restore (new's own) are back"
        );
    }
}

#[path = "run_tests.rs"]
mod run;
