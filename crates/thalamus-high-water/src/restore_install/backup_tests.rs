//! Taking a whole backup into use, also on a computer whose store is another one, and the
//! way back. The demo module's chats are the sessions of its counter table.

use super::*;
use crate::restore_install::{tree_size, Backup, Companion, Seen};

const PAYER: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE demo_payer (row TEXT);",
}];

fn whole_module(default_dir: &Path) -> Module<'static> {
    Module {
        chats: Some(|conn, _| {
            conn.query_row("SELECT count(*) FROM demo_counter", [], |row| {
                row.get::<_, i64>(0)
            })
            .map(i64::unsigned_abs)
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
        .with_conn_fenced(|tx| tx.execute("INSERT INTO demo_payer VALUES (?1)", [name]))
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
        |_| Ok(Some(b"{}".to_vec())),
    );
    (done, seen)
}

/// Whose files `dir` holds: its chats, its closed messages and its payer rows.
fn whose(dir: &Path) -> (Vec<String>, String, String) {
    let payer = rusqlite::Connection::open(dir.join("payer/payer.db"))
        .unwrap()
        .query_row("SELECT group_concat(row) FROM demo_payer", [], |row| {
            row.get(0)
        })
        .unwrap();
    (
        sessions(&dir.join("store.db")),
        std::fs::read_to_string(dir.join("closed-history/heads/head")).unwrap(),
        payer,
    )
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
fn a_store_with_chats_is_replaced_only_on_the_persons_word() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a", "b"]);
    let mut restored = back_up(&old);
    let new = computer(root.path(), "new", &["x"]);
    let (refusal, seen) = assert_refused(&new, &restored);
    assert_eq!(refusal, Refusal::LiveStoreHasChats(Some(1)));
    assert_eq!(refusal.code(), "live-store-has-chats");
    assert_eq!((seen.comes_back, seen.here_now), (Some(2), Some(1)));

    restored.backup.replace = true;
    let placed = take_over(&new, &restored, Fault::None).0.unwrap().unwrap();
    assert_eq!(whose(&new), owned(&["a", "b"], "old"));
    assert_eq!(whose(&placed.undo), owned(&["x"], "new"));
}

/// A stop without a clean close leaves the newest chats beside the store's file.
#[test]
fn chats_that_only_the_wal_holds_are_counted() {
    let root = tempfile::tempdir().unwrap();
    let old = computer(root.path(), "old", &["a"]);
    let new = computer(root.path(), "new", &[]);
    leave_wal(&new);
    let (refusal, _) = take_over(&new, &back_up(&old), Fault::None);
    assert_eq!(refusal.unwrap_err(), Refusal::LiveStoreHasChats(Some(1)));
    assert!(new.join("store.db").exists());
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
    assert_eq!(refusal, Refusal::LiveStoreHasChats(None));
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
    assert_eq!(
        sessions(&old.join("store.db")),
        ["a"],
        "the live journal is replayed onto the copy"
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
            assert_eq!(whose(&new), owned(&["a"], "old"), "{renames}");
        } else {
            assert_same(&snapshot(&new), &before, &format!("rename {renames}"));
        }
        take_over(&new, &restored, Fault::None).0.unwrap();
        assert_eq!(whose(&new), owned(&["a"], "old"), "{renames}");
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

fn go_back(dir: &Path, folder: &Path, fault: Fault) -> Result<restore_install::Placed, Refusal> {
    restore_install::undo(&whole_module(dir), dir, folder, &mut Seen::default(), fault)
}

/// The files that may change places. The lease files beside them stay, and so do the undo
/// folders.
fn exchanged(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut files = snapshot(dir);
    files.retain(|path, _| {
        !path.starts_with("restore-undo") && path.extension().is_none_or(|ext| ext != "lease")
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
    assert_eq!(whose(&back.undo).0, ["a", "later"]);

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
    assert_eq!(whose(&new).0, ["a", "later"]);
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
    restore_install::undo(&module, &mine, &back.undo, seen, Fault::None).unwrap();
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
        assert_eq!(whose(&back.undo), owned(&["a"], "old"));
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
