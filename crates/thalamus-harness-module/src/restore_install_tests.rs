//! The harness module's restore placement against real stores in private temporary
//! directories: its own chains and identity, and its next start detecting the
//! restore.

use crate::sqlite_integer::read_u64;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::high_water::runner_state::TAGS;
use cortexkit_store::SqliteStore;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use subc_protocol::ModuleHelloAckBody;
use thalamus_high_water::restore_install::{install_with_marker, Fault, Refusal, Request};
use thalamus_high_water::{Deficit, HighWater, Raise, SIDECAR_FILE};

use super::module;
use crate::MODULE_ID;

/// The HELLO_ACK the daemon sends, with the descriptor it delivers for the store.
fn ack(dir: &Path) -> ModuleHelloAckBody {
    ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: MODULE_ID.into(),
                storage_namespace: "default".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: dir.join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        ),
    }
}

/// The module's normal store open, high-water check and scrub included.
fn start(dir: &Path) -> (Arc<SqliteStore>, Arc<HighWater>) {
    let (store, ledger, _) = crate::wire::open_ledger(&ack(dir)).unwrap();
    let handle = ledger.lock().unwrap().high_water().unwrap();
    (store, handle)
}

fn hand_out_a_tag(store: &SqliteStore, handle: &HighWater) {
    store
        .with_conn_fenced(|tx| {
            handle
                .admit(tx, TAGS.name, 1)
                .map_err(|_| rusqlite::Error::InvalidQuery)
        })
        .unwrap();
}

fn backup(dir: &Path, to: &Path) {
    let source = rusqlite::Connection::open(dir.join("store.db")).unwrap();
    let mut copy = rusqlite::Connection::open(to).unwrap();
    rusqlite::backup::Backup::new(&source, &mut copy)
        .unwrap()
        .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
        .unwrap();
}

/// Every path under `dir` with its bytes. Lease files are listed by name only, since
/// taking the lease raises the epoch written in them.
pub(super) fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut out = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(dir).unwrap().to_path_buf();
            if path.is_dir() {
                out.insert(relative, None);
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "lease") {
                out.insert(relative, Some(Vec::new()));
            } else {
                out.insert(relative, Some(std::fs::read(&path).unwrap()));
            }
        }
    }
    out
}

struct Rig {
    _root: tempfile::TempDir,
    live: PathBuf,
    restored: PathBuf,
}

/// A harness data directory with every named chain applied, backed up after one tag
/// was handed out, then stopped cleanly after a second.
fn rig() -> Rig {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join(MODULE_ID);
    std::fs::create_dir(&live).unwrap();
    let restored = root.path().join("restored.db");
    let (store, handle) = start(&live);
    super::migrate(store.clone()).unwrap();
    hand_out_a_tag(&store, &handle);
    backup(&live, &restored);
    hand_out_a_tag(&store, &handle);
    handle.close().unwrap();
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

#[test]
fn a_harness_backup_is_placed_and_its_next_start_detects_the_restore() {
    let rig = rig();
    let sidecar = std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap();
    let placed = install_with_marker(
        &module(rig.live.clone()),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert_eq!(placed.moved, ["store.db"]);
    assert!(placed.undo.join("store.db").exists());
    for leftover in ["store.db-wal", "store.db-shm", "store.db-journal"] {
        assert!(!rig.live.join(leftover).exists(), "{leftover}");
    }
    assert_eq!(std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap(), sidecar);

    let (store, handle) = start(&rig.live);
    let chains: BTreeMap<String, u32> = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap();
    assert_eq!(
        chains,
        crate::store_schema::CHAINS
            .iter()
            .map(|(name, chain)| ((*name).to_owned(), chain.last().unwrap().version))
            .collect::<BTreeMap<String, u32>>()
    );
    let report = handle.report();
    assert!(report.scrubbed, "{report:?}");
    let tags = report
        .families
        .iter()
        .find(|family| family.family == TAGS.name)
        .unwrap();
    assert_eq!(
        (tags.deficit, tags.raise),
        (Deficit::Exact(1), Raise::By(1)),
        "the tag handed out after the backup must be skipped, not handed out again"
    );
}

#[test]
fn a_gateway_store_is_refused_as_foreign() {
    let rig = rig();
    let other = rig.restored.with_file_name("gateway.db");
    let conn = rusqlite::Connection::open(&other).unwrap();
    conn.execute_batch(
        "CREATE TABLE cortexkit_schema_version (namespace TEXT NOT NULL, version INTEGER NOT NULL, \
         applied_at_unix INTEGER NOT NULL, PRIMARY KEY (namespace, version));
         INSERT INTO cortexkit_schema_version VALUES ('mid', 4, 0);",
    )
    .unwrap();
    drop(conn);
    let before = snapshot(&rig.live);
    let refusal = install_with_marker(
        &module(rig.live.clone()),
        &Request {
            scratch: other,
            into: rig.live.clone(),
        },
        Fault::None,
        |_| Ok(None),
    )
    .unwrap_err();
    assert!(matches!(refusal, Refusal::ForeignStore(_)), "{refusal:?}");
    assert_eq!(snapshot(&rig.live), before);
}

#[test]
fn a_copy_newer_than_this_harness_is_refused() {
    let rig = rig();
    let conn = rusqlite::Connection::open(&rig.restored).unwrap();
    conn.execute(
        "INSERT OR REPLACE INTO cortexkit_schema_version VALUES ('thalamus', 99, 0)",
        [],
    )
    .unwrap();
    drop(conn);
    let before = snapshot(&rig.live);
    let refusal = install_with_marker(
        &module(rig.live.clone()),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap_err();
    assert!(
        matches!(&refusal, Refusal::NamespaceAhead { namespace, recorded: 99, .. } if namespace == "thalamus"),
        "a known chain is checked against --migration-chains: {refusal:?}"
    );
    assert_eq!(snapshot(&rig.live), before);
}

#[test]
fn the_subcommand_refuses_an_unknown_flag() {
    let rig = rig();
    let before = snapshot(&rig.live);
    let args = [
        rig.restored.as_os_str(),
        "--into".as_ref(),
        rig.live.as_os_str(),
        "--yes".as_ref(),
    ]
    .map(OsString::from);
    assert_eq!(super::run(args), 2);
    assert_eq!(snapshot(&rig.live), before);
}

/// Engram restores each entry of the catalog into a folder named after it. The command
/// is given the store's file only, and finds the closed messages' files beside it.
#[test]
fn the_command_places_the_closed_messages_of_a_backup_and_only_of_a_backup() {
    let rig = rig();
    let target = rig.restored.with_file_name("target");
    let store = target.join("thalamus-harness_store/store.db");
    std::fs::create_dir_all(store.parent().unwrap()).unwrap();
    std::fs::copy(&rig.restored, &store).unwrap();
    let files = target.join("thalamus-harness_closed-history");
    std::fs::create_dir_all(files.join("heads")).unwrap();
    std::fs::write(files.join("heads/part"), b"sealed").unwrap();
    let placed = rig.live.join("closed-history/heads/part");
    let run = |source: &str| {
        let args = [
            source.as_ref(),
            store.as_os_str(),
            "--into".as_ref(),
            rig.live.as_os_str(),
        ];
        super::run(args.map(OsString::from))
    };
    assert_eq!(run("--rollback-snapshot"), 0);
    assert!(!placed.exists());
    assert_eq!(run("--from-backup"), 0);
    assert_eq!(std::fs::read(&placed).unwrap(), b"sealed");
    // A backup of an older version has none: the store is placed all the same.
    std::fs::remove_dir_all(&files).unwrap();
    assert_eq!(run("--from-backup"), 0);
    assert_eq!(std::fs::read(&placed).unwrap(), b"sealed");
}

/// Every chain the copy is migrated with is one `--migration-chains` reports, at the
/// same version, so the deploy check and the restore check agree.
#[test]
fn the_migrated_chains_are_reported_chains() {
    let reported: BTreeMap<String, u32> = super::chain_versions().into_iter().collect();
    for (namespace, migrations) in crate::store_schema::CHAINS {
        assert_eq!(
            reported.get(namespace),
            Some(&migrations.last().unwrap().version),
            "{namespace}"
        );
    }
}

/// A backup placed where its old lease file does not exist, as on a new machine, must
/// start and write. Its writer fence travels inside `store.db` and was raised by five
/// earlier starts; the fresh directory's lease starts below it.
#[test]
fn a_harness_backup_placed_in_a_fresh_directory_starts_and_writes() {
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old-machine");
    std::fs::create_dir(&old).unwrap();
    for _ in 0..5 {
        let (store, handle) = start(&old);
        hand_out_a_tag(&store, &handle);
        handle.close().unwrap();
    }
    let restored = root.path().join("restored.db");
    backup(&old, &restored);
    let fresh = root.path().join("new-machine");
    install_with_marker(
        &module(fresh.clone()),
        &Request {
            scratch: restored,
            into: fresh.clone(),
        },
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    let (store, handle) = start(&fresh);
    hand_out_a_tag(&store, &handle);
}

/// The removals the store file at `path` has applied, read without opening it as a
/// store. The store creates its record of applied removals with the first one, so a
/// store without that table has applied none.
fn applied(path: &Path) -> u64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    let recorded: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cortexkit_removals')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    if !recorded {
        return 0;
    }
    conn.query_row(
        "SELECT applied_removal_seq FROM cortexkit_removals WHERE id = 1",
        [],
        |r| read_u64(r, 0),
    )
    .unwrap()
}

/// Journal the removal of `session`, a session the store doesn't hold, as runner
/// retention does on expiry.
fn retire(store: &SqliteStore, session: &str) {
    store
        .remove(
            crate::removals::RUNNER_SESSION,
            [session, "lin", "0", "expired"],
            |_, _| Ok(()),
        )
        .unwrap();
}

/// A backup taken before a removal: the live journal's record is replayed onto the
/// copy before the live files move, so the placed `store.db` has applied it even
/// before the module's next start.
#[test]
fn a_backup_from_before_a_removal_is_placed_with_the_removal_applied() {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join(MODULE_ID);
    std::fs::create_dir(&live).unwrap();
    let restored = root.path().join("restored.db");
    {
        let (store, handle) = start(&live);
        backup(&live, &restored);
        retire(&store, "expired");
        handle.close().unwrap();
    }
    assert_eq!(applied(&restored), 0);
    let placed = install_with_marker(
        &module(live.clone()),
        &Request {
            scratch: restored,
            into: live.clone(),
        },
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert_eq!(applied(&placed.store), 1);
    let (store, handle) = start(&live);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    handle.close().unwrap();
}

/// A copy that has applied more removals than the live journal holds is refused by
/// name, and nothing in the live directory moves.
#[test]
fn a_copy_ahead_of_the_live_journal_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join(MODULE_ID);
    std::fs::create_dir(&live).unwrap();
    let restored = root.path().join("restored.db");
    let journal = live.join("removals").join("journal");
    let older = {
        let (store, handle) = start(&live);
        retire(&store, "a");
        let older = std::fs::read(&journal).unwrap();
        retire(&store, "b");
        backup(&live, &restored);
        handle.close().unwrap();
        older
    };
    std::fs::write(&journal, older).unwrap();
    let before = snapshot(&live);
    let refusal = install_with_marker(
        &module(live.clone()),
        &Request {
            scratch: restored,
            into: live.clone(),
        },
        Fault::None,
        |_| Ok(None),
    )
    .unwrap_err();
    assert_eq!(refusal.code(), "copy-ahead-of-removals", "{refusal:?}");
    assert_eq!(snapshot(&live), before);
}

async fn session_retention_restore_fixture() -> Rig {
    use crate::runner::stand_in::{fixture, owner};
    use serde_json::json;
    let f = fixture();
    let live = f._dir.path().to_owned();
    let restored = live.join("capture.db");
    for name in ["withheld-a", "withheld-b", "runner-default"] {
        let mut binding = owner();
        binding.identity.session = name.into();
        let mut send = json!({"prompt":"retained content", "send_id":"first"});
        if name != "runner-default" {
            send["retention_policy"] = json!({"keep":"forever", "archive_after_days":0, "backup":false, "request_dumps":false});
        }
        f.call(&binding, "session.send", send).await.unwrap();
        f.handover_finished(&binding.session_ref().unwrap()).await;
    }
    backup(&live, &restored);
    // Put the store ahead of the snapshot, the condition also seen after an Engram restore.
    let mut later = owner();
    later.identity.session = "newer-than-snapshot".into();
    f.call(
        &later,
        "session.send",
        json!({"prompt":"later", "send_id":"later"}),
    )
    .await
    .unwrap();
    f.handover_finished(&later.session_ref().unwrap()).await;
    let crate::runner::stand_in::Fixture { _dir, .. } = f;
    Rig {
        _root: _dir,
        live,
        restored,
    }
}

pub(super) fn retention_ack(dir: &Path) -> ModuleHelloAckBody {
    let mut ack = ack(dir);
    ack.storage.as_mut().unwrap()["storage_namespace"] = serde_json::json!(MODULE_ID);
    ack
}

fn start_retention(dir: &Path) -> (Arc<SqliteStore>, Arc<HighWater>) {
    let (store, ledger, _) = crate::wire::open_ledger(&retention_ack(dir)).unwrap();
    let handle = ledger.lock().unwrap().high_water().unwrap();
    (store, handle)
}

fn retained_names(store: &SqliteStore) -> Vec<String> {
    store.with_read(|conn| {
        let mut statement = conn.prepare("SELECT json_extract(record, '$.session') FROM harness_runner_session WHERE json_extract(record, '$.expired_at') IS NULL ORDER BY 1")?;
        let names = statement.query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<_>>()?;
        Ok(names)
    }).unwrap()
}

#[tokio::test]
async fn session_retention_rollback_copy_and_placement_keep_every_backup_false_session() {
    let rig = session_retention_restore_fixture().await;
    let marker_path = rig.live.join(super::restore_install::RESTORE_FROM_BACKUP);
    let args = || {
        [
            rig.restored.clone().into_os_string(),
            "--into".into(),
            rig.live.clone().into_os_string(),
        ]
    };
    assert_eq!(
        super::run(args()),
        1,
        "a backup origin is required when the copy has backup:false"
    );
    assert!(!marker_path.exists());
    assert_eq!(
        super::run(args().into_iter().chain(["--rollback-snapshot".into()])),
        0
    );
    assert!(!marker_path.exists());
    let (store, handle) = start_retention(&rig.live);
    let expected = ["runner-default", "withheld-a", "withheld-b"];
    assert_eq!(retained_names(&store), expected);
    hand_out_a_tag(&store, &handle);
    handle.close().unwrap();
    drop(handle);
    drop(store);
    // A local rollback normally copies the snapshot back without invoking restore-install.
    std::fs::copy(&rig.restored, rig.live.join("store.db")).unwrap();
    let (store, _) = start_retention(&rig.live);
    assert_eq!(retained_names(&store), expected);
}

#[tokio::test]
async fn session_retention_backup_restore_resumes_removals_and_leaves_host_cleanup_owed() {
    let rig = session_retention_restore_fixture().await;
    let request = request(&rig);
    let placed = super::restore_install::install_with_marker(
        &module(rig.live.clone()),
        &request,
        Fault::None,
        |incoming| super::backup_marker(incoming, super::Source::Backup),
    )
    .unwrap();
    let marker_path = rig.live.join(super::restore_install::RESTORE_FROM_BACKUP);
    let marker: super::BackupRestore =
        serde_json::from_slice(&std::fs::read(&marker_path).unwrap()).unwrap();
    assert_eq!(
        marker.file,
        super::restore_install::FileId::of(&placed.store).unwrap()
    );
    assert_eq!(marker.sessions.len(), 2);
    // Stop after the first journal transaction, before clearing the placement marker.
    let descriptor = serde_json::from_value(retention_ack(&rig.live).storage.unwrap()).unwrap();
    let db = crate::removals::open(&descriptor).unwrap();
    let (reference, lineage) = &marker.sessions[0];
    crate::runner::retention::remove_restored_session(&db, reference, lineage, 2_000).unwrap();
    assert_eq!(retained_names(&db).len(), 2);
    assert!(marker_path.exists());
    drop(db);
    let (store, _) = start_retention(&rig.live);
    assert_eq!(retained_names(&store), ["runner-default"]);
    assert!(!marker_path.exists());
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT count(*) FROM harness_runner_cleanup WHERE host=1",
                [],
                |row| row.get::<_, i64>(0)
            ))
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn session_retention_restore_marker_for_another_file_is_ignored_and_reported() {
    let rig = session_retention_restore_fixture().await;
    let marker_path = rig.live.join(super::restore_install::RESTORE_FROM_BACKUP);
    std::fs::write(
        &marker_path,
        super::backup_marker(&rig.restored, super::Source::Backup)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let descriptor = serde_json::from_value(retention_ack(&rig.live).storage.unwrap()).unwrap();
    let db = crate::removals::open(&descriptor).unwrap();
    let observed = std::sync::Mutex::new(None);
    super::finish_backup_restore(&db, &rig.live.join("store.db"), |reason| {
        *observed.lock().unwrap() = reason
    })
    .unwrap();
    assert!(observed
        .into_inner()
        .unwrap()
        .unwrap()
        .contains("different store file"));
    assert!(marker_path.exists());
    assert_eq!(retained_names(&db).len(), 4);
}

/// The computer may start again between the placement and the module's first start.
#[cfg(unix)]
#[tokio::test]
async fn a_marker_is_applied_after_the_device_number_changed() {
    let rig = session_retention_restore_fixture().await;
    install_with_marker(
        &module(rig.live.clone()),
        &request(&rig),
        Fault::None,
        |incoming| super::backup_marker(incoming, super::Source::Backup),
    )
    .unwrap();
    let marker_path = rig.live.join(super::restore_install::RESTORE_FROM_BACKUP);
    let mut marker: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&marker_path).unwrap()).unwrap();
    let device = marker["file"]["dev"].as_u64().unwrap();
    marker["file"]["dev"] = (device + 1).into();
    std::fs::write(&marker_path, marker.to_string()).unwrap();
    let (store, _) = start_retention(&rig.live);
    assert_eq!(retained_names(&store), ["runner-default"]);
    assert!(!marker_path.exists());
}

#[tokio::test]
async fn session_retention_restore_replay_never_removes_a_later_lineage_but_legacy_entries_replay()
{
    let rig = session_retention_restore_fixture().await;
    let (reference, _) = super::backup_exclusions(&rig.restored).unwrap().remove(0);
    let descriptor = serde_json::from_value(retention_ack(&rig.live).storage.unwrap()).unwrap();
    let db = crate::removals::open(&descriptor).unwrap();
    let same_name_old =
        crate::runner::retention::removal_ids(&reference, "older-lineage", 123, "deleted");
    db.with_conn_fenced(|tx| {
        crate::runner::retention::replay_backup_removal(tx, &same_name_old, 123)
    })
    .unwrap();
    assert_eq!(retained_names(&db).len(), 4);
    let legacy = crate::runner::retention::removal_ids(&reference, "older-lineage", 123, "expired");
    db.with_conn_fenced(|tx| crate::runner::replay_removal(tx, &legacy, 123))
        .unwrap();
    assert_eq!(retained_names(&db).len(), 3);
}

/// A chat's history can move to a new line, by a restore or an undo. When the chat is released
/// after that, a backup from before still has it on the earlier line.
#[tokio::test]
async fn a_removal_takes_the_chat_out_of_a_copy_that_has_it_on_an_earlier_line() {
    let rig = session_retention_restore_fixture().await;
    let descriptor = serde_json::from_value(retention_ack(&rig.live).storage.unwrap()).unwrap();
    let db = crate::removals::open(&descriptor).unwrap();
    let read = "SELECT session_ref, json_extract(record,'$.lineage_generation')
                FROM harness_runner_session";
    let chats = db
        .with_read(|conn| {
            conn.prepare(read)?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<Vec<(String, u32)>, _>>()
        })
        .unwrap();
    let count = retained_names(&db).len();
    let (reference, generation) = (&chats[0].0, u64::from(chats[0].1));
    let release = |generation| {
        let line = crate::runner::lineage::lineage_id(reference, generation);
        let ids = crate::runner::retention::removal_ids(reference, &line, 123, "policy_released");
        db.with_conn_fenced(|tx| crate::runner::replay_removal(tx, &ids, 123))
            .unwrap();
        retained_names(&db).len()
    };
    // The chat of an earlier lifetime was released on this generation, and the present one began
    // on it.
    assert_eq!(release(generation), count, "a later chat was removed");
    assert_eq!(release(generation + 1), count - 1);
}

#[tokio::test]
async fn session_retention_replays_and_erases_the_incoming_copy_before_placing_it() {
    let rig = session_retention_restore_fixture().await;
    let (reference, lineage) = super::backup_exclusions(&rig.restored).unwrap().remove(0);
    let count_runs = |path: &Path| {
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM harness_runner_run WHERE session_ref=?1",
                [&reference],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert!(count_runs(&rig.restored) > 0);
    let descriptor = serde_json::from_value(retention_ack(&rig.live).storage.unwrap()).unwrap();
    let live = crate::removals::open(&descriptor).unwrap();
    live.remove(
        crate::removals::RUNNER_SESSION,
        crate::runner::retention::removal_ids(&reference, &lineage, 123, "policy_expired"),
        |_, _| Ok(()),
    )
    .unwrap();
    drop(live);

    let placed = install_with_marker(
        &module(rig.live.clone()),
        &request(&rig),
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert_eq!(applied(&placed.store), 1);
    assert_eq!(count_runs(&placed.store), 0);
    assert!(count_runs(&rig.restored) > 0);
}

#[tokio::test]
async fn backup_restore_start_replays_a_removal_through_an_old_move_fence() {
    let rig = session_retention_restore_fixture().await;
    let cut = "0123456789abcdef0123456789abcdef";
    let (reference, lineage): (String, String) = {
        let backup = rusqlite::Connection::open(&rig.restored).unwrap();
        let chat: (String, String) = backup
            .query_row(
                "SELECT session_ref, json_extract(record,'$.lineage') FROM harness_runner_session
             WHERE json_extract(record,'$.session')='runner-default'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        backup
            .execute(
                "INSERT INTO runner_move_cut VALUES (?1,'[]','prepared')",
                [cut],
            )
            .unwrap();
        backup
            .execute(
                "INSERT INTO runner_move_freeze VALUES (?1,?2,'runner-default','runner-default')",
                rusqlite::params![chat.0, cut],
            )
            .unwrap();
        // Older modules kept their move fences in the database itself. This one
        // must not prevent a newer journaled removal from being applied first.
        backup.execute_batch(
            "CREATE TRIGGER runner_move_block_restored_chat BEFORE UPDATE ON harness_runner_session
             WHEN EXISTS(SELECT 1 FROM runner_move_freeze WHERE session_ref=OLD.session_ref)
             BEGIN SELECT RAISE(ABORT,'session_moving'); END;",
        ).unwrap();
        chat
    };
    let descriptor = serde_json::from_value(retention_ack(&rig.live).storage.unwrap()).unwrap();
    let live = crate::removals::open(&descriptor).unwrap();
    live.remove(
        crate::removals::RUNNER_SESSION,
        crate::runner::retention::removal_ids(&reference, &lineage, 123, "policy_expired"),
        |_, _| Ok(()),
    )
    .unwrap();
    drop(live);
    // Place the backup and its marker so that normal startup, not scratch
    // installation, is the first reader to replay its removals.
    let path = rig.live.join("store.db");
    std::fs::copy(&rig.restored, &path).unwrap();
    let marker = super::backup_marker(&path, super::Source::Backup)
        .unwrap()
        .unwrap();
    let marker_path = rig
        .live
        .join(thalamus_high_water::restore_install::RESTORE_FROM_BACKUP);
    std::fs::write(&marker_path, marker).unwrap();

    let (store, _) = start_retention(&rig.live);
    assert!(!retained_names(&store)
        .iter()
        .any(|name| name == "runner-default"));
    assert!(!marker_path.exists());
    let counts = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM runner_move_cut WHERE cut_id=?1),
                (SELECT count(*) FROM harness_runner_run WHERE session_ref=?2)",
                rusqlite::params![cut, reference],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
        })
        .unwrap();
    assert_eq!(counts, (0, 0));
}

#[tokio::test]
async fn session_retention_legacy_open_refuses_unknown_backup_removal_without_erasing() {
    struct Legacy;
    impl cortexkit_store::RemovalsHandler for Legacy {
        fn replay(
            &self,
            tx: &rusqlite::Transaction<'_>,
            record: &cortexkit_store::RemovalRecord,
        ) -> rusqlite::Result<()> {
            match record.kind.as_str() {
                crate::removals::RUNNER_SESSION => {
                    crate::runner::replay_removal(tx, &record.ids, record.at_ms)
                }
                crate::removals::HEAD_BACKUP_STREAM => Ok(()),
                _ => Err(crate::removals::unsupported_kind(record)),
            }
        }
    }
    let rig = session_retention_restore_fixture().await;
    let (reference, lineage) = super::backup_exclusions(&rig.restored).unwrap().remove(0);
    let descriptor = serde_json::from_value(retention_ack(&rig.live).storage.unwrap()).unwrap();
    let db = crate::removals::open(&descriptor).unwrap();
    crate::runner::retention::remove_restored_session(&db, &reference, &lineage, 123).unwrap();
    assert_eq!(retained_names(&db).len(), 3);
    drop(db);
    let store_path = rig.live.join("store.db");
    std::fs::copy(&rig.restored, &store_path).unwrap();
    let result = cortexkit_store::open_sqlite_with_removals(
        &descriptor,
        cortexkit_store::SqliteOpenOptions::default(),
        &Legacy,
    );
    let Err(refusal) = result else {
        panic!("old handler opened a snapshot requiring unknown replay")
    };
    assert!(
        refusal
            .to_string()
            .contains("kind \"backup_restore_session\", which this build does not know"),
        "{refusal}"
    );
    assert_eq!(super::backup_exclusions(&store_path).unwrap().len(), 2);
}

/// The person is told how many chats come back, so one that the next start removes again
/// isn't among them.
#[test]
fn a_chat_that_asked_for_no_backup_does_not_count_as_coming_back() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    assert_eq!(super::count_chats(&conn, true).unwrap(), 0, "no table yet");
    conn.execute_batch("CREATE TABLE harness_runner_session (record TEXT)")
        .unwrap();
    let policy = |source: &str, backup: bool| serde_json::json!({"retention_policy": {"source": source, "policy": {"backup": backup}}});
    for record in [
        serde_json::json!({}),
        policy("starter", true),
        policy("starter", false),
        policy("default", false),
        serde_json::json!({"expired_at": 1}),
    ] {
        conn.execute(
            "INSERT INTO harness_runner_session VALUES (?1)",
            [record.to_string()],
        )
        .unwrap();
    }
    assert_eq!(super::count_chats(&conn, true).unwrap(), 3);
    assert_eq!(
        super::count_chats(&conn, false).unwrap(),
        4,
        "this computer's own store"
    );
}

/// Files of `dir` except lease files and internal undo folders, so they can be compared
/// across an interrupted placement and its `--undo`.
fn non_undo_files(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    snapshot(dir)
        .into_iter()
        .filter(|(path, _)| {
            !path.starts_with(thalamus_high_water::restore_install::UNDO_DIR)
                && !path.extension().is_some_and(|ext| ext == "lease")
        })
        .collect()
}

/// After a power cut during a restore into a caller's undo folder, a module start
/// holds without opening or creating the store, and `restore --undo <that folder>`
/// puts the files back whole (and can be called again).
#[test]
fn a_module_start_after_a_caller_undo_cut_holds_until_undo_puts_the_files_back() {
    let rig = rig();
    let caller_undo = rig._root.path().join("caller-undo");
    std::fs::create_dir(&caller_undo).unwrap();
    let before = non_undo_files(&rig.live);

    let backup = thalamus_high_water::restore_install::Backup {
        undo_dir: Some(caller_undo.clone()),
        ..Default::default()
    };
    let crashed = thalamus_high_water::restore_install::restore(
        &module(rig.live.clone()),
        &Request {
            scratch: rig.restored.clone(),
            into: rig.live.clone(),
        },
        &backup,
        &mut thalamus_high_water::restore_install::Seen::default(),
        Fault::CrashAfterRename(1),
        &thalamus_high_water::restore_install::progress::silent(),
        |_| Ok(None),
    );
    assert!(crashed.is_err(), "the injected cut must stop the restore");
    assert!(
        thalamus_high_water::restore_install::is_interrupted(&rig.live),
        "the cut exchange is interrupted"
    );
    assert!(caller_undo.join("PLACING").exists());
    assert!(
        caller_undo.join("store.db").exists(),
        "old store is in the caller folder"
    );
    assert!(
        !rig.live.join("store.db").exists(),
        "cut is between two renames"
    );
    let at_cut = non_undo_files(&rig.live);

    // A module start holds and neither puts files back nor creates an empty store.
    let error = crate::wire::open_ledger(&ack(&rig.live))
        .err()
        .expect("a module start after the cut must not open the store");
    let said = crate::wire::start_hold::start_sentence(&error);
    assert!(said.contains("stopped halfway"), "{said}");
    assert_eq!(non_undo_files(&rig.live), at_cut, "start changed files");

    // `restore --undo <caller folder>` puts the files back whole.
    let undo_args = [
        OsString::from("--undo"),
        caller_undo.as_os_str().to_os_string(),
        OsString::from("--into"),
        rig.live.as_os_str().to_os_string(),
    ];
    assert_eq!(super::run_restore(undo_args.clone()), 0);
    assert_eq!(non_undo_files(&rig.live), before, "files are back whole");
    assert!(!thalamus_high_water::restore_install::is_interrupted(
        &rig.live
    ));

    // Calling `--undo` again on the caller's folder answers `nothing` (exit 0) and
    // changes nothing.
    assert_eq!(super::run_restore(undo_args), 0);
    assert_eq!(non_undo_files(&rig.live), before);

    // And now the module starts on the store that was put back.
    let (store, ledger, _) = crate::wire::open_ledger(&ack(&rig.live)).unwrap();
    let handle = ledger.lock().unwrap().high_water().unwrap();
    handle.close().unwrap();
    drop(store);
}

/// The `formats` lookup used for `entries[].formats` names the exact numbers of
/// `stores.json` and `formats.json`.
#[test]
fn the_format_numbers_for_restore_match_the_release_manifest_files() {
    let stores: serde_json::Value =
        serde_json::from_str(include_str!("../../../scripts/release/stores.json")).unwrap();
    let formats: serde_json::Value =
        serde_json::from_str(include_str!("../../../scripts/release/formats.json")).unwrap();
    for table in [stores, formats] {
        for (name, number) in table.as_object().unwrap() {
            assert_eq!(
                super::readable_format(name),
                number.as_u64(),
                "format number of {name}"
            );
        }
    }
    assert_eq!(super::readable_format("unknown-format"), None);
}
