//! The gateway's restore placement against real stores in private temporary
//! directories: the gateway's own chains and identity, and its next boot detecting
//! the restore.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};
use thalamus_core::MidStore;
use thalamus_high_water::restore_install::{install, Fault, Refusal, Request};
use thalamus_high_water::{Deficit, HighWater, Raise, SIDECAR_FILE};
use thalamus_runner_core::high_water::TAGS;

use super::{migrate, module};

const MODULE_ID: &str = "thalamus";

/// The descriptor the daemon delivers for the gateway's store.
fn descriptor(dir: &Path) -> StorageDescriptor {
    StorageDescriptor {
        module_id: MODULE_ID.into(),
        storage_namespace: "default".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.join("store.db").to_string_lossy().into_owned(),
        },
    }
}

/// The gateway's boot: the MID store, then the high-water check against the sidecar.
fn boot(dir: &Path) -> (Arc<SqliteStore>, Arc<HighWater>) {
    let mids = MidStore::open(&descriptor(dir)).unwrap();
    let store = mids.shared_store();
    let handle = crate::high_water::open(store.clone(), &dir.join("store.db")).unwrap();
    (store, handle)
}

/// Hand out one tag number, counted on the tag clock in the same transaction.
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

/// A gateway data directory whose store has every chain applied, backed up after one
/// tag was handed out, then stopped cleanly after a second.
fn rig() -> Rig {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join("thalamus");
    std::fs::create_dir(&live).unwrap();
    let restored = root.path().join("restored.db");
    let (store, handle) = boot(&live);
    migrate(store.clone()).unwrap();
    hand_out_a_tag(&store, &handle);
    backup(&live, &restored);
    hand_out_a_tag(&store, &handle);
    handle.close().unwrap();
    drop((store, handle));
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
fn a_gateway_backup_is_placed_and_its_next_boot_detects_the_restore() {
    let rig = rig();
    let sidecar = std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap();
    let placed = install(
        &module(MODULE_ID, rig.live.clone()),
        &request(&rig),
        Fault::None,
    )
    .unwrap();
    assert_eq!(placed.moved, ["store.db"]);
    assert!(placed.undo.join("store.db").exists());
    for leftover in ["store.db-wal", "store.db-shm", "store.db-journal"] {
        assert!(!rig.live.join(leftover).exists(), "{leftover}");
    }
    assert_eq!(std::fs::read(rig.live.join(SIDECAR_FILE)).unwrap(), sidecar);

    let (_store, handle) = boot(&rig.live);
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
fn a_harness_store_is_refused_as_foreign() {
    let rig = rig();
    let other = rig.restored.with_file_name("harness.db");
    let conn = rusqlite::Connection::open(&other).unwrap();
    conn.execute_batch(
        "CREATE TABLE cortexkit_schema_version (namespace TEXT NOT NULL, version INTEGER NOT NULL, \
         applied_at_unix INTEGER NOT NULL, PRIMARY KEY (namespace, version));
         INSERT INTO cortexkit_schema_version VALUES ('harness_ledger', 5, 0);",
    )
    .unwrap();
    drop(conn);
    let before = snapshot(&rig.live);
    let refusal = install(
        &module(MODULE_ID, rig.live.clone()),
        &Request {
            scratch: other,
            into: rig.live.clone(),
        },
        Fault::None,
    )
    .unwrap_err();
    assert!(matches!(refusal, Refusal::ForeignStore(_)), "{refusal:?}");
    assert_eq!(snapshot(&rig.live), before);
}

#[test]
fn a_copy_newer_than_this_gateway_is_refused() {
    let rig = rig();
    let conn = rusqlite::Connection::open(&rig.restored).unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version VALUES ('mid', 99, 0)",
        [],
    )
    .unwrap();
    drop(conn);
    let before = snapshot(&rig.live);
    let refusal = install(
        &module(MODULE_ID, rig.live.clone()),
        &request(&rig),
        Fault::None,
    )
    .unwrap_err();
    assert!(
        matches!(&refusal, Refusal::NamespaceAhead { namespace, recorded: 99, .. } if namespace == "mid"),
        "{refusal:?}"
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

/// A backup placed where its old lease file does not exist, as on a new machine, must
/// boot and write. Its writer fence travels inside `store.db` and was raised by five
/// earlier boots; the fresh directory's lease starts below it.
#[test]
fn a_gateway_backup_placed_in_a_fresh_directory_boots_and_writes() {
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old-machine");
    std::fs::create_dir(&old).unwrap();
    for _ in 0..5 {
        let (store, handle) = boot(&old);
        hand_out_a_tag(&store, &handle);
        handle.close().unwrap();
    }
    let restored = root.path().join("restored.db");
    backup(&old, &restored);
    let fresh = root.path().join("new-machine");
    install(
        &module(MODULE_ID, fresh.clone()),
        &Request {
            scratch: restored,
            into: fresh.clone(),
        },
        Fault::None,
    )
    .unwrap();
    let (store, handle) = boot(&fresh);
    hand_out_a_tag(&store, &handle);
}
