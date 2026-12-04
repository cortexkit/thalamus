//! Restore placement must not put an old store beneath hosts kept across a restart.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use subc_protocol::ModuleHelloAckBody;
use thalamus_harness::process_identity::{read_identity, ProcessIdentity};

use crate::MODULE_ID;
use thalamus_holder::record::{self, HolderRecord};

struct Rig {
    _root: tempfile::TempDir,
    live: PathBuf,
    restored: PathBuf,
}

fn rig() -> Rig {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join(MODULE_ID);
    std::fs::create_dir(&live).unwrap();
    let ack = ModuleHelloAckBody {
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
                    path: live.join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    let (store, ledger, _) = crate::wire::open_ledger(&ack).unwrap();
    super::migrate(store.clone()).unwrap();
    ledger
        .lock()
        .unwrap()
        .high_water()
        .unwrap()
        .close()
        .unwrap();
    drop(ledger);
    drop(store);
    let restored = root.path().join("restored.db");
    let source = rusqlite::Connection::open(live.join("store.db")).unwrap();
    let mut copy = rusqlite::Connection::open(&restored).unwrap();
    rusqlite::backup::Backup::new(&source, &mut copy)
        .unwrap()
        .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
        .unwrap();
    std::fs::write(live.join("operator-note"), b"keep every byte\0\xff").unwrap();
    Rig {
        _root: root,
        live,
        restored,
    }
}

fn args(rig: &Rig) -> [OsString; 3] {
    [
        rig.restored.clone().into_os_string(),
        "--into".into(),
        rig.live.clone().into_os_string(),
    ]
}

/// Include directories and every file's bytes, including the lease's epoch: a refused
/// holder check must not even acquire the lease or create an undo folder.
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
            } else {
                out.insert(relative, Some(std::fs::read(path).unwrap()));
            }
        }
    }
    out
}

fn identity() -> ProcessIdentity {
    read_identity(std::process::id()).unwrap().unwrap()
}

fn gone() -> ProcessIdentity {
    // A different start time proves that this recorded process no longer owns the
    // PID, without depending on an unused PID or signalling any process.
    let mut identity = identity();
    identity.start.push_str("-previous-process");
    identity
}

fn write_record(rig: &Rig, host: &str, live_role: Option<&str>) -> PathBuf {
    let dir = thalamus_holder::holders_dir(&rig.live);
    record::private_dir(&dir).unwrap();
    let for_role = |role| {
        if live_role == Some(role) {
            identity()
        } else {
            gone()
        }
    };
    let found: HolderRecord = serde_json::from_value(serde_json::json!({
        "version": record::RECORD_VERSION, "host_id": host,
        "holder": {"identity": for_role("holder"), "exe_digest": "image", "protocol": "thalamus-holder/1"},
        "keeper": {"identity": for_role("keeper"), "protocol": "keeper/1"},
        "host": {"identity": for_role("host"), "kind": "test"},
        "control_endpoint": "127.0.0.1:1", "pin": "pinned-image",
        "stopped": true, "exit_reason": "stopped",
    }))
    .unwrap();
    let path = record::record_path(&dir, host);
    record::write_record(&path, &found).unwrap();
    path
}

#[test]
fn a_live_holder_record_refuses_restore_without_changing_any_file() {
    let rig = rig();
    for (host, role) in [
        ("opencode2", "holder"),
        ("pi-demo", "host"),
        ("pi-keeper", "keeper"),
    ] {
        write_record(&rig, host, Some(role));
    }
    let before = snapshot(&rig.live);
    let refusal = super::holders::check(&rig.live).unwrap_err();
    assert_eq!(
        refusal.to_string(),
        "opencode2 (opencode2.json; holder not proven gone), pi-demo (pi-demo.json; host not proven gone), pi-keeper (pi-keeper.json; keeper not proven gone) may still be alive; stop the module with a terminal stop (ck module stop thalamus-harness), which ends its hosts, then run the restore again"
    );
    assert_eq!(super::run(args(&rig)), 1, "held hosts must refuse restore");
    assert_eq!(snapshot(&rig.live), before);
}

#[test]
fn a_holder_left_after_the_precheck_refuses_placement_under_the_lease() {
    use thalamus_high_water::restore_install::{self, Fault, Request};

    let rig = rig();
    super::holders::check(&rig.live).unwrap();
    // An intervening module can leave a host behind and release its writer lease.
    let descriptor = StorageDescriptor {
        module_id: MODULE_ID.into(),
        storage_namespace: "default".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: rig.live.join("store.db").display().to_string(),
        },
    };
    let lease = cortexkit_store::acquire_store_lease(&descriptor).unwrap();
    write_record(&rig, "late-host", Some("holder"));
    drop(lease);
    let before = snapshot(&rig.live);
    let result = restore_install::install_with_marker(
        &super::module(rig.live.clone()),
        &Request {
            scratch: rig.restored.clone(),
            into: rig.live.clone(),
        },
        Fault::None,
        |_| Ok(None),
    );
    let refusal = result.expect_err("the installer placed a store beneath the late holder");
    assert_eq!(refusal.code(), "hosts-may-be-alive");
    assert!(refusal.to_string().contains("late-host"));
    let after = snapshot(&rig.live);
    let leases = |mut files: BTreeMap<PathBuf, Option<Vec<u8>>>| {
        files.retain(|path, _| path.extension().is_some_and(|ext| ext == "lease"));
        files
    };
    assert_ne!(
        leases(before.clone()),
        leases(after.clone()),
        "the guard ran before lease acquisition"
    );
    let without_leases = |mut files: BTreeMap<PathBuf, Option<Vec<u8>>>| {
        files.retain(|path, _| path.extension().is_none_or(|ext| ext != "lease"));
        files
    };
    assert_eq!(without_leases(before), without_leases(after));
}

#[test]
fn holder_records_with_every_process_proven_gone_allow_restore() {
    let rig = rig();
    let path = write_record(&rig, "opencode2", None);
    write_record(&rig, "pi-demo", None);
    let before = std::fs::read(&path).unwrap();
    assert_eq!(super::run(args(&rig)), 0);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(rig.live.join("restore-undo").is_dir());
}

#[test]
fn an_unreadable_holder_record_refuses_restore_and_is_named() {
    let rig = rig();
    let path = write_record(&rig, "damaged", None);
    std::fs::write(&path, "not a record").unwrap();
    let before = snapshot(&rig.live);
    let refusal = super::holders::check(&rig.live).unwrap_err().to_string();
    assert!(
        refusal.contains("damaged.json (record unreadable:"),
        "{refusal}"
    );
    assert_eq!(super::run(args(&rig)), 1);
    assert_eq!(snapshot(&rig.live), before);
}

#[test]
fn a_holder_record_from_a_later_build_refuses_restore_and_is_named() {
    let rig = rig();
    let path = write_record(&rig, "pi-future", None);
    let mut found = record::read_record(&path).unwrap().unwrap();
    found.version = record::RECORD_VERSION + 1;
    record::write_record(&path, &found).unwrap();
    let before = snapshot(&rig.live);
    let refusal = super::holders::check(&rig.live).unwrap_err().to_string();
    assert!(
        refusal.contains("pi-future.json (record unreadable:"),
        "{refusal}"
    );
    assert_eq!(super::run(args(&rig)), 1);
    assert_eq!(snapshot(&rig.live), before);
}

#[test]
fn no_holders_folder_allows_restore() {
    let rig = rig();
    assert!(!thalamus_holder::holders_dir(&rig.live).exists());
    assert_eq!(super::run(args(&rig)), 0);
    assert!(rig.live.join("restore-undo").is_dir());
}

#[test]
fn help_and_unknown_flags_do_not_check_holders_or_change_files() {
    let rig = rig();
    write_record(&rig, "opencode2", Some("holder"));
    let before = snapshot(&rig.live);
    assert_eq!(
        super::run(args(&rig).into_iter().chain(["--help".into()])),
        0
    );
    assert_eq!(
        super::run(args(&rig).into_iter().chain(["--unknown".into()])),
        2
    );
    assert_eq!(snapshot(&rig.live), before);
}
