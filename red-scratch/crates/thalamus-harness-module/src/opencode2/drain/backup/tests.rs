use super::*;

fn identity() -> ProcessIdentity {
    ProcessIdentity {
        pid: std::process::id(),
        start: "old-server".into(),
        group: 0,
        #[cfg(unix)]
        uid: 0,
        #[cfg(windows)]
        uid: "S-1-5-21-1-2-3-1000".into(),
    }
}

#[test]
fn copy_receipt_preserves_original_database_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("opencode.db");
    let previous = dir.path().join("opencode.db.before-2.0.26");
    let output = dir.path().join("opencode.db.before-2.3.2");
    fs::write(&database, b"database before launch").unwrap();
    fs::write(&previous, b"older copy").unwrap();
    let key = Receipt {
        holder: identity(),
        executable: "new executable".into(),
    };
    preserve(&database, "2.3.2", &key).unwrap();
    assert!(!previous.exists());
    fs::write(&database, b"failed executable changed the database").unwrap();
    // A subsequent process has no in-memory state from the first copy.
    preserve(&database, "2.3.2", &key).unwrap();
    assert_eq!(fs::read(&output).unwrap(), b"database before launch");
    for path in [output, dir.path().join(RECEIPT)] {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        #[cfg(windows)]
        broca_owner_only::validate(&path).unwrap();
    }
}

/// A copy cut off by a stop leaves a folder that can hold a whole database. The next copy
/// deletes it, but never one of a copy that still runs, in this process or another.
#[test]
fn a_copy_deletes_the_folders_of_copies_that_were_cut_off() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("opencode.db");
    fs::write(&database, b"the database").unwrap();
    let folders = || {
        fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with(".opencode-db-copy-"))
            .collect::<Vec<_>>()
    };
    // What a module killed in the middle of its copy leaves: nothing removes the folder.
    let cut_off = |bytes: &[u8]| {
        let stage = std::mem::ManuallyDrop::new(Staging::new(dir.path()).unwrap());
        fs::write(stage.0.join("database"), bytes).unwrap();
        stage.0.clone()
    };
    let key = |executable: &str| Receipt {
        holder: identity(),
        executable: executable.into(),
    };
    let unfinished = cut_off(b"half of the data");
    assert_eq!(folders().len(), 1);

    let running = remove_cut_off_copies(dir.path()).unwrap();
    assert!(folders().is_empty(), "the unfinished copy stayed");
    let staging = cut_off(b"a copy that still runs");
    preserve(&database, "2.3.2", &key("second")).unwrap();
    assert!(staging.exists(), "a running copy's folder was deleted");
    assert!(!unfinished.exists());
    drop(running);

    preserve(&database, "2.3.3", &key("third")).unwrap();
    assert!(folders().is_empty(), "{:?}", folders());
    assert_eq!(
        fs::read(dir.path().join("opencode.db.before-2.3.3")).unwrap(),
        b"the database"
    );
}

#[test]
fn a_copy_includes_committed_rows_left_in_a_wal_at_server_exit() {
    use rusqlite::{config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, Connection};
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("opencode.db");
    let db = Connection::open(&database).unwrap();
    db.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE turns (body TEXT);",
    )
    .unwrap();
    db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .unwrap();
    db.execute("INSERT INTO turns VALUES ('last committed turn')", [])
        .unwrap();
    db.close().unwrap();
    assert!(
        fs::metadata(database.with_extension("db-wal"))
            .unwrap()
            .len()
            > 0
    );

    let key = Receipt {
        holder: identity(),
        executable: "new executable".into(),
    };
    preserve(&database, "2.3.2", &key).unwrap();
    let copy = Connection::open(dir.path().join("opencode.db.before-2.3.2")).unwrap();
    let body: String = copy
        .query_row("SELECT body FROM turns", [], |row| row.get(0))
        .unwrap();
    assert_eq!(body, "last committed turn");
}

#[cfg(unix)]
#[tokio::test]
async fn an_executable_change_cannot_launch_when_the_database_copy_fails() {
    use crate::opencode2::{held, launcher, Config};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let version = launcher::ACCEPTED[0];
    let plugin = root.join("plugin");
    let executable = root.join("new-opencode");
    let old_executable = root.join("old-opencode");
    fs::create_dir(&plugin).unwrap();
    fs::write(plugin.join("index.js"), "export const plugin = () => {};\n").unwrap();
    // Only the isolated version probe is allowed to run before the backup succeeds.
    let marker = root.join("started-serve");
    thalamus_harness::test_support::write_executable(&executable, format!("#!/bin/sh\nif [ \"$1\" = --version ]; then\n echo 'opencode v{version}'\nelse\n touch '{}'\nfi\n", marker.display()).as_bytes()).unwrap();
    fs::write(&old_executable, b"old executable").unwrap();
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let config = Config {
        executable,
        plugin,
        loader: None,
        providers: serde_json::json!({}),
        hosts: Default::default(),
        fork_tools: false,
        worker_server: false,
        drain_max_minutes: 10,
    };
    let host = Opencode2Host::new(ledger.clone(), config.clone(), root);
    let previous = Opencode2Host::new(
        ledger,
        Config {
            executable: old_executable,
            ..config
        },
        root,
    );
    let record = record::HolderRecord {
        version: record::RECORD_VERSION,
        host_id: held::HOST_ID.to_owned(),
        holder: record::HolderEntry {
            identity: identity(),
            exe_digest: "holder".into(),
            protocol: "unused".into(),
        },
        keeper: None,
        host: None,
        control_endpoint: String::new(),
        launch_digest: "old launch".into(),
        digest_algorithm: Some(digest::ALGORITHM.into()),
        relay_provisioned: false,
        plugin: Default::default(),
        highest_generation: 1,
        instance: None,
        pi: None,
        pin: PathBuf::new(),
        stopped: true,
        exit_reason: None,
        exit_status: None,
    };
    fs::create_dir_all(host.record_path().parent().unwrap()).unwrap();
    record::write_record(&host.record_path(), &record).unwrap();
    previous.record_launch_facts(&record).unwrap();
    let data = host.state_dir.join("data/opencode");
    fs::create_dir_all(&data).unwrap();
    fs::write(data.join("opencode.db"), b"old database").unwrap();
    let output = data.join(format!("{BACKUP_PREFIX}{version}"));
    // A directory is not replaceable by the staged backup file, even as root.
    fs::create_dir(&output).unwrap();
    let mut server = None;
    let refusal = host
        .launch(&mut server, 2)
        .await
        .err()
        .expect("launch must be refused");
    assert_eq!(refusal["error"], "host_unknown", "{refusal}");
    assert!(host
        .unknown()
        .unwrap()
        .contains("could not preserve OpenCode database"));
    assert!(!marker.exists());
    assert!(server.is_none());
    fs::remove_dir(output).unwrap();
    host.database_backup(&host.config)(version).unwrap();
    assert_eq!(
        fs::read(data.join(format!("{BACKUP_PREFIX}{version}"))).unwrap(),
        b"old database"
    );
}
