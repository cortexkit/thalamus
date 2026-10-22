use super::*;
use std::{
    io::{BufRead, Write},
    process::{Child, Command, Stdio},
    time::Duration,
};

fn receiver() -> Fixture {
    let f = Fixture::new();
    f.database().execute_batch("DELETE FROM todo; DELETE FROM part; DELETE FROM message; DELETE FROM session; CREATE TABLE project(id TEXT PRIMARY KEY); INSERT INTO project VALUES ('proj');").unwrap();
    f
}

fn stage(source: &Fixture, target: &Fixture) -> Staged {
    let prepared = source.export();
    target.engine.stage(&prepared.segment, None).unwrap()
}

fn content(f: &Fixture) -> Vec<Record> {
    let snapshot = Snapshot::open(&f.config).unwrap();
    let root = snapshot.lookup(&f.reference).unwrap().unwrap();
    let mut result = vec![];
    snapshot
        .rows(&root, |table, key, row| {
            result.push(Record::Row {
                table: table.into(),
                key,
                hash: row_hash(&row),
                row,
            });
            Ok(())
        })
        .unwrap();
    result
}

#[tokio::test]
async fn closed_receiver_preflight_creates_no_companions_and_activation_succeeds() {
    let source = Fixture::new();
    let target = receiver();
    let closed = target.database();
    closed
        .query_row("SELECT COUNT(*) FROM session", [], |r| r.get::<_, i64>(0))
        .unwrap();
    closed
        .set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            false,
        )
        .unwrap();
    drop(closed);
    let staged = stage(&source, &target);
    let absent = || {
        for suffix in ["-wal", "-shm"] {
            assert!(!Path::new(&format!("{}{suffix}", target.config.database.display())).exists());
        }
    };
    absent();
    target.engine.diverged(&staged.cut).unwrap();
    absent();
    target.engine.activate(&staged).await.unwrap();
    assert_eq!(content(&source), content(&target));
}

#[tokio::test]
async fn stock_foreign_key_order_round_trip() {
    let source = Fixture::new();
    let db = source.database();
    session(&db, "aaa_child", Some("ses_root"), 0);
    db.execute_batch("INSERT INTO message VALUES ('child_msg','aaa_child',2,2,'{\"role\":\"user\"}'); INSERT INTO part VALUES ('child_part','child_msg','aaa_child',2,2,'{ \"type\":\"text\", \"text\":\"雪\" }'); INSERT INTO todo VALUES ('aaa_child','child todo','pending','low',0,2,2);").unwrap();
    drop(db);
    let target = receiver();
    target.database().execute_batch("CREATE TRIGGER parent_first BEFORE INSERT ON session WHEN NEW.parent_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM session WHERE id=NEW.parent_id) BEGIN SELECT RAISE(ABORT,'parent must exist first'); END; CREATE TRIGGER require_fk BEFORE INSERT ON session WHEN (SELECT foreign_keys FROM pragma_foreign_keys)=0 BEGIN SELECT RAISE(ABORT,'foreign keys must be enabled'); END;").unwrap();
    let staged = stage(&source, &target);
    target.engine.activate(&staged).await.unwrap();
    assert_eq!(content(&source), content(&target));
    let db = target.database();
    assert_eq!(
        db.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM session", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn missing_project_refuses_without_creating_rows() {
    let source = Fixture::new();
    let target = receiver();
    target
        .database()
        .execute("DELETE FROM project", [])
        .unwrap();
    let staged = stage(&source, &target);
    let error = target
        .engine
        .activate(&staged)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("open the project in OpenCode on this Mac once"),
        "{error}"
    );
    let db = target.database();
    assert_eq!(
        db.query_row("SELECT count(*) FROM project", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM session", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn database_holder_helper() {
    let Some(path) = std::env::var_os("OC_TEST_HOLD_DB") else {
        return;
    };
    let db = Connection::open(path).unwrap();
    assert_eq!(
        db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    // Opening the handle alone is lazy: read the database once to attach to WAL,
    // then hold an idle connection without starting a transaction or writing.
    db.query_row("SELECT count(*) FROM session", [], |r| r.get::<_, i64>(0))
        .unwrap();
    assert!(db.is_autocommit());
    println!("database open");
    std::io::stdout().flush().unwrap();
    let mut byte = [0];
    std::io::stdin().read_exact(&mut byte).unwrap_or(());
}

struct Holder(Child);
impl Holder {
    fn new(path: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "opencode_rows::tests::activation::database_holder_helper",
                "--nocapture",
            ])
            .env("OC_TEST_HOLD_DB", path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut reader = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        while !line.contains("database open") {
            assert!(
                reader.read_line(&mut line).unwrap() > 0,
                "holder exited before opening DB"
            );
        }
        Self(child)
    }
}
impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn open_writer_refuses_activation_without_writes() {
    let source = Fixture::new();
    let target = receiver();
    let staged = stage(&source, &target);
    let holder = Holder::new(&target.config.database);
    let error = target
        .engine
        .activate(&staged)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("receiver_busy"), "{error}");
    drop(holder);
    assert_eq!(
        target
            .database()
            .query_row("SELECT count(*) FROM session", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert!(target.engine.index(&target.reference).unwrap().is_none());
    assert_eq!(Staged::open(&staged.path).unwrap().cut, staged.cut);
    target.engine.activate(&staged).await.unwrap();
    assert_eq!(content(&source), content(&target));
}

#[test]
fn exclusive_activation_blocks_new_connection_write() {
    let source = Fixture::new();
    let target = receiver();
    let staged = stage(&source, &target);
    let mut observed = false;
    target
        .engine
        .install_checked(&staged, |conn| {
            assert!(!conn.is_autocommit());
            let path = target.config.database.clone();
            // The admission hook pauses installation while another thread tries
            // a real write through a newly opened connection.
            let error = std::thread::spawn(move || {
                let competing = Connection::open(path).unwrap();
                competing.busy_timeout(Duration::from_millis(100)).unwrap();
                competing
                    .execute("UPDATE project SET id=id", [])
                    .unwrap_err()
            })
            .join()
            .unwrap();
            assert_eq!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
            observed = true;
            Ok(())
        })
        .unwrap();
    assert!(observed, "installation must reach the admission hook");
    assert_eq!(content(&source), content(&target));
}

#[tokio::test]
async fn answering_server_refuses_activation() {
    let source = Fixture::new();
    let mut target = receiver();
    let staged = stage(&source, &target);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    target.config.server_url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        use tokio::io::AsyncWriteExt;
        let _ = socket
            .write_all(b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n")
            .await;
    });
    assert!(target
        .reopen()
        .activate(&staged)
        .await
        .unwrap_err()
        .to_string()
        .contains("receiver_busy"));
    task.await.unwrap();
    assert_eq!(
        target
            .database()
            .query_row("SELECT count(*) FROM session", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn commit_crash_helper() {
    let Ok(config) = std::env::var("OC_TEST_COMMIT_CONFIG") else {
        return;
    };
    let config: Config = serde_json::from_str(&config).unwrap();
    let path = std::env::var("OC_TEST_COMMIT_STORE").unwrap();
    let store = Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "thalamus-harness".into(),
            storage_namespace: "thalamus-harness".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite { path },
        })
        .unwrap(),
    );
    let engine = Engine::open(store, Some(config)).unwrap().unwrap();
    let staged = Staged::open(Path::new(&std::env::var("OC_TEST_COMMIT_STAGE").unwrap())).unwrap();
    engine.install(&staged).unwrap();
    std::process::exit(77);
}

#[tokio::test]
async fn crash_after_commit_retry_does_not_reinstall() {
    let source = Fixture::new();
    let target = receiver();
    let staged = stage(&source, &target);
    let Fixture {
        directory,
        config,
        store,
        engine,
        reference,
    } = target;
    drop(engine);
    drop(store);
    let path = directory.path().join("module.sqlite");
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "opencode_rows::tests::activation::commit_crash_helper",
            "--nocapture",
        ])
        .env(
            "OC_TEST_COMMIT_CONFIG",
            serde_json::to_string(&config).unwrap(),
        )
        .env("OC_TEST_COMMIT_STORE", &path)
        .env("OC_TEST_COMMIT_STAGE", &staged.path)
        // The helper is this test binary re-run on one test, so its own libtest
        // header and result lines would otherwise land in the parent's output and
        // break tools that parse libtest's summary.
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(77));
    let store = Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "thalamus-harness".into(),
            storage_namespace: "thalamus-harness".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_str().unwrap().into(),
            },
        })
        .unwrap(),
    );
    let engine = Engine::open(store.clone(), Some(config.clone()))
        .unwrap()
        .unwrap();
    let target = Fixture {
        directory,
        config,
        store,
        engine,
        reference,
    };
    assert!(target.engine.index(&target.reference).unwrap().is_none());
    target.database().execute_batch("CREATE TRIGGER no_reinstall BEFORE DELETE ON session BEGIN SELECT RAISE(ABORT,'must not reinstall'); END;").unwrap();
    target.reopen().activate(&staged).await.unwrap();
    assert_eq!(content(&source), content(&target));
    assert_eq!(
        target
            .engine
            .index(&target.reference)
            .unwrap()
            .unwrap()
            .cut_id,
        staged.cut.cut_id
    );
}

#[tokio::test]
async fn stock_activation_never_touches_private_lease_table() {
    let source = Fixture::new();
    let target = receiver();
    let staged = stage(&source, &target);
    // Stock OpenCode has no session_run_lease table. Even if a customized build
    // adds one, activation must not inspect or change that runtime-only state.
    target.engine.activate(&staged).await.unwrap();
    target.database().execute_batch("CREATE TABLE session_run_lease(session_id TEXT PRIMARY KEY, active INTEGER); INSERT INTO session_run_lease VALUES ('sentinel',1); CREATE TRIGGER lease_delete BEFORE DELETE ON session_run_lease BEGIN SELECT RAISE(ABORT,'private lease touched'); END; CREATE TRIGGER lease_update BEFORE UPDATE ON session_run_lease BEGIN SELECT RAISE(ABORT,'private lease touched'); END;").unwrap();
    target.engine.activate(&staged).await.unwrap();
    assert_eq!(
        target
            .database()
            .query_row(
                "SELECT active FROM session_run_lease WHERE session_id='sentinel'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn activation_rechecks_advanced_rows_inside_exclusive_transaction() {
    let source = Fixture::new();
    let target = receiver();
    let first = source.export();
    let fold = target.engine.stage(&first.segment, None).unwrap();
    source.engine.commit(&first.token).unwrap();
    target.engine.activate(&fold).await.unwrap();
    source
        .database()
        .execute("UPDATE part SET data='source edit' WHERE id='part_a'", [])
        .unwrap();
    let next = source.export();
    let staged = target.engine.stage(&next.segment, Some(&fold)).unwrap();
    assert_eq!(
        target.engine.diverged(&staged.cut).unwrap(),
        Diverged::AtCut
    );
    let observed = target
        .engine
        .install_checked(&staged, |conn| {
            assert!(
                !conn.is_autocommit(),
                "activation must already hold BEGIN EXCLUSIVE"
            );
            assert_eq!(
                conn.transaction_state(None)?,
                rusqlite::TransactionState::Write,
                "activation must begin a write transaction before re-verifying"
            );
            let competing = Connection::open(&target.config.database)?;
            competing.busy_timeout(std::time::Duration::ZERO)?;
            assert!(
                competing.execute_batch("BEGIN IMMEDIATE").is_err(),
                "exclusive activation must exclude a competing writer"
            );
            Err("admission observed".into())
        })
        .unwrap_err()
        .to_string();
    assert_eq!(observed, "admission observed");
    target
        .database()
        .execute("UPDATE part SET data='receiver fork' WHERE id='part_z'", [])
        .unwrap();
    let error = target
        .engine
        .activate(&staged)
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(error, "local_advanced");
    assert_eq!(
        target
            .database()
            .query_row("SELECT data FROM part WHERE id='part_z'", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "receiver fork"
    );
}

#[tokio::test]
async fn native_staging_is_removed_after_success_and_failure() {
    let source = Fixture::new();
    let target = receiver();
    let staged = stage(&source, &target);
    let scratch_files = || {
        std::fs::read_dir(target.directory.path())
            .unwrap()
            .filter_map(|entry| {
                let path = entry.unwrap().path();
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .ends_with(".native.db")
                    .then_some(path)
            })
            .collect::<Vec<_>>()
    };
    target.database().execute_batch("CREATE TRIGGER reject_part BEFORE INSERT ON part BEGIN SELECT RAISE(ABORT,'injected insert failure'); END;").unwrap();
    assert!(target
        .engine
        .activate(&staged)
        .await
        .unwrap_err()
        .to_string()
        .contains("injected insert failure"));
    assert!(
        scratch_files().is_empty(),
        "failed activation leaked native staging"
    );
    target
        .database()
        .execute_batch("DROP TRIGGER reject_part")
        .unwrap();
    target.engine.activate(&staged).await.unwrap();
    assert!(
        scratch_files().is_empty(),
        "successful activation leaked native staging"
    );
    assert_eq!(content(&source), content(&target));
}

#[tokio::test]
async fn failed_install_rolls_back_and_archive_is_cleared_on_retry() {
    let source = Fixture::new();
    source
        .database()
        .execute("UPDATE session SET time_archived=1234", [])
        .unwrap();
    let target = receiver();
    let staged = stage(&source, &target);
    target.database().execute_batch("CREATE TRIGGER reject_part BEFORE INSERT ON part BEGIN SELECT RAISE(ABORT,'injected insert failure'); END;").unwrap();
    assert!(target
        .engine
        .activate(&staged)
        .await
        .unwrap_err()
        .to_string()
        .contains("injected insert failure"));
    assert!(target.engine.index(&target.reference).unwrap().is_none());
    let db = target.database();
    assert_eq!(
        db.query_row("SELECT count(*) FROM session", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    db.execute_batch("DROP TRIGGER reject_part").unwrap();
    drop(db);
    target.engine.activate(&staged).await.unwrap();
    target.engine.activate(&staged).await.unwrap();
    assert_eq!(
        target
            .database()
            .query_row("SELECT time_archived FROM session", [], |r| r
                .get::<_, Option<i64>>(0))
            .unwrap(),
        None
    );
}

/// Activation records the cut in the store, then its hashes in the scan cache.
/// After a crash between the two the receiver refuses to prepare from that cut,
/// and repeating the activation writes only the hashes.
#[tokio::test]
async fn activation_interrupted_after_the_store_is_finished_by_retry() {
    let source = Fixture::new();
    let target = receiver();
    let staged = stage(&source, &target);
    crate::opencode_rows::scan_file::crash_at("activation_store_committed");
    let error = target.engine.activate(&staged).await.unwrap_err();
    assert!(error.to_string().contains("simulated crash"), "{error}");
    assert_eq!(
        target
            .engine
            .index(&target.reference)
            .unwrap()
            .unwrap()
            .cut_id,
        staged.cut.cut_id
    );
    let tag = || {
        target
            .store
            .with_conn(|c| {
                c.query_row(
                    "SELECT cut_id FROM scan.oc_rows_hash_cut WHERE ref=?1",
                    [&target.reference],
                    |r| r.get::<_, String>(0),
                )
                .optional()
            })
            .unwrap()
    };
    assert_eq!(tag(), None, "the cache ran ahead of the crash");
    let refused = target
        .engine
        .prepare(
            &target.reference,
            &target.directory.path().join("refused.rows"),
        )
        .unwrap_err();
    assert!(
        refused.to_string().contains("backup_baseline_missing"),
        "{refused}"
    );
    target.engine.activate(&staged).await.unwrap();
    assert_eq!(tag().as_deref(), Some(staged.cut.cut_id.as_str()));
    assert_eq!(content(&source), content(&target));
    assert!(records(&target.export().segment).is_empty());
}
