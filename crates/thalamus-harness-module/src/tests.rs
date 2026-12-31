use crate::{health::Health, management::SharedLedger, wire, MODULE_ID};
use cortexkit_store::{Migration, SqliteStore};
use std::{path::Path, sync::Arc, time::Duration};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use thalamus_harness::ledger::*;
#[path = "../tests/support/loader_versions.rs"]
pub(crate) mod loader_versions;
pub(crate) mod model_failure;
pub(crate) mod read_tool;
pub(crate) mod say_live;
pub(crate) use thalamus_harness_runner::tests::{
    absolute_path, ack, assert_private_file, await_lease, module_data_dir, payer_refusal,
    process_cpu_us, scratch, symlink_dir,
};
#[cfg(feature = "test-support")]
pub(crate) mod tool_media_refs;

/// The chat's head says why its last turn ended as the turn's own status does, for a list of
/// chats that reads nothing else. With `THALAMUS_RECORD_REFUSALS` naming a folder, relative to
/// the repository's root, a test with a real program also writes both answers down, after a
/// reply that the provider's safety rules blocked. Readers of that ending replay the files.
pub(crate) async fn record_refusal(
    harness: &str,
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    status: &serde_json::Value,
) {
    let head = crate::pi_head::open::tests::call_as(
        runner,
        binding,
        "session.head",
        serde_json::json!({}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.head refused: {refusal:?}"));
    assert_eq!(head["last_run_state"]["state"], "error", "{head}");
    assert_eq!(
        head["last_run_causes"], status["error"]["detail"]["causes"],
        "{head}"
    );
    let Some(folder) = std::env::var_os("THALAMUS_RECORD_REFUSALS") else {
        return;
    };
    let folder = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(folder);
    std::fs::create_dir_all(&folder).unwrap();
    for (method, reply) in [("run-status", status), ("session-head", &head)] {
        let text = serde_json::to_string_pretty(reply).unwrap() + "\n";
        std::fs::write(folder.join(format!("{harness}.{method}.reply.json")), text).unwrap();
    }
}

pub(crate) fn open(path: &Path) -> (Arc<SqliteStore>, SharedLedger) {
    let (store, ledger, _) = wire::open_ledger(&ack(path)).unwrap();
    (store, ledger)
}

#[test]
fn bundled_store_sqlite_includes_the_wal_reset_fix() {
    let root = scratch::scratch("sqlite-version");
    let path = root.join("store.db");
    let descriptor = serde_json::from_value(ack(&path).storage.unwrap()).unwrap();
    let store = cortexkit_store::open_sqlite(&descriptor).unwrap();
    let version: String = store
        .with_read(|conn| conn.query_row("SELECT sqlite_version()", [], |row| row.get(0)))
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(root).unwrap();

    let components: Vec<u32> = version
        .split('.')
        .map(|part| part.parse().unwrap())
        .collect();
    assert!(
        components.as_slice() >= &[3, 51, 3],
        "SQLite {version} predates the WAL-reset fix in 3.51.3"
    );
}

/// [`open`], for a store an instance in this process has just let go: its store lease is
/// waited for first ([`await_lease`]).
pub(crate) fn open_once_let_go(path: &Path, within: Duration) -> (Arc<SqliteStore>, SharedLedger) {
    await_lease(path, within);
    open(path)
}

/// `--migration-chains` reports exactly the chains a start records. A fresh store
/// is opened the way a start opens it (the ledger, then session events, the runner and
/// its compaction), and the store must then hold the same namespaces at the same
/// versions, no more and no fewer. The deploy check compares only the reported chains,
/// so a chain a start applies without reporting it, inline ones included, would move
/// past a rollback binary unseen.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_start_records_exactly_the_reported_chains() {
    let root = scratch::scratch("full-start-chains");
    let (store, ledger, data_root) = wire::open_ledger(&ack(&root.join("store.db"))).unwrap();
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let opened = wire::open_runner(
        &store,
        &ledger,
        &data_root,
        high_water,
        &Arc::new(Health::default()),
        &root.join("subc.json"),
        None,
        &Default::default(),
        &crate::module_secrets::Secrets::stand_in(),
        &crate::config::tests::at(&data_root),
        &crate::harness_programs::Programs::stand_in(&data_root),
        Default::default(),
    )
    .unwrap();
    let recorded: std::collections::BTreeMap<String, u32> = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap();
    let mut reported: std::collections::BTreeMap<String, u32> =
        serde_json::from_str(&crate::cli::migration_chains()).unwrap();
    assert_eq!(reported.remove("thalamus-personal-tasks"), Some(1));
    assert_eq!(reported.remove("thalamus-personal-notices"), Some(1));
    assert_eq!(recorded, reported);
    drop(opened);
    let _ = std::fs::remove_dir_all(&root);
}

/// The release manifest names each database with a number. When a person takes an update back,
/// the installer compares it with the older release's. If they are equal, the older program goes
/// on with the database as it is. If not, the installer puts the copy from before the update
/// back: chats begun since are missing then, and a message that waited in the copy goes out a
/// second time.
///
/// So the number rises only with a store that an older program can't open: one in which a chain
/// that it knows has a version that it doesn't know. A new chain at its first version is no
/// reason, because a program leaves the chains alone that it doesn't know.
#[test]
fn the_release_names_a_new_store_number_only_when_an_older_program_cannot_open_it() {
    let named: serde_json::Value =
        serde_json::from_str(include_str!("../../../scripts/release/stores.json")).unwrap();
    assert_eq!(
        named,
        serde_json::json!({
            "store.db": crate::cli::store_number(),
            "payer/payer.db": crate::payer::store::schema_number(),
            "personal/personal.db": crate::personal::STORE_NUMBER,
        }),
        "correct the numbers in scripts/release/stores.json"
    );
}

/// The release manifest also names the newest sealed session format this program reads. The
/// library writes the lowest one that the files on a computer need into `format-floor.json`,
/// and the installer's undo refuses a release that doesn't name at least that.
#[test]
fn the_release_names_the_sealed_session_format_it_reads() {
    use thalamus_harness_archive::{SESSIONS_FORMAT, SESSIONS_FORMAT_NAME};
    let named: serde_json::Value =
        serde_json::from_str(include_str!("../../../scripts/release/formats.json")).unwrap();
    assert_eq!(
        named,
        serde_json::json!({ SESSIONS_FORMAT_NAME: SESSIONS_FORMAT }),
        "raise the number in scripts/release/formats.json"
    );
}

/// The schema a full start gives a store, as `(type, name, sql)` of every object the
/// module's migrations create, sorted.
pub(crate) fn started_schema(path: &Path) -> Vec<(String, String, String)> {
    let (store, ledger, data_root) = wire::open_ledger(&ack(path)).unwrap();
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let opened = wire::open_runner(
        &store,
        &ledger,
        &data_root,
        high_water,
        &Arc::new(Health::default()),
        &path.with_file_name("subc.json"),
        None,
        &Default::default(),
        &crate::module_secrets::Secrets::stand_in(),
        &crate::config::tests::at(&data_root),
        &crate::harness_programs::Programs::stand_in(&data_root),
        Default::default(),
    )
    .unwrap();
    let schema = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL \
                 AND name NOT LIKE 'sqlite_%' ORDER BY type, name",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect()
        })
        .unwrap();
    drop(opened);
    schema
}

/// The committed baseline: the tables, indexes and rows (the recorded migration
/// versions and the rows migrations seed) a fresh store had when the file was written,
/// as SQL that recreates them.
pub(crate) const SCHEMA_BASELINE: &str = "test-vectors/store-schema-baseline.sql";
/// The same, of the first public version: every table in it is on people's computers.
const RELEASED_SCHEMA: &str = "test-vectors/store-schema-0.1.0.sql";

#[test]
fn a_deleted_row_leaves_no_readable_text_in_the_upgraded_first_release_store() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(include_str!("../test-vectors/store-schema-0.1.0.sql"))
        .unwrap();
    let secret = b"sample text that must not survive the deletion";
    let found = || {
        std::fs::read(&path)
            .unwrap()
            .windows(secret.len())
            .any(|bytes| bytes == secret)
    };
    let (writer, ledger, _) = wire::open_ledger(&ack(&path)).unwrap();
    writer
        .with_conn_fenced(|db| {
            db.execute_batch(
                "CREATE TABLE wipe_probe(id INTEGER PRIMARY KEY, body TEXT);
                         INSERT INTO wipe_probe VALUES (1, 'a neighboring row that stays');",
            )?;
            db.execute(
                "INSERT INTO wipe_probe VALUES (2, ?1)",
                [std::str::from_utf8(secret).unwrap()],
            )
        })
        .unwrap();
    writer
        .with_conn(|db| db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)"))
        .unwrap();
    assert!(
        found(),
        "the probe text must have reached the database file"
    );
    writer
        .with_conn_fenced(|db| db.execute("DELETE FROM wipe_probe WHERE id = 2", []))
        .unwrap();
    drop(ledger);
    drop(writer);
    assert!(
        !found(),
        "deleted text remains readable in the database file"
    );
}

/// A store never reruns a migration version it recorded, so an edit to a version that
/// has already shipped reaches only stores created after it: every store created
/// before keeps the old schema, and a query relying on the edit fails there. (Three
/// indexes added to the window storage's first version that way left an older store
/// without them, and every pass over its sessions failed with "no such index".) This
/// starts a store recreated from the committed baseline and a fresh one, and requires
/// the same schema from both. A new migration reaches both; an edit to a shipped one
/// reaches only the fresh store, and fails here: add a new version, or a namespace of
/// its own, instead. To move the baseline on deliberately, run this test with
/// `THALAMUS_WRITE_SCHEMA_BASELINE=1`, which rewrites the file from a fresh start.
#[tokio::test]
async fn a_store_from_the_schema_baseline_starts_into_the_fresh_schema() {
    let root = scratch::scratch("schema-baseline");
    let fresh_path = root.join("fresh").join("store.db");
    std::fs::create_dir_all(fresh_path.parent().unwrap()).unwrap();
    let fresh = started_schema(&fresh_path);
    let baseline = Path::new(env!("CARGO_MANIFEST_DIR")).join(SCHEMA_BASELINE);
    if std::env::var_os("THALAMUS_WRITE_SCHEMA_BASELINE").is_some() {
        let conn = rusqlite::Connection::open(&fresh_path).unwrap();
        let mut sql = String::from(
            "-- Written by a_store_from_the_schema_baseline_starts_into_the_fresh_schema.\n\
             -- Regenerate only to move the baseline on deliberately; never edit it.\n",
        );
        let objects: Vec<String> = conn
            .prepare(
                "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' \
                 AND name NOT IN ('cortexkit_owner', 'cortexkit_fence') ORDER BY rowid",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for object in objects {
            sql.push_str(&object);
            sql.push_str(";\n");
        }
        // A fresh store's rows are the ones its migrations seed; a store recreated
        // without them is not one a build ever opened.
        let tables: Vec<String> = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' \
                 AND name NOT IN ('cortexkit_owner', 'cortexkit_fence') ORDER BY rowid",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for table in tables {
            let columns: Vec<String> = conn
                .prepare(&format!(
                    "SELECT name FROM pragma_table_info('{table}') ORDER BY cid"
                ))
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            let values = columns
                .iter()
                .map(|column| format!("quote(\"{column}\")"))
                .collect::<Vec<_>>()
                .join(" || ',' || ");
            let rows: Vec<String> = conn
                .prepare(&format!("SELECT {values} FROM \"{table}\""))
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            for row in rows {
                sql.push_str(&format!("INSERT INTO \"{table}\" VALUES ({row});\n"));
            }
        }
        std::fs::write(&baseline, sql).unwrap();
        return;
    }
    let released = Path::new(env!("CARGO_MANIFEST_DIR")).join(RELEASED_SCHEMA);
    for baseline in [&baseline, &released] {
        starts_into(&root, &fresh, baseline);
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Require that a store recreated from `baseline` starts into the schema `fresh`.
fn starts_into(root: &Path, fresh: &[(String, String, String)], baseline: &Path) {
    let name = baseline.file_stem().unwrap();
    let old_path = root.join(name).join("store.db");
    std::fs::create_dir_all(old_path.parent().unwrap()).unwrap();
    rusqlite::Connection::open(&old_path)
        .unwrap()
        .execute_batch(&std::fs::read_to_string(baseline).unwrap())
        .unwrap();
    // The squash-point dump predates the three new records. Treat version 1 as
    // already applied, so a change to this shipped DDL reaches only the fresh store.
    rusqlite::Connection::open(&old_path)
        .unwrap()
        .execute_batch(
            "INSERT OR IGNORE INTO cortexkit_schema_version VALUES
                ('thalamus', 1, 0), ('thalamus_ledger', 1, 0), ('thalamus_high_water', 1, 0);",
        )
        .unwrap();
    let started = started_schema(&old_path);
    let missing: Vec<_> = fresh.iter().filter(|o| !started.contains(o)).collect();
    let extra: Vec<_> = started.iter().filter(|o| !fresh.contains(o)).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "a store from {name:?} starts into a different schema than a fresh one, so a \
         shipped migration was edited: add a new version instead.\n\
         only in a fresh store: {missing:#?}\nonly in the baseline's: {extra:#?}"
    );
}

#[test]
fn daemon_descriptor_is_required_owned_and_leased() {
    let dir = scratch::scratch("descriptor");
    let path = dir.join("store.db");
    let mut missing = ack(&path);
    missing.storage = None;
    assert!(wire::open_ledger(&missing).is_err());
    missing.storage = Some(serde_json::json!({"path":"not-a-descriptor"}));
    assert!(wire::open_ledger(&missing).is_err());
    missing = ack(&path);
    missing.storage.as_mut().unwrap()["module_id"] = serde_json::json!("thalamus");
    assert!(wire::open_ledger(&missing).is_err());
    assert!(!path.exists(), "invalid descriptors must not open a store");
    let (_store, _ledger) = open(&path);
    assert!(
        wire::open_ledger(&ack(&path)).is_err(),
        "a second writer cannot share the lease"
    );
}

#[test]
fn schema_ahead_is_refused_without_opening_ledger() {
    let path = scratch::scratch("schema-ahead").join("store.db");
    {
        let (store, _ledger) = open(&path);
        store
            .migrate(
                HARNESS_LEDGER_NAMESPACE,
                &[Migration {
                    version: 2,
                    statements: "SELECT 1;",
                }],
            )
            .unwrap();
    }
    let error = wire::open_ledger(&ack(&path))
        .err()
        .expect("schema-ahead store was admitted")
        .to_string();
    // The start's compatibility preflight reads the chain versions before the ledger
    // opens, so the refusal names the chain and both versions in its words.
    assert!(
        error.contains("thalamus_ledger")
            && error.contains("version 2")
            && error.contains("up to 1"),
        "{error}"
    );
}

fn frame(channel: u16, corr: u64, body: serde_json::Value) -> Frame {
    Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        channel,
        if channel == 0 { 0 } else { 7 },
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn hello_announces_independent_identity_health_and_storage() {
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let task = tokio::spawn(async move { wire::handshake(&mut module, None).await });
    let hello = read_frame(&mut daemon).await.unwrap().unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    assert_eq!(hello.header.channel, 0);
    let body: subc_protocol::ModuleHelloBody = serde_json::from_slice(&hello.body).unwrap();
    assert_eq!(body.manifest.module_id, MODULE_ID);
    assert_eq!(
        body.control_ops.unwrap(),
        ["health.check", "config.schema", "config.review"]
    );
    assert!(body.manifest.bindings.unwrap().storage.owns_schema);
    assert!(body.launch_nonce.is_none());
    let ack = ack(&scratch::scratch("hello").join("store.db"));
    write_frame(
        &mut daemon,
        &Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(task.await.unwrap().unwrap().storage, ack.storage);
}

#[tokio::test(start_paused = true)]
async fn hello_timeout_and_rejection_are_bounded() {
    let (mut module, _daemon) = tokio::io::duplex(16_384);
    assert!(wire::handshake(&mut module, None)
        .await
        .unwrap_err()
        .to_string()
        .contains("timed out"));
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let task = tokio::spawn(async move { wire::handshake(&mut module, None).await });
    read_frame(&mut daemon).await.unwrap().unwrap();
    write_frame(
        &mut daemon,
        &Frame::build(
            FrameType::Error,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            br#"{"code":"unauthorized","message":"bad nonce"}"#.to_vec(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert!(task
        .await
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("unauthorized"));
}

#[tokio::test]
async fn exits_successfully_on_daemon_eof() {
    let (mut module, daemon) = tokio::io::duplex(16_384);
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    drop(daemon);
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        wire::serve(&mut module, &tx, Arc::new(Health::default())),
    )
    .await
    .expect("daemon EOF did not stop control loop");
    assert!(
        result.is_ok(),
        "daemon EOF must be a successful exit: {result:?}"
    );
}

#[tokio::test]
async fn control_answers_health_and_route_requests_with_their_own_correlation() {
    let path = scratch::scratch("responsive").join("store.db");
    let (store, _ledger) = open(&path);
    let health = Arc::new(Health::default());
    health.storage(None);
    health.connected(true);
    health.watch_lease(&store);
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let control = tokio::spawn(async move { wire::serve(&mut module, &tx, health).await });
    for (corr, body) in [
        (2, serde_json::json!({"op":"health.check"})),
        (3, serde_json::json!({"op":"unknown"})),
        (4, serde_json::json!({"op":"health.check"})),
    ] {
        write_frame(&mut daemon, &frame(0, corr, body))
            .await
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.header.corr, corr);
        assert_eq!(
            response.header.ty,
            if corr == 3 {
                FrameType::Error
            } else {
                FrameType::Response
            }
        );
        if corr != 3 {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["status"],
                "ok"
            );
        }
    }
    // Route requests answer on their own channel, epoch and correlation: `events_get`
    // with no publisher, and `role.describe` with no runner surface.
    for (corr, body, code) in [
        (
            5,
            serde_json::json!({"method":"events_get","params":{}}),
            None,
        ),
        (
            6,
            serde_json::json!({"method":"role.describe","params":{}}),
            Some("transient"),
        ),
    ] {
        write_frame(&mut daemon, &frame(2, corr, body))
            .await
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.header.epoch, 7);
        assert_eq!(response.header.channel, 2);
        assert_eq!(response.header.corr, corr);
        assert_eq!(response.header.ty, FrameType::Error);
        if let Some(code) = code {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["code"],
                code
            );
        }
    }
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
}

/// A runner operation is routed by its method at any size the transport carries. A
/// ~100 KB `session.send` (Magic Context's historian sends are larger than 64 KiB)
/// reaches the runner surface, here unwired, rather than the management parser and its
/// 64 KiB cap; a frame exactly at the llm-runner contract's 4,194,304-byte limit is
/// still a runner request; one byte over it gets the runner's own refusal naming the
/// size and the limit. A management request keeps the 64 KiB cap.
#[tokio::test]
async fn runner_requests_are_routed_by_method_up_to_the_contract_frame_limit() {
    let (mut module, mut daemon) = tokio::io::duplex(1 << 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let control =
        tokio::spawn(
            async move { wire::serve(&mut module, &tx, Arc::new(Health::default())).await },
        );
    let send = |prompt: usize| serde_json::json!({"method":"session.send","params":{"prompt":"x".repeat(prompt),"send_id":"s"}});
    // The prompt length that makes the whole frame, header included, exactly the limit.
    let base = serde_json::to_vec(&send(0)).unwrap().len();
    let at_limit = wire::RUNNER_FRAME_LIMIT - subc_protocol::HEADER_LEN - base;
    let cases = [
        (1, send(100_000)),
        (
            2,
            serde_json::json!({"method":"harness.describe","params":{"pad":"x".repeat(100_000)}}),
        ),
        (3, send(at_limit)),
        (4, send(at_limit + 1)),
    ];
    let mut answers = Vec::new();
    for (corr, body) in cases {
        let request = frame(2, corr, body);
        let length = request.body.len() + subc_protocol::HEADER_LEN;
        write_frame(&mut daemon, &request).await.unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.header.corr, corr);
        assert_eq!(response.header.ty, FrameType::Error);
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        answers.push((length, body));
    }
    let unwired = |body: &serde_json::Value| {
        body["code"] == "transient" && body["message"] == "the llm-runner surface is not available"
    };
    assert!(unwired(&answers[0].1), "{}", answers[0].1);
    assert_eq!(answers[1].1["code"], "invalid_request");
    assert_eq!(answers[1].1["message"], "request exceeds 64 KiB");
    assert_eq!(answers[2].0, wire::RUNNER_FRAME_LIMIT);
    assert!(unwired(&answers[2].1), "{}", answers[2].1);
    assert_eq!(answers[3].0, 4_194_305);
    assert_eq!(
        answers[3].1,
        serde_json::json!({
            "code": "invalid_params",
            "message": "the request exceeds the transport frame limit",
            "detail": {"field": "request", "bytes": 4_194_305, "limit": 4_194_304},
        })
    );
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
}

/// HELLO declares the harnesses that follow routing's account choice, OpenCode 2
/// first as the default. It advertises build capabilities, not the live model lists.
#[test]
fn manifest_declares_this_runner_to_routing() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    let slot = &manifest["role_declarations"][cortexkit_role_routing::ROLE_DECLARATIONS_KEY];
    let starts_sessions = serde_json::json!({
        "starts_sessions": true,
        "capabilities": ["plans", "fork_answer", "submit_tool", "final_text", "output_cap", "one_off"],
    });
    assert_eq!(
        *slot,
        serde_json::json!({"runner": {
            "follows_account_choice": true,
            "starts_sessions": true,
            "harnesses": ["opencode2", "pi", "claude-code", "antigravity"],
            "default_harness": "opencode2",
            "harness_limits": {
                "opencode2": starts_sessions,
                "claude-code": starts_sessions,
                "antigravity": starts_sessions,
                "pi": {
                    "starts_sessions": cfg!(any(unix, windows)),
                    "capabilities": pi_routing_capabilities(),
                },
            },
        }})
    );
}

fn pi_routing_capabilities() -> Vec<&'static str> {
    let mut expected = vec![
        "plans",
        "fork_answer",
        "submit_tool",
        "final_text",
        "output_cap",
    ];
    // A one-off task starts a tool-free session, which needs a platform Pi starts on.
    if cfg!(any(unix, windows)) {
        expected.push("one_off");
    }
    expected
}

/// A Pi-only manifest keeps Pi as the default and advertises its start support.
#[test]
fn the_manifest_covers_pi_heads_routing() {
    let manifest =
        serde_json::to_value(crate::wire::manifest_with_harnesses(None, &["pi"])).unwrap();
    let runner =
        &manifest["role_declarations"][cortexkit_role_routing::ROLE_DECLARATIONS_KEY]["runner"];
    assert_eq!(runner["starts_sessions"], cfg!(any(unix, windows)));
    assert_eq!(
        runner["harness_limits"]["pi"]["starts_sessions"],
        cfg!(any(unix, windows))
    );
    assert_eq!(runner["harnesses"], serde_json::json!(["pi"]));
    assert_eq!(runner["default_harness"], "pi");
}

/// A fixture process that lives without reading its input or contacting a remote host.
pub(crate) fn sleeper_spec(seconds: u32) -> thalamus_holder::LaunchSpec {
    #[cfg(unix)]
    let (program, args, env) = (
        "/bin/sleep".into(),
        vec![seconds.to_string()],
        [("PATH".into(), "/usr/bin:/bin".into())].into(),
    );
    #[cfg(windows)]
    let (program, args, env) = {
        let root = std::env::var_os("SystemRoot").unwrap();
        (
            std::path::PathBuf::from(&root).join("System32/ping.exe"),
            vec!["-n".into(), (seconds + 1).to_string(), "127.0.0.1".into()],
            [("SystemRoot".into(), root.into_string().unwrap())].into(),
        )
    };
    thalamus_holder::LaunchSpec {
        program,
        args,
        env,
        env_clear: true,
        ..Default::default()
    }
}
