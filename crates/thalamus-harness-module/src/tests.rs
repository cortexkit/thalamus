use crate::{health::Health, management::SharedLedger, wire, MODULE_ID};
use cortexkit_store::{Migration, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{path::Path, sync::Arc, time::Duration};
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, Priority};
use subc_transport::{read_frame, write_frame};
use thalamus_harness::ledger::*;
#[path = "../tests/support/loader_versions.rs"]
pub(crate) mod loader_versions;
pub(crate) mod say_live;
#[path = "../tests/support/scratch.rs"]
pub(crate) mod scratch;

fn ack(path: &Path) -> ModuleHelloAckBody {
    ModuleHelloAckBody {
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: MODULE_ID.into(),
                storage_namespace: MODULE_ID.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        ),
    }
}
pub(crate) fn open(path: &Path) -> (Arc<SqliteStore>, SharedLedger) {
    let (store, ledger, _) = wire::open_ledger(&ack(path)).unwrap();
    (store, ledger)
}

/// [`open`], for a store an instance in this process has just let go: its store lease is
/// waited for first ([`await_lease`]).
pub(crate) fn open_once_let_go(path: &Path, within: Duration) -> (Arc<SqliteStore>, SharedLedger) {
    await_lease(path, within);
    open(path)
}

/// Waits, up to `within`, until the store lease of the store at `path`, which an instance
/// in this process has just let go, is free.
///
/// When the last handle to the old instance's store goes, the store's drop starts. It
/// closes the store's connections first (a WAL checkpoint, slow on a loaded disk) and
/// lets the lease go last. So a handle count of zero doesn't yet mean the old instance
/// is gone, any more than a module process that is still exiting is gone; the daemon
/// waits for that process to exit before it starts the next one. A lease still held once
/// `within` has passed fails, naming what the OS says holds it.
pub(crate) fn await_lease(path: &Path, within: Duration) {
    let descriptor: StorageDescriptor = serde_json::from_value(ack(path).storage.unwrap()).unwrap();
    let started = std::time::Instant::now();
    // What held the lease when it was first found held, if it was.
    let mut held = None;
    loop {
        match cortexkit_store::acquire_store_lease(&descriptor) {
            Ok(lease) => {
                drop(lease);
                break;
            }
            Err(cortexkit_store::StoreError::Lease(error))
                if error.to_string().contains("held by a live writer")
                    && started.elapsed() < within =>
            {
                held.get_or_insert_with(|| lease_holders(path.parent().unwrap()));
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!(
                "the old instance's store lease: {error}; {}",
                lease_holders(path.parent().unwrap())
            ),
        }
    }
    if let Some(held) = held {
        eprintln!(
            "the old instance's store lease was still held after its last store handle went \
             ({held}); it was let go {:?} later",
            started.elapsed()
        );
    }
}

/// What holds each store lease in `dir`, as the OS reports it: the process holding the
/// lock on each `*.lease` file (`/proc/locks`), whether that process is this one, its
/// state, and every process with the file open. Linux only; elsewhere it says so.
pub(crate) fn lease_holders(dir: &Path) -> String {
    use std::os::unix::fs::MetadataExt;
    let Ok(locks) = std::fs::read_to_string("/proc/locks") else {
        return "no /proc/locks here".to_owned();
    };
    let mut report = Vec::new();
    for file in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = file.path();
        if path
            .extension()
            .is_none_or(|extension| extension != "lease")
        {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        let inode = format!(":{} ", meta.ino());
        let holders: Vec<String> = locks
            .lines()
            .filter(|line| line.contains(&inode))
            .filter_map(|line| line.split_whitespace().nth(4).map(str::to_owned))
            .map(|pid| {
                let state = std::fs::read_to_string(format!("/proc/{pid}/status"))
                    .ok()
                    .and_then(|status| {
                        status
                            .lines()
                            .find(|line| line.starts_with("State:"))
                            .map(|line| line.trim_start_matches("State:").trim().to_owned())
                    })
                    .unwrap_or_else(|| "gone".to_owned());
                let this = pid == std::process::id().to_string();
                format!("pid {pid} (this test process: {this}, state {state})")
            })
            .collect();
        let open: Vec<String> = std::fs::read_dir("/proc")
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|process| {
                let pid = process.file_name().to_string_lossy().into_owned();
                pid.parse::<u32>().ok()?;
                let fds = std::fs::read_dir(process.path().join("fd")).ok()?;
                fds.flatten()
                    .any(|fd| std::fs::read_link(fd.path()).is_ok_and(|target| target == path))
                    .then_some(pid)
            })
            .collect();
        report.push(format!(
            "{}: locked by [{}], open in [{}]",
            path.display(),
            holders.join(", "),
            open.join(", ")
        ));
    }
    report.join("; ")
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
    let reported: std::collections::BTreeMap<String, u32> =
        serde_json::from_str(&crate::cli::migration_chains()).unwrap();
    assert_eq!(recorded, reported);
    drop(opened);
    let _ = std::fs::remove_dir_all(&root);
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
    let old_path = root.join("old").join("store.db");
    std::fs::create_dir_all(old_path.parent().unwrap()).unwrap();
    rusqlite::Connection::open(&old_path)
        .unwrap()
        .execute_batch(&std::fs::read_to_string(&baseline).unwrap())
        .unwrap();
    let started = started_schema(&old_path);
    assert!(
        started
            .iter()
            .any(|(_, name, _)| name == "harness_runner_call_times"),
        "the independent timing table must be installed on a pre-timing store"
    );
    let missing: Vec<_> = fresh.iter().filter(|o| !started.contains(o)).collect();
    let extra: Vec<_> = started.iter().filter(|o| !fresh.contains(o)).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "a store from the baseline starts into a different schema than a fresh one, so a \
         shipped migration was edited: add a new version instead.\n\
         only in a fresh store: {missing:#?}\nonly in the baseline's: {extra:#?}"
    );
    let _ = std::fs::remove_dir_all(&root);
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
                    version: 6,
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
        error.contains("harness_ledger")
            && error.contains("version 6")
            && error.contains("up to 5"),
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

/// The routing slot parses under `cortexkit-role-routing`'s own declaration parser,
/// declares the wire-API and login-method pairs the shared OpenCode 2 server and Pi heads
/// can drive, using values from that crate's `spellings` tables (the names every routing
/// participant must use), and is published in the manifest. One runner entry lists the
/// three harnesses that follow routing's account choice, OpenCode 2 first as the default,
/// and narrows each harness to the pairs and providers it can drive.
#[test]
fn manifest_declares_this_runner_to_routing() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    let slot = manifest["role_declarations"][cortexkit_role_routing::ROLE_DECLARATIONS_KEY].clone();
    let parsed = cortexkit_role_routing::parse_consumer_declarations(&slot).unwrap();
    let runner = parsed.runner.expect("a runner declaration");
    assert!(runner.follows_account_choice);
    assert!(runner.starts_sessions);
    assert_eq!(
        runner.harnesses.as_deref(),
        Some(
            &[
                "opencode2".to_owned(),
                "pi".to_owned(),
                "claude-code".to_owned()
            ][..]
        )
    );
    // Routing's own accessor validates the per-harness limits against the runner-wide
    // pairs and providers; a malformed map would only be logged there, so check it here.
    let limits = runner
        .typed_harness_limits()
        .expect("harness limits declared")
        .expect("harness limits within the runner-wide values");
    assert_eq!(
        limits.keys().map(String::as_str).collect::<Vec<_>>(),
        ["claude-code", "opencode2", "pi"]
    );
    assert_eq!(
        serde_json::to_value(&limits["pi"]).unwrap(),
        serde_json::json!({
            "starts_sessions": cfg!(unix),
            "capabilities": pi_routing_capabilities(),
            "pairs": [{"wire_api": "anthropic.messages", "auth_method": "oauth"}],
            "explicit_providers": ["anthropic"],
        }),
    );
    assert_eq!(
        runner.default_harness.as_deref(),
        Some(crate::opencode2::HARNESS)
    );
    for pair in &runner.pairs {
        assert!(cortexkit_role_routing::spellings::WIRE_APIS.contains(&pair.wire_api.as_str()));
        assert!(
            cortexkit_role_routing::spellings::AUTH_METHODS.contains(&pair.auth_method.as_str())
        );
    }
    let pairs: Vec<(&str, &str)> = runner
        .pairs
        .iter()
        .map(|pair| (pair.wire_api.as_str(), pair.auth_method.as_str()))
        .collect();
    assert_eq!(
        pairs,
        [
            ("anthropic.messages", "oauth"),
            ("openai.chatgpt_responses", "chatgpt"),
            ("openai.chat_completions", "apikey"),
            ("google.code_assist", "antigravity"),
            ("anthropic.messages", "gateway"),
        ]
    );
    // Routing may use only the providers the server signs in, so the API-key pair never
    // picks a vault key for a provider the server doesn't enable.
    assert_eq!(
        runner
            .standing_limits
            .as_ref()
            .and_then(|limits| limits.explicit_providers.clone()),
        Some(
            [
                "anthropic",
                "openai",
                "google",
                "deepseek",
                "cerebras",
                "openrouter",
                "opencode",
                "opencode-go",
                "ollama-cloud",
            ]
            .map(str::to_owned)
            .to_vec()
        )
    );
}

#[test]
fn routing_gateway_declaration_narrows_every_harness() {
    assert!(
        cortexkit_role_routing::spellings::AUTH_METHODS.contains(&crate::routing::GATEWAY_METHOD)
    );
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    let slot = &manifest["role_declarations"]["routing/v1"];
    println!(
        "ROUTING_SLOT_BEGIN\n{}\nROUTING_SLOT_END",
        serde_json::to_string_pretty(slot).unwrap()
    );
    let runner = &slot["runner"];
    let gateway = serde_json::json!({"wire_api":"anthropic.messages", "auth_method":"gateway"});
    let old_pairs = serde_json::json!([
        {"wire_api":"anthropic.messages", "auth_method":"oauth"},
        {"wire_api":"openai.chatgpt_responses", "auth_method":"chatgpt"},
        {"wire_api":"openai.chat_completions", "auth_method":"apikey"},
        {"wire_api":"google.code_assist", "auth_method":"antigravity"},
    ]);
    let old_providers = serde_json::json!([
        "anthropic",
        "openai",
        "google",
        "deepseek",
        "cerebras",
        "openrouter",
        "opencode",
        "opencode-go",
        "ollama-cloud"
    ]);
    assert!(runner["pairs"].as_array().unwrap().contains(&gateway));
    let limits = runner["harness_limits"].as_object().unwrap();
    for (name, limit) in limits {
        assert_eq!(
            limit["pairs"].as_array().unwrap().contains(&gateway),
            name == "claude-code"
        );
        for pair in limit["pairs"].as_array().unwrap() {
            assert!(
                runner["pairs"].as_array().unwrap().contains(pair),
                "{name}: {pair}"
            );
        }
        for provider in limit["explicit_providers"].as_array().unwrap() {
            assert!(runner["standing_limits"]["explicit_providers"]
                .as_array()
                .unwrap()
                .contains(provider));
        }
    }
    assert_eq!(
        limits["opencode2"],
        serde_json::json!({
            "pairs": old_pairs,
            "explicit_providers": old_providers,
            "starts_sessions": true,
            "capabilities": ["plans", "fork_answer", "submit_tool", "final_text", "output_cap", "one_off"],
            "exclude": crate::wire::OPENCODE_ZEN_EXCLUDE_FOR_TESTS,
        })
    );
    assert_eq!(
        limits["pi"],
        serde_json::json!({
            "pairs": [{"wire_api":"anthropic.messages", "auth_method":"oauth"}],
            "explicit_providers": ["anthropic"],
            "starts_sessions": cfg!(unix),
            "capabilities": pi_routing_capabilities(),
        })
    );
    assert_eq!(
        limits["claude-code"],
        serde_json::json!({
            "pairs": [{"wire_api":"anthropic.messages", "auth_method":"oauth"}, gateway],
            "explicit_providers": ["anthropic"],
            "starts_sessions": true,
            "capabilities": ["plans", "fork_answer", "submit_tool", "final_text", "output_cap", "one_off"],
        })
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
    // Only a test build declares tool-free sessions on Pi (`routing_declarations`).
    if cfg!(feature = "test-support") && cfg!(unix) {
        expected.push("one_off");
    }
    expected
}

/// The manifest covers the account choices relayed by Pi and advertises the build's
/// ability to start Pi sessions from a send.
#[test]
fn the_manifest_covers_pi_heads_routing() {
    let pairs: Vec<(String, String)> = crate::wire::OPENCODE2_PAIRS_FOR_TESTS
        .iter()
        .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
        .collect();
    for (wire_api, auth_method) in crate::wire::PI_PAIRS_FOR_TESTS {
        assert!(
            pairs.contains(&((*wire_api).to_owned(), (*auth_method).to_owned())),
            "{wire_api}/{auth_method} isn't declared"
        );
    }
    let manifest =
        serde_json::to_value(crate::wire::manifest_with_harnesses(None, &["pi"])).unwrap();
    let slot = &manifest["role_declarations"][cortexkit_role_routing::ROLE_DECLARATIONS_KEY];
    let runner = cortexkit_role_routing::parse_consumer_declarations(slot)
        .unwrap()
        .runner
        .expect("a runner declaration");
    assert_eq!(runner.starts_sessions, cfg!(unix));
    assert_eq!(
        runner.harness_limits.unwrap()["pi"]["starts_sessions"],
        cfg!(unix)
    );
    assert_eq!(runner.harnesses.as_deref(), Some(&["pi".to_owned()][..]));
    assert_eq!(runner.default_harness.as_deref(), Some("pi"));
}
