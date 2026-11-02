use crate::{health::Health, management::SharedLedger, wire, MODULE_ID};
use cortexkit_store::{Migration, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{path::Path, sync::Arc, time::Duration};
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, Priority};
use subc_transport::{read_frame, write_frame};
use thalamus_harness::ledger::*;
#[path = "../tests/fixtures/executable.rs"]
pub(crate) mod executable_fixture;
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

/// Open a store recorded under `namespace`, as a copy of a real module store is.
pub(crate) fn open_as(path: &Path, namespace: &str) -> (Arc<SqliteStore>, SharedLedger) {
    let mut hello = ack(path);
    let mut storage: StorageDescriptor =
        serde_json::from_value(hello.storage.take().unwrap()).unwrap();
    storage.storage_namespace = namespace.into();
    hello.storage = Some(serde_json::to_value(storage).unwrap());
    let (store, ledger, _) = wire::open_ledger(&hello).unwrap();
    (store, ledger)
}

/// `--migration-chains` reports exactly the chains a start records. A fresh store
/// is opened the way a start opens it with every feature configured (the ledger,
/// head backup with OpenCode rows, the OpenCode manager with session events, the
/// bridge and the UI, and the runner with its compaction service), and the store
/// must then hold the same namespaces at the same versions, no more and no fewer.
/// The deploy check compares only the reported chains, so a chain a start applies
/// without reporting it, inline ones included, would move past a rollback binary
/// unseen.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_start_records_exactly_the_reported_chains() {
    let root = scratch::scratch("full-start-chains");
    let opencode_db = root.join("opencode.db");
    let conn = rusqlite::Connection::open(&opencode_db).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
    conn.execute_batch(include_str!("opencode_rows/tests/schema.sql"))
        .unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA user_version=1;")
        .unwrap();
    drop(conn);
    let mut config = crate::opencode::tests::fake_config(&root, true);
    config.session_events = true;
    config.mc_ui.enabled = true;
    config.mc_ui.connection_file = Some(root.join("subc.json"));
    let rows = crate::opencode_rows::Config {
        database: opencode_db,
        server_url: "http://127.0.0.1:1".into(),
        busy_timeout_ms: 100,
    };
    let backup = crate::head_backup::Config {
        enabled: true,
        pi_sessions: Some(root.join("pi")),
    };

    let (store, ledger, data_root) = wire::open_ledger(&ack(&root.join("store.db"))).unwrap();
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let mut opened = wire::open_runtime(
        (Ok(config), Some(rows), Some(backup)),
        &store,
        &ledger,
        &data_root,
        &high_water,
        &Arc::new(Health::default()),
        &root.join("subc.json"),
        None,
        None,
    )
    .unwrap();
    assert!(
        opened.manager.is_some() && opened.participant.is_some() && opened.runner.is_some(),
        "every feature must be running for the start to apply every chain"
    );

    // The scan cache's one-time move runs on its own thread after opening.
    let participant = opened.participant.as_ref().unwrap();
    tokio::time::timeout(
        Duration::from_secs(60),
        opened.scan_move.wait_for(|done| *done),
    )
    .await
    .expect("scan cache move did not finish")
    .unwrap();
    assert_eq!(
        participant.scan_phase(),
        Some(crate::opencode_rows::scan_file::Phase::Ready)
    );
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
    // The scan cache's one-time move ends with a VACUUM. SQLite's VACUUM copies
    // each table in rowid order and gives fresh rowids to a table with neither an
    // INTEGER PRIMARY KEY nor any index (sqlite3.c xferOptimization, OP_NewRowid).
    // Those tables were reviewed for any stored rowid; a new one must be reviewed
    // and listed too.
    let renumbered: Vec<String> = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT m.name FROM sqlite_master m WHERE m.type='table' AND m.name NOT LIKE 'sqlite_%' \
                 AND NOT EXISTS (SELECT 1 FROM pragma_table_list t WHERE t.schema='main' AND t.name=m.name AND t.wr=1) \
                 AND NOT ((SELECT COUNT(*) FROM pragma_table_info(m.name) WHERE pk>0)=1 \
                      AND (SELECT upper(type) FROM pragma_table_info(m.name) WHERE pk>0)='INTEGER') \
                 AND NOT EXISTS (SELECT 1 FROM pragma_index_list(m.name)) \
                 ORDER BY m.name",
            )?
            .query_map([], |row| row.get(0))?
            .collect()
        })
        .unwrap();
    assert_eq!(
        renumbered,
        crate::opencode_rows::scan_file::RENUMBERED_BY_VACUUM,
        "a table whose rowids VACUUM may renumber is not on the reviewed list"
    );
    drop(opened);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn absent_opencode_rows_config_keeps_agent_data_byte_identical() {
    use cortexkit_role_agent_data::Op;
    use serde_json::json;
    use subc_protocol::Principal;
    use thalamus_harness::agent_data::UnwiredDoor;
    let root = scratch::scratch("absent-opencode-rows");
    let (store, ledger) = open(&root.join("ledger.db"));
    let (_, rows, _) = wire::parse_runtime_config(br#"{"executable":"","plugin":""}"#).unwrap();
    assert!(rows.is_none());
    let participant = crate::agent_data::Participant::open(store.clone(), rows).unwrap();
    assert!(participant.is_none());
    let caller = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    for op in [
        Op::Describe,
        Op::Busy,
        Op::Status,
        Op::Prepare,
        Op::Export,
        Op::Abort,
    ] {
        let params = if op == Op::Describe {
            json!({})
        } else if op == Op::Busy {
            json!({"refs":[]})
        } else {
            json!({"refs":[],"cutId":"0123456789abcdef0123456789abcdef"})
        };
        let bytes = serde_json::to_vec(&json!({"method":op.method(),"params":params})).unwrap();
        let before = crate::agent_data::dispatch_with_door(
            Some(&ledger),
            Some(&caller),
            &bytes,
            &UnwiredDoor,
        );
        let after = crate::agent_data::dispatch_with_participant(
            Some(&ledger),
            Some(&caller),
            &bytes,
            &UnwiredDoor,
            participant.as_ref(),
        );
        assert_eq!(
            serde_json::to_vec(&before).unwrap(),
            serde_json::to_vec(&after).unwrap()
        );
    }
    assert_eq!(
        store
            .with_conn(|c| c.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name LIKE 'oc_%'",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
        0
    );
}

#[test]
fn runtime_config_extracts_only_the_optional_rows_block() {
    let (launch,rows,_)=wire::parse_runtime_config(br#"{"executable":"/bin/oc","plugin":"/plugin","opencode_rows":{"database":"/private/opencode.db","server_url":"http://127.0.0.1:12345"}}"#).unwrap();
    assert_eq!(launch.unwrap().executable, Path::new("/bin/oc"));
    let rows = rows.unwrap();
    assert_eq!(rows.database, Path::new("/private/opencode.db"));
    assert_eq!(rows.busy_timeout_ms, 1000);
    assert!(
        wire::parse_runtime_config(br#"{"executable":"","plugin":"","unknown":true}"#)
            .unwrap()
            .0
            .is_err()
    );
    assert!(wire::parse_runtime_config(br#"{"opencode_rows":{"database":"/db","server_url":"http://127.0.0.1:12345","unknown":true}}"#).is_err());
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
    assert!(
        error.contains("SchemaAhead")
            && error.contains("recorded: 6")
            && error.contains("supported: 5"),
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
    assert_eq!(body.control_ops.unwrap(), ["health.check"]);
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
        wire::serve(&mut module, &tx, None, Arc::new(Health::default())),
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
    let (store, ledger) = open(&path);
    let health = Arc::new(Health::default());
    health.storage(None);
    health.connected(true);
    health.watch_lease(&store);
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let control =
        tokio::spawn(async move { wire::serve(&mut module, &tx, Some(ledger), health).await });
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
    let control = tokio::spawn(async move {
        wire::serve(&mut module, &tx, None, Arc::new(Health::default())).await
    });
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

/// Entorhinal must discover the harness's agent-data service now that exports use Engram.
#[test]
fn manifest_announces_agent_data_with_all_harness_session_types() {
    let manifest = serde_json::to_value(wire::manifest(None)).unwrap();
    let text = manifest.to_string();
    assert!(
        text.contains(cortexkit_role_agent_data::PROVIDES),
        "manifest omits {}: {manifest}",
        cortexkit_role_agent_data::PROVIDES
    );
    assert!(
        text.contains(cortexkit_role_agent_data::SERVICE_ID),
        "manifest omits service {}: {manifest}",
        cortexkit_role_agent_data::SERVICE_ID
    );
    let root = scratch::scratch("announced-agent-data-kinds");
    let (_, ledger) = open(&root.join("ledger.db"));
    let principal = subc_protocol::Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let described = crate::agent_data::dispatch(
        Some(&ledger),
        Some(&principal),
        br#"{"method":"agent_data.describe","params":{}}"#,
    )
    .unwrap();
    assert_eq!(
        described["ref_kinds"],
        serde_json::json!(["opencode-session", "pi-session", "claude-code-session"])
    );
    drop(ledger);
    std::fs::remove_dir_all(root).unwrap();
}

/// A start does not wait for the scan cache's one-time move out of `store.db`:
/// it runs on its own thread while the module serves. Until it finishes, health
/// names it, head backup passes do nothing, and agent-data operations other
/// than status are refused as busy. Then all three return to normal.
#[test]
fn scan_cache_move_runs_after_opening_and_holds_backup_and_moves() {
    use cortexkit_role_agent_data::Op;
    use serde_json::json;
    use subc_protocol::Principal;
    use thalamus_harness::agent_data::UnwiredDoor;
    let root = scratch::scratch("scan-cache-deferred");
    let opencode_db = root.join("opencode.db");
    let conn = rusqlite::Connection::open(&opencode_db).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
    conn.execute_batch(include_str!("opencode_rows/tests/schema.sql"))
        .unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA user_version=1;")
        .unwrap();
    drop(conn);
    let (store, ledger) = open(&root.join("store.db"));
    let rows = crate::opencode_rows::Config {
        database: opencode_db,
        server_url: "http://127.0.0.1:1".into(),
        busy_timeout_ms: 100,
    };
    let backup = crate::head_backup::Config {
        enabled: true,
        pi_sessions: Some(root.join("pi")),
    };
    let participant = crate::agent_data::Participant::open_configured_with(
        store.clone(),
        Some(rows),
        Some(backup),
        true,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        participant.scan_phase(),
        Some(crate::opencode_rows::scan_file::Phase::Moving)
    );
    let caller = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let call = |op: Op| {
        let params = json!({"refs":[],"cutId":"0123456789abcdef0123456789abcdef"});
        let bytes = serde_json::to_vec(&json!({"method":op.method(),"params":params})).unwrap();
        crate::agent_data::dispatch_with_participant(
            Some(&ledger),
            Some(&caller),
            &bytes,
            &UnwiredDoor,
            Some(&participant),
        )
    };
    let refused = call(Op::Prepare).unwrap_err();
    assert!(refused.message.contains("scan_cache_moving"), "{refused:?}");
    if let Err(error) = call(Op::Status) {
        assert!(!error.message.contains("scan_cache"), "{error:?}");
    }
    participant
        .backup()
        .unwrap()
        .tick(&UnwiredDoor, 1_000)
        .expect("a held pass is not an error");
    let health = Arc::new(Health::default());
    let reported = health.clone();
    let history = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = history.clone();
    let mover = participant
        .start_scan_move(move |reason| {
            seen.lock().unwrap().push(reason.clone());
            reported.scan_cache(reason);
        })
        .unwrap()
        .expect("the move was deferred");
    mover.join().unwrap();
    assert_eq!(
        *history.lock().unwrap(),
        vec![Some("scan_cache_moving".to_string()), None],
        "health must show the move while it runs, then ready"
    );
    let done = health.report().2["components"]["scan_cache"].clone();
    assert_eq!(done, json!({"ready":true,"reason":null}));
    assert_eq!(
        participant.scan_phase(),
        Some(crate::opencode_rows::scan_file::Phase::Ready)
    );
    if let Err(error) = call(Op::Prepare) {
        assert!(!error.message.contains("scan_cache"), "{error:?}");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The routing slot parses under `cortexkit-role-routing`'s own declaration parser,
/// declares the one wire-API and login-method pair our hosts can drive, using values from
/// that crate's `spellings` tables (the names every routing participant must use), and
/// is published in the manifest.
#[test]
fn manifest_declares_this_runner_to_routing() {
    let declarations = crate::wire::routing_declarations("opencode");
    let slot = serde_json::Value::Object(
        declarations[cortexkit_role_routing::ROLE_DECLARATIONS_KEY].clone(),
    );
    let parsed = cortexkit_role_routing::parse_consumer_declarations(&slot).unwrap();
    let runner = parsed.runner.expect("a runner declaration");
    assert!(runner.follows_account_choice);
    assert!(runner.starts_sessions);
    assert_eq!(
        runner.harnesses.as_deref(),
        Some(&["opencode".to_owned()][..])
    );
    assert_eq!(runner.default_harness.as_deref(), Some("opencode"));
    assert_eq!(runner.pairs.len(), 1);
    let pair = &runner.pairs[0];
    assert!(cortexkit_role_routing::spellings::WIRE_APIS.contains(&pair.wire_api.as_str()));
    assert!(cortexkit_role_routing::spellings::AUTH_METHODS.contains(&pair.auth_method.as_str()));
    assert_eq!(
        (pair.wire_api.as_str(), pair.auth_method.as_str()),
        ("anthropic.messages", "oauth")
    );
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    assert_eq!(manifest["role_declarations"]["routing/v1"], slot);
}

/// Pi heads declare routing for the `pi` harness under their own module, and never as a
/// runner routing may ask to start a session: a Pi head is the person's own process.
#[test]
fn pi_heads_declare_their_harness_to_routing() {
    let declarations = crate::wire::routing_declarations("pi");
    let slot = serde_json::Value::Object(
        declarations[cortexkit_role_routing::ROLE_DECLARATIONS_KEY].clone(),
    );
    let runner = cortexkit_role_routing::parse_consumer_declarations(&slot)
        .unwrap()
        .runner
        .expect("a runner declaration");
    assert!(runner.follows_account_choice);
    assert!(!runner.starts_sessions);
    assert_eq!(runner.harnesses.as_deref(), Some(&["pi".to_owned()][..]));
    assert_eq!(runner.default_harness.as_deref(), Some("pi"));
    let manifest = serde_json::to_value(crate::wire::manifest_for(
        crate::config::ModuleMode::PiHeads,
        None,
    ))
    .unwrap();
    assert_eq!(
        manifest["role_declarations"][cortexkit_role_routing::ROLE_DECLARATIONS_KEY],
        serde_json::Value::Object(
            declarations[cortexkit_role_routing::ROLE_DECLARATIONS_KEY].clone()
        )
    );
}
