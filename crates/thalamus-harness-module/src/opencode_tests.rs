use super::*;
#[path = "core_open_tests.rs"]
mod core_open;
#[path = "lane_tests.rs"]
mod lanes;
use crate::tests::scratch;
use crate::{
    core_client::{CoreError, RECEIPT_OP},
    tests::open,
};
use std::{
    fs,
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    time::Duration,
};
use thalamus_harness::ledger::*;

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct Managed(Option<Arc<Manager>>);
impl Managed {
    fn new(manager: Manager) -> Self {
        Self(Some(Arc::new(manager)))
    }
}
impl std::ops::Deref for Managed {
    type Target = Manager;
    fn deref(&self) -> &Manager {
        self.0.as_deref().unwrap()
    }
}
impl Drop for Managed {
    fn drop(&mut self) {
        if let Some(manager) = self.0.take() {
            // Waiting synchronously here stops the test runtime from polling Pi's pipes.
            // Bound that wait so a failed assertion cannot deadlock on an in-flight RPC;
            // dropping the retained process handles still stops any remaining children.
            let _ = std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let _ =
                            tokio::time::timeout(Duration::from_secs(5), manager.shutdown()).await;
                    });
            })
            .join();
        }
    }
}
struct Core(std::sync::Mutex<Vec<(String, Vec<u8>)>>);
#[async_trait]
impl CoreClient for Core {
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        self.0.lock().unwrap().push((op.into(), body));
        Ok(if op == core_client::CURRENT_OP {
            br#"{"current":true}"#.to_vec()
        } else {
            br#"{"ok":true}"#.to_vec()
        })
    }
}
fn fake_config(root: &std::path::Path, bridge: bool) -> Config {
    use std::os::unix::fs::PermissionsExt;
    let executable = root.join("opencode");
    fs::write(
        &executable,
        include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py").replace(
            r#"result = {"id": "ses_fake"}"#,
            r#"result = {"id": "ses_fake", "directory": self.headers.get("x-opencode-directory")}"#,
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        root.join("options.json"),
        json!({"bridge":bridge}).to_string(),
    )
    .unwrap();
    let plugin = root.join("plugin.mjs");
    fs::write(&plugin, "export default async function() { return {} }").unwrap();
    Config {
        allowed_roots: vec![root.to_owned()],
        session_events: false,
        executable,
        plugin,
        providers: json!({}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
    }
}

#[tokio::test]
async fn ui_uses_existing_leased_store_without_creating_another_database() {
    let root = Scratch(scratch::scratch("ui-leased-store"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let mut config = fake_config(&root.0, true);
    config.mc_ui.enabled = true;
    config.mc_ui.connection_file = Some(root.0.join("subc.json"));
    let data_files = || {
        fs::read_dir(&root.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = data_files();
    let _manager = Managed(Some(
        crate::wire::configure_opencode(
            Ok(config),
            root.0.clone(),
            ledger,
            store.clone(),
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            Arc::new(Health::default()),
        )
        .expect("UI did not initialize on the existing leased store"),
    ));
    let namespaces = store
        .with_conn(|connection| {
            let mut statement = connection.prepare(
                "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace ORDER BY namespace",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?))
            })?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
        })
        .unwrap();
    assert_eq!(
        namespaces,
        vec![
            ("harness_delete".into(), 1),
            ("harness_ledger".into(), 5),
            ("harness_open".into(), 1),
            ("harness_ui".into(), 1)
        ],
        "UI migrations were not applied to the existing module store"
    );
    assert_eq!(
        data_files(),
        before,
        "UI startup created another database or file"
    );
}

#[test]
fn ui_startup_without_existing_store_is_refused_by_name() {
    let root = Scratch(scratch::scratch("ui-missing-store"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let mut config = fake_config(&root.0, true);
    config.mc_ui.enabled = true;
    config.mc_ui.connection_file = Some(root.0.join("subc.json"));
    let bridge_error = Bridge::with_mc_ui(Arc::new(Health::default()), &config.mc_ui, None)
        .err()
        .expect("UI bridge initialized without the existing store");
    assert_eq!(bridge_error.to_string(), "mc_ui_store_unavailable");
    let manager_error = Manager::new(
        config,
        root.0.clone(),
        ledger,
        Arc::new(Core(std::sync::Mutex::new(vec![]))),
        Arc::new(Health::default()),
    )
    .err()
    .expect("UI manager initialized without the existing store");
    assert_eq!(manager_error.to_string(), "mc_ui_store_unavailable");
}

#[test]
fn removed_relay_configuration_is_refused_by_field_name() {
    let root = Scratch(scratch::scratch("removed-relay-config"));
    let path = root.0.join("config.json");
    fs::write(
        &path,
        json!({
            "executable":"/unused/opencode",
            "plugin":"/unused/plugin.mjs",
            "mc_relay":{"enabled":true,"connection_file":"/unused/subc.json"}
        })
        .to_string(),
    )
    .unwrap();
    let error = match Config::from_path(path) {
        Ok(_) => panic!("a removed relay configuration was silently accepted"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("mc_relay"),
        "refusal omitted the unknown field: {error}"
    );
}

#[tokio::test]
async fn configured_module_without_sessions_reports_healthy() {
    use subc_protocol::session::HealthStatus;
    let root = Scratch(scratch::scratch("idle-opencode-health"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.connected(true);
    health.storage(None);
    let core = Arc::new(Core(std::sync::Mutex::new(vec![])));
    let mut config = fake_config(&root.0, true);
    config.plugin =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../opencode-plugin/thalamus/index.mjs");
    let path = root.0.join("harness.json");
    fs::write(
        &path,
        json!({"executable":config.executable,"plugin":config.plugin}).to_string(),
    )
    .unwrap();
    let _manager = Managed(Some(
        crate::wire::configure_opencode(
            Config::from_path(path),
            root.0.clone(),
            ledger,
            store,
            core.clone(),
            health.clone(),
        )
        .expect("valid configuration did not initialize the adapter"),
    ));
    assert!(
        !root.0.join("hosts").exists(),
        "idle configuration spawned a host"
    );
    assert!(core.0.lock().unwrap().is_empty());
    let (status, reason, metrics) = health.report();
    assert_eq!(
        status,
        HealthStatus::Ok,
        "configured idle module degraded: {metrics}"
    );
    assert_eq!(reason, None);
    for component in ["host_readiness", "bridge_handshake", "observation_quality"] {
        assert_eq!(metrics["components"][component]["ready"], true, "{metrics}");
    }
}

#[tokio::test]
async fn missing_opencode_configuration_degrades_host_not_handshake() {
    use subc_protocol::session::HealthStatus;
    let root = Scratch(scratch::scratch("missing-opencode-config-health"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.connected(true);
    health.storage(None);
    let core = Arc::new(Core(std::sync::Mutex::new(vec![])));
    assert!(crate::wire::configure_opencode(
        Config::from_path(root.0.join("absent-harness.json")),
        root.0.clone(),
        ledger,
        store,
        core.clone(),
        health.clone(),
    )
    .is_none());
    let (status, reason, metrics) = health.report();
    assert_eq!(status, HealthStatus::Degraded);
    assert_eq!(
        reason.as_deref(),
        Some("OpenCode configuration missing or unreadable")
    );
    assert_eq!(metrics["components"]["host_readiness"]["ready"], false);
    assert_eq!(
        metrics["components"]["host_readiness"]["reason"],
        "OpenCode configuration missing or unreadable"
    );
    assert_eq!(
        metrics["components"]["bridge_handshake"]["ready"], true,
        "no launch means no failed handshake"
    );
    assert_eq!(
        metrics["components"]["bridge_handshake"]["reason"],
        Value::Null
    );
    assert!(core.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn failed_host_start_does_not_report_a_failed_bridge_handshake() {
    use subc_protocol::session::HealthStatus;
    let root = Scratch(scratch::scratch("failed-host-handshake-health"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.connected(true);
    health.storage(None);
    let config = fake_config(&root.0, true);
    fs::write(
        root.0.join("options.json"),
        json!({"version":"unsupported"}).to_string(),
    )
    .unwrap();
    let manager = Managed::new(
        Manager::new(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            health.clone(),
        )
        .unwrap(),
    );
    assert_eq!(
        open_plain(&manager, "caller", None).await,
        Err(Refusal::HostUnavailable)
    );
    let (status, _, metrics) = health.report();
    assert_eq!(status, HealthStatus::Degraded);
    assert_eq!(metrics["components"]["host_readiness"]["ready"], false);
    assert_eq!(
        metrics["components"]["bridge_handshake"]["ready"], true,
        "host startup failed before any plugin handshake"
    );
    assert_eq!(
        metrics["components"]["bridge_handshake"]["reason"],
        Value::Null
    );
}

fn request(
    session: &SessionHandle,
    id: &str,
    class: DeliveryClass,
    origin: DeliveryOrigin,
) -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: session.id.clone(),
        class,
        origin,
        text: if origin == DeliveryOrigin::SystemNotice {
            "<notice>LOCAL_NOTICE</notice>"
        } else {
            id
        }
        .into(),
        caller: DeliveryCaller::Core,
        hold_limit: None,
    }
}
/// Open a host for `caller` with no project root, model or native tools, as the oldest
/// in-process callers did.
async fn open_plain(
    manager: &Manager,
    caller: &str,
    native: Option<&NativeSessionId>,
) -> Result<SessionHandle, Refusal> {
    manager
        .open_session(
            caller,
            OpenOptions {
                native,
                ..OpenOptions::default()
            },
        )
        .await
}
async fn receipts(manager: &Manager, session: &SessionHandle, ledger: &SharedLedger) {
    for (id, class, origin) in [
        ("PERSON_STEER", DeliveryClass::Steer, DeliveryOrigin::Person),
        (
            "QUEUED_MESSAGE",
            DeliveryClass::Queue,
            DeliveryOrigin::Person,
        ),
    ] {
        let receipt = manager
            .deliver("caller", request(session, id, class, origin))
            .await
            .unwrap();
        assert!(matches!(
            receipt.state,
            ReceiptState::Landed { .. } | ReceiptState::HandedToHost | ReceiptState::Accepted
        ));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let landed = ledger
            .lock()
            .unwrap()
            .session_receipts(&session.id)
            .unwrap()
            .iter()
            .filter(|r| {
                matches!(
                    r.state,
                    ReceiptState::Landed {
                        evidence: LandedEvidence::HostHistory { .. },
                        ..
                    }
                )
            })
            .count();
        if landed == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "person/queue receipts did not land"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Let the queued model step finish before a noReply notice changes its assistant parent.
    let slot = manager.slot("caller").await;
    loop {
        let guard = slot.lock().await;
        let live = guard.as_ref().unwrap();
        if live.runner.session_status(session).await.unwrap() == runner::SessionStatus::Idle {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        drop(guard);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let notice = manager
        .deliver(
            "caller",
            request(
                session,
                "NOTICE",
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
            ),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            notice.state,
            ReceiptState::Landed {
                via: LandedVia::Emulated,
                evidence: LandedEvidence::HostHistory { .. }
            }
        ),
        "notice lacks host-history evidence: {:?}",
        notice.state
    );
    let all = ledger
        .lock()
        .unwrap()
        .session_receipts(&session.id)
        .unwrap();
    assert_eq!(all.len(), 3);
    assert!(all.iter().all(|r| matches!(
        r.state,
        ReceiptState::Landed {
            evidence: LandedEvidence::HostHistory { .. },
            ..
        }
    )));
}
#[tokio::test]
async fn fake_host_bridge_runner_and_outbox_run_end_to_end() {
    let root = Scratch(scratch::scratch("fake-opencode-wiring"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.connected(true);
    health.storage(None);
    let core = Arc::new(Core(std::sync::Mutex::new(vec![])));
    let manager = Managed::new(
        Manager::new(
            fake_config(&root.0, true),
            root.0.clone(),
            ledger.clone(),
            core.clone(),
            health.clone(),
        )
        .unwrap(),
    );
    let session = open_plain(&manager, "caller", None)
        .await
        .unwrap_or_else(|error| panic!("open {error:?}: {:?}", health.report()));
    assert_eq!(open_plain(&manager, "caller", None).await.unwrap(), session);
    assert_eq!(
        open_plain(&manager, "caller", Some(&session.native_id))
            .await
            .unwrap(),
        session
    );
    assert_eq!(
        open_plain(&manager, "caller", Some(&NativeSessionId("other".into()))).await,
        Err(Refusal::ResumeUnsupported)
    );
    assert_eq!(
        open_plain(&manager, "new-scope", Some(&session.native_id)).await,
        Err(Refusal::ResumeUnsupported)
    );
    receipts(&manager, &session, &ledger).await;
    assert!(manager
        .deliver(
            "another-caller",
            request(
                &session,
                "WRONG",
                DeliveryClass::Steer,
                DeliveryOrigin::Person
            )
        )
        .await
        .is_err());
    let pending = ledger.lock().unwrap().pending_callbacks().unwrap().len();
    assert_eq!(
        core_client::drain_once(&ledger, core.as_ref(), &health)
            .await
            .unwrap(),
        pending
    );
    let landed_callbacks: Vec<Callback> = core
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(op, _)| op == RECEIPT_OP)
        .map(|(_, body)| serde_json::from_slice::<Callback>(body).unwrap())
        .filter(|callback| {
            matches!(
                callback.receipt.state,
                ReceiptState::Landed {
                    evidence: LandedEvidence::HostHistory { .. },
                    ..
                }
            )
        })
        .collect();
    assert_eq!(
        landed_callbacks.len(),
        3,
        "core did not receive all history-backed landing receipts"
    );
    assert_eq!(
        core.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _)| op.as_str() == RECEIPT_OP)
            .count(),
        3
    );
    manager.interrupt("caller", &session.id).await.unwrap();
    assert_eq!(manager.delete("caller", &session.id).await["ok"], true);
    assert!(manager
        .deliver(
            "caller",
            request(
                &session,
                "CLOSED",
                DeliveryClass::Steer,
                DeliveryOrigin::Person
            )
        )
        .await
        .is_err());
    manager.shutdown().await;
    assert_eq!(fs::read_dir(root.0.join("hosts")).unwrap().count(), 0);
}
#[tokio::test]
async fn missing_plugin_never_admits_or_dispatches_a_session() {
    let root = Scratch(scratch::scratch("missing-opencode-plugin"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let core = Arc::new(Core(std::sync::Mutex::new(vec![])));
    let health = Arc::new(Health::default());
    let mut config = fake_config(&root.0, false);
    let manager = Managed::new(
        Manager::new(
            config.clone(),
            root.0.clone(),
            ledger.clone(),
            core.clone(),
            health.clone(),
        )
        .unwrap(),
    );
    assert_eq!(
        open_plain(&manager, "caller", None).await,
        Err(Refusal::NotAdmitted)
    );
    assert!(ledger
        .lock()
        .unwrap()
        .pending_callbacks()
        .unwrap()
        .is_empty());
    assert!(
        core.0.lock().unwrap().is_empty(),
        "missing plugin reached delivery currentness"
    );
    assert_eq!(
        health.report().2["components"]["bridge_handshake"]["ready"],
        false
    );
    manager.shutdown().await;
    config.plugin = root.0.join("missing.mjs");
    assert!(Manager::new(config, root.0.clone(), ledger, core, health).is_err());
    assert_eq!(fs::read_dir(root.0.join("hosts")).unwrap().count(), 0);
}

fn provider() -> (ChildGuard, u16) {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../probes/opencode/mock_provider.py");
    let mut child = ChildGuard(
        Command::new("python3")
            .arg(path)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(child.0.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    (
        child,
        line.trim()
            .parse()
            .expect("fake provider did not publish its private port"),
    )
}
async fn provider_report(port: u16) -> Value {
    use bytes::Bytes;
    use http_body_util::{BodyExt, Empty};
    use hyper_util::rt::TokioIo;
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let response = sender
        .send_request(
            hyper::Request::builder()
                .uri("/")
                .header("Host", format!("127.0.0.1:{port}"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    let value: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    task.abort();
    value
}
async fn provider_requests(port: u16) -> u64 {
    provider_report(port).await["requests"].as_u64().unwrap()
}
fn real_config(executable: PathBuf, plugin: PathBuf, port: u16) -> Config {
    Config {
        allowed_roots: vec![std::env::temp_dir()],
        session_events: false,
        executable,
        plugin,
        providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{port}/v1"),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}}),
        native_tools: Default::default(),
        mc_ui: Default::default(),
    }
}
async fn native_fixture(
    budget_ms: u64,
) -> (
    Scratch,
    Managed,
    Arc<crate::native_tools::tests::FakeAft>,
    SessionHandle,
    SharedLedger,
) {
    native_fixture_with_core(budget_ms, |_| Arc::new(Core(std::sync::Mutex::new(vec![])))).await
}

/// `native_fixture` with the manager's core client built over the fixture's ledger.
async fn native_fixture_with_core(
    budget_ms: u64,
    core: impl FnOnce(SharedLedger) -> Arc<dyn CoreClient>,
) -> (
    Scratch,
    Managed,
    Arc<crate::native_tools::tests::FakeAft>,
    SessionHandle,
    SharedLedger,
) {
    let root = Scratch(scratch::scratch("fake-native-tools"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    let mut instance = Manager::new(
        fake_config(&root.0, true),
        root.0.clone(),
        ledger.clone(),
        core(ledger.clone()),
        health,
    )
    .unwrap();
    let owner = crate::native_tools::tests::FakeAft::new(budget_ms);
    instance.config.native_tools.enabled = true;
    instance.native_provider = Some(owner.clone());
    let manager = Managed::new(instance);
    let session = manager
        .open_session(
            "caller",
            OpenOptions {
                scope: Some(&crate::native_tools::tests::scope()),
                native_tools: &crate::native_tools::tests::selections(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (root, manager, owner, session, ledger)
}

async fn native_http(manager: &Manager, path: &str, mut body: Value) -> Value {
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper_util::rt::TokioIo;
    let slot = manager.slot("caller").await;
    let live_guard = slot.lock().await;
    let live = live_guard.as_ref().unwrap();
    let token = live.launch.token.clone();
    body["session_id"] = json!(live.session.native_id.0);
    drop(live_guard);
    body["protocol_version"] = json!(2);
    body["request_id"] = json!("00000000-0000-0000-0000-000000000001");
    let address = manager.bridge.url.strip_prefix("http://").unwrap();
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let response = sender
        .send_request(
            hyper::Request::builder()
                .method("POST")
                .uri(path)
                .header("Host", address)
                .header("Authorization", format!("Bearer {token}"))
                .header("Content-Type", "application/json")
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let reply =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    task.abort();
    reply
}

#[tokio::test]
async fn native_call_reaches_owner_with_host_call_id() {
    let (_root, manager, owner, session, _) = native_fixture(1000).await;
    let reply = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"read","call_id":"call_host_exact","args":{"filePath":"src/main.rs"}}),
    )
    .await;
    assert_eq!(reply["result"]["outcome"], "completed");
    let requests = owner.requests.lock().unwrap();
    let (bound, call) = requests
        .iter()
        .find(|(_, body)| body["name"] == "read")
        .expect("module did not forward to AFT");
    assert_eq!(bound, &session.native_id.0);
    assert_eq!(
        call["tool_call_id"], "call_host_exact",
        "host call id changed"
    );
    assert_eq!(call["call_key"], "call_host_exact");
    assert_eq!(call["preset"], "head");
    assert_eq!(call["arguments"], json!({"filePath":"src/main.rs"}));
    assert_eq!(call["schema_pin"], format!("tp1:read:{}:1", "a".repeat(64)));
    assert_eq!(
        *owner.opens.lock().unwrap(),
        vec![
            (None, crate::native_tools::tests::scope()),
            (
                Some(session.native_id.0.clone()),
                crate::native_tools::tests::scope()
            )
        ]
    );
}

#[tokio::test]
async fn native_owner_outage_never_changes_frozen_catalog() {
    let (_root, manager, owner, _, _) = native_fixture(1000).await;
    let before = native_http(&manager, "/bridge/v2/native-tools/catalog", json!({})).await
        ["catalog"]
        .clone();
    owner.mode.store(1, std::sync::atomic::Ordering::SeqCst);
    let reply = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"read","call_id":"call_down","args":{}}),
    )
    .await;
    assert_eq!(reply["result"]["outcome"], "provider_unavailable");
    assert_eq!(reply["result"]["message"], "provider_unavailable: aft");
    for _ in 0..3 {
        let after = native_http(&manager, "/bridge/v2/native-tools/catalog", json!({})).await
            ["catalog"]
            .clone();
        assert_eq!(
            after["tools"], before["tools"],
            "owner outage removed tools"
        );
        assert_eq!(
            after["tools"].as_array().unwrap().len(),
            6,
            "owner outage removed tools"
        );
        assert_eq!(
            after.to_string().as_bytes(),
            before.to_string().as_bytes(),
            "session tool bytes changed"
        );
    }
}

#[tokio::test]
async fn native_execution_honors_owner_deadline_not_fixed_budget() {
    let (_root, manager, owner, _, _) = native_fixture(25).await;
    owner.mode.store(2, std::sync::atomic::Ordering::SeqCst);
    let reply = tokio::time::timeout(
        Duration::from_millis(500),
        native_http(
            &manager,
            "/bridge/v2/native-tools/execute",
            json!({"tool":"bash","call_id":"call_deadline","args":{"command":"hold","wait":true}}),
        ),
    )
    .await
    .expect("fixed module deadline replaced AFT deadline");
    assert_eq!(reply["result"]["outcome"], "deadline_exceeded");
}

#[tokio::test]
async fn native_push_enters_ledger_as_system_notice() {
    let (_root, manager, owner, session, ledger) = native_fixture(1000).await;
    owner.mode.store(5, std::sync::atomic::Ordering::SeqCst);
    native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"bash","call_id":"call_notice","args":{"command":"background"}}),
    )
    .await;
    let receipt = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let receipt = {
                ledger
                    .lock()
                    .unwrap()
                    .session_receipts(&session.id)
                    .unwrap()
                    .into_iter()
                    .find(|receipt| matches!(receipt.state, ReceiptState::Landed { .. }))
            };
            if let Some(receipt) = receipt {
                break receipt;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Push never reached delivery ledger");
    assert_eq!(receipt.request.origin, DeliveryOrigin::SystemNotice);
    assert_eq!(receipt.request.class, DeliveryClass::Steer);
    assert!(receipt.request.text.contains("NOTICE_MARKER"));
    assert!(
        matches!(receipt.request.caller, DeliveryCaller::Provider { ref provider, ref scope, .. } if provider.0 == "aft" && *scope == crate::native_tools::tests::scope().ledger_id())
    );
    assert!(ledger
        .lock()
        .unwrap()
        .pending_callbacks()
        .unwrap()
        .iter()
        .any(|callback| callback.receipt.request.delivery_id == receipt.request.delivery_id));
}

/// Core answers `delivery.still_current` only for effects it issued itself; for any
/// other id it refuses with `unknown_effect`.
struct UnknownEffectCore(std::sync::Mutex<Vec<(String, Vec<u8>)>>);
#[async_trait]
impl CoreClient for UnknownEffectCore {
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        self.0.lock().unwrap().push((op.into(), body));
        Err(CoreError {
            code: Some("unknown_effect".into()),
            message: "core never issued this effect id".into(),
        })
    }
}

/// The receipt of the first system notice a provider push put on `session`.
async fn provider_notice(ledger: &SharedLedger, session: &SessionHandle) -> Receipt {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notice = ledger
                .lock()
                .unwrap()
                .session_receipts(&session.id)
                .unwrap()
                .into_iter()
                .find(|receipt| receipt.request.origin == DeliveryOrigin::SystemNotice);
            if let Some(notice) = notice {
                break notice;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the provider push never reached the delivery ledger")
}

#[tokio::test]
async fn provider_notice_is_current_locally_and_reaches_the_host() {
    let core = Arc::new(UnknownEffectCore(Default::default()));
    let wake = Arc::new(tokio::sync::Notify::new());
    let inner = core.clone();
    let mut relay = None;
    let (_root, manager, owner, session, ledger) = native_fixture_with_core(1000, |ledger| {
        let client: Arc<dyn CoreClient> =
            Arc::new(crate::runner::RunnerCore::new(inner, ledger, wake));
        relay = Some(client.clone());
        client
    })
    .await;
    owner.mode.store(5, std::sync::atomic::Ordering::SeqCst);
    native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"bash","call_id":"call_notice","args":{"command":"background"}}),
    )
    .await;
    let notice = provider_notice(&ledger, &session).await;
    let landed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let receipt = ledger
                .lock()
                .unwrap()
                .record(&notice.request.delivery_id)
                .unwrap()
                .unwrap();
            if matches!(receipt.state, ReceiptState::Landed { .. }) {
                break receipt;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a provider notice never reached the host");
    assert!(matches!(
        landed.state,
        ReceiptState::Landed {
            evidence: LandedEvidence::HostHistory { .. },
            ..
        }
    ));
    // Its receipts settle in the module's own ledger: the outbox drains without core.
    let pending = ledger.lock().unwrap().pending_callbacks().unwrap().len();
    assert!(pending > 0);
    assert_eq!(
        core_client::drain_once(&ledger, relay.unwrap().as_ref(), &Health::default())
            .await
            .unwrap(),
        pending
    );
    assert!(
        core.0.lock().unwrap().is_empty(),
        "a provider notice's currentness or receipt went to core"
    );
}

#[tokio::test]
async fn native_execution_outlives_gate_and_connection_budgets() {
    let (_root, manager, owner, _, _) = native_fixture(3000).await;
    owner.mode.store(4, std::sync::atomic::Ordering::SeqCst);
    let reply = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"bash","call_id":"call_long","args":{"command":"long","wait":true}}),
    )
    .await;
    assert_eq!(
        reply["result"]["outcome"], "completed",
        "gate/connection budget truncated tool execution"
    );
}

#[tokio::test]
async fn native_missing_scope_offers_no_provider_tools_or_bare_fallback() {
    let root = Scratch(scratch::scratch("native-missing-scope"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.native_tools_configured(true);
    let mut instance = Manager::new(
        fake_config(&root.0, true),
        root.0.clone(),
        ledger,
        Arc::new(Core(std::sync::Mutex::new(vec![]))),
        health.clone(),
    )
    .unwrap();
    let owner = crate::native_tools::tests::FakeAft::new(1000);
    instance.config.native_tools.enabled = true;
    instance.health.native_tools_configured(true);
    instance.native_provider = Some(owner.clone());
    let manager = Managed::new(instance);
    let session = manager
        .open_session(
            "caller",
            OpenOptions {
                native_tools: &crate::native_tools::tests::selections(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        owner.opens.lock().unwrap().is_empty(),
        "missing scope opened a bare provider route"
    );
    assert!(owner.requests.lock().unwrap().is_empty());
    let reply = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"read","call_id":"call_missing","args":{}}),
    )
    .await;
    assert_eq!(reply["result"]["outcome"], "session_scope_missing");
    let slot = manager.slot("caller").await;
    let live = slot.lock().await;
    let state = live
        .as_ref()
        .unwrap()
        .host
        .record()
        .unwrap()
        .state_dir
        .clone();
    let env: Value =
        serde_json::from_slice(&fs::read(state.join("captured.json")).unwrap()).unwrap();
    assert_eq!(env["THALAMUS_NATIVE_TOOLS"], Value::Null);
    assert_eq!(
        health.report().2["components"]["native_tools"]["sessions"]["caller"]["reason"],
        "no session scope: provider tools not offered"
    );
    assert_eq!(live.as_ref().unwrap().session, session);
}

#[tokio::test]
async fn native_catalog_outage_refuses_open_retryably_before_host_launch() {
    let root = Scratch(scratch::scratch("native-catalog-outage"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let mut instance = Manager::new(
        fake_config(&root.0, true),
        root.0.clone(),
        ledger,
        Arc::new(Core(std::sync::Mutex::new(vec![]))),
        Arc::new(Health::default()),
    )
    .unwrap();
    let owner = crate::native_tools::tests::FakeAft::new(1000);
    owner.mode.store(1, std::sync::atomic::Ordering::SeqCst);
    instance.config.native_tools.enabled = true;
    instance.native_provider = Some(owner.clone());
    let manager = Managed::new(instance);
    let reply =
        open_managed_with(&manager, &root.0, crate::native_tools::tests::selections()).await;
    // A launch carries its open id, so the refusal is recorded and replayed with the
    // reserved session marked lost.
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["error"], "native_catalog_unavailable");
    assert_eq!(reply["module_id"], "aft");
    assert_eq!(reply["retryable"], true);
    assert_eq!(reply["ended"], "host_lost");
    assert!(
        !root.0.join("hosts").exists(),
        "catalog outage launched a partial-tool host"
    );
    assert_eq!(
        owner.opens.lock().unwrap()[0].1,
        crate::native_tools::tests::scope()
    );
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE_BIN; private real OpenCode and quota-free fake AFT/provider routes"]
async fn real_opencode_native_tools_off_and_on_provider_envelope() {
    let executable = PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE_BIN").expect("set THALAMUS_OPENCODE_BIN"),
    );
    let plugin =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../opencode-plugin/thalamus/index.mjs");
    for enabled in [false, true] {
        for model in ["probe", "gpt-5-probe"] {
            let root = Scratch(scratch::scratch("real-native-tools"));
            let (_store, ledger) = open(&root.0.join("ledger.db"));
            let (_provider, port) = provider();
            let mut config = real_config(executable.clone(), plugin.clone(), port);
            config.providers["model"] = json!(format!("probe/{model}"));
            config.providers["provider"]["probe"]["models"][model] =
                json!({"name":model,"limit":{"context":32768,"output":1024}});
            let mut instance = Manager::new(
                config,
                root.0.clone(),
                ledger,
                Arc::new(Core(std::sync::Mutex::new(vec![]))),
                Arc::new(Health::default()),
            )
            .unwrap();
            let owner = crate::native_tools::tests::FakeAft::new(3000);
            instance.config.native_tools.enabled = enabled;
            instance.native_provider =
                enabled.then(|| owner.clone() as Arc<dyn crate::native_tools::Provider>);
            let manager = Managed::new(instance);
            let session = manager
                .open_session(
                    "caller",
                    OpenOptions {
                        scope: Some(&crate::native_tools::tests::scope()),
                        native_tools: &crate::native_tools::tests::selections(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            manager
                .deliver(
                    "caller",
                    DeliveryRequest {
                        delivery_id: DeliveryId("tool-turn".into()),
                        session: session.id.clone(),
                        class: DeliveryClass::Steer,
                        origin: DeliveryOrigin::Person,
                        text: "TOOL_TURN".into(),
                        caller: DeliveryCaller::Core,
                        hold_limit: None,
                    },
                )
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(15), async {
                while provider_requests(port).await < 2 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("host never completed tool loop");
            let captures = provider_report(port).await["captures"]
                .as_array()
                .unwrap()
                .clone();
            let definitions =
                |capture: &Value| capture["body"]["tools"].as_array().unwrap().clone();
            assert_eq!(
                definitions(&captures[0]),
                definitions(&captures[1]),
                "tool definitions changed across model steps"
            );
            let defs = definitions(&captures[0]);
            let names: Vec<_> = defs
                .iter()
                .map(|t| t["function"]["name"].as_str().unwrap())
                .collect();
            let unique: std::collections::HashSet<_> = names.iter().collect();
            assert_eq!(
                unique.len(),
                names.len(),
                "duplicate builtin names in outgoing request"
            );
            assert!(!names.contains(&"shell") && !names.contains(&"patch"));
            assert!(names.contains(&"read") && names.contains(&"bash"));
            assert_eq!(names.contains(&"edit"), model == "probe");
            assert_eq!(names.contains(&"write"), model == "probe");
            assert_eq!(names.contains(&"apply_patch"), model != "probe");
            if enabled {
                for name in ["read", "bash", "outline"] {
                    let def = defs.iter().find(|t| t["function"]["name"] == name).unwrap();
                    assert_eq!(def["function"]["description"], format!("AFT OWNER {name}"));
                    let catalog = crate::native_tools::tests::catalog(3000);
                    let expected = catalog["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|t| t["name"] == name)
                        .unwrap();
                    // OpenCode may add a $schema marker, but must preserve the owner's
                    // properties and additionalProperties restriction sent to the model.
                    assert_eq!(
                        def["function"]["parameters"]["properties"],
                        expected["input_schema"]["properties"]
                    );
                    assert_eq!(def["function"]["parameters"]["additionalProperties"], false);
                }
                let calls = owner.requests.lock().unwrap();
                let (native, call) = calls
                    .iter()
                    .find(|(_, call)| call["name"] == "bash")
                    .expect("real host bypassed module/AFT route");
                assert_eq!(native, &session.native_id.0);
                assert_eq!(call["tool_call_id"], "call_probe");
                assert!(captures[1]["body"]["messages"]
                    .to_string()
                    .contains("AFT_MODULE_EXECUTED"));
            } else {
                assert!(
                    owner.opens.lock().unwrap().is_empty(),
                    "flag-off connected to AFT"
                );
                assert!(!names.contains(&"outline"));
                let bash = defs
                    .iter()
                    .find(|t| t["function"]["name"] == "bash")
                    .unwrap();
                assert_ne!(bash["function"]["description"], "AFT OWNER bash");
                assert!(captures[1]["body"]["messages"]
                    .to_string()
                    .contains("PROBE_TOOL"));
            }
            println!("OpenCode 1.18.35 native_tools={enabled} model={model}: {} captured requests, {} unique tools; builtin and module-call controls passed", captures.len(), names.len());
            manager.shutdown().await;
        }
    }
}

/// Launch `caller`'s host the way the runner does, with the native tool scope.
async fn open_managed_with(
    manager: &Manager,
    root: &std::path::Path,
    native_tools: Vec<crate::native_tools::Selection>,
) -> Value {
    let params = crate::management::OpenParams {
        project_root: root.to_string_lossy().into_owned(),
        model: None,
        native_id: None,
        scope: Some(crate::native_tools::tests::scope()),
        native_tools,
        open_id: uuid::Uuid::new_v4(),
        bootstrap: Default::default(),
        model_variant: None,
        runner_session_ref: None,
    };
    manager.open_managed("caller", &params, None).await.unwrap()
}

async fn native_policy_fixture(
    policy: Option<Value>,
    enabled: bool,
) -> (
    Scratch,
    Managed,
    Arc<crate::native_tools::tests::FakeAft>,
    Value,
) {
    let root = Scratch(scratch::scratch("native-policy"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let mut instance = Manager::new(
        fake_config(&root.0, true),
        root.0.clone(),
        ledger,
        Arc::new(Core(std::sync::Mutex::new(vec![]))),
        Arc::new(Health::default()),
    )
    .unwrap();
    let owner = crate::native_tools::tests::FakeAft::new(1000);
    instance.config.native_tools.enabled = enabled;
    instance.native_provider =
        enabled.then(|| owner.clone() as Arc<dyn crate::native_tools::Provider>);
    let manager = Managed::new(instance);
    let policy = policy
        .map(|policy| serde_json::from_value(policy).unwrap())
        .unwrap_or_default();
    let reply = open_managed_with(&manager, &root.0, policy).await;
    (root, manager, owner, reply)
}

#[tokio::test]
async fn native_policy_absent_or_empty_opens_no_provider_route() {
    for policy in [None, Some(json!([]))] {
        let (_root, manager, owner, reply) = native_policy_fixture(policy, true).await;
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(
            reply["native_tools"],
            json!([]),
            "absent policy registered tools"
        );
        assert!(
            owner.opens.lock().unwrap().is_empty(),
            "absent policy opened provider route"
        );
        let slot = manager.slot("caller").await;
        let live = slot.lock().await;
        let live = live.as_ref().unwrap();
        let env: Value = serde_json::from_slice(
            &fs::read(live.host.record().unwrap().state_dir.join("captured.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(env["THALAMUS_NATIVE_TOOLS"], Value::Null);
    }
}

#[tokio::test]
async fn native_open_echoes_only_registered_names_and_freezes_policy() {
    let policy = json!([{ "module_id":"aft","preset":"reader","allow":["read","missing"] }]);
    let (root, manager, owner, reply) = native_policy_fixture(Some(policy.clone()), true).await;
    assert_eq!(reply["ok"], true, "{reply}");
    let expected =
        json!([{"module_id":"aft","preset":"reader","names":["read"],"dropped":["missing"]}]);
    assert_eq!(
        reply["native_tools"], expected,
        "open did not echo registered names"
    );
    let catalog = native_http(&manager, "/bridge/v2/native-tools/catalog", json!({})).await;
    assert_eq!(
        catalog["catalog"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["read"]
    );
    let rejected = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"edit","call_id":"not_allowed","args":{}}),
    )
    .await;
    assert_eq!(rejected["result"]["code"], "tool_not_selected");
    let executed = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"read","call_id":"reader_call","args":{}}),
    )
    .await;
    assert_eq!(executed["result"]["outcome"], "completed");
    assert_eq!(
        owner.requests.lock().unwrap().last().unwrap().1["preset"],
        "reader"
    );
    let changed = serde_json::from_value(json!([{"module_id":"aft","allow":["edit"]}])).unwrap();
    assert_eq!(
        open_managed_with(&manager, &root.0, changed).await["error"],
        "unsupported_policy"
    );
}

#[tokio::test]
async fn native_disabled_and_empty_selection_never_register_plugin_tools() {
    let policy = json!([{ "module_id":"aft","allow":["missing"] }]);
    for enabled in [false, true] {
        let (_root, manager, owner, reply) =
            native_policy_fixture(Some(policy.clone()), enabled).await;
        assert_eq!(reply["ok"], true, "{reply}");
        if !enabled {
            assert_eq!(reply["native_tools"], json!([]));
            assert!(owner.opens.lock().unwrap().is_empty());
        } else {
            assert_eq!(
                reply["native_tools"],
                json!([{"module_id":"aft","preset":null,"names":[],"dropped":["missing"]}])
            );
        }
        let slot = manager.slot("caller").await;
        let live = slot.lock().await;
        let live = live.as_ref().unwrap();
        let env: Value = serde_json::from_slice(
            &fs::read(live.host.record().unwrap().state_dir.join("captured.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(env["THALAMUS_NATIVE_TOOLS"], Value::Null);
    }
}

#[tokio::test]
async fn native_call_stamps_worker_preset_or_omits_it_when_absent() {
    for preset in [None, Some("worker")] {
        let mut entry = json!({"module_id":"aft","allow":["read"]});
        if let Some(preset) = preset {
            entry["preset"] = json!(preset);
        }
        let (_root, manager, owner, reply) =
            native_policy_fixture(Some(json!([entry])), true).await;
        assert_eq!(reply["ok"], true, "{reply}");
        let reply = native_http(
            &manager,
            "/bridge/v2/native-tools/execute",
            json!({"tool":"read","call_id":"preset_call","args":{}}),
        )
        .await;
        assert_eq!(reply["result"]["outcome"], "completed");
        let requests = owner.requests.lock().unwrap();
        let body = &requests.last().unwrap().1;
        assert_eq!(
            body.get("preset"),
            preset.map(|p| json!(p)).as_ref(),
            "execution preset changed"
        );
    }
}

#[tokio::test]
async fn native_two_providers_execute_on_the_resolved_module_routes() {
    let root = Scratch(scratch::scratch("native-two-providers"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let mut instance = Manager::new(
        fake_config(&root.0, true),
        root.0.clone(),
        ledger,
        Arc::new(Core(std::sync::Mutex::new(vec![]))),
        Arc::new(Health::default()),
    )
    .unwrap();
    let owner = crate::native_tools::tests::FakeAft::new(1000);
    let mut catalog = crate::native_tools::tests::catalog(1000);
    catalog["tools"] = json!([catalog["tools"][0].clone()]);
    catalog["tools"][0]["name"] = json!("inspect_repo");
    owner
        .catalogs
        .lock()
        .unwrap()
        .insert("repository".into(), catalog);
    instance.config.native_tools.enabled = true;
    instance.native_provider = Some(owner.clone());
    let manager = Managed::new(instance);
    let selections = serde_json::from_value(
        json!([{"module_id":"aft","allow":["read"]},{"module_id":"repository","preset":"worker"}]),
    )
    .unwrap();
    let reply = open_managed_with(&manager, &root.0, selections).await;
    assert_eq!(
        reply["native_tools"],
        json!([{"module_id":"aft","preset":null,"names":["read"],"dropped":[]},{"module_id":"repository","preset":"worker","names":["inspect_repo"],"dropped":[]}])
    );
    for (name, target) in [("read", "aft"), ("inspect_repo", "repository")] {
        let reply = native_http(
            &manager,
            "/bridge/v2/native-tools/execute",
            json!({"tool":name,"call_id":format!("call_{name}"),"args":{}}),
        )
        .await;
        assert_eq!(reply["result"]["outcome"], "completed", "{reply}");
        assert_eq!(owner.targets.lock().unwrap().last().unwrap(), target);
    }
    owner.mode.store(2, std::sync::atomic::Ordering::SeqCst);
    let first = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"read","call_id":"shared_call","args":{}}),
    );
    let second = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if owner
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, body)| body["tool_call_id"] == "shared_call")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let reply = native_http(
            &manager,
            "/bridge/v2/native-tools/execute",
            json!({"tool":"inspect_repo","call_id":"shared_call","args":{}}),
        )
        .await;
        native_http(
            &manager,
            "/bridge/v2/native-tools/cancel",
            json!({"call_id":"shared_call"}),
        )
        .await;
        reply
    };
    let (first, second) = tokio::join!(first, second);
    assert_eq!(second["result"]["code"], "duplicate_call_id");
    assert_eq!(first["result"]["outcome"], "cancelled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_closes_open_session_and_erases_only_its_private_history() {
    let root = Scratch(scratch::scratch("delete-private"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let manager = Managed::new(
        Manager::new(
            fake_config(&root.0, true),
            root.0.clone(),
            ledger.clone(),
            Arc::new(Core(Default::default())),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let session = manager
        .open_session(
            "owner",
            OpenOptions {
                project_root: Some(&root.0),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        manager.delete("other", &session.id).await,
        json!({"ok":false,"error":"not_admitted"})
    );
    assert_eq!(
        manager
            .delete("owner", &SessionId("never-existed".into()))
            .await,
        json!({"ok":false,"error":"not_admitted"})
    );
    let reply = manager.delete("owner", &session.id).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["steps"][0]["result"], "not_applicable");
    assert_eq!(reply["steps"][1]["result"], "deleted");
    assert!(manager.slot("owner").await.lock().await.is_none());
    assert!(!root.0.join(&session.host.id.0).exists());
    assert!(root.0.join("ledger.db").exists());
    assert_eq!(
        manager.delete("owner", &session.id).await["steps"][2]["result"],
        "already_gone"
    );
    assert_eq!(
        manager
            .open_session(
                "owner",
                OpenOptions {
                    native: Some(&session.native_id),
                    project_root: Some(&root.0),
                    ..Default::default()
                }
            )
            .await
            .unwrap_err(),
        Refusal::ResumeUnsupported
    );
    assert!(ledger
        .lock()
        .unwrap()
        .agent_session_records()
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires THALAMUS_OPENCODE_BIN (OpenCode 1.18.35); private host only, no model calls"]
async fn real_private_host_delete_after_shutdown() {
    let root = Scratch(scratch::scratch("real-delete-private"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let mut config = fake_config(&root.0, true);
    config.executable = PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE_BIN").expect("THALAMUS_OPENCODE_BIN is required"),
    );
    config.plugin = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../opencode-plugin/thalamus/index.mjs")
        .canonicalize()
        .unwrap();
    let manager = Managed::new(
        Manager::new(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(Default::default())),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let options = OpenOptions {
        project_root: Some(&root.0),
        ..Default::default()
    };
    let session = manager.open_session("owner", options).await.unwrap();
    // A stopped host, as after a module restart, keeps its private history until
    // the session is deleted.
    manager.shutdown().await;
    assert!(root.0.join(&session.host.id.0).exists());
    let reply = manager.delete("owner", &session.id).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["steps"][1]["result"], "deleted");
    let repeat = manager.delete("owner", &session.id).await;
    assert_eq!(repeat["ok"], true);
    assert!(repeat["steps"]
        .as_array()
        .unwrap()
        .iter()
        .all(|step| step["result"] == "already_gone"));
    assert!(!root.0.join(&session.host.id.0).exists());
    assert_eq!(
        manager
            .open_session(
                "owner",
                OpenOptions {
                    native: Some(&session.native_id),
                    ..options
                }
            )
            .await
            .unwrap_err(),
        Refusal::ResumeUnsupported
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_closed_private_history_never_restarts_a_host() {
    let root = Scratch(scratch::scratch("delete-without-restart"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let config = fake_config(&root.0, true);
    let executable = config.executable.clone();
    let manager = Managed::new(
        Manager::new(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(Default::default())),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let options = OpenOptions {
        project_root: Some(&root.0),
        ..Default::default()
    };
    let session = manager.open_session("owner", options).await.unwrap();
    // Stop the host as a module restart does; its history stays until deletion.
    manager.shutdown().await;
    let path = root.0.join(&session.host.id.0);
    assert!(
        path.exists(),
        "stopping the host removed private history before permanent deletion"
    );
    let outside = root.0.join("operator-sentinel.db");
    fs::write(&outside, b"unrelated history").unwrap();
    std::os::unix::fs::symlink(&outside, path.join("outside-link")).unwrap();
    let restarted = root.0.join("host-restarted");
    fs::write(
        &executable,
        format!(
            "#!/bin/sh\nprintf restarted > '{}'\nexit 1\n",
            restarted.display()
        ),
    )
    .unwrap();
    let reply = manager.delete("owner", &session.id).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(
        !restarted.exists(),
        "delete restarted or probed a stopped host"
    );
    assert!(!path.exists());
    assert_eq!(fs::read(&outside).unwrap(), b"unrelated history");
    let repeat = manager.delete("owner", &session.id).await;
    assert!(repeat["steps"]
        .as_array()
        .unwrap()
        .iter()
        .all(|s| s["result"] == "already_gone"));
    assert_eq!(
        manager
            .open_session(
                "owner",
                OpenOptions {
                    native: Some(&session.native_id),
                    ..options
                }
            )
            .await
            .unwrap_err(),
        Refusal::ResumeUnsupported
    );
}

#[tokio::test]
async fn read_status_reports_observed_host_exit_without_inventing_usage() {
    let root = Scratch(scratch::scratch("read-status-exit"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let manager = Managed::new(
        Manager::new(
            fake_config(&root.0, true),
            root.0.clone(),
            ledger,
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let session = open_plain(&manager, "caller", None).await.unwrap();
    let status = manager.status("caller", &session.id).await.unwrap();
    assert_eq!(status.state, thalamus_harness::read_surface::State::Idle);
    assert!(status.usage_total.is_none());
    assert!(status.result_text.is_none());
    let process = {
        let slot = manager.slot("caller").await;
        let live = slot.lock().await;
        live.as_ref()
            .unwrap()
            .host
            .record()
            .unwrap()
            .process
            .clone()
    };
    thalamus_harness::process_identity::signal_checked(
        &process,
        thalamus_harness::process_identity::KILL,
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while thalamus_harness::process_identity::read_identity(process.pid)
            .unwrap()
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let ended = manager.status("caller", &session.id).await.unwrap();
    assert_eq!(ended.state, thalamus_harness::read_surface::State::Ended);
    assert_eq!(ended.ended_reason, Some(ExitReason::Unknown));
    assert!(ended.usage_total.is_none());
}
