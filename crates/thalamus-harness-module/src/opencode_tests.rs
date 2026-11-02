use super::*;
#[path = "core_open_tests.rs"]
mod core_open;
#[path = "lane_tests.rs"]
mod lanes;
#[path = "native_gate_tests.rs"]
mod native_gate;
use crate::tests::open;
use crate::tests::scratch;
use std::{
    fs,
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    time::Duration,
};
use thalamus_harness::ledger::*;

#[test]
fn supervisor_version_skew_has_a_named_retryable_refusal() {
    let error = host::HostError::Io(std::io::Error::other(thalamus_host_supervisor::VersionSkew));
    assert_eq!(
        super::host_error_code(&error),
        "host_supervisor_version_skew"
    );
    let refusal = super::host_refusal(error);
    assert_eq!(refusal, Refusal::HostSupervisorVersionSkew);
    assert_eq!(
        serde_json::to_value(&refusal).unwrap(),
        json!("host_supervisor_version_skew")
    );
    assert!(refusal.retryable());
}

#[test]
fn supervisor_startup_failure_retains_its_status_and_is_retryable() {
    use std::os::unix::process::ExitStatusExt;
    let error = host::HostError::Io(std::io::Error::other(
        thalamus_host_supervisor::StartupFailed {
            status: Some(std::process::ExitStatus::from_raw(23 << 8)),
            detail: "before handshake: EOF".into(),
        },
    ));
    assert_eq!(
        super::host_error_code(&error),
        "host_supervisor_startup_failed"
    );
    let refusal = super::host_refusal(error);
    assert!(refusal.retryable());
    let Refusal::HostSupervisorStartupFailed(detail) = refusal else {
        panic!("startup failure lost its named refusal");
    };
    assert!(
        detail.contains("host_supervisor_startup_failed") && detail.contains("exit status: 23"),
        "{detail}"
    );
}

#[test]
fn module_prepares_tool_output_limits_for_a_complete_daemon_frame() {
    let mut providers = json!({"tool_output":{"max_bytes":1,"max_lines":1}});
    super::prepare_tool_output_limits(&mut providers);
    let limit = subc_protocol::MAX_DELIVERED_FRAME_LEN as u64;
    assert_eq!(providers["tool_output"]["max_bytes"].as_u64(), Some(limit));
    assert_eq!(
        providers["tool_output"]["max_lines"].as_u64(),
        Some(limit + 1)
    );
}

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
pub(crate) fn fake_config(root: &std::path::Path, bridge: bool) -> Config {
    let executable = root.join("opencode");
    crate::tests::executable_fixture::write_fixture_executable(
        &executable,
        &include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py").replace(
            r#"result = {"id": "ses_fake"}"#,
            r#"result = {"id": "ses_fake", "directory": self.headers.get("x-opencode-directory")}"#,
        ),
        || {},
    );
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
        hosts: Default::default(),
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
            ("harness_ui".into(), 1),
            ("high_water".into(), 1)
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
    let manager_error = Manager::new(config, root.0.clone(), ledger, Arc::new(Health::default()))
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
            health.clone(),
        )
        .expect("valid configuration did not initialize the adapter"),
    ));
    assert!(
        !root.0.join("hosts").exists(),
        "idle configuration spawned a host"
    );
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
    assert!(crate::wire::configure_opencode(
        Config::from_path(root.0.join("absent-harness.json")),
        root.0.clone(),
        ledger,
        store,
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
    let manager =
        Managed::new(Manager::new(config, root.0.clone(), ledger, health.clone()).unwrap());
    assert_eq!(
        open_plain(&manager, "caller", None).await,
        Err(Refusal::HostVersionUnsupported)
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
        // The runner's id prefix: only the runner's own deliveries (and providers'
        // notices) are current when the host is offered them.
        delivery_id: DeliveryId(format!("{}{id}", crate::runner::DELIVERY_PREFIX)),
        session: session.id.clone(),
        class,
        origin,
        text: if origin == DeliveryOrigin::SystemNotice {
            "<notice>LOCAL_NOTICE</notice>"
        } else {
            id
        }
        .into(),
        template: None,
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
async fn fake_host_bridge_and_runner_run_end_to_end() {
    let root = Scratch(scratch::scratch("fake-opencode-wiring"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.connected(true);
    health.storage(None);
    let manager = Managed::new(
        Manager::new(
            fake_config(&root.0, true),
            root.0.clone(),
            ledger.clone(),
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
        Err(Refusal::SessionGone)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn module_shutdown_preserves_the_native_session_for_resume() {
    let root = Scratch(scratch::scratch("shutdown-retains-native-session"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let manager = Managed::new(
        Manager::new(
            fake_config(&root.0, true),
            root.0.clone(),
            ledger.clone(),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let session = open_plain(&manager, "owner", None).await.unwrap();
    manager.shutdown().await;
    let checkpoint: Value = ledger
        .lock()
        .unwrap()
        .adapter_checkpoint("opencode-v1", &session.id)
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint["status"], "Idle");
    assert!(root.0.join(&session.host.id.0).exists());
}
#[tokio::test]
async fn missing_plugin_never_admits_or_dispatches_a_session() {
    let root = Scratch(scratch::scratch("missing-opencode-plugin"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    let mut config = fake_config(&root.0, false);
    let manager = Managed::new(
        Manager::new(
            config.clone(),
            root.0.clone(),
            ledger.clone(),
            health.clone(),
        )
        .unwrap(),
    );
    assert_eq!(
        open_plain(&manager, "caller", None).await,
        Err(Refusal::NotAdmitted)
    );
    assert_eq!(
        store
            .with_conn(
                |c| c.query_row("SELECT count(*) FROM harness_delivery", [], |r| r
                    .get::<_, i64>(0))
            )
            .unwrap(),
        0,
        "missing plugin reached delivery"
    );
    assert_eq!(
        health.report().2["components"]["bridge_handshake"]["ready"],
        false
    );
    manager.shutdown().await;
    config.plugin = root.0.join("missing.mjs");
    assert!(Manager::new(config, root.0.clone(), ledger, health).is_err());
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
/// Whether `request` is OpenCode's title request: its system message is OpenCode's stock
/// title prompt, not the session's system prompt.
fn is_title_request(request: &Value) -> bool {
    request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|message| {
            message["role"] == "system"
                && message["content"]
                    .to_string()
                    .contains("You are a title generator")
        })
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
        hosts: Default::default(),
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
    native_fixture_with_clock(budget_ms, false).await
}

async fn native_fixture_with_clock(
    budget_ms: u64,
    local_clock: bool,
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
        health,
    )
    .unwrap();
    if local_clock {
        instance.bridge = Bridge::on_test_runtime(instance.health.clone(), None).unwrap();
    }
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

async fn native_http(manager: &Manager, path: &str, body: Value) -> Value {
    let (status, reply) = native_http_status(manager, path, body).await;
    assert_eq!(status, 200);
    reply
}

/// A bridge request on the open session's launch, answered with its status and body.
async fn native_http_status(
    manager: &Manager,
    path: &str,
    mut body: Value,
) -> (hyper::StatusCode, Value) {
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
    let status = response.status();
    let reply =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    task.abort();
    (status, reply)
}

#[tokio::test]
async fn native_call_arguments_sized_to_a_delivered_frame_reach_the_provider() {
    let (_root, manager, owner, _session, _) = native_fixture(1000).await;
    // Larger than every other bridge path's 1 MiB cap, and the size of each of two
    // sibling calls a single model step can make while their message exceeds 4 MiB.
    let path = "p".repeat(2_200_000);
    let reply = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"read","call_id":"call_large","args":{"filePath":path}}),
    )
    .await;
    assert_eq!(reply["result"]["outcome"], "completed");
    let requests = owner.requests.lock().unwrap();
    let (_, call) = requests
        .iter()
        .find(|(_, body)| body["tool_call_id"] == "call_large")
        .expect("the large call did not reach the provider");
    assert_eq!(
        call["arguments"]["filePath"].as_str().map(str::len),
        Some(2_200_000)
    );
}

#[tokio::test]
async fn a_native_call_over_the_cap_is_refused_before_the_provider() {
    let (_root, manager, owner, _session, _) = native_fixture(1000).await;
    // Over the 4,128,768-byte cap, which a call this size cannot fit even before its
    // envelope.
    let path = "p".repeat(4_200_000);
    let (status, reply) = native_http_status(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"tool":"read","call_id":"call_over","args":{"filePath":path}}),
    )
    .await;
    assert_eq!(status, hyper::StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(reply, json!({"error":"body_limit"}));
    assert!(
        !owner
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["tool_call_id"] == "call_over"),
        "an over-cap call reached the provider"
    );
    // Every other bridge path keeps its 1 MiB cap.
    let (status, _) = native_http_status(
        &manager,
        "/bridge/v2/native-tools/catalog",
        json!({"padding":"p".repeat(1_100_000)}),
    )
    .await;
    assert_eq!(status, hyper::StatusCode::PAYLOAD_TOO_LARGE);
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
    let (_root, manager, owner, _, _) = native_fixture_with_clock(25, true).await;
    owner.mode.store(2, std::sync::atomic::Ordering::SeqCst);
    // The exact boundary is checked without sockets in native_tools' paused-clock
    // test. This integration checks the wire outcome with only a hang watchdog.
    let reply = tokio::time::timeout(
        Duration::from_secs(30),
        native_http(
            &manager,
            "/bridge/v2/native-tools/execute",
            json!({"tool":"bash","call_id":"call_deadline","args":{"command":"hold","wait":true}}),
        ),
    )
    .await
    .expect("native HTTP execution stalled");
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
    let (_root, manager, owner, session, ledger) = native_fixture(1000).await;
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
}

#[tokio::test]
async fn native_execution_outlives_gate_and_connection_budgets() {
    let (_root, manager, owner, _, _) = native_fixture_with_clock(3000, true).await;
    owner.mode.store(4, std::sync::atomic::Ordering::SeqCst);
    // The bridge uses a real socket; paused time can expire its header deadline
    // before the owner starts the deliberately slow execution.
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
            let mut instance =
                Manager::new(config, root.0.clone(), ledger, Arc::new(Health::default())).unwrap();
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
                        delivery_id: DeliveryId("llmr:tool-turn".into()),
                        session: session.id.clone(),
                        class: DeliveryClass::Steer,
                        origin: DeliveryOrigin::Person,
                        text: "TOOL_TURN".into(),
                        template: None,
                        caller: DeliveryCaller::Core,
                        hold_limit: None,
                    },
                )
                .await
                .unwrap();
            // Title requests carry OpenCode's own title prompt and no tools; only the
            // session's main steps are compared.
            let main_steps = |report: Value| -> Vec<Value> {
                report["captures"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|capture| !is_title_request(&capture["body"]))
                    .cloned()
                    .collect()
            };
            let needed = if enabled { 2 } else { 1 };
            let captures = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let steps = main_steps(provider_report(port).await);
                    if steps.len() >= needed {
                        return steps;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("host never sent the expected main steps");
            let definitions = |capture: &Value| {
                capture["body"]["tools"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            };
            if !enabled {
                // Every OpenCode built-in is switched off and the plan offered nothing, so
                // the model is offered no tool at all.
                assert!(
                    definitions(&captures[0]).is_empty(),
                    "built-in tools reached the model: {}",
                    captures[0]["body"]["tools"]
                );
                assert!(
                    owner.opens.lock().unwrap().is_empty(),
                    "flag-off connected to AFT"
                );
                println!("OpenCode 1.18.35 native_tools=false model={model}: no tool offered");
                manager.shutdown().await;
                continue;
            }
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
            // Exactly the plan's tools, as OpenCode offers them to this model: `apply_patch`
            // to gpt models, `edit` and `write` to the others.
            let mut expected: Vec<String> = crate::native_tools::tests::catalog(3000)["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap().to_owned())
                .filter(|name| match name.as_str() {
                    "apply_patch" => model != "probe",
                    "edit" | "write" => model == "probe",
                    _ => true,
                })
                .collect();
            expected.sort();
            let mut sorted: Vec<String> = names.iter().map(|n| n.to_string()).collect();
            sorted.sort();
            assert_eq!(
                sorted, expected,
                "the request offers other tools than the plan's"
            );
            {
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
            }
            println!("OpenCode 1.18.35 native_tools={enabled} model={model}: {} main steps, {} unique tools; plan-only and module-call controls passed", captures.len(), names.len());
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
        no_tools: false,
        submit: None,
        agent: None,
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
        Refusal::SessionGone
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
        Manager::new(config, root.0.clone(), ledger, Arc::new(Health::default())).unwrap(),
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
        Refusal::SessionGone
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_closed_private_history_never_restarts_a_host() {
    let root = Scratch(scratch::scratch("delete-without-restart"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let config = fake_config(&root.0, true);
    let executable = config.executable.clone();
    let manager = Managed::new(
        Manager::new(config, root.0.clone(), ledger, Arc::new(Health::default())).unwrap(),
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
        Refusal::SessionGone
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
    thalamus_harness::process_identity::signal_process(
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

/// A step hook that answers no run limits, as one that predates them would.
struct NoLimitsHook;
#[async_trait::async_trait]
impl crate::bridge::shim::StepHook for NoLimitsHook {
    async fn hold(&self, _: &str) -> Result<crate::bridge::shim::View, &'static str> {
        Ok((0, Arc::new(vec![])))
    }
    fn limits(&self, _: &str, _: Option<u64>, _: Option<u64>) {}
}

/// A step hook like `NoLimitsHook` that also declares it enforces run limits (the
/// output-token cap and the step limit), so sends carrying them are admitted.
struct LimitsHook;
#[async_trait::async_trait]
impl crate::bridge::shim::StepHook for LimitsHook {
    async fn hold(&self, _: &str) -> Result<crate::bridge::shim::View, &'static str> {
        Ok((0, Arc::new(vec![])))
    }
    fn enforces_run_limits(&self) -> bool {
        true
    }
    fn limits(&self, _: &str, _: Option<u64>, _: Option<u64>) {}
}

#[tokio::test]
async fn run_limits_are_enforceable_only_with_an_enforcing_step_hook() {
    use crate::runner::host::RunLimitSupport;
    let root = Scratch(scratch::scratch("run-limit-support"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let manager = Manager::new(
        fake_config(&root.0, true),
        root.0.clone(),
        ledger,
        Arc::new(Health::default()),
    )
    .unwrap();
    // No step hook (the compaction service did not open): only `tools: []`, which the
    // OpenCode 1 adapter applies when it creates the session.
    let hookless = RunLimitSupport {
        no_tools: true,
        max_output_tokens: false,
        max_steps: false,
    };
    assert_eq!(manager.run_limit_support(), hookless);
    manager.set_step_hook(Arc::new(NoLimitsHook));
    assert_eq!(
        manager.run_limit_support(),
        hookless,
        "a hook that answers no limits counted as enforcing them"
    );
    manager.set_step_hook(Arc::new(LimitsHook));
    assert_eq!(
        manager.run_limit_support(),
        RunLimitSupport {
            no_tools: true,
            max_output_tokens: true,
            max_steps: true,
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_recovery_plan_stops_the_host_and_removes_its_inventory() {
    let root = Scratch(scratch::scratch("stale-recovery-host"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let managed = Managed::new(
        Manager::new(
            fake_config(&root.0, true),
            root.0.clone(),
            ledger.clone(),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let manager = managed.0.as_ref().unwrap().clone();
    let runner = crate::runner::Runner::new(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        manager.clone(),
        None,
    )
    .unwrap();
    let mut binding = crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new("opencode", "stale"),
        principal: Some(subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        }),
        stamp: None,
        role_versions: None,
    };
    binding.set_folder(&root.0);
    runner
        .dispatch(
            &binding,
            br#"{"method":"session.send","params":{"prompt":"hello","send_id":"stale"}}"#,
        )
        .await
        .unwrap();
    let key = format!("runner:{}:1", binding.session_ref().unwrap());
    let (_, process, _) = manager.runner_test_endpoint(&key).await;
    assert_eq!(fs::read_dir(root.0.join("hosts")).unwrap().count(), 1);
    store
        .with_conn(|conn| {
            let raw: String = conn.query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [binding.session_ref().unwrap()],
                |row| row.get(0),
            )?;
            let mut value: Value = serde_json::from_str(&raw).unwrap();
            value["registrations"] =
                json!([{"module_id":"missing", "preset":null,"names":["missing"],"dropped":[]}]);
            conn.execute(
                "UPDATE harness_runner_session SET record=?1 WHERE session_ref=?2",
                [value.to_string(), binding.session_ref().unwrap()],
            )
        })
        .unwrap();
    runner.recover().await.unwrap();
    let record: Value = store
        .with_conn(|conn| {
            let raw: String = conn.query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [binding.session_ref().unwrap()],
                |row| row.get(0),
            )?;
            Ok(serde_json::from_str(&raw).unwrap())
        })
        .unwrap();
    assert_eq!(record["ended_reason"], "plan_stale");
    assert!(manager.slot(&key).await.lock().await.is_none());
    assert_eq!(fs::read_dir(root.0.join("hosts")).unwrap().count(), 0);
    assert!(
        thalamus_harness::process_identity::read_identity(process.process.pid)
            .unwrap()
            .is_none()
    );
    assert!(
        process.state_dir.exists(),
        "stopping a stale host erased retained native history"
    );
    manager.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transient_resume_refusal_does_not_tombstone_its_open_record() {
    let root = Scratch(scratch::scratch("retryable-resume-record"));
    let (_, ledger) = open(&root.0.join("ledger.db"));
    let manager = Managed::new(
        Manager::new(
            fake_config(&root.0, true),
            root.0.clone(),
            ledger.clone(),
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
    manager
        .slot("owner")
        .await
        .lock()
        .await
        .as_ref()
        .unwrap()
        .launch
        .revoke();
    let params = crate::management::OpenParams {
        project_root: root.0.to_str().unwrap().into(),
        model: None,
        native_id: Some(session.native_id),
        scope: None,
        native_tools: vec![],
        open_id: uuid::Uuid::new_v4(),
        bootstrap: Default::default(),
        model_variant: None,
        runner_session_ref: None,
        no_tools: false,
        submit: None,
        agent: None,
    };
    for _ in 0..2 {
        let reply = manager.open_managed("owner", &params, None).await.unwrap();
        assert_eq!(reply["error"], "not_admitted");
        assert!(
            reply.get("ended").is_none(),
            "a retryable refusal was recorded as permanently ended"
        );
        let records = ledger
            .lock()
            .unwrap()
            .open_records::<Value>(Some("owner"))
            .unwrap();
        assert!(records
            .iter()
            .all(|record| record.metadata.get("ended").is_none()));
    }
}

#[test]
fn host_refusal_keeps_permanent_inventory_errors_distinct_from_startup_timeouts() {
    let invalid = host::HostError::ReadinessFailed {
        cause: Box::new(host::HostError::InvalidRecord("bad inventory".into())),
        log_path: PathBuf::from("unused"),
    };
    assert_eq!(host_refusal(invalid), Refusal::InvalidInventory);
    assert!(!Refusal::InvalidInventory.retryable());
    assert_eq!(
        host_refusal(host::HostError::StartupTimeout),
        Refusal::StartupTimeout
    );
    assert!(Refusal::StartupTimeout.retryable());
    assert!(Refusal::TransportUnavailable.retryable());
    assert!(!Refusal::SessionGone.retryable());
    assert!(!Refusal::SessionClosed.retryable());
}
