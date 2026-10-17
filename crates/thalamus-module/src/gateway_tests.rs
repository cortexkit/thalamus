use super::*;
use serde_json::{json, Value};
async fn management_json(status: &Arc<StatusView>, channel: u16, body: Value) -> Value {
    serde_json::from_slice(&tests::management_frame(status, channel, body).await.body).unwrap()
}
use bytes::Bytes;
use cortexkit_claustrum_client::{
    CredentialGetTarget, CredentialResolverError, CredentialResolverFuture,
};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use std::time::Duration;
use thalamus_core::upstream_credential::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use upstream_credential::{
    gateway::Dispatches,
    routing::{RoutingClient, RoutingTransport},
    vault::VaultClient,
};

pub(super) const SECRET: &str = "synthetic-gateway-turn-secret-sentinel";
const BODY: &[u8] =
    br#"{ "model":"claude-fixture", "messages":[{"role":"user","content":"hello"}] }"#;
struct Clock;
impl thalamus_core::upstream_credential::Clock for Clock {
    fn now_ms(&self) -> u64 {
        0
    }
}
struct FakeClaustrum;
impl CredentialGetTarget for FakeClaustrum {
    fn credential_get<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async { panic!("handle access forbidden") })
    }
    fn credential_list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<Value, CredentialResolverError>> {
        Box::pin(async {
            Ok(
                json!({"result":{"credentials":[{"id":"oauth","account_id":"subscription","categories":["anthropic-native"],"type":"oauth","serves":["anthropic"],"provider_ids":["anthropic"],"auth_method":"oauth","refresh_adapter":"anthropic","state":"active","record_version":1,"operations":["read"]}],"view":"fake-view","grant_tuples":[]}}),
            )
        })
    }
    fn credential_get_scoped_with_min_ttl<'a>(
        &'a self,
        _: &'a str,
        ttl: u64,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            Ok(
                json!({"result":{"payload":SECRET.as_bytes(),"record_version":1,"expires_at_ms":ttl+1,"account_id":"subscription"}}),
            )
        })
    }
}
struct FakeRouting;
#[async_trait::async_trait]
impl RoutingTransport for FakeRouting {
    async fn call(&self, body: Vec<u8>) -> Result<Value, CredentialError> {
        let req: Value = serde_json::from_slice(&body).unwrap();
        if req["method"] == "route.account_for" {
            Ok(
                json!({"result":{"admission":{"id":req["params"]["admission_id"],"state":"reserved"},"account":{"account_id":"subscription","credential_id":"oauth"},"pin":{"id":"pin","generation":1,"mode":"conversation_lease","affinity_expires_at":700000000,"admission_valid_until":60000,"lease_valid_until":120000}}}),
            )
        } else {
            Ok(json!({"result":{"accepted":true}}))
        }
    }
}
struct FakeShape;
impl NativeShapeGate for FakeShape {
    fn validate(&self, _: AuthKind, body: &[u8]) -> Result<(), CredentialError> {
        if body == BODY {
            Ok(())
        } else {
            Err(CredentialError::UnverifiedNativeShape)
        }
    }
}

pub(super) async fn step_credentials(expected_body: Vec<u8>) -> Arc<GatewayCredentials> {
    struct ExactShape(Vec<u8>);
    impl NativeShapeGate for ExactShape {
        fn validate(&self, _: AuthKind, body: &[u8]) -> Result<(), CredentialError> {
            assert_eq!(
                body, self.0,
                "credential shape gate did not receive the final step view"
            );
            Ok(())
        }
    }
    let clock: Arc<dyn thalamus_core::upstream_credential::Clock> = Arc::new(Clock);
    let vault = Arc::new(VaultClient::new(
        Arc::new(
            cortexkit_claustrum_client::ClaustrumCredentialResolver::with_target(
                Arc::new(FakeClaustrum),
                0,
            ),
        ),
        clock.clone(),
        false,
        120000,
    ));
    let root = thalamus_core::test_scratch_dir("step-credentials");
    thalamus_core::private_fs::create_private_dir_all(&root).unwrap();
    let routing = Arc::new(
        RoutingClient::new(
            Arc::new(FakeRouting),
            vault.clone(),
            clock.clone(),
            root.join("bindings.json"),
        )
        .unwrap(),
    );
    let gateway = Arc::new(GatewayCredentials {
        registry: Arc::new(MemoryInstanceRegistry::new(RegistryServices {
            clock,
            credentials: vault,
            router: routing.clone(),
            shape: Arc::new(ExactShape(expected_body)),
            header_timeout_ms: 120000,
        })),
        dispatch: Arc::new(Dispatches {
            routing,
            _clients: None,
        }),
    });
    let principal = Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    for (method, params) in [
        (
            "instance.register",
            json!({"instance_token":"launch-token","native_session_id":"step-session","credential_source":"claustrum","provider":"anthropic","harness":"claude-code","model":"claude-sonnet-5","lifetime_ms":120000}),
        ),
        (
            "instance.admission",
            json!({"instance_token":"launch-token","native_session_id":"step-session","status":"admitted"}),
        ),
    ] {
        upstream_credential::gateway::manage(
            Some(gateway.clone()),
            Some(&principal),
            method,
            params,
        )
        .await
        .unwrap();
    }
    gateway
}

#[tokio::test]
async fn instance_management_requires_exact_daemon_harness_principal() {
    let status = Arc::new(tests::status_with_storage(None));
    for (channel, principal) in [
        (1, json!({"kind":"direct"})),
        (2, json!({"kind":"unverified"})),
        (3, json!({"kind":"reserved","module_id":"thalamus"})),
        (4, Value::Null),
        (5, json!({"kind":"reserved","module_id":"thalamus-harness"})),
    ] {
        management_json(&status,0,json!({"op":"route.bind","route_channel":channel,"epoch":17,"target":{"kind":"management_surface","module_id":"thalamus"},"identity":{"project_root":"/tmp","harness":"claude-code","session":"test"},"principal":principal})).await;
        for op in upstream_credential::gateway::OPS {
            let reply = management_json(&status, channel, json!({"method":op,"params":{}})).await;
            assert_eq!(
                reply["code"],
                if channel == 5 {
                    "upstream_credentials_disabled"
                } else {
                    "unauthorized_caller"
                },
                "non-harness caller accepted for {op}: {reply}"
            );
        }
    }
}

fn proxy_state(
    port: u16,
    status: &StatusView,
    capture: CaptureSink,
    decision_log: DecisionLog,
) -> ProxyState {
    let upstream = Upstream::http_loopback(port);
    ProxyState {
        plugin_auth: thalamus_core::plugin_auth::PluginAuth::create(
            &thalamus_core::test_scratch_dir("fixture-plugin-auth"),
        )
        .unwrap(),
        upstream: upstream.clone(),
        client: build_upstream_client(&upstream),
        capture,
        credentials: status.credentials.clone(),
        failure: status.failure.clone(),
        pipeline: thalamus_core::empty_pipeline_slot(),
        transform_required: false,
        usage_store: None,
        instance_map: None,
        channel2_ledger: Default::default(),
        context_limit_tokens: 167000,
        subagent_parse_miss: Arc::new(AtomicU64::new(0)),
        compaction_seen: Arc::new(AtomicU64::new(0)),
        compaction_observations: Default::default(),
        transcript_reads_before_compaction: Arc::new(AtomicU64::new(0)),
        transcript_reads_after_compaction: Arc::new(AtomicU64::new(0)),
        decision_log,
        context_1m_seen: Arc::new(AtomicU64::new(0)),
        connection_semaphore: thalamus_core::default_connection_semaphore(),
        guidance: thalamus_core::empty_guidance_slot(),
        reduce_sink: thalamus_core::empty_reduce_sink_slot(),
        reduce_stats: Arc::new(ReduceStats::default()),
        ingress_allocator: Arc::new(IngressAllocator::new()),
        codex: thalamus_core::proxy::empty_codex_route_slot(),
    }
}
async fn exchange(port: u16, registered: bool) -> Vec<u8> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let auth = if registered {
        format!("X-Ck-Instance: launch-token\r\nX-Claude-Code-Session-Id: session\r\nX-Api-Key: {DUMMY_API_KEY}\r\n")
    } else {
        "Authorization: user-owned\r\n".into()
    };
    stream.write_all(format!("POST /v1/messages HTTP/1.1\r\nHost: upstream\r\n{auth}Content-Length: {}\r\nConnection: close\r\n\r\n",BODY.len()).as_bytes()).await.unwrap();
    stream.write_all(BODY).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    response
}
fn scan(path: &Path) {
    for entry in std::fs::read_dir(path).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            scan(&path);
        } else {
            let bytes = std::fs::read(&path).unwrap();
            assert!(
                !bytes
                    .windows(SECRET.len())
                    .any(|part| part == SECRET.as_bytes()),
                "credential leaked into {}",
                path.display()
            );
        }
    }
}
#[tokio::test]
async fn registered_turn_secret_scan_covers_echo_capture_logs_decisions_and_status() {
    // The fleet logger is process-global. Run its privacy proof in a fresh test
    // process so it cannot steal another logger test's subscriber or log directory.
    if std::env::var_os("CK_GATEWAY_SECRET_SCAN_CHILD").is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "gateway_tests::registered_turn_secret_scan_covers_echo_capture_logs_decisions_and_status", "--nocapture"])
            .env("CK_GATEWAY_SECRET_SCAN_CHILD", "1").output().unwrap();
        assert!(
            output.status.success(),
            "privacy subprocess failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let root = thalamus_core::test_scratch_dir("gateway-secret-scan");
    let log = cortexkit_log::init(cortexkit_log::Config::in_dir(
        "gateway-test",
        root.join("logs"),
    ))
    .unwrap();
    tracing::info!("gateway secret scan log positive control");
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let calls = Arc::new(AtomicU64::new(0));
    let counted = calls.clone();
    let upstream = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let calls = counted.clone();
            tokio::spawn(async move {
                let service =
                    hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                        let calls = calls.clone();
                        async move {
                            let auth = req
                                .headers()
                                .get("authorization")
                                .unwrap()
                                .as_bytes()
                                .to_vec();
                            if auth.starts_with(b"Bearer ") {
                                assert_eq!(auth, format!("Bearer {SECRET}").as_bytes());
                            }
                            calls.fetch_add(1, Ordering::SeqCst);
                            let _ = req.into_body().collect().await.unwrap();
                            let echo = if auth.starts_with(b"Bearer ") {
                                SECRET
                            } else {
                                "ordinary exchange capture control"
                            };
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .header("x-upstream-echo", echo)
                                    .body(Full::new(Bytes::from(echo)))
                                    .unwrap(),
                            )
                        }
                    });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let clock: Arc<dyn thalamus_core::upstream_credential::Clock> = Arc::new(Clock);
    let vault = Arc::new(VaultClient::new(
        Arc::new(
            cortexkit_claustrum_client::ClaustrumCredentialResolver::with_target(
                Arc::new(FakeClaustrum),
                0,
            ),
        ),
        clock.clone(),
        false,
        120000,
    ));
    let routing = Arc::new(
        RoutingClient::new(
            Arc::new(FakeRouting),
            vault.clone(),
            clock.clone(),
            root.join("bindings.json"),
        )
        .unwrap(),
    );
    let registry = Arc::new(MemoryInstanceRegistry::new(RegistryServices {
        clock,
        credentials: vault,
        router: routing.clone(),
        shape: Arc::new(FakeShape),
        header_timeout_ms: 120000,
    }));
    let gateway = Arc::new(GatewayCredentials {
        registry,
        dispatch: Arc::new(Dispatches {
            routing: routing.clone(),
            _clients: None,
        }),
    });
    let mut status = tests::status_with_storage(None);
    status.state_path = root.join("failure.json").display().to_string();
    status.failure = Arc::new(Mutex::new(FailureSink::open(root.join("failure.json"))));
    *status.credentials.write().unwrap() = Some(gateway.clone());
    let principal = Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    upstream_credential::gateway::manage(Some(gateway.clone()),Some(&principal),"instance.register",json!({"instance_token":"launch-token","native_session_id":"session","credential_source":"claustrum","provider":"anthropic","harness":"claude-code","model":"claude-fixture","lifetime_ms":120000})).await.unwrap();
    upstream_credential::gateway::manage(
        Some(gateway),
        Some(&principal),
        "instance.admission",
        json!({"instance_token":"launch-token","native_session_id":"session","status":"admitted"}),
    )
    .await
    .unwrap();
    let capture = CaptureSink::to_dir(root.join("captures"));
    assert!(capture.dir().is_some());
    let decisions = DecisionLog::to_dir(root.join("decisions"), "secret-scan");
    assert!(decisions.is_enabled());
    status.capture_dir = capture.dir().map(|path| path.display().to_string());
    status.capture = capture.clone();
    status.decision_log_path = decisions.path().map(|path| path.display().to_string());
    status.decision_log = decisions.clone();
    let status = Arc::new(status);
    // Seed a nonsecret row to prove the configured decision writer really writes.
    decisions.record(thalamus_core::decision_log::DecisionRow {
        ts_ms: 0,
        exchange_id: 0,
        session_id: "test".into(),
        resolved_key: "test".into(),
        agent_class: "parent",
        nmsgs: 1,
        role_system_count: 0,
        fill_total: None,
        fill_limit: None,
        fill_pct: None,
        outcome: "not_compactable",
        reason: None,
        wall_ms: 0,
        step_timing: None,
        consecutive_degrades: 0,
        dropped_rows: 0,
    });
    let state = proxy_state(port, &status, capture, decisions.clone());
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let proxy = tokio::spawn(run_listener(listener, state));
    let response = exchange(port, true).await;
    assert!(response.starts_with(b"HTTP/1.1 200"));
    assert!(
        response
            .windows(SECRET.len())
            .any(|part| part == SECRET.as_bytes()),
        "echo must actually traverse the response path"
    );
    scan(&root);
    assert!(
        std::fs::read_dir(root.join("captures"))
            .unwrap()
            .next()
            .is_none(),
        "registered captures were written"
    );
    assert!(exchange(port, false).await.starts_with(b"HTTP/1.1 200"));
    assert!(
        root.join("captures/000-req-body.bin").exists()
            || std::fs::read_dir(root.join("captures")).unwrap().count() > 0,
        "ordinary exchange must still capture"
    );
    let snapshot = management_json(&status, 7, json!({"method":"proxy.status"})).await;
    std::fs::write(
        root.join("proxy-status.json"),
        serde_json::to_vec(&snapshot).unwrap(),
    )
    .unwrap();
    proxy.abort();
    upstream.abort();
    drop(log);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if decisions
                .path()
                .is_some_and(|p| std::fs::metadata(p).is_ok_and(|m| m.len() > 0))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        std::fs::read_dir(root.join("logs"))
            .unwrap()
            .any(|entry| entry.is_ok_and(|entry| entry.metadata().is_ok_and(|m| m.len() > 0))),
        "log scan must have an active sink"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    routing.flush_reports().await;
    scan(&root);
    eprintln!("registered privacy evidence retained at {}", root.display());
}
