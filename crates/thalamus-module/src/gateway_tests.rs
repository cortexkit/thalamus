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

/// One chunk of an HTTP/1.1 chunked body.
fn http_chunk(data: &str) -> Vec<u8> {
    format!("{:x}\r\n{data}\r\n", data.len()).into_bytes()
}

/// Read from `stream` into `received` until `needle` has arrived.
async fn read_until(stream: &mut TcpStream, received: &mut Vec<u8>, needle: &[u8]) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut buf = [0u8; 4096];
        while !received.windows(needle.len()).any(|part| part == needle) {
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0, "the stream ended before {needle:?} arrived");
            received.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .expect("the proxied stream stalled");
}

/// Tool calls streamed through the real response tee bind to the conversation that
/// asked for them: the head's to its session id, a subagent's to session and agent id.
///
/// The upstream holds each stream open right after the bytes carrying a `tool_use`
/// block. The block's id is resolved while the stream is held, so the answer can only
/// come from a record made before those bytes were forwarded to the client; a record
/// made any later would leave the resolve waiting and then unresolved. The subagent's
/// stream also uses CRLF line endings and splits a data-only start event across two
/// chunks, so the record does not depend on how the provider frames its bytes.
#[tokio::test]
async fn tool_calls_streamed_through_the_tee_resolve_to_their_conversation() {
    const HEAD_HOLD: &str = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_head\",\"usage\":{\"input_tokens\":3}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_head_1\",\"name\":\"mcp__subc__magic-context_ctx_reduce\",\"input\":{}}}\n\n",
    );
    const HEAD_REST: &str = concat!(
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{}\"}}\n\n",
        "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
    );
    const SUB_HOLD: &str = concat!(
        "event: message_start\r\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_sub\",\"usage\":{\"input_tokens\":3}}}\r\n\r\n",
        "event: content_block_start\r\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_sub_1\",\"name\":\"mcp__subc__magic-context_ctx_reduce\",\"input\":{}}}\r\n\r\n",
    );
    const SUB_SPLIT: &str = concat!(
        "event: content_block_stop\r\ndata: {\"type\":\"content_block_stop\",\"index\":0}\r\n\r\n",
        "data: {\"type\":\"content_block_start\",\"index\":1,\"content_bl",
    );
    const SUB_REST: &str = concat!(
        "ock\":{\"type\":\"tool_use\",\"id\":\"toolu_sub_2\",\"name\":\"Read\",\"input\":{}}}\r\n\r\n",
        "event: message_stop\r\ndata: {\"type\":\"message_stop\"}\r\n\r\n",
    );

    let upstream_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let upstream_port = upstream_listener.local_addr().unwrap().port();
    let release = Arc::new(tokio::sync::Notify::new());
    let upstream_release = Arc::clone(&release);
    let upstream = tokio::spawn(async move {
        loop {
            let (mut stream, _) = upstream_listener.accept().await.unwrap();
            let release = Arc::clone(&upstream_release);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                let head_end = loop {
                    let n = stream.read(&mut buf).await.unwrap();
                    assert!(n > 0, "request ended inside its headers");
                    request.extend_from_slice(&buf[..n]);
                    if let Some(at) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        break at + 4;
                    }
                };
                let headers = String::from_utf8_lossy(&request[..head_end]).to_ascii_lowercase();
                let length: usize = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .map(|value| value.trim().parse().unwrap())
                    .unwrap_or(0);
                while request.len() < head_end + length {
                    let n = stream.read(&mut buf).await.unwrap();
                    assert!(n > 0, "request ended inside its body");
                    request.extend_from_slice(&buf[..n]);
                }
                let chunks: &[&str] = if headers.contains("x-claude-code-agent-id:") {
                    &[SUB_HOLD, SUB_SPLIT, SUB_REST]
                } else {
                    &[HEAD_HOLD, HEAD_REST]
                };
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n")
                    .await
                    .unwrap();
                stream.write_all(&http_chunk(chunks[0])).await.unwrap();
                stream.flush().await.unwrap();
                // Hold the stream right after the first tool_use block until the test
                // has resolved it.
                release.notified().await;
                for chunk in &chunks[1..] {
                    stream.write_all(&http_chunk(chunk)).await.unwrap();
                    stream.flush().await.unwrap();
                }
                stream.write_all(b"0\r\n\r\n").await.unwrap();
            });
        }
    });

    let map = InstanceMap::new();
    let mut status = tests::status_with_storage(None);
    status.instance_map = Some(map.clone());
    let status = Arc::new(status);
    let mut state = proxy_state(
        upstream_port,
        &status,
        CaptureSink::disabled(),
        DecisionLog::disabled(),
    );
    state.instance_map = Some(map);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let proxy = tokio::spawn(run_listener(listener, state));

    let resolve = |tool_use_id: &'static str| {
        let status = Arc::clone(&status);
        async move {
            tokio::time::timeout(
                Duration::from_secs(3),
                management_json(
                    &status,
                    7,
                    json!({"method":"session.resolve","params":{"instance_token":"launch-a","tool_use_id":tool_use_id}}),
                ),
            )
            .await
            .expect("the tool call was not recorded before its bytes were forwarded")
        }
    };
    let send = |agent: Option<&str>| {
        let (agent_header, system) = match agent {
            Some(id) => (
                format!("X-Claude-Code-Agent-Id: {id}\r\n"),
                json!([{"type":"text","text":"x-anthropic-billing-header: cc_is_subagent=true;"}]),
            ),
            None => (String::new(), json!("You are the head conversation.")),
        };
        let body = serde_json::to_vec(&json!({
            "model": "claude-fixture",
            "system": system,
            "messages": [{"role": "user", "content": "hello"}],
            "stream": true,
        }))
        .unwrap();
        async move {
            let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let head = format!(
                "POST /v1/messages HTTP/1.1\r\nHost: upstream\r\nAuthorization: user-owned\r\nContent-Type: application/json\r\nX-Ck-Instance: launch-a\r\nX-Claude-Code-Session-Id: sess-int\r\n{agent_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
            stream
        }
    };

    // The head conversation.
    let mut head = send(None).await;
    let mut received = Vec::new();
    read_until(&mut head, &mut received, b"toolu_head_1").await;
    assert!(received.starts_with(b"HTTP/1.1 200"));
    assert_eq!(
        resolve("toolu_head_1").await,
        json!({"result": {"session": "sess-int"}})
    );
    release.notify_one();
    read_until(&mut head, &mut received, b"message_stop").await;

    // A subagent of the same conversation, on the same launch.
    let mut sub = send(Some("0123abcd")).await;
    let mut received = Vec::new();
    read_until(&mut sub, &mut received, b"toolu_sub_1").await;
    assert_eq!(
        resolve("toolu_sub_1").await,
        json!({"result": {"session": "sess-int/0123abcd"}})
    );
    release.notify_one();
    read_until(&mut sub, &mut received, b"message_stop").await;
    assert_eq!(
        resolve("toolu_sub_2").await,
        json!({"result": {"session": "sess-int/0123abcd"}}),
        "a start event split across chunks was not recorded"
    );
    // The head's call is still the head's after the subagent's traffic.
    assert_eq!(
        resolve("toolu_head_1").await,
        json!({"result": {"session": "sess-int"}})
    );

    proxy.abort();
    upstream.abort();
}
