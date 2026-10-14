use super::*;
use crate::upstream_credential::*;
use std::sync::atomic::AtomicUsize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECRET: &str = "synthetic-proxy-secret-scan-sentinel";
const BODY: &[u8] =
    br#"{ "model":"claude-fixture", "messages":[{"role":"user","content":"hello"}] }"#;
struct Clock(Arc<AtomicU64>);
impl crate::upstream_credential::Clock for Clock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}
#[derive(Default)]
struct Vault {
    rosters: AtomicUsize,
    gets: AtomicUsize,
    reports: AtomicUsize,
    version: AtomicU64,
    available_credentials: AtomicUsize,
    now_ms: Arc<AtomicU64>,
}
#[async_trait::async_trait]
impl CredentialProvider for Vault {
    async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError> {
        self.rosters.fetch_add(1, Ordering::SeqCst);
        if self.available_credentials.load(Ordering::SeqCst) == 0 {
            return Ok(Vec::new());
        }
        Ok(vec![AccountCandidate {
            credential_id: "oauth".into(),
            account_id: Some("subscription".into()),
            auth_kind: AuthKind::AnthropicOAuth,
            protocol: NativeProtocol::Anthropic,
            refresh_adapter: RefreshAdapter::Anthropic,
            active: true,
            can_read: true,
        }])
    }
    async fn get_scoped(&self, _: &str, _: u64) -> Result<CredentialLease, CredentialError> {
        if self.available_credentials.load(Ordering::SeqCst) == 0 {
            return Err(CredentialError::Unavailable);
        }
        self.gets.fetch_add(1, Ordering::SeqCst);
        Ok(CredentialLease {
            credential_id: "oauth".into(),
            account_id: "subscription".into(),
            auth_kind: AuthKind::AnthropicOAuth,
            record_version: self.version.load(Ordering::SeqCst),
            expires_at_ms: Some(1_060_001),
            authorized_at_ms: 0,
            secret: SecretBytes::new(SECRET.as_bytes().to_vec()),
        })
    }
    async fn report_auth_failure(&self, _: AuthFailureReport) -> Result<(), CredentialError> {
        self.reports.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct Router;
#[async_trait::async_trait]
impl AccountRouter for Router {
    async fn select(
        &self,
        _: &str,
        _: &str,
        rows: &[AccountCandidate],
    ) -> Result<String, CredentialError> {
        Ok(rows[0].credential_id.clone())
    }
    async fn observe(&self, _: AttemptReport) -> Result<(), CredentialError> {
        Ok(())
    }
}
struct Shape;
impl NativeShapeGate for Shape {
    fn validate(&self, _: AuthKind, body: &[u8]) -> Result<(), CredentialError> {
        if body == BODY {
            Ok(())
        } else {
            Err(CredentialError::UnverifiedNativeShape)
        }
    }
}
struct Dispatches;
struct Dispatch;
impl CredentialDispatch for Dispatch {
    fn observe(&mut self, _: u16, _: &HeaderMap) {}
}
#[async_trait::async_trait]
impl CredentialDispatchProvider for Dispatches {
    async fn admit(
        &self,
        _: &AccountBinding,
        _: &str,
        _: u64,
    ) -> Result<Box<dyn CredentialDispatch>, CredentialError> {
        Ok(Box::new(Dispatch))
    }
}
fn gateway() -> (Arc<GatewayCredentials>, Arc<Vault>) {
    gateway_with_header_timeout(120_000)
}
fn gateway_with_header_timeout(header_timeout_ms: u64) -> (Arc<GatewayCredentials>, Arc<Vault>) {
    let now_ms = Arc::new(AtomicU64::new(0));
    let vault = Arc::new(Vault {
        available_credentials: AtomicUsize::new(1),
        now_ms: now_ms.clone(),
        ..Vault::default()
    });
    let registry = Arc::new(MemoryInstanceRegistry::new(RegistryServices {
        clock: Arc::new(Clock(now_ms)),
        credentials: vault.clone(),
        router: Arc::new(Router),
        shape: Arc::new(Shape),
        header_timeout_ms,
    }));
    (
        Arc::new(GatewayCredentials {
            registry,
            dispatch: Arc::new(Dispatches),
        }),
        vault,
    )
}
async fn register(gateway: &GatewayCredentials) {
    gateway
        .registry
        .register(Registration {
            owner: "harness".into(),
            instance_token: SecretBytes::new(b"launch-token".to_vec()),
            native_session_id: "session".into(),
            model: "claude-fixture".into(),
            lifetime_ms: 120_000,
            pool: AccountPool::AnthropicSubscriptions,
        })
        .await
        .unwrap();
}
async fn send(port: u16, path: &str, registered: bool) -> Vec<u8> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let headers = if registered {
        format!("X-Ck-Instance: launch-token\r\nX-Claude-Code-Session-Id: session\r\nX-Api-Key: {DUMMY_API_KEY}\r\nAuthorization: client-decoy\r\nAnthropic-Beta: a,b\r\nAnthropic-Beta: b,c\r\n")
    } else {
        "X-Ck-Instance: ordinary-wrapper\r\nAuthorization: user-owned\r\nAnthropic-Beta: a,b\r\n"
            .into()
    };
    let connection = if registered {
        "close, authorization"
    } else {
        "close"
    };
    let request = format!("POST {path} HTTP/1.1\r\nHost: upstream\r\n{headers}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n",BODY.len());
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(BODY).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    response
}
async fn setup() -> (
    ProxyState,
    Arc<GatewayCredentials>,
    Arc<Vault>,
    tokio::task::JoinHandle<()>,
    UpstreamRequests,
) {
    let (port, task, calls) = mock_upstream(true, |_| async {
        Ok(Response::new(Full::new(Bytes::from_static(b"ok"))))
    })
    .await;
    let mut state = test_proxy_state(port);
    let (gateway, vault) = gateway();
    state.credentials = Arc::new(std::sync::RwLock::new(Some(gateway.clone())));
    (state, gateway, vault, task, calls)
}

#[tokio::test]
async fn registered_upstream_timeout_uses_gateway_timeout_refusal() {
    let _timeout_lock = UPSTREAM_HEADER_TIMEOUT_TEST_LOCK.lock().await;
    let _timeout_setting = EnvSetting::set(UPSTREAM_RESPONSE_HEADER_TIMEOUT_ENV, "1");
    let (upstream_port, upstream, calls) = mock_upstream(true, |_| async {
        std::future::pending::<Result<Response<Full<Bytes>>, Infallible>>().await
    })
    .await;
    let mut state = test_proxy_state(upstream_port);
    let (gateway, _) = gateway();
    register(&gateway).await;
    gateway
        .registry
        .report_admission(
            "harness",
            b"launch-token",
            "session",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    state.credentials = Arc::new(std::sync::RwLock::new(Some(gateway)));
    let (proxy, port) = spawn_proxy(state).await;

    let ordinary = tokio::time::timeout(Duration::from_secs(30), send(port, "/v1/messages", false))
        .await
        .expect("ordinary upstream timeout response did not complete");
    let registered =
        tokio::time::timeout(Duration::from_secs(30), send(port, "/v1/messages", true))
            .await
            .expect("registered upstream timeout response did not complete");
    assert!(ordinary.starts_with(b"HTTP/1.1 504"));
    assert!(
        registered.starts_with(b"HTTP/1.1 504"),
        "registered timeout did not use HTTP 504: {}",
        String::from_utf8_lossy(&registered)
    );
    let response_body = |response: &[u8]| {
        String::from_utf8_lossy(response)
            .split_once("\r\n\r\n")
            .expect("HTTP response had no body separator")
            .1
            .to_owned()
    };
    assert_eq!(response_body(&registered), response_body(&ordinary));
    assert!(response_body(&registered).contains("thalamus upstream timeout:"));
    assert_eq!(calls.lock().unwrap().len(), 2);

    proxy.abort();
    upstream.abort();
}

#[tokio::test]
async fn registered_turn_without_available_credential_keeps_credential_refusal() {
    let (upstream_port, upstream, calls) = mock_upstream(true, |_| async {
        Ok(Response::new(Full::new(Bytes::from_static(b"ok"))))
    })
    .await;
    let mut state = test_proxy_state(upstream_port);
    let (gateway, vault) = gateway_with_header_timeout(1_000_000);
    register(&gateway).await;
    gateway
        .registry
        .report_admission(
            "harness",
            b"launch-token",
            "session",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    vault.available_credentials.store(0, Ordering::SeqCst);
    vault.now_ms.store(100_000, Ordering::SeqCst);
    state.credentials = Arc::new(std::sync::RwLock::new(Some(gateway)));
    let (proxy, port) = spawn_proxy(state).await;

    let response = tokio::time::timeout(Duration::from_secs(30), send(port, "/v1/messages", true))
        .await
        .expect("credential refusal response did not complete");
    assert!(response.starts_with(b"HTTP/1.1 503"));
    assert!(
        String::from_utf8_lossy(&response).contains("upstream_credential_unavailable"),
        "missing credential reason in response: {}",
        String::from_utf8_lossy(&response)
    );
    assert!(calls.lock().unwrap().is_empty());

    proxy.abort();
    upstream.abort();
}

#[tokio::test]
async fn registered_turn_released_after_admission_has_exact_owned_auth_and_beta_union() {
    let (state, gateway, vault, upstream, calls) = setup().await;
    register(&gateway).await;
    let (proxy, port) = spawn_proxy(state).await;
    let turn = tokio::spawn(send(port, "/v1/messages", true));
    gateway
        .registry
        .report_admission(
            "harness",
            b"launch-token",
            "session",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    assert!(turn.await.unwrap().starts_with(b"HTTP/1.1 200"));
    let calls = calls.lock().unwrap();
    let req = &calls[0];
    assert_eq!(req.body().as_ref(), BODY);
    assert_eq!(req.headers().get_all("authorization").iter().count(), 1);
    assert_eq!(
        req.headers()["authorization"].as_bytes(),
        format!("Bearer {SECRET}").as_bytes()
    );
    assert!(!req.headers().contains_key("x-api-key"));
    assert!(!req.headers().contains_key("x-ck-instance"));
    assert_eq!(req.headers()["anthropic-beta"], "a,b,c,oauth-2025-04-20");
    assert_eq!(
        vault.gets.load(Ordering::SeqCst),
        1,
        "warm turn made no vault read"
    );
    proxy.abort();
    upstream.abort();
}
#[tokio::test]
async fn refused_registered_turn_never_reaches_any_upstream_endpoint() {
    let (state, gateway, _, upstream, calls) = setup().await;
    register(&gateway).await;
    gateway
        .registry
        .report_admission(
            "harness",
            b"launch-token",
            "session",
            AdmissionStatus::Refused,
        )
        .await
        .unwrap();
    let (proxy, port) = spawn_proxy(state).await;
    for path in ["/v1/messages", "/v1/messages/count_tokens", "/v1/other"] {
        assert!(send(port, path, true).await.starts_with(b"HTTP/1.1 503"));
    }
    assert!(calls.lock().unwrap().is_empty());
    proxy.abort();
    upstream.abort();
}

#[tokio::test]
async fn refused_registered_large_upload_receives_complete_503_without_reset() {
    let (state, gateway, _, upstream, calls) = setup().await;
    register(&gateway).await;
    gateway
        .registry
        .report_admission(
            "harness",
            b"launch-token",
            "session",
            AdmissionStatus::Refused,
        )
        .await
        .unwrap();
    let (proxy, port) = spawn_proxy(state).await;
    for path in ["/v1/messages", "/v1/messages/count_tokens", "/v1/other"] {
        let response = tokio::time::timeout(Duration::from_secs(5), send_large_upload(port, path))
            .await
            .expect("refused upload did not complete");
        assert!(response.starts_with(b"HTTP/1.1 503"));
        assert_complete_refusal(&response, "upstream_credential_unavailable");
    }
    assert!(calls.lock().unwrap().is_empty());
    proxy.abort();
    upstream.abort();
}

async fn send_large_upload(port: u16, path: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    // One write queues more than Hyper's initial read buffer. A server that
    // drops this body on admission refusal leaves TCP bytes unread on close.
    let body = vec![b' '; 64 * 1024];
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: upstream\r\nX-Ck-Instance: launch-token\r\nX-Claude-Code-Session-Id: session\r\nX-Api-Key: {DUMMY_API_KEY}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(&body);
    stream.write_all(&request).await.unwrap();
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .expect("refused upload must deliver its response without a connection reset");
    response
}

fn assert_complete_refusal(response: &[u8], reason: &str) {
    let boundary = response
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .expect("refusal response headers are incomplete");
    let headers = std::str::from_utf8(&response[..boundary]).unwrap();
    let headers: Vec<_> = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .collect();
    let content_length = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"));
    let body = &response[boundary + 4..];
    if let Some((_, length)) = content_length {
        assert_eq!(
            body.len(),
            length.trim().parse::<usize>().unwrap(),
            "refusal response body is truncated"
        );
    }
    let chunked = headers.iter().any(|(name, value)| {
        name.eq_ignore_ascii_case("transfer-encoding")
            && value.trim().eq_ignore_ascii_case("chunked")
    });
    let decoded = if chunked {
        decode_complete_chunks(body)
    } else {
        body.to_vec()
    };
    let json: serde_json::Value = serde_json::from_slice(&decoded).unwrap();
    assert_eq!(json["type"], "error");
    assert_eq!(json["error"]["type"], "overloaded_error");
    assert_eq!(
        json["error"]["message"],
        format!("This turn was not sent. Retry later. ({reason})")
    );
}

fn decode_complete_chunks(mut remaining: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::new();
    loop {
        let boundary = remaining
            .windows(2)
            .position(|bytes| bytes == b"\r\n")
            .expect("refusal chunk header is incomplete");
        let size = usize::from_str_radix(std::str::from_utf8(&remaining[..boundary]).unwrap(), 16)
            .unwrap();
        remaining = &remaining[boundary + 2..];
        if size == 0 {
            assert_eq!(remaining, b"\r\n", "refusal chunk terminator is incomplete");
            return decoded;
        }
        assert!(remaining.len() >= size + 2, "refusal chunk is incomplete");
        decoded.extend_from_slice(&remaining[..size]);
        assert_eq!(&remaining[size..size + 2], b"\r\n");
        remaining = &remaining[size + 2..];
    }
}

#[tokio::test]
async fn early_refusals_wait_for_upload_and_never_forward() {
    // Run the five absence checks together, keeping their total wait near five
    // seconds rather than adding one full response deadline per refusal kind.
    let mut uploads = Vec::new();
    for refusal in ["admission", "dummy", "tls", "shape", "credential"] {
        uploads.push(tokio::spawn(refused_upload_waits_for_body(refusal)));
    }
    for upload in uploads {
        upload.await.unwrap();
    }
}

async fn refused_upload_waits_for_body(refusal: &str) {
    let (mut state, gateway, vault, upstream, calls) = setup().await;
    let reason = match refusal {
        "dummy" => {
            state.credentials = Arc::new(std::sync::RwLock::new(None));
            "upstream_credential_unavailable"
        }
        "tls" => {
            state.upstream.scheme = "https".into();
            state.client = build_upstream_client_with_root_loader(
                &state.upstream,
                rustls::RootCertStore::empty,
            );
            "upstream TLS unavailable: no usable native CA roots"
        }
        _ => {
            register(&gateway).await;
            let status = if refusal == "admission" {
                AdmissionStatus::Refused
            } else {
                AdmissionStatus::Admitted
            };
            gateway
                .registry
                .report_admission("harness", b"launch-token", "session", status)
                .await
                .unwrap();
            if refusal == "credential" {
                vault.available_credentials.store(0, Ordering::SeqCst);
                vault.now_ms.store(100_000, Ordering::SeqCst);
            }
            if refusal == "shape" {
                "unverified_native_shape"
            } else {
                "upstream_credential_unavailable"
            }
        }
    };
    let (proxy, port) = spawn_proxy(state).await;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    // Withhold most of a valid-length upload, so this also checks the read
    // ordering on kernels that happen to deliver an early response without RST.
    let body = if refusal == "credential" {
        BODY.to_vec()
    } else {
        vec![b' '; 64 * 1024]
    };
    let headers = format!(
            "POST /v1/messages HTTP/1.1\r\nHost: upstream\r\nX-Ck-Instance: launch-token\r\nX-Claude-Code-Session-Id: session\r\nX-Api-Key: {DUMMY_API_KEY}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(&body[..1]).await.unwrap();
    // Give an incorrect early responder the same deadline as the completed
    // upload below; a brief scheduling delay is not evidence of body reading.
    assert!(
        tokio::time::timeout(Duration::from_secs(5), stream.read_u8())
            .await
            .is_err(),
        "early refusal was sent before upload completed: {refusal}"
    );
    stream.write_all(&body[1..]).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("slow refused upload did not complete")
        .expect("slow refused upload must not reset the connection");
    assert!(response.starts_with(b"HTTP/1.1 503"), "{refusal}");
    assert_complete_refusal(&response, reason);
    assert!(
        calls.lock().unwrap().is_empty(),
        "{refusal} reached upstream"
    );
    proxy.abort();
    upstream.abort();
}

#[tokio::test(start_paused = true)]
async fn timed_out_registered_large_upload_receives_complete_503_without_reset() {
    let (state, gateway, vault, upstream, calls) = setup().await;
    register(&gateway).await;
    let gets_before_upload = vault.gets.load(Ordering::SeqCst);
    let (proxy, port) = spawn_proxy(state).await;
    let response = send_large_upload(port, "/v1/messages").await;
    assert!(response.starts_with(b"HTTP/1.1 503"));
    assert_complete_refusal(&response, "upstream_credential_unavailable");
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(vault.gets.load(Ordering::SeqCst), gets_before_upload);
    proxy.abort();
    upstream.abort();
}

#[tokio::test(start_paused = true)]
async fn timed_out_registered_turn_never_forwards_and_late_admission_allows_retry() {
    let (state, gateway, vault, upstream, calls) = setup().await;
    register(&gateway).await;
    let (proxy, port) = spawn_proxy(state).await;
    let timed_out = send(port, "/v1/messages", true).await;
    assert!(
        timed_out.starts_with(b"HTTP/1.1 503"),
        "{}",
        String::from_utf8_lossy(&timed_out)
    );
    assert!(calls.lock().unwrap().is_empty());
    // Virtual time exercises the admission timeout without a 30-second wait.
    // Resume before retrying over real TCP: an idle paused runtime can advance
    // the upstream-header deadline before the OS reports socket readiness.
    // Credential freshness uses the independent fixed-zero fixture clock.
    tokio::time::resume();
    gateway
        .registry
        .report_admission(
            "harness",
            b"launch-token",
            "session",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    let retry = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        send(port, "/v1/messages", true),
    )
    .await
    .expect("late-admission retry did not complete");
    assert!(
        retry.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&retry)
    );
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert_eq!(
        vault.gets.load(Ordering::SeqCst),
        1,
        "late admission must retain the warmed credential"
    );
    proxy.abort();
    upstream.abort();
}
#[tokio::test]
async fn unregistered_turn_is_byte_identical_to_legacy_and_never_looks_up_credentials() {
    let (state, gateway, vault, upstream, calls) = setup().await;
    register(&gateway).await;
    let (proxy, port) = spawn_proxy(state.clone()).await;
    assert!(send(port, "/v1/messages", false)
        .await
        .starts_with(b"HTTP/1.1 200"));
    *state.credentials.write().unwrap() = None;
    assert!(send(port, "/v1/messages", false)
        .await
        .starts_with(b"HTTP/1.1 200"));
    let calls = calls.lock().unwrap();
    assert_eq!(calls[0].body(), calls[1].body());
    assert_eq!(calls[0].body().as_ref(), BODY);
    assert_eq!(calls[0].headers(), calls[1].headers());
    assert_eq!(calls[0].headers()["authorization"], "user-owned");
    assert_eq!(
        vault.rosters.load(Ordering::SeqCst),
        1,
        "unregistered turn consulted credential roster"
    );
    assert_eq!(
        vault.gets.load(Ordering::SeqCst),
        1,
        "unregistered turn looked up credentials"
    );
    proxy.abort();
    upstream.abort();
}
#[tokio::test]
async fn rejected_login_is_reported_once_and_never_resent_on_unchanged_key() {
    let (port, upstream, calls) = mock_upstream(true, |_| async {
        Ok(Response::builder()
            .status(401)
            .body(Full::new(Bytes::from_static(SECRET.as_bytes())))
            .unwrap())
    })
    .await;
    let mut state = test_proxy_state(port);
    let (gateway, vault) = gateway();
    register(&gateway).await;
    gateway
        .registry
        .report_admission(
            "harness",
            b"launch-token",
            "session",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    state.credentials = Arc::new(std::sync::RwLock::new(Some(gateway)));
    let (proxy, port) = spawn_proxy(state).await;
    for _ in 0..2 {
        assert!(send(port, "/v1/messages", true)
            .await
            .starts_with(b"HTTP/1.1 503"));
    }
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert_eq!(vault.reports.load(Ordering::SeqCst), 1);
    proxy.abort();
    upstream.abort();
}
