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

    let ordinary = tokio::time::timeout(
        Duration::from_secs(30),
        send(port, "/v1/messages", false),
    )
    .await
    .expect("ordinary upstream timeout response did not complete");
    let registered = tokio::time::timeout(
        Duration::from_secs(30),
        send(port, "/v1/messages", true),
    )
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

    let response = tokio::time::timeout(
        Duration::from_secs(30),
        send(port, "/v1/messages", true),
    )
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
