// Fake-upstream tests for the Codex lane. Two loopback upstreams run side by side: the
// Anthropic one in `ProxyState.upstream`, and the ChatGPT one behind the installed
// `CodexRoute`. Every test counts the requests each received, so a refusal is proved
// by both counts staying zero and a forwarded turn by exactly one ChatGPT request.
use super::*;
use crate::proxy::codex::{CODEX_RESPONSES_PATH, TURN_METADATA_HEADER};
use crate::upstream_credential::*;
use std::sync::atomic::AtomicUsize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const OWNER: &str = "harness";
const TOKEN: &str = "codex-launch-token";
/// 36 characters, like the thread ids codex-cli 0.144.0 chooses.
const THREAD: &str = "019a1b2c-3d4e-7f00-8a9b-0c1d2e3f4a5b";
const MODEL: &str = "gpt-5.4";
const ACCESS_TOKEN: &str = "synthetic-chatgpt-access-token-sentinel";
const ACCOUNT: &str = "synthetic-chatgpt-account-0001";
const CHATGPT_BASE_PATH: &str = "/backend-api/codex";
const UPSTREAM_SSE: &[u8] = b"event: response.completed\ndata: {\"type\":\"response.completed\"}\n\n";

struct FixedClock;
impl crate::upstream_credential::Clock for FixedClock {
    fn now_ms(&self) -> u64 {
        0
    }
}

/// The Claude Code lane's vault and router. The Codex lane must never call them.
#[derive(Default)]
struct UnusedAnthropicVault {
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl CredentialProvider for UnusedAnthropicVault {
    async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(CredentialError::Unavailable)
    }
    async fn get_scoped(&self, _: &str, _: u64) -> Result<CredentialLease, CredentialError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(CredentialError::Unavailable)
    }
    async fn report_auth_failure(&self, _: AuthFailureReport) -> Result<(), CredentialError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(CredentialError::Unavailable)
    }
}
struct UnusedRouter;
#[async_trait::async_trait]
impl AccountRouter for UnusedRouter {
    async fn select(
        &self,
        _: &str,
        _: &str,
        _: &[AccountCandidate],
    ) -> Result<String, CredentialError> {
        Err(CredentialError::RoutingDenied)
    }
    async fn observe(&self, _: AttemptReport) -> Result<(), CredentialError> {
        Ok(())
    }
}
struct NoDispatch;
#[async_trait::async_trait]
impl CredentialDispatchProvider for NoDispatch {
    async fn admit(
        &self,
        _: &AccountBinding,
        _: &str,
        _: u64,
    ) -> Result<Box<dyn CredentialDispatch>, CredentialError> {
        Err(CredentialError::Unavailable)
    }
}

/// The credential seam's fake: one fixed token and account, or a fixed refusal.
struct FakeSource {
    calls: AtomicUsize,
    threads: Mutex<Vec<String>>,
    refusal: Option<CredentialError>,
    account: &'static str,
}
impl FakeSource {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            threads: Mutex::new(Vec::new()),
            refusal: None,
            account: ACCOUNT,
        }
    }
}
#[async_trait::async_trait]
impl CodexCredentialSource for FakeSource {
    async fn access(&self, request: &CodexRequest) -> Result<CodexAccess, CredentialError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.threads
            .lock()
            .unwrap()
            .push(request.thread_id().to_owned());
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        Ok(CodexAccess {
            access_token: SecretBytes::new(ACCESS_TOKEN.as_bytes().to_vec()),
            account_id: self.account.to_owned(),
        })
    }
}

/// How a test's gateway differs from a fully configured, admitted Codex launch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Setup {
    Ready,
    LaneOff,
    NoCredentialSource,
    NoGatewayCredentials,
    SourceRefuses,
    EmptyAccount,
    TlsUnavailable,
    AdmissionRefused,
    Unregistered,
}

struct Rig {
    state: ProxyState,
    gateway: Arc<GatewayCredentials>,
    vault: Arc<UnusedAnthropicVault>,
    source: Arc<FakeSource>,
    anthropic: UpstreamRequests,
    chatgpt: UpstreamRequests,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Rig {
    async fn new(setup: Setup) -> Self {
        Self::with_chatgpt(setup, |_| async {
            Ok(Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .header("x-codex-primary-used-percent", "12")
                .body(Full::new(Bytes::from_static(UPSTREAM_SSE)))
                .unwrap())
        })
        .await
    }

    async fn with_chatgpt<F, Fut>(setup: Setup, respond: F) -> Self
    where
        F: Fn(Request<Full<Bytes>>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Response<Full<Bytes>>, Infallible>>
            + Send
            + 'static,
    {
        let (anthropic_port, anthropic_task, anthropic) = mock_upstream(true, |_| async {
            Ok(Response::new(Full::new(Bytes::from_static(b"anthropic"))))
        })
        .await;
        let (chatgpt_port, chatgpt_task, chatgpt) = mock_upstream(true, respond).await;
        let state = test_proxy_state(anthropic_port);
        let vault = Arc::new(UnusedAnthropicVault::default());
        let registry = Arc::new(MemoryInstanceRegistry::new(RegistryServices {
            clock: Arc::new(FixedClock),
            credentials: vault.clone(),
            router: Arc::new(UnusedRouter),
            shape: Arc::new(RejectUnverifiedShape),
            header_timeout_ms: 120_000,
        }));
        let gateway = Arc::new(GatewayCredentials {
            registry,
            dispatch: Arc::new(NoDispatch),
        });
        let mut source = FakeSource::new();
        match setup {
            Setup::SourceRefuses => source.refusal = Some(CredentialError::FreshnessUnsatisfied),
            Setup::EmptyAccount => source.account = "",
            _ => {}
        }
        let source = Arc::new(source);
        let upstream = CodexUpstream::from_base_url(&format!(
            "http://127.0.0.1:{chatgpt_port}{CHATGPT_BASE_PATH}"
        ))
        .unwrap();
        let client = if setup == Setup::TlsUnavailable {
            let mut tls = upstream.origin().clone();
            tls.scheme = "https".into();
            build_upstream_client_with_root_loader(&tls, rustls::RootCertStore::empty)
        } else {
            build_upstream_client(upstream.origin())
        };
        let credentials: Option<Arc<dyn CodexCredentialSource>> =
            (setup != Setup::NoCredentialSource).then(|| source.clone() as _);
        if setup != Setup::LaneOff {
            *state.codex.write().unwrap() =
                Some(Arc::new(CodexRoute::with_client(upstream, client, credentials)));
        }
        if setup != Setup::NoGatewayCredentials {
            *state.credentials.write().unwrap() = Some(gateway.clone());
        }
        if setup != Setup::Unregistered {
            register_codex_launch(&gateway, setup != Setup::AdmissionRefused).await;
        }
        Self {
            state,
            gateway,
            vault,
            source,
            anthropic,
            chatgpt,
            tasks: vec![anthropic_task, chatgpt_task],
        }
    }

    async fn spawn(&mut self) -> u16 {
        let (task, port) = spawn_proxy(self.state.clone()).await;
        self.tasks.push(task);
        port
    }

    fn counts(&self) -> (usize, usize) {
        (
            self.anthropic.lock().unwrap().len(),
            self.chatgpt.lock().unwrap().len(),
        )
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Register before spawn, bind the thread Codex chose, then report admission: the
/// order the harness follows.
async fn register_codex_launch(gateway: &GatewayCredentials, admitted: bool) {
    gateway
        .registry
        .register_codex(CodexRegistration {
            owner: OWNER.into(),
            instance_token: SecretBytes::new(TOKEN.as_bytes().to_vec()),
            model: MODEL.into(),
            lifetime_ms: 120_000,
            pool: CodexAccountPool::default(),
        })
        .await
        .unwrap();
    gateway
        .registry
        .bind_thread(OWNER, TOKEN.as_bytes(), THREAD)
        .await
        .unwrap();
    let status = if admitted {
        AdmissionStatus::Admitted
    } else {
        AdmissionStatus::Refused
    };
    gateway
        .registry
        .report_codex_admission(OWNER, TOKEN.as_bytes(), status)
        .await
        .unwrap();
}

/// Codex's `x-codex-turn-metadata` for a request of `kind` on the test thread.
fn turn_metadata(kind: &str) -> String {
    let mut metadata = serde_json::json!({
        "installation_id": "synthetic-installation",
        "session_id": THREAD,
        "thread_id": THREAD,
        "turn_id": "synthetic-turn",
        "window_id": format!("{THREAD}:0"),
        "request_kind": kind,
        "sandbox": "workspace-write",
        "turn_started_at_unix_ms": 1_700_000_000_000u64,
    });
    if kind == "compaction" {
        metadata["compaction"] = serde_json::json!({
            "trigger": "manual",
            "reason": "user_requested",
            "phase": "standalone_turn",
            "implementation": "responses",
        });
    }
    metadata.to_string()
}

/// A request as Codex sends it: headers in its measured wire order and a raw body.
#[derive(Clone)]
struct Wire {
    method: &'static str,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Wire {
    /// An ordinary turn. The body's spacing and `\u00e9` escape are deliberate: a
    /// gateway that re-serialized the JSON would change both.
    fn turn() -> Self {
        let metadata = turn_metadata("turn");
        let body = format!(
            r#"{{"model": "{MODEL}","instructions":"Private offline harness session.","input":[{{"type":"message","role":"user","content":[{{"type":"input_text","text":"h\u00e9llo  "}}]}}],"tools":[{{"type":"function","name":"update_plan","parameters":{{}}}}],"tool_choice":"auto","parallel_tool_calls":true,"reasoning":{{"effort":"medium"}},"store":false,"stream":true,"include":["reasoning.encrypted_content"],"prompt_cache_key":"{THREAD}","text":{{"verbosity":"low"}},"client_metadata":{{"x-codex-installation-id":"synthetic-installation","session_id":"{THREAD}","thread_id":"{THREAD}","x-codex-turn-metadata":{}}}}}"#,
            serde_json::to_string(&metadata).unwrap()
        );
        Self::with(metadata, body.into_bytes())
    }

    /// The local summary request Codex sends for a compaction with a custom provider
    /// name: no tools, no parallel calls, the checkpoint prompt as the last user text.
    fn local_compaction() -> Self {
        let metadata = turn_metadata("compaction");
        let body = serde_json::json!({
            "model": MODEL,
            "instructions": "Private offline harness session.",
            "input": [
                {"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]},
                {"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi"}]},
                {"type":"message","role":"user","content":[{"type":"input_text","text":"You are performing a CONTEXT CHECKPOINT COMPACTION. Summarize."}]}
            ],
            "tools": [],
            "tool_choice": "auto",
            "parallel_tool_calls": false,
            "store": false,
            "stream": true,
            "prompt_cache_key": THREAD,
            "client_metadata": {"x-codex-turn-metadata": metadata},
        });
        Self::with(metadata, serde_json::to_vec(&body).unwrap())
    }

    fn with(metadata: String, body: Vec<u8>) -> Self {
        let headers = [
            ("x-codex-beta-features", "remote_compaction_v2".to_owned()),
            ("x-codex-window-id", format!("{THREAD}:0")),
            (TURN_METADATA_HEADER, metadata),
            ("x-client-request-id", THREAD.to_owned()),
            ("session-id", THREAD.to_owned()),
            ("thread-id", THREAD.to_owned()),
            ("accept", "text/event-stream".to_owned()),
            ("content-type", "application/json".to_owned()),
            ("authorization", format!("Bearer {CODEX_DUMMY_API_KEY}")),
            ("originator", "codex_cli_rs".to_owned()),
            (
                "user-agent",
                "codex_cli_rs/0.144.0 (Mac OS 15.5.0; arm64) unknown (codex_cli_rs; 0.1.0)"
                    .to_owned(),
            ),
            ("x-ck-instance", TOKEN.to_owned()),
        ];
        Self {
            method: "POST",
            path: CODEX_RESPONSES_PATH.to_owned(),
            headers: headers
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
            body,
        }
    }

    fn remove(&mut self, name: &str) -> &mut Self {
        self.headers.retain(|(header, _)| header != name);
        self
    }

    fn set(&mut self, name: &str, value: &str) -> &mut Self {
        let mut found = false;
        for (header, current) in &mut self.headers {
            if header == name {
                *current = value.to_owned();
                found = true;
            }
        }
        if !found {
            self.headers.push((name.to_owned(), value.to_owned()));
        }
        self
    }

    fn add(&mut self, name: &str, value: &str) -> &mut Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    /// Change one top-level body field, keeping the metadata copy consistent.
    fn body_field(&mut self, field: &str, value: Option<serde_json::Value>) -> &mut Self {
        let mut body: serde_json::Value = serde_json::from_slice(&self.body).unwrap();
        match value {
            Some(value) => body[field] = value,
            None => {
                body.as_object_mut().unwrap().remove(field);
            }
        }
        self.body = serde_json::to_vec(&body).unwrap();
        self
    }

    /// Replace the metadata header and its body copy together, so only the change
    /// under test differs.
    fn metadata(&mut self, edit: impl FnOnce(&mut serde_json::Value)) -> &mut Self {
        let current = self
            .headers
            .iter()
            .find(|(name, _)| name == TURN_METADATA_HEADER)
            .unwrap()
            .1
            .clone();
        let mut metadata: serde_json::Value = serde_json::from_str(&current).unwrap();
        edit(&mut metadata);
        let text = metadata.to_string();
        self.set(TURN_METADATA_HEADER, &text);
        let mut body: serde_json::Value = serde_json::from_slice(&self.body).unwrap();
        body["client_metadata"][TURN_METADATA_HEADER] = serde_json::Value::String(text);
        self.body = serde_json::to_vec(&body).unwrap();
        self
    }

    fn head(&self, port: u16) -> String {
        let mut head = format!(
            "{} {} HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\n",
            self.method, self.path
        );
        for (name, value) in &self.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str(&format!(
            "content-length: {}\r\nconnection: close\r\n\r\n",
            self.body.len()
        ));
        head
    }

    async fn send(&self, port: u16) -> Vec<u8> {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(self.head(port).as_bytes()).await.unwrap();
        stream.write_all(&self.body).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(30), stream.read_to_end(&mut response))
            .await
            .expect("gateway response did not complete")
            .expect("gateway response must not reset the connection");
        response
    }
}

fn status_of(response: &[u8]) -> u16 {
    std::str::from_utf8(&response[9..12]).unwrap().parse().unwrap()
}

fn body_of(response: &[u8]) -> &[u8] {
    let boundary = response
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .expect("response headers are incomplete");
    &response[boundary + 4..]
}

/// The fixed public reason a refusal carries, or `None` for any other body.
fn refusal_reason(response: &[u8]) -> Option<String> {
    let json: serde_json::Value = serde_json::from_slice(&payload_of(response)).ok()?;
    let message = json["error"]["message"].as_str()?;
    message
        .strip_prefix("This turn was not sent. Retry later. (")?
        .strip_suffix(')')
        .map(str::to_owned)
}

/// The response body with chunked framing removed when the gateway streamed it.
fn payload_of(response: &[u8]) -> Vec<u8> {
    let head = std::str::from_utf8(&response[..response.len() - body_of(response).len()])
        .unwrap()
        .to_ascii_lowercase();
    if !head.contains("transfer-encoding: chunked") {
        return body_of(response).to_vec();
    }
    let mut remaining = body_of(response);
    let mut decoded = Vec::new();
    loop {
        let line = remaining.windows(2).position(|b| b == b"\r\n").unwrap();
        let size =
            usize::from_str_radix(std::str::from_utf8(&remaining[..line]).unwrap(), 16).unwrap();
        remaining = &remaining[line + 2..];
        if size == 0 {
            return decoded;
        }
        decoded.extend_from_slice(&remaining[..size]);
        remaining = &remaining[size + 2..];
    }
}

/// The header list the ChatGPT upstream must receive for `wire`: Codex's headers in
/// order, minus the placeholder bearer, the launch token and the transport headers the
/// gateway recomputes, then the access token and account header appended.
fn planned_headers(wire: &Wire) -> Vec<(String, String)> {
    let mut planned: Vec<(String, String)> = wire
        .headers
        .iter()
        .filter(|(name, _)| {
            !matches!(
                name.as_str(),
                "authorization" | "x-ck-instance" | "x-thalamus-plugin-secret"
            )
        })
        .cloned()
        .collect();
    planned.push(("authorization".into(), format!("Bearer {ACCESS_TOKEN}")));
    planned.push(("chatgpt-account-id".into(), ACCOUNT.into()));
    planned
}

/// The forwarded headers in the order received, without `host` and `content-length`,
/// which the gateway recomputes and are checked separately.
fn received_headers(request: &Request<Bytes>) -> Vec<(String, String)> {
    request
        .headers()
        .iter()
        .filter(|(name, _)| !matches!(name.as_str(), "host" | "content-length"))
        .map(|(name, value)| {
            (
                name.as_str().to_owned(),
                String::from_utf8(value.as_bytes().to_vec()).unwrap(),
            )
        })
        .collect()
}

fn assert_forwarded_exactly(request: &Request<Bytes>, wire: &Wire, chatgpt_port: u16) {
    assert_eq!(request.method(), hyper::Method::POST);
    assert_eq!(
        request.uri().path(),
        format!("{CHATGPT_BASE_PATH}/responses"),
        "the allowlisted path maps to the backend's responses endpoint"
    );
    assert_eq!(
        request.body().as_ref(),
        wire.body.as_slice(),
        "the body must reach the backend as the exact bytes Codex sent"
    );
    assert_eq!(received_headers(request), planned_headers(wire));
    assert_eq!(
        request.headers()["host"],
        format!("127.0.0.1:{chatgpt_port}").as_str()
    );
    assert_eq!(
        request.headers()["content-length"],
        wire.body.len().to_string().as_str()
    );
    for value in request.headers().values() {
        assert!(
            !String::from_utf8_lossy(value.as_bytes()).contains(CODEX_DUMMY_API_KEY),
            "the placeholder key reached the backend"
        );
    }
}

fn chatgpt_port(rig: &Rig) -> u16 {
    rig.state
        .codex
        .read()
        .unwrap()
        .as_ref()
        .unwrap()
        .upstream()
        .origin()
        .port
}

#[tokio::test]
async fn codex_turn_reaches_only_chatgpt_with_exact_body_and_planned_header_diff() {
    let mut rig = Rig::new(Setup::Ready).await;
    let capture_dir = temp_capture_dir("codex-lane-capture");
    rig.state.capture = CaptureSink::to_dir(&capture_dir);
    let port = rig.spawn().await;
    let mut wire = Wire::turn();
    // A local credential a client might carry by mistake must never leave the machine.
    wire.add("x-thalamus-plugin-secret", "synthetic-local-plugin-secret");
    let response = wire.send(port).await;
    assert_eq!(
        status_of(&response),
        200,
        "{}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(payload_of(&response), UPSTREAM_SSE);
    assert!(
        String::from_utf8_lossy(&response)
            .to_ascii_lowercase()
            .contains("x-codex-primary-used-percent: 12"),
        "the backend's quota headers go back to Codex unchanged"
    );
    assert_eq!(rig.counts(), (0, 1));
    assert_forwarded_exactly(&rig.chatgpt.lock().unwrap()[0], &wire, chatgpt_port(&rig));
    assert_eq!(*rig.source.threads.lock().unwrap(), vec![THREAD.to_owned()]);
    assert_eq!(rig.vault.calls.load(Ordering::SeqCst), 0);
    let captured = std::fs::read_dir(&capture_dir)
        .map(|entries| entries.count())
        .unwrap_or(0);
    assert_eq!(captured, 0, "the Codex lane must never write a capture");
}

#[tokio::test]
async fn codex_local_compaction_is_forwarded_like_a_turn() {
    let mut rig = Rig::new(Setup::Ready).await;
    let port = rig.spawn().await;
    let wire = Wire::local_compaction();
    let response = wire.send(port).await;
    assert_eq!(
        status_of(&response),
        200,
        "{}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(rig.counts(), (0, 1));
    assert_forwarded_exactly(&rig.chatgpt.lock().unwrap()[0], &wire, chatgpt_port(&rig));
}

#[tokio::test]
async fn codex_backend_errors_are_relayed_unchanged() {
    let mut rig = Rig::with_chatgpt(Setup::Ready, |_| async {
        Ok(Response::builder()
            .status(429)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from_static(
                br#"{"error":{"type":"usage_limit_reached","resets_at":4102444800}}"#,
            )))
            .unwrap())
    })
    .await;
    let port = rig.spawn().await;
    let response = Wire::turn().send(port).await;
    assert_eq!(status_of(&response), 429);
    assert_eq!(
        payload_of(&response),
        br#"{"error":{"type":"usage_limit_reached","resets_at":4102444800}}"#
    );
    assert_eq!(rig.counts(), (0, 1));
}

#[tokio::test]
async fn codex_upstream_header_timeout_answers_504() {
    let _timeout_lock = super::UPSTREAM_HEADER_TIMEOUT_TEST_LOCK.lock().await;
    let _timeout_setting = EnvSetting::set(UPSTREAM_RESPONSE_HEADER_TIMEOUT_ENV, "1");
    let mut rig = Rig::with_chatgpt(Setup::Ready, |_| async {
        std::future::pending::<Result<Response<Full<Bytes>>, Infallible>>().await
    })
    .await;
    let port = rig.spawn().await;
    let response = Wire::turn().send(port).await;
    assert_eq!(status_of(&response), 504);
    assert!(String::from_utf8_lossy(&payload_of(&response)).contains("thalamus upstream timeout:"));
    assert_eq!(rig.counts(), (0, 1));
}

/// Each refusal row: how the gateway is set up, how the request differs from a valid
/// turn, and the answer Codex must get. Every row must leave both upstreams untouched.
fn refusal_rows() -> Vec<(&'static str, Setup, Wire, u16, Option<&'static str>)> {
    const CREDENTIAL: Option<&str> = Some("upstream_credential_unavailable");
    const REQUEST: Option<&str> = Some("codex_request_refused");
    let turn = Wire::turn;
    let edit = |edit: &dyn Fn(&mut Wire)| {
        let mut wire = Wire::turn();
        edit(&mut wire);
        wire
    };
    let compaction = |edit: &dyn Fn(&mut Wire)| {
        let mut wire = Wire::local_compaction();
        edit(&mut wire);
        wire
    };
    let overlong = "a".repeat(65);
    vec![
        // The lane and its configuration.
        ("lane off", Setup::LaneOff, turn(), 503, CREDENTIAL),
        ("lane off, other path", Setup::LaneOff, edit(&|w| w.path = "/codex/v1/models".into()), 503, CREDENTIAL),
        ("no credential source", Setup::NoCredentialSource, turn(), 503, CREDENTIAL),
        ("no gateway credentials", Setup::NoGatewayCredentials, turn(), 503, CREDENTIAL),
        ("credential source refuses", Setup::SourceRefuses, turn(), 503, CREDENTIAL),
        ("credential has no account id", Setup::EmptyAccount, turn(), 503, CREDENTIAL),
        ("TLS roots unavailable", Setup::TlsUnavailable, turn(), 503, Some(MISSING_NATIVE_TLS_ROOTS)),
        // The endpoint allowlist.
        ("models listing", Setup::Ready, edit(&|w| { w.method = "GET"; w.path = "/codex/v1/models".into(); }), 404, None),
        ("GET responses", Setup::Ready, edit(&|w| w.method = "GET"), 404, None),
        ("responses/compact", Setup::Ready, edit(&|w| w.path = "/codex/v1/responses/compact".into()), 404, None),
        ("query string", Setup::Ready, edit(&|w| w.path = "/codex/v1/responses?stream=true".into()), 404, None),
        ("bare prefix", Setup::Ready, edit(&|w| w.path = "/codex".into()), 404, None),
        ("Anthropic path under prefix", Setup::Ready, edit(&|w| w.path = "/codex/v1/messages".into()), 404, None),
        // Registration, admission and thread identity.
        ("unregistered launch", Setup::Unregistered, turn(), 503, CREDENTIAL),
        ("admission refused", Setup::AdmissionRefused, turn(), 503, CREDENTIAL),
        ("no launch token", Setup::Ready, edit(&|w| { w.remove("x-ck-instance"); }), 503, CREDENTIAL),
        ("duplicate launch token", Setup::Ready, edit(&|w| { w.add("x-ck-instance", TOKEN); }), 503, CREDENTIAL),
        ("unknown launch token", Setup::Ready, edit(&|w| { w.set("x-ck-instance", "other-token"); }), 503, CREDENTIAL),
        ("no session-id", Setup::Ready, edit(&|w| { w.remove("session-id"); }), 503, CREDENTIAL),
        ("duplicate session-id", Setup::Ready, edit(&|w| { w.add("session-id", THREAD); }), 503, CREDENTIAL),
        ("session-id not the bound thread", Setup::Ready, edit(&|w| { w.set("session-id", "019a1b2c-3d4e-7f00-8a9b-0c1d2e3f4a5c").set("thread-id", "019a1b2c-3d4e-7f00-8a9b-0c1d2e3f4a5c"); }), 503, CREDENTIAL),
        ("thread-id disagrees", Setup::Ready, edit(&|w| { w.set("thread-id", "019a1b2c-3d4e-7f00-8a9b-0c1d2e3f4a5c"); }), 503, CREDENTIAL),
        ("overlong session-id", Setup::Ready, edit(&|w| { w.set("session-id", &overlong).set("thread-id", &overlong); }), 503, REQUEST),
        // Identity pair and credential-header shape.
        ("harness originator", Setup::Ready, edit(&|w| { w.set("originator", "thalamus-harness-codex"); }), 503, REQUEST),
        ("duplicate originator", Setup::Ready, edit(&|w| { w.add("originator", "codex_cli_rs"); }), 503, REQUEST),
        ("harness user-agent", Setup::Ready, edit(&|w| { w.set("user-agent", "thalamus-harness-codex/0.144.0 (Mac OS 15.5.0; arm64)"); }), 503, REQUEST),
        ("other Codex version", Setup::Ready, edit(&|w| { w.set("user-agent", "codex_cli_rs/0.145.0 (Mac OS 15.5.0; arm64)"); }), 503, REQUEST),
        ("real bearer from the client", Setup::Ready, edit(&|w| { w.set("authorization", "Bearer user-owned-token"); }), 503, REQUEST),
        ("second authorization", Setup::Ready, edit(&|w| { w.add("authorization", "Bearer user-owned-token"); }), 503, REQUEST),
        ("x-api-key", Setup::Ready, edit(&|w| { w.add("x-api-key", "user-owned-key"); }), 503, REQUEST),
        ("client account header", Setup::Ready, edit(&|w| { w.add("chatgpt-account-id", "client-chosen"); }), 503, REQUEST),
        ("client fedramp header", Setup::Ready, edit(&|w| { w.add("x-openai-fedramp", "true"); }), 503, REQUEST),
        ("client cookie", Setup::Ready, edit(&|w| { w.add("cookie", "session=1"); }), 503, REQUEST),
        ("content-encoding", Setup::Ready, edit(&|w| { w.add("content-encoding", "zstd"); }), 503, REQUEST),
        ("not JSON content", Setup::Ready, edit(&|w| { w.set("content-type", "text/plain"); }), 503, REQUEST),
        // The body.
        ("body is not JSON", Setup::Ready, edit(&|w| w.body = b"not json".to_vec()), 503, REQUEST),
        ("store true", Setup::Ready, edit(&|w| { w.body_field("store", Some(true.into())); }), 503, REQUEST),
        ("stream false", Setup::Ready, edit(&|w| { w.body_field("stream", Some(false.into())); }), 503, REQUEST),
        ("previous_response_id", Setup::Ready, edit(&|w| { w.body_field("previous_response_id", Some("resp_1".into())); }), 503, REQUEST),
        ("conversation", Setup::Ready, edit(&|w| { w.body_field("conversation", Some("conv_1".into())); }), 503, REQUEST),
        ("item_reference", Setup::Ready, edit(&|w| { w.body_field("input", Some(serde_json::json!([{"type":"item_reference","id":"msg_1"}]))); }), 503, REQUEST),
        ("other model", Setup::Ready, edit(&|w| { w.body_field("model", Some("gpt-5.5".into())); }), 503, REQUEST),
        // Codex's metadata and the request kind.
        ("no turn metadata", Setup::Ready, edit(&|w| { w.remove(TURN_METADATA_HEADER); }), 503, REQUEST),
        ("unparseable turn metadata", Setup::Ready, edit(&|w| { w.set(TURN_METADATA_HEADER, "{"); }), 503, REQUEST),
        ("metadata names another thread", Setup::Ready, edit(&|w| { w.metadata(|m| m["thread_id"] = "019a1b2c-3d4e-7f00-8a9b-0c1d2e3f4a5c".into()); }), 503, REQUEST),
        ("metadata names another session", Setup::Ready, edit(&|w| { w.metadata(|m| m["session_id"] = "019a1b2c-3d4e-7f00-8a9b-0c1d2e3f4a5c".into()); }), 503, REQUEST),
        ("body metadata copy disagrees", Setup::Ready, edit(&|w| { w.body_field("client_metadata", Some(serde_json::json!({}))); }), 503, REQUEST),
        ("unknown request kind", Setup::Ready, edit(&|w| { w.metadata(|m| m["request_kind"] = "prewarm".into()); }), 503, REQUEST),
        ("turn without tools", Setup::Ready, edit(&|w| { w.body_field("tools", Some(serde_json::json!([]))); }), 503, REQUEST),
        ("turn with a compaction trigger", Setup::Ready, edit(&|w| { w.body_field("input", Some(serde_json::json!([{"type":"compaction_trigger"}]))); }), 503, REQUEST),
        ("compaction with tools", Setup::Ready, compaction(&|w| { w.body_field("tools", Some(serde_json::json!([{"type":"function","name":"update_plan"}]))); }), 503, REQUEST),
        ("compaction with parallel calls", Setup::Ready, compaction(&|w| { w.body_field("parallel_tool_calls", Some(true.into())); }), 503, REQUEST),
        ("compaction without the checkpoint prompt", Setup::Ready, compaction(&|w| { w.body_field("input", Some(serde_json::json!([{"type":"message","role":"user","content":[{"type":"input_text","text":"Summarize."}]}]))); }), 503, REQUEST),
        ("unknown compaction implementation", Setup::Ready, compaction(&|w| { w.metadata(|m| m["compaction"]["implementation"] = "other".into()); }), 503, REQUEST),
    ]
}

#[tokio::test]
async fn codex_refusals_answer_locally_and_reach_no_upstream() {
    for (name, setup, wire, status, reason) in refusal_rows() {
        let mut rig = Rig::new(setup).await;
        let port = rig.spawn().await;
        let response = wire.send(port).await;
        assert_eq!(
            status_of(&response),
            status,
            "{name}: {}",
            String::from_utf8_lossy(&response)
        );
        match reason {
            Some(reason) => assert_eq!(
                refusal_reason(&response).as_deref(),
                Some(reason),
                "{name}: {}",
                String::from_utf8_lossy(&response)
            ),
            None => assert_eq!(
                payload_of(&response),
                br#"{"error":"not found"}"#,
                "{name}"
            ),
        }
        assert_eq!(rig.counts(), (0, 0), "{name} reached an upstream");
        assert_eq!(rig.vault.calls.load(Ordering::SeqCst), 0, "{name}");
    }
}

/// A refusal that answered before reading the upload could reset the connection
/// and hide its answer from Codex. Representative early refusals from each stage
/// are held at one body byte and must not answer until the upload completes.
#[tokio::test]
async fn codex_early_refusals_wait_for_the_whole_upload() {
    let mut uploads = Vec::new();
    for (name, setup, edit) in [
        ("lane off", Setup::LaneOff, None),
        ("not allowlisted", Setup::Ready, Some("/codex/v1/models")),
        ("no credential source", Setup::NoCredentialSource, None),
        ("unregistered", Setup::Unregistered, None),
    ] {
        uploads.push(tokio::spawn(async move {
            let mut rig = Rig::new(setup).await;
            let port = rig.spawn().await;
            let mut wire = Wire::turn();
            wire.body.extend(vec![b' '; 64 * 1024]);
            if let Some(path) = edit {
                wire.path = path.into();
            }
            let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            stream.write_all(wire.head(port).as_bytes()).await.unwrap();
            stream.write_all(&wire.body[..1]).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_secs(3), stream.read_u8())
                    .await
                    .is_err(),
                "{name}: answered before the upload completed"
            );
            stream.write_all(&wire.body[1..]).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
                .await
                .expect("refused upload did not complete")
                .expect("refused upload must not reset the connection");
            assert!(matches!(status_of(&response), 404 | 503), "{name}");
            assert_eq!(rig.counts(), (0, 0), "{name} reached an upstream");
        }));
    }
    for upload in uploads {
        upload.await.unwrap();
    }
}

/// Claude Code traffic keeps its own upstream, and a Codex launch's identity outside
/// the `/codex/` prefix is refused rather than sent to Anthropic.
#[tokio::test]
async fn claude_code_requests_never_reach_chatgpt_and_codex_identity_never_reaches_anthropic() {
    let mut rig = Rig::new(Setup::Ready).await;
    let port = rig.spawn().await;
    for path in ["/v1/messages", "/v1/messages/count_tokens", "/v1/responses"] {
        let mut ordinary = Wire::turn();
        ordinary.path = path.into();
        ordinary.headers = vec![("content-type".into(), "application/json".into())];
        assert_eq!(status_of(&ordinary.send(port).await), 200, "{path}");
    }
    assert_eq!(rig.counts(), (3, 0));
    for path in ["/v1/responses", "/v1/messages", "/responses"] {
        let mut misrouted = Wire::turn();
        misrouted.path = path.into();
        let response = misrouted.send(port).await;
        assert_eq!(status_of(&response), 503, "{path}");
        assert_eq!(
            refusal_reason(&response).as_deref(),
            Some("upstream_credential_unavailable")
        );
    }
    assert_eq!(rig.counts(), (3, 0));
    assert_eq!(rig.source.calls.load(Ordering::SeqCst), 0);
    // The gateway credentials are shared with the Claude Code lane; its own state must
    // not have been touched by any of the Codex traffic above.
    assert_eq!(rig.vault.calls.load(Ordering::SeqCst), 0);
    let _ = &rig.gateway;
}

/// Nothing under the `/codex/` prefix may reach the Anthropic upstream, even a request
/// that carries no Codex identity at all and would pass through on any other path.
#[tokio::test]
async fn codex_prefix_never_reaches_anthropic_even_without_codex_identity() {
    for setup in [Setup::Ready, Setup::LaneOff, Setup::NoGatewayCredentials] {
        let mut rig = Rig::new(setup).await;
        let port = rig.spawn().await;
        for path in [
            "/codex",
            "/codex/",
            "/codex/v1/responses",
            "/codex/v1/messages",
        ] {
            let mut plain = Wire::turn();
            plain.path = path.into();
            plain.headers = vec![("content-type".into(), "application/json".into())];
            let response = plain.send(port).await;
            assert!(
                matches!(status_of(&response), 404 | 503),
                "{setup:?} {path}: {}",
                String::from_utf8_lossy(&response)
            );
        }
        assert_eq!(rig.counts(), (0, 0), "{setup:?}: a /codex/ request was forwarded");
    }
}

#[test]
fn codex_upstream_base_urls_parse_strictly() {
    let chatgpt = CodexUpstream::default();
    assert_eq!(chatgpt.origin().scheme, "https");
    assert_eq!(chatgpt.origin().host, "chatgpt.com");
    assert_eq!(chatgpt.origin().port, 443);
    assert_eq!(
        chatgpt.responses_uri(),
        "https://chatgpt.com/backend-api/codex/responses"
    );
    let loopback = CodexUpstream::from_base_url("http://127.0.0.1:4100/backend-api/codex/").unwrap();
    assert_eq!(loopback.origin().host, "127.0.0.1:4100");
    assert_eq!(loopback.origin().port, 4100);
    assert_eq!(
        loopback.responses_uri(),
        "http://127.0.0.1:4100/backend-api/codex/responses"
    );
    for bad in [
        "chatgpt.com/backend-api/codex",
        "ftp://chatgpt.com/codex",
        "https:///codex",
        "https://:443/codex",
        "https://chatgpt.com:0/codex",
        "https://chatgpt.com:x/codex",
        "https://user@chatgpt.com/codex",
        "https://chatgpt.com/codex?x=1",
        "https://chatgpt.com/codex#frag",
    ] {
        assert!(CodexUpstream::from_base_url(bad).is_err(), "{bad}");
    }
}

struct RetryProbe;
struct RetryDispatch {
    retried: bool,
}
#[async_trait::async_trait]
impl CodexCredentialSource for RetryProbe {
    async fn access(&self, _: &CodexRequest) -> Result<CodexAccess, CredentialError> {
        unreachable!()
    }
    async fn begin(
        &self,
        _: &CodexRequest,
        _: &[u8],
    ) -> Result<Box<dyn CodexDispatch>, CredentialError> {
        Ok(Box::new(RetryDispatch { retried: false }))
    }
}
#[async_trait::async_trait]
impl CodexDispatch for RetryDispatch {
    fn access(&self) -> Result<CodexAccess, CredentialError> {
        Ok(CodexAccess {
            access_token: SecretBytes::new(if self.retried {
                b"fresh-access".to_vec()
            } else {
                b"dead-access".to_vec()
            }),
            account_id: ACCOUNT.into(),
        })
    }
    async fn response(
        &mut self,
        status: u16,
        _: &HeaderMap,
        body: Option<&[u8]>,
    ) -> Result<bool, CredentialError> {
        if status == 401 && !self.retried {
            assert_eq!(body, Some(b"{\"error\":\"expired\"}".as_slice()));
            self.retried = true;
            return Ok(true);
        }
        Ok(false)
    }
}
#[tokio::test]
async fn codex_policy_retry_resends_identical_bytes_and_never_captures() {
    let mut rig = Rig::with_chatgpt(Setup::Ready, |req| async move {
        let expired = req.headers()["authorization"] == "Bearer dead-access";
        Ok(Response::builder()
            .status(if expired { 401 } else { 200 })
            .body(Full::new(Bytes::from_static(if expired {
                b"{\"error\":\"expired\"}"
            } else {
                UPSTREAM_SSE
            })))
            .unwrap())
    })
    .await;
    let upstream = rig
        .state
        .codex
        .read()
        .unwrap()
        .as_ref()
        .unwrap()
        .upstream()
        .clone();
    *rig.state.codex.write().unwrap() = Some(Arc::new(CodexRoute::new(
        upstream,
        Some(Arc::new(RetryProbe)),
    )));
    let capture_dir = temp_capture_dir("codex-policy-retry");
    rig.state.capture = CaptureSink::to_dir(&capture_dir);
    let port = rig.spawn().await;
    let wire = Wire::turn();
    let response = wire.send(port).await;
    assert_eq!(status_of(&response), 200);
    assert_eq!(payload_of(&response), UPSTREAM_SSE);
    assert_eq!(rig.counts(), (0, 2));
    let requests = rig.chatgpt.lock().unwrap();
    assert_eq!(requests[0].body(), requests[1].body());
    assert_eq!(requests[0].body().as_ref(), wire.body.as_slice());
    assert_eq!(
        std::fs::read_dir(capture_dir)
            .map(|entries| entries.count())
            .unwrap_or(0),
        0
    );
}

#[derive(Clone, Default)]
struct PrivacyLogs(Arc<Mutex<Vec<String>>>);
struct PrivacyFields<'a>(&'a mut Vec<String>);
impl tracing::field::Visit for PrivacyFields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push(format!("{field}={value:?}"));
    }
}
impl tracing::Subscriber for PrivacyLogs {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool { true }
    fn new_span(&self, attributes: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        attributes.record(&mut PrivacyFields(&mut self.0.lock().unwrap()));
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        values.record(&mut PrivacyFields(&mut self.0.lock().unwrap()));
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut PrivacyFields(&mut self.0.lock().unwrap()));
    }
}
#[tokio::test]
async fn codex_secret_echo_never_enters_capture_decisions_or_logs() {
    let root = temp_capture_dir("codex-secret-scan");
    let logs = PrivacyLogs::default();
    let _subscriber = tracing::subscriber::set_default(logs.clone());
    tracing::info!("Codex privacy log positive control");
    let mut rig = Rig::with_chatgpt(Setup::Ready, |req| async move {
        let echoed = req.headers()["authorization"].clone();
        Ok(Response::builder()
            .header("x-upstream-echo", echoed.clone())
            .body(Full::new(Bytes::copy_from_slice(echoed.as_bytes())))
            .unwrap())
    })
    .await;
    rig.state.capture = CaptureSink::to_dir(root.join("captures"));
    let decisions =
        crate::decision_log::DecisionLog::to_dir(root.join("decisions"), "codex-privacy");
    rig.state.decision_log = decisions.clone();
    decisions.record(crate::decision_log::DecisionRow {
        ts_ms: 0,
        exchange_id: 0,
        session_id: "control".into(),
        resolved_key: "control".into(),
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
    let port = rig.spawn().await;
    let response = Wire::turn().send(port).await;
    assert_eq!(status_of(&response), 200);
    assert!(
        response
            .windows(ACCESS_TOKEN.len())
            .any(|v| v == ACCESS_TOKEN.as_bytes()),
        "secret echo must really traverse the gateway"
    );
    assert_eq!(std::fs::read_dir(root.join("captures")).unwrap().count(), 0);
    let mut ordinary = Wire::turn();
    ordinary.path = "/v1/messages".into();
    ordinary
        .headers
        .retain(|(name, _)| matches!(name.as_str(), "content-type" | "authorization"));
    ordinary.body =
        br#"{"messages":[{"role":"user","content":"ordinary capture control"}]}"#.to_vec();
    assert_eq!(status_of(&ordinary.send(port).await), 200);
    assert!(
        std::fs::read_dir(root.join("captures")).unwrap().count() > 0,
        "ordinary exchange proves capture is active"
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !decisions
            .path()
            .is_some_and(|path| std::fs::metadata(path).is_ok_and(|m| m.len() > 0))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let log_rows = logs.0.lock().unwrap();
    assert!(!log_rows.is_empty(), "log scan must have a live subscriber");
    std::fs::write(
        root.join("logs.json"),
        serde_json::to_vec(&*log_rows).unwrap(),
    )
    .unwrap();
    fn scan(path: &std::path::Path) {
        for entry in std::fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                scan(&path);
            } else {
                assert!(
                    !std::fs::read(path)
                        .unwrap()
                        .windows(ACCESS_TOKEN.len())
                        .any(|v| v == ACCESS_TOKEN.as_bytes()),
                    "credential leaked into evidence sinks"
                );
            }
        }
    }
    scan(&root);
}
