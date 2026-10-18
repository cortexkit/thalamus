//! Codex-lane contracts and registry behavior: pending-thread registration, thread
//! binding, admission, refusals, and isolation from the Claude Code lane.

use std::{
    future::Future,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    task::Poll,
};

use hyper::header::HeaderValue;

use super::*;
use crate::identity::{
    CODEX_SESSION_ID_HEADER, CODEX_THREAD_ID_HEADER, INSTANCE_TOKEN_HEADER,
    MAX_CODEX_SESSION_ID_LEN, SESSION_ID_HEADER,
};

const OWNER: &str = "attested-harness";
const MODEL: &str = "gpt-5.5-codex";
const THREAD: &str = "0199a0c2-1b2c-7d3e-8f40-5a6b7c8d9e0f";
const OTHER_THREAD: &str = "0199a0c2-1b2c-7d3e-8f40-000000000000";
const SENTINEL: &str = "SYNTHETIC_SENTINEL_NEVER_PRINT_codex_access";

#[derive(Default)]
struct FakeClock(AtomicU64);

impl Clock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Counts every credential and routing call so tests can prove that Codex
/// registration, admission and refusal never ask the vault or routing for anything.
#[derive(Default)]
struct Calls {
    roster: AtomicUsize,
    reads: AtomicUsize,
    selects: AtomicUsize,
}

impl Calls {
    fn total(&self) -> usize {
        self.roster.load(Ordering::SeqCst)
            + self.reads.load(Ordering::SeqCst)
            + self.selects.load(Ordering::SeqCst)
    }
}

struct FakeVault {
    clock: Arc<FakeClock>,
    calls: Arc<Calls>,
}

#[async_trait]
impl CredentialProvider for FakeVault {
    async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError> {
        self.calls.roster.fetch_add(1, Ordering::SeqCst);
        Ok(vec![AccountCandidate {
            credential_id: "oauth-a".to_owned(),
            account_id: Some("account-a".to_owned()),
            auth_kind: AuthKind::AnthropicOAuth,
            protocol: NativeProtocol::Anthropic,
            refresh_adapter: RefreshAdapter::Anthropic,
            active: true,
            can_read: true,
        }])
    }

    async fn get_scoped(
        &self,
        id: &str,
        _min_ttl_ms: u64,
    ) -> Result<CredentialLease, CredentialError> {
        self.calls.reads.fetch_add(1, Ordering::SeqCst);
        Ok(CredentialLease {
            credential_id: id.to_owned(),
            account_id: "account-a".to_owned(),
            auth_kind: AuthKind::AnthropicOAuth,
            record_version: 1,
            expires_at_ms: Some(3_600_000),
            authorized_at_ms: self.clock.now_ms(),
            secret: SecretBytes::new(SENTINEL.as_bytes().to_vec()),
        })
    }

    async fn report_auth_failure(&self, _report: AuthFailureReport) -> Result<(), CredentialError> {
        Ok(())
    }
}

struct FakeRouter {
    calls: Arc<Calls>,
}

#[async_trait]
impl AccountRouter for FakeRouter {
    async fn select(
        &self,
        _key: &str,
        _model: &str,
        candidates: &[AccountCandidate],
    ) -> Result<String, CredentialError> {
        self.calls.selects.fetch_add(1, Ordering::SeqCst);
        Ok(candidates[0].credential_id.clone())
    }

    async fn observe(&self, _report: AttemptReport) -> Result<(), CredentialError> {
        Ok(())
    }
}

struct AcceptShape;

impl NativeShapeGate for AcceptShape {
    fn validate(&self, _kind: AuthKind, _body: &[u8]) -> Result<(), CredentialError> {
        Ok(())
    }
}

struct Rig {
    clock: Arc<FakeClock>,
    calls: Arc<Calls>,
    registry: MemoryInstanceRegistry,
}

impl Rig {
    fn new() -> Self {
        let clock = Arc::new(FakeClock::default());
        let calls = Arc::new(Calls::default());
        let registry = MemoryInstanceRegistry::new(RegistryServices {
            clock: clock.clone(),
            credentials: Arc::new(FakeVault {
                clock: clock.clone(),
                calls: calls.clone(),
            }),
            router: Arc::new(FakeRouter {
                calls: calls.clone(),
            }),
            shape: Arc::new(AcceptShape),
            header_timeout_ms: 120_000,
        });
        Self {
            clock,
            calls,
            registry,
        }
    }

    async fn register(&self, token: &str) -> CodexRegistrationReceipt {
        self.registry
            .register_codex(codex_registration(token))
            .await
            .unwrap()
    }

    /// Register, bind and admit one Codex launch, as the harness does around spawn.
    async fn launch(&self, token: &str, thread: &str) {
        self.register(token).await;
        self.registry
            .bind_thread(OWNER, token.as_bytes(), thread)
            .await
            .unwrap();
        self.registry
            .report_codex_admission(OWNER, token.as_bytes(), AdmissionStatus::Admitted)
            .await
            .unwrap();
    }

    async fn register_claude_code(&self, token: &str, session: &str) {
        self.registry
            .register(Registration {
                owner: OWNER.to_owned(),
                instance_token: SecretBytes::new(token.as_bytes().to_vec()),
                native_session_id: session.to_owned(),
                model: "claude-opus-5-5".to_owned(),
                lifetime_ms: REGISTRATION_TTL_MS,
                pool: AccountPool::AnthropicSubscriptions,
            })
            .await
            .unwrap();
        self.registry
            .report_admission(OWNER, token.as_bytes(), session, AdmissionStatus::Admitted)
            .await
            .unwrap();
    }

    async fn prepare_claude_code(&self, headers: &HeaderMap) -> RequestPlan {
        self.registry
            .prepare(OutboundRequest {
                headers,
                path: "/v1/messages",
                body: b"{}",
                additional_betas: &[],
            })
            .await
    }
}

fn codex_registration(token: &str) -> CodexRegistration {
    CodexRegistration {
        owner: OWNER.to_owned(),
        instance_token: SecretBytes::new(token.as_bytes().to_vec()),
        model: MODEL.to_owned(),
        lifetime_ms: REGISTRATION_TTL_MS,
        pool: CodexAccountPool::default(),
    }
}

/// The headers Codex 0.144.0 sends from the sealed launch, in wire order, plus the
/// launch token the harness adds and the transport headers a proxy recomputes.
fn codex_headers(token: &str, thread: &str) -> HeaderMap {
    let window = format!("{thread}:0");
    let dummy = format!("Bearer {CODEX_DUMMY_API_KEY}");
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("x-codex-beta-features", "remote_compaction_v2"),
        ("x-codex-window-id", window.as_str()),
        ("x-client-request-id", thread),
        (CODEX_SESSION_ID_HEADER, thread),
        (CODEX_THREAD_ID_HEADER, thread),
        ("accept", "text/event-stream"),
        ("content-type", "application/json"),
        ("authorization", dummy.as_str()),
        ("originator", "codex_cli_rs"),
        (
            "user-agent",
            "codex_cli_rs/0.144.0 (Mac OS 15.0; arm64) unknown (codex_cli_rs; 0.1.0)",
        ),
        (INSTANCE_TOKEN_HEADER, token),
        ("host", "127.0.0.1:4000"),
        ("content-length", "123"),
    ] {
        headers.append(name, HeaderValue::from_str(value).unwrap());
    }
    headers
}

fn claude_code_headers(token: &str, session: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        (INSTANCE_TOKEN_HEADER, token),
        (SESSION_ID_HEADER, session),
        ("x-api-key", DUMMY_API_KEY),
        ("anthropic-version", "2023-06-01"),
        ("content-type", "application/json"),
    ] {
        headers.append(name, HeaderValue::from_str(value).unwrap());
    }
    headers
}

fn header_bytes(headers: &HeaderMap) -> Vec<(String, Vec<u8>)> {
    headers
        .iter()
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect()
}

/// Poll a future once and require that it is still waiting.
async fn assert_pending<F: Future + Unpin>(future: &mut F, message: &str) {
    std::future::poll_fn(|cx| {
        assert!(
            matches!(std::pin::Pin::new(&mut *future).poll(cx), Poll::Pending),
            "{message}"
        );
        Poll::Ready(())
    })
    .await;
}

#[test]
fn lane_contracts_name_each_lanes_header_key_harness_and_dummy() {
    assert_eq!(
        Lane::ClaudeCode.session_header(),
        "x-claude-code-session-id"
    );
    assert_eq!(Lane::Codex.session_header(), "session-id");
    assert_eq!(Lane::ClaudeCode.harness(), "claude-code");
    assert_eq!(Lane::Codex.harness(), "codex");
    assert_eq!(
        Lane::ClaudeCode.conversation_key("sid"),
        "thalamus:claude-code:sid"
    );
    assert_eq!(
        Lane::Codex.conversation_key(THREAD),
        format!("thalamus:codex:{THREAD}")
    );
    assert_ne!(
        Lane::ClaudeCode.conversation_key("same"),
        Lane::Codex.conversation_key("same"),
        "equal ids on different lanes must never share routing affinity"
    );
    assert_eq!(Lane::ClaudeCode.dummy_api_key(), DUMMY_API_KEY);
    assert_eq!(
        Lane::Codex.dummy_api_key(),
        "dummy-not-a-user-credential",
        "must match thalamus-harness-codex config::DUMMY_TOKEN"
    );
    assert!(Lane::ClaudeCode.forwards_unregistered());
    assert!(!Lane::Codex.forwards_unregistered());

    // The Claude Code binding key is unchanged by the lane type.
    let binding = AccountBinding {
        native_session_id: "sid".to_owned(),
        account_id: "account".to_owned(),
        credential_id: "credential".to_owned(),
        auth_kind: AuthKind::AnthropicOAuth,
        generation: 0,
    };
    assert_eq!(binding.conversation_key(), "thalamus:claude-code:sid");

    assert_eq!(AuthKind::AnthropicOAuth.lane(), Lane::ClaudeCode);
    assert_eq!(AuthKind::AnthropicApiKey.lane(), Lane::ClaudeCode);
    assert_eq!(CodexAuthKind::ChatGptOAuth.lane(), Lane::Codex);
    let rules = CodexAuthKind::ChatGptOAuth.header_rules();
    assert_eq!(
        (rules.name, rules.prefix, rules.x_app),
        ("authorization", "Bearer ", None)
    );

    let pool = CodexAccountPool::default();
    assert_eq!(pool, CodexAccountPool::ChatGptSubscriptions);
    assert_eq!(pool.auth_kind(), CodexAuthKind::ChatGptOAuth);
    assert_eq!(pool.vault_category(), "openai-native");
    assert_eq!(pool.provider(), "openai");
    assert_eq!(pool.auth_method(), "chatgpt");
}

#[test]
fn codex_session_id_validation_keeps_the_exact_value() {
    use crate::identity::{validate_codex_session_id, CodexSessionIdError};
    assert_eq!(validate_codex_session_id(THREAD), Ok(THREAD));
    let longest = "a".repeat(MAX_CODEX_SESSION_ID_LEN);
    assert_eq!(validate_codex_session_id(&longest), Ok(longest.as_str()));
    for malformed in ["", " ", " padded", "a b", "../x", "id\n", "id;x"] {
        assert_eq!(
            validate_codex_session_id(malformed),
            Err(CodexSessionIdError::Malformed),
            "{malformed:?}"
        );
    }
}

#[test]
fn every_credential_error_has_an_explicit_public_reason() {
    use CredentialError::*;
    let unavailable = "upstream_credential_unavailable";
    for (error, reason) in [
        (InvalidRegistration, unavailable),
        (RegistrationConflict, unavailable),
        (OwnerMismatch, unavailable),
        (IdentityMismatch, unavailable),
        (RegistrationExpired, unavailable),
        (DummyWithoutRegistration, unavailable),
        (Unavailable, unavailable),
        (Connectivity, unavailable),
        (NotFound, unavailable),
        (NeedsReauth, unavailable),
        (CorruptRecord, unavailable),
        (AccountMismatch, unavailable),
        (FreshnessUnsatisfied, unavailable),
        (InvalidHeader, unavailable),
        (UnsupportedVersion, unavailable),
        (UnverifiedNativeShape, "unverified_native_shape"),
        (AllAccountsLimited, unavailable),
        (RoutingDenied, unavailable),
        (UnsafeReplay, unavailable),
        (StaleGeneration, unavailable),
        (VersionUnchanged, unavailable),
        (StaticKeyRejected, unavailable),
        (AuthRetryExhausted, unavailable),
        (AdmissionRefused, unavailable),
        (AdmissionTimeout, unavailable),
        (LaneMismatch, unavailable),
        (ThreadBindingConflict, unavailable),
        (SessionIdOverlong, "codex_request_refused"),
        (CodexRequestRefused, "codex_request_refused"),
        (ChatGptAccountsExhausted, "chatgpt_accounts_exhausted"),
        (UpstreamTransient, "upstream_transient"),
    ] {
        assert_eq!(error.public_reason(), reason, "{error:?}");
        assert_eq!(error.to_string(), reason, "{error:?}");
        assert_eq!(error.http_status(), 503, "{error:?}");
    }
}

#[test]
fn lane_aware_dummy_recognizes_only_its_own_harness_dummy() {
    let mut codex = HeaderMap::new();
    codex.insert(
        "authorization",
        HeaderValue::from_str(&format!("Bearer {CODEX_DUMMY_API_KEY}")).unwrap(),
    );
    assert!(has_lane_dummy(Lane::Codex, &codex));
    // Claude Code's dummy rule is unchanged: the Codex dummy is not its dummy.
    assert!(!has_lane_dummy(Lane::ClaudeCode, &codex));
    assert!(!has_harness_dummy(&codex));

    let mut claude_code = HeaderMap::new();
    claude_code.insert("x-api-key", HeaderValue::from_static(DUMMY_API_KEY));
    assert!(has_lane_dummy(Lane::ClaudeCode, &claude_code));
    assert!(has_harness_dummy(&claude_code));
    assert!(!has_lane_dummy(Lane::Codex, &claude_code));

    let mut user = HeaderMap::new();
    user.insert(
        "authorization",
        HeaderValue::from_static("Bearer user-owned"),
    );
    assert!(!has_lane_dummy(Lane::Codex, &user));
    assert!(!has_lane_dummy(Lane::ClaudeCode, &user));
}

#[test]
fn codex_outbound_headers_strip_the_dummy_and_attach_one_access_token() {
    let mut input = codex_headers("token-a", THREAD);
    input.append("x-api-key", HeaderValue::from_static(CODEX_DUMMY_API_KEY));
    input.append("connection", HeaderValue::from_static("x-nominated"));
    input.append("x-nominated", HeaderValue::from_static("drop"));
    input.append("transfer-encoding", HeaderValue::from_static("chunked"));
    let token = SecretBytes::new(SENTINEL.as_bytes().to_vec());
    let output = assemble_codex_headers(&input, &token).unwrap();

    assert!(
        !output.values().any(|value| value
            .as_bytes()
            .windows(CODEX_DUMMY_API_KEY.len())
            .any(|part| part == CODEX_DUMMY_API_KEY.as_bytes())),
        "Codex dummy stripped from every outbound header"
    );
    assert_eq!(
        output
            .get_all("authorization")
            .iter()
            .map(HeaderValue::as_bytes)
            .collect::<Vec<_>>(),
        vec![format!("Bearer {SENTINEL}").as_bytes()],
        "exactly one gateway authorization"
    );
    assert!(output["authorization"].is_sensitive());
    for name in [
        "x-api-key",
        INSTANCE_TOKEN_HEADER,
        "connection",
        "x-nominated",
        "transfer-encoding",
        "host",
        "content-length",
    ] {
        assert!(!output.contains_key(name), "strip {name}");
    }
    for name in [
        "x-codex-beta-features",
        "x-codex-window-id",
        "x-client-request-id",
        CODEX_SESSION_ID_HEADER,
        CODEX_THREAD_ID_HEADER,
        "accept",
        "content-type",
        "originator",
        "user-agent",
    ] {
        assert_eq!(
            output
                .get_all(name)
                .iter()
                .map(HeaderValue::as_bytes)
                .collect::<Vec<_>>(),
            input
                .get_all(name)
                .iter()
                .map(HeaderValue::as_bytes)
                .collect::<Vec<_>>(),
            "Codex's own {name} forwarded unchanged"
        );
    }
    assert!(!format!("{output:?}").contains(SENTINEL));

    for bad in [&b""[..], b"two words", b"line\nbreak"] {
        assert_eq!(
            assemble_codex_headers(&input, &SecretBytes::new(bad.to_vec())).unwrap_err(),
            CredentialError::InvalidHeader
        );
    }
}

#[tokio::test(start_paused = true)]
async fn codex_registration_holds_requests_until_thread_bound_and_admitted() {
    let rig = Rig::new();
    let receipt = rig.register("token-a").await;
    assert_eq!(receipt.expires_at_ms, REGISTRATION_TTL_MS);
    let headers = codex_headers("token-a", THREAD);

    let mut waiting = Box::pin(rig.registry.await_codex_admission(&headers));
    assert_pending(
        &mut waiting,
        "Codex request released before its thread was bound",
    )
    .await;
    // The harness binds the thread before it reports admission; admission first is refused.
    assert_eq!(
        rig.registry
            .report_codex_admission(OWNER, b"token-a", AdmissionStatus::Admitted)
            .await,
        Err(CredentialError::InvalidRegistration)
    );
    rig.registry
        .bind_thread(OWNER, b"token-a", THREAD)
        .await
        .unwrap();
    assert_pending(&mut waiting, "Codex request released before admission").await;
    rig.registry
        .report_codex_admission(OWNER, b"token-a", AdmissionStatus::Admitted)
        .await
        .unwrap();
    assert_eq!(waiting.await, Ok(()));

    let request = rig.registry.prepare_codex(&headers).await.unwrap();
    assert_eq!(request.thread_id(), THREAD);
    assert_eq!(
        request.conversation_key(),
        format!("thalamus:codex:{THREAD}")
    );
    assert_eq!(request.model(), MODEL);
    assert_eq!(request.pool(), CodexAccountPool::ChatGptSubscriptions);
    assert_eq!(request.ensure_live(), Ok(()));
    assert_eq!(
        rig.calls.total(),
        0,
        "Codex admission asked the vault or routing"
    );
}

#[tokio::test(start_paused = true)]
async fn codex_admission_hold_times_out_and_refusal_is_sticky() {
    let rig = Rig::new();
    rig.register("token-a").await;
    let headers = codex_headers("token-a", THREAD);
    let started = tokio::time::Instant::now();
    assert_eq!(
        rig.registry.await_codex_admission(&headers).await,
        Err(CredentialError::AdmissionTimeout),
        "an unbound launch must not hold a request forever"
    );
    assert_eq!(
        started.elapsed(),
        std::time::Duration::from_millis(ADMISSION_WAIT_MS)
    );
    rig.registry
        .bind_thread(OWNER, b"token-a", THREAD)
        .await
        .unwrap();
    let mut waiting = Box::pin(rig.registry.await_codex_admission(&headers));
    assert_pending(&mut waiting, "bound but unadmitted request released").await;
    rig.registry
        .report_codex_admission(OWNER, b"token-a", AdmissionStatus::Refused)
        .await
        .unwrap();
    assert_eq!(waiting.await, Err(CredentialError::AdmissionRefused));
    rig.registry
        .report_codex_admission(OWNER, b"token-a", AdmissionStatus::Admitted)
        .await
        .unwrap();
    assert_eq!(
        rig.registry.await_codex_admission(&headers).await,
        Err(CredentialError::AdmissionRefused),
        "a later admitted report cannot reopen a refusal"
    );
    assert_eq!(
        rig.registry.renew_codex(OWNER, b"token-a", 60_000).await,
        Err(CredentialError::AdmissionRefused)
    );
    assert_eq!(
        rig.registry.bind_thread(OWNER, b"token-a", THREAD).await,
        Err(CredentialError::AdmissionRefused)
    );
    for status in [AdmissionStatus::Pending, AdmissionStatus::Unregistered] {
        assert_eq!(
            rig.registry
                .report_codex_admission(OWNER, b"token-a", status)
                .await,
            Err(CredentialError::InvalidRegistration)
        );
    }
}

#[tokio::test]
async fn codex_token_and_session_mismatches_are_refused() {
    let rig = Rig::new();
    rig.launch("token-a", THREAD).await;
    rig.launch("token-b", OTHER_THREAD).await;
    for name in [
        INSTANCE_TOKEN_HEADER,
        CODEX_SESSION_ID_HEADER,
        CODEX_THREAD_ID_HEADER,
    ] {
        let mut missing = codex_headers("token-a", THREAD);
        missing.remove(name);
        let mut duplicate = codex_headers("token-a", THREAD);
        duplicate.append(name, duplicate[name].clone());
        let mut unknown = codex_headers("token-a", THREAD);
        unknown.insert(name, HeaderValue::from_static("unknown"));
        let mut malformed = codex_headers("token-a", THREAD);
        malformed.insert(name, HeaderValue::from_static("bad value"));
        for (case, headers) in [
            ("missing", missing),
            ("duplicate", duplicate),
            ("unknown", unknown),
            ("malformed", malformed),
        ] {
            let expected = if name == INSTANCE_TOKEN_HEADER && case == "unknown" {
                CredentialError::DummyWithoutRegistration
            } else {
                CredentialError::IdentityMismatch
            };
            assert_eq!(
                rig.registry.prepare_codex(&headers).await.unwrap_err(),
                expected,
                "{case} {name}"
            );
        }
    }
    // One registration's token cannot be used with another registration's thread.
    for (token, thread) in [("token-a", OTHER_THREAD), ("token-b", THREAD)] {
        assert_eq!(
            rig.registry
                .prepare_codex(&codex_headers(token, thread))
                .await
                .unwrap_err(),
            CredentialError::IdentityMismatch,
            "{token} with {thread}"
        );
    }
    // session-id and thread-id must agree.
    let mut split = codex_headers("token-a", THREAD);
    split.insert(
        CODEX_THREAD_ID_HEADER,
        HeaderValue::from_static(OTHER_THREAD),
    );
    assert_eq!(
        rig.registry.prepare_codex(&split).await.unwrap_err(),
        CredentialError::IdentityMismatch
    );
    // Unregistered traffic is refused whether or not it carries the Codex dummy.
    let mut user = codex_headers("token-a", THREAD);
    user.remove(INSTANCE_TOKEN_HEADER);
    user.insert(
        "authorization",
        HeaderValue::from_static("Bearer user-owned"),
    );
    assert_eq!(
        rig.registry.await_codex_admission(&user).await,
        Err(CredentialError::IdentityMismatch)
    );
    assert!(rig
        .registry
        .prepare_codex(&codex_headers("token-a", THREAD))
        .await
        .is_ok());
    assert_eq!(
        rig.calls.total(),
        0,
        "Codex refusals asked the vault or routing"
    );
}

#[tokio::test]
async fn codex_rebind_and_reuse_are_refused() {
    let rig = Rig::new();
    rig.register("token-a").await;
    rig.registry
        .bind_thread(OWNER, b"token-a", THREAD)
        .await
        .unwrap();
    // Binding the same thread again is a retry, not a rebind.
    rig.registry
        .bind_thread(OWNER, b"token-a", THREAD)
        .await
        .unwrap();
    assert_eq!(
        rig.registry
            .bind_thread(OWNER, b"token-a", OTHER_THREAD)
            .await,
        Err(CredentialError::ThreadBindingConflict),
        "rebinding a registration to another thread"
    );
    rig.register("token-b").await;
    assert_eq!(
        rig.registry.bind_thread(OWNER, b"token-b", THREAD).await,
        Err(CredentialError::ThreadBindingConflict),
        "a thread another registration holds"
    );
    assert_eq!(
        rig.registry
            .bind_thread("other-owner", b"token-b", OTHER_THREAD)
            .await,
        Err(CredentialError::OwnerMismatch)
    );
    assert_eq!(
        rig.registry
            .bind_thread(OWNER, b"token-c", OTHER_THREAD)
            .await,
        Err(CredentialError::InvalidRegistration)
    );

    rig.registry.unregister(OWNER, b"token-a").await.unwrap();
    // An ended launch's thread is resumable under a new registration (see
    // `codex_ended_holder_thread_is_taken_over_and_old_token_stays_refused`). Take it
    // over with a third token so token-b stays unbound for the checks below.
    rig.register("token-d").await;
    assert_eq!(
        rig.registry.bind_thread(OWNER, b"token-d", THREAD).await,
        Ok(()),
        "an unregistered launch's thread can be resumed by a new registration"
    );
    assert_eq!(
        rig.registry
            .register_codex(codex_registration("token-a"))
            .await
            .unwrap_err(),
        CredentialError::RegistrationConflict,
        "a launch token cannot be registered again after unregister"
    );

    // Registering the same live token again only extends it; it cannot change the
    // model, pool owner, or clear the binding.
    let mut other_model = codex_registration("token-b");
    other_model.model = "other-model".to_owned();
    assert_eq!(
        rig.registry.register_codex(other_model).await.unwrap_err(),
        CredentialError::RegistrationConflict
    );
    let mut other_owner = codex_registration("token-b");
    other_owner.owner = "other-owner".to_owned();
    assert_eq!(
        rig.registry.register_codex(other_owner).await.unwrap_err(),
        CredentialError::OwnerMismatch
    );
    rig.registry
        .bind_thread(OWNER, b"token-b", OTHER_THREAD)
        .await
        .unwrap();
    rig.register("token-b").await;
    assert_eq!(
        rig.registry.bind_thread(OWNER, b"token-b", THREAD).await,
        Err(CredentialError::ThreadBindingConflict),
        "re-registration kept the bound thread"
    );
}

#[tokio::test]
async fn codex_expiry_and_unregister_are_refused_and_never_forward() {
    let rig = Rig::new();
    rig.launch("token-a", THREAD).await;
    let headers = codex_headers("token-a", THREAD);
    let request = rig.registry.prepare_codex(&headers).await.unwrap();
    rig.clock.0.fetch_add(90_000, Ordering::SeqCst);
    assert_eq!(
        rig.registry.renew_codex(OWNER, b"token-a", 60_000).await,
        Ok(150_000),
        "renewal must not wait for a held request"
    );
    drop(request);
    rig.clock.0.fetch_add(60_000, Ordering::SeqCst);
    assert_eq!(
        rig.registry.prepare_codex(&headers).await.unwrap_err(),
        CredentialError::RegistrationExpired
    );
    assert_eq!(
        rig.registry.bind_thread(OWNER, b"token-a", THREAD).await,
        Err(CredentialError::RegistrationExpired)
    );

    rig.launch("token-b", OTHER_THREAD).await;
    let other = codex_headers("token-b", OTHER_THREAD);
    let request = rig.registry.prepare_codex(&other).await.unwrap();
    rig.registry.unregister(OWNER, b"token-b").await.unwrap();
    assert_eq!(
        request.ensure_live(),
        Err(CredentialError::RegistrationExpired)
    );
    drop(request);
    assert_eq!(
        rig.registry.prepare_codex(&other).await.unwrap_err(),
        CredentialError::RegistrationExpired
    );
    rig.clock.0.fetch_add(TOMBSTONE_TTL_MS, Ordering::SeqCst);
    assert_eq!(
        rig.registry.prepare_codex(&other).await.unwrap_err(),
        CredentialError::DummyWithoutRegistration,
        "a retired Codex launch is refused, never forwarded"
    );
    assert_eq!(rig.calls.total(), 0);
}

#[tokio::test]
async fn codex_session_id_over_64_is_refused_not_clamped() {
    let rig = Rig::new();
    let longest = "a".repeat(MAX_CODEX_SESSION_ID_LEN);
    let overlong = format!("{longest}b");
    rig.register("token-a").await;
    assert_eq!(
        rig.registry.bind_thread(OWNER, b"token-a", &overlong).await,
        Err(CredentialError::InvalidRegistration),
        "bound an overlong thread id"
    );
    rig.registry
        .bind_thread(OWNER, b"token-a", &longest)
        .await
        .unwrap();
    rig.registry
        .report_codex_admission(OWNER, b"token-a", AdmissionStatus::Admitted)
        .await
        .unwrap();
    assert!(rig
        .registry
        .prepare_codex(&codex_headers("token-a", &longest))
        .await
        .is_ok());
    let error = rig
        .registry
        .prepare_codex(&codex_headers("token-a", &overlong))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        CredentialError::SessionIdOverlong,
        "an overlong session-id must be refused, not shortened to the bound thread"
    );
    assert_eq!(error.public_reason(), "codex_request_refused");
}

#[tokio::test]
async fn codex_and_claude_code_registrations_never_serve_the_other_lane() {
    let rig = Rig::new();
    rig.register_claude_code("cc-token", "cc-session").await;
    rig.launch("codex-token", THREAD).await;
    let calls_after_setup = rig.calls.total();

    // A Codex launch's identity on the Claude Code route is refused, not forwarded.
    // This request has no Claude Code dummy, so without the lane check it would
    // pass through to the Anthropic upstream as ordinary user traffic.
    let mut codex_on_claude_code = codex_headers("codex-token", THREAD);
    codex_on_claude_code.remove("authorization");
    assert_eq!(
        rig.registry.await_admission(&codex_on_claude_code).await,
        Err(CredentialError::LaneMismatch),
        "a Codex token reached the Claude Code lane"
    );
    assert!(matches!(
        rig.prepare_claude_code(&codex_on_claude_code).await,
        RequestPlan::Refused(CredentialError::LaneMismatch)
    ));
    let mut codex_thread_only = HeaderMap::new();
    codex_thread_only.insert(CODEX_SESSION_ID_HEADER, HeaderValue::from_static(THREAD));
    assert!(matches!(
        rig.prepare_claude_code(&codex_thread_only).await,
        RequestPlan::Refused(CredentialError::LaneMismatch)
    ));

    // A Claude Code launch's identity on the Codex route is refused.
    let mut claude_code_on_codex = codex_headers("cc-token", THREAD);
    assert_eq!(
        rig.registry
            .prepare_codex(&claude_code_on_codex)
            .await
            .unwrap_err(),
        CredentialError::LaneMismatch
    );
    claude_code_on_codex.insert(
        INSTANCE_TOKEN_HEADER,
        HeaderValue::from_static("codex-token"),
    );
    claude_code_on_codex.insert(SESSION_ID_HEADER, HeaderValue::from_static("cc-session"));
    assert_eq!(
        rig.registry
            .prepare_codex(&claude_code_on_codex)
            .await
            .unwrap_err(),
        CredentialError::LaneMismatch
    );

    // Codex management calls refuse a Claude Code token, and Claude Code management
    // calls refuse a Codex token.
    assert_eq!(
        rig.registry
            .bind_thread(OWNER, b"cc-token", OTHER_THREAD)
            .await,
        Err(CredentialError::LaneMismatch)
    );
    assert_eq!(
        rig.registry.renew_codex(OWNER, b"cc-token", 60_000).await,
        Err(CredentialError::LaneMismatch)
    );
    assert_eq!(
        rig.registry
            .report_codex_admission(OWNER, b"cc-token", AdmissionStatus::Refused)
            .await,
        Err(CredentialError::LaneMismatch)
    );
    assert_eq!(
        rig.registry
            .renew(OWNER, b"codex-token", THREAD, 60_000)
            .await,
        Err(CredentialError::InvalidRegistration)
    );
    assert_eq!(
        rig.registry
            .register_codex(codex_registration("cc-token"))
            .await
            .unwrap_err(),
        CredentialError::RegistrationConflict
    );
    assert_eq!(
        rig.registry
            .register(Registration {
                owner: OWNER.to_owned(),
                instance_token: SecretBytes::new(b"codex-token".to_vec()),
                native_session_id: THREAD.to_owned(),
                model: "claude-opus-5-5".to_owned(),
                lifetime_ms: REGISTRATION_TTL_MS,
                pool: AccountPool::AnthropicSubscriptions,
            })
            .await
            .unwrap_err(),
        CredentialError::RegistrationConflict
    );

    // After all those refusals, the Claude Code registration is still served on the
    // Claude Code route and the Codex registration on the Codex route.
    let RequestPlan::Registered(served) = rig
        .prepare_claude_code(&claude_code_headers("cc-token", "cc-session"))
        .await
    else {
        panic!("Claude Code registration not served on its own lane");
    };
    assert_eq!(served.binding().native_session_id, "cc-session");
    drop(served);
    let served = rig
        .registry
        .prepare_codex(&codex_headers("codex-token", THREAD))
        .await
        .unwrap();
    assert_eq!(served.thread_id(), THREAD);
    assert_eq!(
        rig.calls.total(),
        calls_after_setup,
        "lane refusals asked the vault or routing"
    );
}

#[tokio::test]
async fn equal_ids_on_both_lanes_stay_separate_registrations() {
    let rig = Rig::new();
    rig.register_claude_code("cc-token", THREAD).await;
    rig.launch("codex-token", THREAD).await;
    let RequestPlan::Registered(claude_code) = rig
        .prepare_claude_code(&claude_code_headers("cc-token", THREAD))
        .await
    else {
        panic!("Claude Code registration not served");
    };
    let codex = rig
        .registry
        .prepare_codex(&codex_headers("codex-token", THREAD))
        .await
        .unwrap();
    assert_ne!(
        claude_code.binding().conversation_key(),
        codex.conversation_key()
    );
}

#[tokio::test]
async fn unregistered_claude_code_traffic_stays_byte_identical_beside_codex_launches() {
    let rig = Rig::new();
    rig.launch("codex-token", THREAD).await;
    // Ordinary Claude Code user traffic, carrying values that look like a Codex
    // request but name no registration, including the Codex harness dummy: Claude
    // Code's dummy rule is unchanged, so it passes through untouched.
    let mut input = HeaderMap::new();
    for (name, value) in [
        (SESSION_ID_HEADER, "unregistered-user"),
        (CODEX_SESSION_ID_HEADER, OTHER_THREAD),
        (INSTANCE_TOKEN_HEADER, "existing-wrapper"),
        ("authorization", "Bearer dummy-not-a-user-credential"),
        ("x-api-key", "user-real-key"),
        ("anthropic-version", "2023-06-01"),
    ] {
        input.append(name, HeaderValue::from_str(value).unwrap());
    }
    let before = header_bytes(&input);
    assert_eq!(rig.registry.await_admission(&input).await, Ok(false));
    let RequestPlan::Passthrough(output) = rig.prepare_claude_code(&input).await else {
        panic!("unregistered Claude Code traffic must pass through");
    };
    assert_eq!(
        before,
        header_bytes(&output),
        "passthrough headers byte-equal"
    );
    assert_eq!(
        rig.calls.total(),
        0,
        "unregistered traffic asked the vault or routing"
    );
}

/// A relaunched process resumes its thread under a new launch token. The new
/// registration may take the thread over once the old one has ended, and the old
/// token never comes back: its requests, renewals and re-registrations are refused.
#[tokio::test]
async fn codex_ended_holder_thread_is_taken_over_and_old_token_stays_refused() {
    let rig = Rig::new();
    rig.launch("token-a", THREAD).await;
    rig.register("token-b").await;
    assert_eq!(
        rig.registry.bind_thread(OWNER, b"token-b", THREAD).await,
        Err(CredentialError::ThreadBindingConflict),
        "a live holder keeps its thread"
    );

    rig.registry.unregister(OWNER, b"token-a").await.unwrap();
    assert_eq!(
        rig.registry
            .bind_thread("other-owner", b"token-b", THREAD)
            .await,
        Err(CredentialError::OwnerMismatch)
    );
    rig.registry
        .bind_thread(OWNER, b"token-b", THREAD)
        .await
        .unwrap();
    rig.registry
        .report_codex_admission(OWNER, b"token-b", AdmissionStatus::Admitted)
        .await
        .unwrap();
    let resumed = rig
        .registry
        .prepare_codex(&codex_headers("token-b", THREAD))
        .await
        .expect("the new registration serves the resumed thread");
    assert_eq!(resumed.thread_id(), THREAD);
    drop(resumed);

    let stale = rig
        .registry
        .prepare_codex(&codex_headers("token-a", THREAD))
        .await
        .unwrap_err();
    assert_eq!(stale.public_reason(), "upstream_credential_unavailable");
    assert_eq!(
        rig.registry
            .register_codex(codex_registration("token-a"))
            .await
            .unwrap_err(),
        CredentialError::RegistrationConflict
    );
    // Unregistering the old token again must not hand the thread back to it.
    let _ = rig.registry.unregister(OWNER, b"token-a").await;
    rig.registry
        .prepare_codex(&codex_headers("token-b", THREAD))
        .await
        .expect("the takeover survives the old token's cleanup");
    assert_eq!(rig.calls.total(), 0);
}

#[tokio::test]
async fn codex_expired_holder_thread_is_taken_over_and_cannot_be_renewed_back() {
    let rig = Rig::new();
    rig.launch("token-a", THREAD).await;
    rig.clock.0.fetch_add(REGISTRATION_TTL_MS, Ordering::SeqCst);
    rig.launch("token-b", THREAD).await;
    rig.registry
        .prepare_codex(&codex_headers("token-b", THREAD))
        .await
        .expect("the new registration serves the resumed thread");
    assert_eq!(
        rig.registry
            .renew_codex(OWNER, b"token-a", REGISTRATION_TTL_MS)
            .await,
        Err(CredentialError::ThreadBindingConflict),
        "an expired holder cannot renew a thread it lost"
    );
    assert_eq!(
        rig.registry
            .register_codex(codex_registration("token-a"))
            .await
            .unwrap_err(),
        CredentialError::ThreadBindingConflict,
        "an expired holder cannot re-register a thread it lost"
    );
    let stale = rig
        .registry
        .prepare_codex(&codex_headers("token-a", THREAD))
        .await
        .unwrap_err();
    assert_eq!(stale.public_reason(), "upstream_credential_unavailable");
}

/// An expired holder renewing at the same moment a new registration tries to take
/// its thread: the registry lock orders the two, and exactly one wins.
#[tokio::test]
async fn codex_takeover_racing_a_renewal_has_exactly_one_winner() {
    for renew_first in [true, false] {
        let rig = Rig::new();
        rig.launch("token-a", THREAD).await;
        rig.clock.0.fetch_add(REGISTRATION_TTL_MS, Ordering::SeqCst);
        rig.register("token-b").await;
        let renew = rig
            .registry
            .renew_codex(OWNER, b"token-a", REGISTRATION_TTL_MS);
        let bind = rig.registry.bind_thread(OWNER, b"token-b", THREAD);
        let (renewed, bound) = if renew_first {
            let renewed = renew.await;
            (renewed, bind.await)
        } else {
            let bound = bind.await;
            (renew.await, bound)
        };
        assert_eq!(
            (renewed.is_ok(), bound.is_ok()),
            (renew_first, !renew_first),
            "renew first: {renew_first}; renewal {renewed:?}, takeover {bound:?}"
        );
        let losing = if renew_first {
            bound
        } else {
            renewed.map(|_| ())
        };
        assert_eq!(losing, Err(CredentialError::ThreadBindingConflict));
    }
    let rig = Rig::new();
    rig.launch("token-a", THREAD).await;
    rig.clock.0.fetch_add(REGISTRATION_TTL_MS, Ordering::SeqCst);
    rig.register("token-b").await;
    let (renewed, bound) = tokio::join!(
        rig.registry
            .renew_codex(OWNER, b"token-a", REGISTRATION_TTL_MS),
        rig.registry.bind_thread(OWNER, b"token-b", THREAD)
    );
    assert!(
        renewed.is_ok() != bound.is_ok(),
        "renewal {renewed:?}, takeover {bound:?}"
    );
}

#[test]
fn codex_republished_source_replaces_the_previous_handle() {
    struct Source;
    #[async_trait]
    impl CodexCredentialSource for Source {
        async fn access(&self, _: &CodexRequest) -> Result<CodexAccess, CredentialError> {
            Err(CredentialError::Unavailable)
        }
    }
    let rig = Rig::new();
    let first: Arc<dyn CodexCredentialSource> = Arc::new(Source);
    let second: Arc<dyn CodexCredentialSource> = Arc::new(Source);
    rig.registry.install_codex_source(first.clone());
    assert!(Arc::ptr_eq(&rig.registry.codex_source().unwrap(), &first));
    rig.registry.install_codex_source(second.clone());
    assert!(Arc::ptr_eq(&rig.registry.codex_source().unwrap(), &second));
    assert!(!Arc::ptr_eq(&rig.registry.codex_source().unwrap(), &first));
}
