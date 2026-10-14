use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
};

use hyper::header::HeaderValue;
use tokio::sync::Mutex;

use super::*;
use crate::{
    identity::SESSION_ID_HEADER,
    thinking_binding::{plan_thinking_binding_control, BindingControl},
};

const SENTINEL: &str = "SYNTHETIC_SENTINEL_NEVER_PRINT_credential";
// This synthetic body tests exact-byte delegation, not real CLI compatibility.
const BODY: &[u8] = br#"{"system":[{"text":"synthetic native billing"},{"text":"synthetic native identity"}],"model":"claude-opus-5-5","thinking":{"type":"adaptive"},"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"signed bytes","signature":"unchanged"}]},{"role":"user","content":"m0 m1 tail"}],"stream":true}"#;

#[derive(Default)]
struct FakeClock(AtomicU64);

impl Clock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

impl FakeClock {
    fn advance(&self, ms: u64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}

struct Record {
    candidate: AccountCandidate,
    version: u64,
    secret: Vec<u8>,
    expiry: Option<u64>,
}

#[derive(Default)]
struct VaultState {
    records: HashMap<String, Record>,
    reads: Vec<(String, u64)>,
    reports: Vec<AuthFailureReport>,
    next_error: Option<CredentialError>,
    roster_calls: usize,
}

struct FakeVault {
    clock: Arc<FakeClock>,
    state: Mutex<VaultState>,
}

#[async_trait]
impl CredentialProvider for FakeVault {
    async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError> {
        let mut state = self.state.lock().await;
        state.roster_calls += 1;
        Ok(state
            .records
            .values()
            .map(|record| record.candidate.clone())
            .collect())
    }

    async fn get_scoped(
        &self,
        id: &str,
        min_ttl_ms: u64,
    ) -> Result<CredentialLease, CredentialError> {
        let mut state = self.state.lock().await;
        state.reads.push((id.to_owned(), min_ttl_ms));
        if let Some(error) = state.next_error.take() {
            return Err(error);
        }
        let record = state.records.get(id).ok_or(CredentialError::NotFound)?;
        Ok(CredentialLease {
            credential_id: id.to_owned(),
            account_id: record.candidate.account_id.clone().unwrap_or_default(),
            auth_kind: record.candidate.auth_kind,
            record_version: record.version,
            expires_at_ms: record.expiry,
            authorized_at_ms: self.clock.now_ms(),
            secret: SecretBytes::new(record.secret.clone()),
        })
    }

    async fn report_auth_failure(&self, report: AuthFailureReport) -> Result<(), CredentialError> {
        self.state.lock().await.reports.push(report);
        Ok(())
    }
}

#[derive(Default)]
struct FakeRouter {
    choices: Mutex<Vec<(String, String, Vec<String>)>>,
    preference: Mutex<Option<String>>,
}

#[async_trait]
impl AccountRouter for FakeRouter {
    async fn select(
        &self,
        key: &str,
        model: &str,
        candidates: &[AccountCandidate],
    ) -> Result<String, CredentialError> {
        self.choices.lock().await.push((
            key.to_owned(),
            model.to_owned(),
            candidates
                .iter()
                .map(|candidate| candidate.credential_id.clone())
                .collect(),
        ));
        let preference = self.preference.lock().await;
        Ok(candidates
            .iter()
            .find(|candidate| preference.as_ref() == Some(&candidate.credential_id))
            .unwrap_or(&candidates[0])
            .credential_id
            .clone())
    }

    async fn observe(&self, _report: AttemptReport) -> Result<(), CredentialError> {
        Ok(())
    }
}

struct FakeShape;

impl NativeShapeGate for FakeShape {
    fn validate(&self, kind: AuthKind, body: &[u8]) -> Result<(), CredentialError> {
        if kind == AuthKind::AnthropicApiKey || body == BODY {
            Ok(())
        } else {
            Err(CredentialError::UnverifiedNativeShape)
        }
    }

    fn validate_cross_account_replay(
        &self,
        _from: &AccountBinding,
        _to: &AccountBinding,
        body: &[u8],
    ) -> Result<(), CredentialError> {
        if body == BODY {
            Ok(())
        } else {
            Err(CredentialError::UnsafeReplay)
        }
    }
}

struct Rig {
    clock: Arc<FakeClock>,
    vault: Arc<FakeVault>,
    router: Arc<FakeRouter>,
    registry: MemoryInstanceRegistry,
}

impl Rig {
    async fn new() -> Self {
        let clock = Arc::new(FakeClock::default());
        let vault = Arc::new(FakeVault {
            clock: clock.clone(),
            state: Mutex::new(VaultState::default()),
        });
        let router = Arc::new(FakeRouter::default());
        let registry = MemoryInstanceRegistry::new(RegistryServices {
            clock: clock.clone(),
            credentials: vault.clone(),
            router: router.clone(),
            shape: Arc::new(FakeShape),
            header_timeout_ms: 120_000,
        });
        let rig = Self {
            clock,
            vault,
            router,
            registry,
        };
        rig.add("oauth-a", "account-a", AuthKind::AnthropicOAuth)
            .await;
        rig.add("oauth-b", "account-b", AuthKind::AnthropicOAuth)
            .await;
        rig.add("key-a", "platform-a", AuthKind::AnthropicApiKey)
            .await;
        rig
    }

    async fn add(&self, credential: &str, account: &str, kind: AuthKind) {
        self.vault.state.lock().await.records.insert(
            credential.to_owned(),
            Record {
                candidate: AccountCandidate {
                    credential_id: credential.to_owned(),
                    account_id: Some(account.to_owned()),
                    auth_kind: kind,
                    protocol: NativeProtocol::Anthropic,
                    refresh_adapter: if kind == AuthKind::AnthropicOAuth {
                        RefreshAdapter::Anthropic
                    } else {
                        RefreshAdapter::None
                    },
                    active: true,
                    can_read: true,
                },
                version: 1,
                secret: SENTINEL.as_bytes().to_vec(),
                expiry: if kind == AuthKind::AnthropicOAuth {
                    Some(3_600_000)
                } else {
                    None
                },
            },
        );
    }

    async fn register(&self, pool: AccountPool) -> RegistrationReceipt {
        let receipt = self
            .registry
            .register(registration("token-a", "session-a", pool))
            .await
            .unwrap();
        self.registry
            .report_admission(
                "attested-harness",
                b"token-a",
                "session-a",
                AdmissionStatus::Admitted,
            )
            .await
            .unwrap();
        receipt
    }

    async fn prepare(&self, headers: &HeaderMap) -> RequestPlan {
        self.registry
            .prepare(OutboundRequest {
                headers,
                path: "/v1/messages",
                body: BODY,
                additional_betas: &[],
            })
            .await
    }
}

fn registration(token: &str, session: &str, pool: AccountPool) -> Registration {
    Registration {
        owner: "attested-harness".to_owned(),
        instance_token: SecretBytes::new(token.as_bytes().to_vec()),
        native_session_id: session.to_owned(),
        model: "claude-opus-5-5".to_owned(),
        lifetime_ms: REGISTRATION_TTL_MS,
        pool,
    }
}

fn native_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("x-ck-instance", "token-a"),
        (SESSION_ID_HEADER, "session-a"),
        ("x-api-key", DUMMY_API_KEY),
        ("x-api-key", "another-client-key"),
        ("authorization", "Bearer client-owned"),
        ("authorization", "Bearer other-client-owned"),
        ("anthropic-version", "2023-06-01"),
        ("anthropic-version", "2023-06-01"),
        (
            "anthropic-beta",
            "client-one, interleaved-thinking-2025-05-14",
        ),
        ("anthropic-beta", "client-two,client-one,oauth-2025-04-20"),
        ("user-agent", "claude-cli/2.1.291 (external, cli)"),
        ("x-app", "cli"),
        ("content-type", "application/json"),
        ("accept", "text/event-stream"),
        ("accept-encoding", "gzip, br"),
        ("content-encoding", "gzip"),
        ("connection", "authorization, x-api-key, x-nominated"),
        ("x-nominated", "drop"),
        ("host", "localhost"),
        ("content-length", "123"),
        ("transfer-encoding", "chunked"),
        ("keep-alive", "timeout=10"),
        ("proxy-authenticate", "none"),
        ("proxy-authorization", "none"),
        ("te", "trailers"),
        ("trailer", "example"),
        ("upgrade", "none"),
    ] {
        headers.append(name, HeaderValue::from_str(value).unwrap());
    }
    headers
}

fn registered(plan: RequestPlan) -> RegisteredRequest {
    match plan {
        RequestPlan::Registered(request) => request,
        other => panic!("expected registered, got {other:?}"),
    }
}

fn assert_preserved_and_stripped(input: &HeaderMap, output: &HeaderMap) {
    for name in [
        "user-agent",
        "content-type",
        "accept",
        "content-encoding",
        "accept-encoding",
        SESSION_ID_HEADER,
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
            "native {name}"
        );
    }
    assert_eq!(output.get_all("anthropic-version").iter().count(), 1);
    assert_eq!(output["anthropic-version"], "2023-06-01");
    for name in [
        "x-ck-instance",
        "connection",
        "x-nominated",
        "host",
        "content-length",
        "transfer-encoding",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "upgrade",
    ] {
        assert!(!output.contains_key(name), "strip {name}");
    }
    assert!(
        !output
            .values()
            .any(|value| value.as_bytes() == DUMMY_API_KEY.as_bytes()),
        "dummy always removed"
    );
}

#[tokio::test]
async fn registered_oauth_header_rules() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    let mut input = native_headers();
    input.insert(
        "connection",
        HeaderValue::from_static("authorization, x-nominated"),
    );
    input.append("x-app", HeaderValue::from_static("not-cli"));
    let request = registered(rig.prepare(&input).await);
    let output = request.headers().unwrap();
    assert!(
        !output.contains_key("x-api-key"),
        "OAuth must remove all client keys, including dummy"
    );
    assert_eq!(output.get_all("authorization").iter().count(), 1);
    assert_eq!(output["authorization"], format!("Bearer {SENTINEL}"));
    assert!(output["authorization"].is_sensitive());
    assert_eq!(output.get_all("x-app").iter().count(), 1);
    assert_eq!(output["x-app"], "cli");
    assert_preserved_and_stripped(&input, output);
}

#[tokio::test]
async fn registered_platform_header_rules() {
    let rig = Rig::new().await;
    rig.register(AccountPool::AnthropicPlatform).await;
    let mut input = native_headers();
    input.insert(
        "connection",
        HeaderValue::from_static("x-api-key, x-nominated"),
    );
    let request = registered(rig.prepare(&input).await);
    let output = request.headers().unwrap();
    assert!(
        !output.contains_key("authorization"),
        "platform must remove all authorization"
    );
    assert_eq!(output.get_all("x-api-key").iter().count(), 1);
    assert_eq!(output["x-api-key"], SENTINEL);
    assert!(output["x-api-key"].is_sensitive());
    assert_eq!(output["x-app"], input["x-app"]);
    assert_eq!(
        output["anthropic-beta"],
        "client-one,interleaved-thinking-2025-05-14,client-two"
    );
    assert_preserved_and_stripped(&input, output);
    drop(request);
    let mut no_app = input.clone();
    no_app.remove("x-app");
    let request = registered(rig.prepare(&no_app).await);
    assert!(!request.headers().unwrap().contains_key("x-app"));
}

#[tokio::test]
async fn beta_union_keeps_client_and_thinking_binding_tokens() {
    for pool in [AccountPool::default(), AccountPool::AnthropicPlatform] {
        let rig = Rig::new().await;
        rig.register(pool).await;
        let mut input = native_headers();
        input.append("connection", HeaderValue::from_static("anthropic-beta"));
        input.remove("anthropic-beta");
        input.append(
            "anthropic-beta",
            HeaderValue::from_static("client-one, client-two"),
        );
        input.append(
            "anthropic-beta",
            HeaderValue::from_static("client-one,interleaved-thinking-2025-05-14"),
        );
        let beta: Vec<_> = input
            .get_all("anthropic-beta")
            .iter()
            .map(|value| value.to_str().unwrap())
            .collect();
        let BindingControl::Set {
            anthropic_beta: Some(thinking_betas),
            ..
        } = plan_thinking_binding_control(BODY, &beta)
        else {
            panic!("thinking binding must request its token");
        };
        // Feed the existing planner's beta proposal into the final union rather
        // than letting two layers replace the same header independently.
        let request = registered(
            rig.registry
                .prepare(OutboundRequest {
                    headers: &input,
                    path: "/v1/messages",
                    body: BODY,
                    additional_betas: &[&thinking_betas],
                })
                .await,
        );
        let mut expected = "client-one,client-two,interleaved-thinking-2025-05-14,thinking-binding-controls-2026-08-01".to_owned();
        if pool == AccountPool::default() {
            expected.push_str(",oauth-2025-04-20");
        }
        assert_eq!(
            request.headers().unwrap()["anthropic-beta"],
            expected,
            "stable beta union"
        );
    }
}

#[tokio::test]
async fn unsupported_versions_and_invalid_beta_values_refuse() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    for version in ["2023-06-02", "2023-06-01,2023-06-02"] {
        let mut headers = native_headers();
        headers.append("anthropic-version", HeaderValue::from_str(version).unwrap());
        assert!(matches!(
            rig.prepare(&headers).await,
            RequestPlan::Refused(CredentialError::UnsupportedVersion)
        ));
    }
    for beta in [b"feature-\xff".as_slice(), b"feature;invalid".as_slice()] {
        let mut headers = native_headers();
        headers.append("connection", HeaderValue::from_static("anthropic-beta"));
        headers.append("anthropic-beta", HeaderValue::from_bytes(beta).unwrap());
        assert!(matches!(
            rig.prepare(&headers).await,
            RequestPlan::Refused(CredentialError::InvalidHeader)
        ));
    }
}

#[tokio::test]
async fn unregistered_variant_two_is_byte_equal_without_vault_or_shape_calls() {
    let rig = Rig::new().await;
    let mut input = native_headers();
    input.remove("x-api-key");
    input.insert("x-api-key", HeaderValue::from_static("user-real-key"));
    input.insert(
        SESSION_ID_HEADER,
        HeaderValue::from_static("unregistered-user"),
    );
    input.insert(
        "x-ck-instance",
        HeaderValue::from_static("existing-wrapper"),
    );
    input.insert(
        "anthropic-beta",
        HeaderValue::from_bytes(b"unknown-\xff").unwrap(),
    );
    let before: Vec<_> = input
        .iter()
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect();
    let RequestPlan::Passthrough(output) = rig
        .registry
        .prepare(OutboundRequest {
            headers: &input,
            path: "/v1/messages",
            body: b"not-a-native-shape",
            additional_betas: &[OAUTH_BETA],
        })
        .await
    else {
        panic!("variant 2 must pass through");
    };
    let after: Vec<_> = output
        .iter()
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect();
    assert_eq!(before, after, "variant 2 headers byte-equal");
    let vault = rig.vault.state.lock().await;
    assert!(vault.reads.is_empty());
    assert_eq!(vault.roster_calls, 0);
    assert!(rig.router.choices.lock().await.is_empty());
}

#[tokio::test]
async fn missing_lease_refuses_instead_of_forwarding_dummy() {
    let rig = Rig::new().await;
    rig.vault.state.lock().await.next_error = Some(CredentialError::Connectivity);
    assert_eq!(
        rig.registry
            .register(registration("token-a", "session-a", AccountPool::default()))
            .await
            .unwrap_err(),
        CredentialError::Connectivity
    );
    assert!(matches!(
        rig.prepare(&native_headers()).await,
        RequestPlan::Refused(CredentialError::DummyWithoutRegistration)
    ));
    rig.register(AccountPool::default()).await;
    rig.clock.advance(AUTHORIZATION_TTL_MS);
    rig.vault.state.lock().await.next_error = Some(CredentialError::NeedsReauth);
    assert!(matches!(
        rig.prepare(&native_headers()).await,
        RequestPlan::Refused(CredentialError::NeedsReauth)
    ));
}

#[tokio::test]
async fn raw_identity_multiplicity_and_both_indexes_fail_closed() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    for name in ["x-ck-instance", SESSION_ID_HEADER] {
        let mut missing = native_headers();
        missing.remove(name);
        let mut duplicate = native_headers();
        duplicate.append(name, duplicate[name].clone());
        let mut unknown = native_headers();
        unknown.insert(name, HeaderValue::from_static("unknown"));
        let mut malformed = native_headers();
        malformed.insert(name, HeaderValue::from_static("bad value"));
        for headers in [missing, duplicate, unknown, malformed] {
            assert!(
                matches!(
                    rig.prepare(&headers).await,
                    RequestPlan::Refused(CredentialError::IdentityMismatch)
                ),
                "known identity must refuse"
            );
        }
    }
    rig.registry
        .register(registration("token-b", "session-b", AccountPool::default()))
        .await
        .unwrap();
    let mut mismatch = native_headers();
    mismatch.insert("x-ck-instance", HeaderValue::from_static("token-b"));
    assert!(matches!(
        rig.prepare(&mismatch).await,
        RequestPlan::Refused(CredentialError::IdentityMismatch)
    ));
}

#[tokio::test]
async fn expiry_revocation_and_bounded_tombstones() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    rig.clock.advance(REGISTRATION_TTL_MS);
    assert!(matches!(
        rig.prepare(&native_headers()).await,
        RequestPlan::Refused(CredentialError::RegistrationExpired)
    ));
    let mut no_dummy = native_headers();
    no_dummy.remove("x-api-key");
    no_dummy.remove("x-ck-instance");
    assert!(matches!(
        rig.prepare(&no_dummy).await,
        RequestPlan::Refused(CredentialError::IdentityMismatch)
    ));
    rig.register(AccountPool::default()).await;
    rig.registry
        .unregister("attested-harness", b"token-a")
        .await
        .unwrap();
    assert!(matches!(
        rig.prepare(&native_headers()).await,
        RequestPlan::Refused(CredentialError::RegistrationExpired)
    ));
    assert!(matches!(
        rig.prepare(&no_dummy).await,
        RequestPlan::Refused(CredentialError::IdentityMismatch)
    ));
    rig.clock.advance(TOMBSTONE_TTL_MS);
    assert!(matches!(
        rig.prepare(&no_dummy).await,
        RequestPlan::Passthrough(_)
    ));
    assert!(
        matches!(
            rig.prepare(&native_headers()).await,
            RequestPlan::Refused(CredentialError::DummyWithoutRegistration)
        ),
        "restart/retention cannot forward dummy"
    );
}

#[tokio::test]
async fn owner_renewal_conflicts_and_sticky_binding() {
    let rig = Rig::new().await;
    let first = rig.register(AccountPool::default()).await;
    *rig.router.preference.lock().await = Some("oauth-b".to_owned());
    let mut renewal = registration("token-a", "session-a", AccountPool::default());
    renewal.model = "new-model".to_owned();
    let renewed = rig.registry.register(renewal).await.unwrap();
    assert_eq!(
        first.binding, renewed.binding,
        "renew/model change must not rebalance"
    );
    assert_eq!(rig.router.choices.lock().await.len(), 1);
    assert_eq!(rig.vault.state.lock().await.reads.len(), 1);
    for conflict in [
        registration("token-a", "session-b", AccountPool::default()),
        registration("token-b", "session-a", AccountPool::default()),
        registration("token-a", "session-a", AccountPool::AnthropicPlatform),
    ] {
        assert_eq!(
            rig.registry.register(conflict).await.unwrap_err(),
            CredentialError::RegistrationConflict
        );
    }
    let mut wrong_owner = registration("token-a", "session-a", AccountPool::default());
    wrong_owner.owner = "other-owner".to_owned();
    assert_eq!(
        rig.registry.register(wrong_owner).await.unwrap_err(),
        CredentialError::OwnerMismatch
    );
    assert_eq!(
        rig.registry
            .unregister("other-owner", b"token-a")
            .await
            .unwrap_err(),
        CredentialError::OwnerMismatch
    );
    for agent in ["abc", "def"] {
        let mut headers = native_headers();
        headers.insert(
            "x-claude-code-agent-id",
            HeaderValue::from_str(agent).unwrap(),
        );
        let request = registered(rig.prepare(&headers).await);
        assert_eq!(request.binding(), &first.binding);
    }
    assert_eq!(
        rig.vault.state.lock().await.reads.len(),
        1,
        "warm turns must not reread vault"
    );
}

#[tokio::test]
async fn only_confirmed_limit_switches_and_generation_stays_sticky() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    let mut request = registered(rig.prepare(&native_headers()).await);
    let original = request.binding().clone();
    for classification in [
        AttemptClassification::RateLimited,
        AttemptClassification::ShapeEnforcement,
        AttemptClassification::AuthenticationFailure,
        AttemptClassification::Overload,
        AttemptClassification::TransportFailure,
    ] {
        assert!(!rig
            .registry
            .switch_after_limit(
                &mut request,
                classification,
                ReplaySafety::RejectedBeforeDelivery,
                "changed-model",
                BODY
            )
            .await
            .unwrap());
        assert_eq!(request.binding(), &original);
    }
    assert_eq!(rig.router.choices.lock().await.len(), 1);
    assert!(rig
        .registry
        .switch_after_limit(
            &mut request,
            AttemptClassification::AccountLimit {
                reset_at_ms: Some(10_000)
            },
            ReplaySafety::RejectedBeforeDelivery,
            "changed-model",
            BODY
        )
        .await
        .unwrap());
    assert_eq!(request.binding().account_id, "account-b");
    assert_eq!(request.binding().generation, 1);
    let switched = request.binding().clone();
    let report = AttemptReport {
        event_id: "event".to_owned(),
        admission_id: "admission".to_owned(),
        binding: original.clone(),
        kind: ReportKind::Attempt,
        classification: AttemptClassification::RateLimited,
        observed_at_ms: 0,
    };
    assert_eq!(report.binding, original, "old attempt cannot be relabeled");
    drop(request);
    rig.clock.advance(10_001);
    *rig.router.preference.lock().await = Some("oauth-a".to_owned());
    let request = registered(rig.prepare(&native_headers()).await);
    assert_eq!(
        request.binding(),
        &switched,
        "reset/preference must not bounce account"
    );
    assert_eq!(rig.router.choices.lock().await.len(), 2);
    let choices = rig.router.choices.lock().await;
    assert_eq!(choices[0].0, "thalamus:claude-code:session-a");
    assert_eq!(choices[1].2, vec!["oauth-b"]);
}

#[tokio::test]
async fn all_subscriptions_limited_registration_never_uses_platform_key() {
    let rig = Rig::new().await;
    rig.vault.state.lock().await.records.remove("oauth-b");
    *rig.router.preference.lock().await = Some("oauth-a".to_owned());
    rig.register(AccountPool::default()).await;
    let mut request = registered(rig.prepare(&native_headers()).await);
    // The confirmed limit establishes the account wall regardless of whether a
    // safe alternate exists; the assertion below observes a fresh registration.
    let _ = rig
        .registry
        .switch_after_limit(
            &mut request,
            AttemptClassification::AccountLimit { reset_at_ms: None },
            ReplaySafety::RejectedBeforeDelivery,
            "model",
            BODY,
        )
        .await;
    drop(request);
    let result = rig
        .registry
        .register(registration("token-c", "session-c", AccountPool::default()))
        .await;
    assert!(
        matches!(result, Err(CredentialError::AllAccountsLimited)),
        "limited subscriptions must not admit a platform key"
    );
    rig.registry
        .register(registration(
            "token-platform",
            "session-platform",
            AccountPool::AnthropicPlatform,
        ))
        .await
        .unwrap();
    let choices = rig.router.choices.lock().await;
    assert_eq!(
        choices.last().unwrap().2,
        vec!["key-a"],
        "explicit platform request is the only key admission"
    );
}

#[tokio::test]
async fn partial_delivery_and_platform_limits_never_rotate() {
    for pool in [AccountPool::default(), AccountPool::AnthropicPlatform] {
        let rig = Rig::new().await;
        rig.register(pool).await;
        let mut request = registered(rig.prepare(&native_headers()).await);
        let original = request.binding().clone();
        let safety = if pool == AccountPool::default() {
            ReplaySafety::PartialOrAmbiguous
        } else {
            ReplaySafety::RejectedBeforeDelivery
        };
        let expected = if pool == AccountPool::default() {
            CredentialError::UnsafeReplay
        } else {
            CredentialError::AllAccountsLimited
        };
        assert_eq!(
            rig.registry
                .switch_after_limit(
                    &mut request,
                    AttemptClassification::AccountLimit { reset_at_ms: None },
                    safety,
                    "model",
                    BODY
                )
                .await
                .unwrap_err(),
            expected
        );
        assert_eq!(request.binding(), &original);
        assert!(request.headers().is_err());
        assert_eq!(rig.router.choices.lock().await.len(), 1);
        drop(request);
        assert!(matches!(
            rig.prepare(&native_headers()).await,
            RequestPlan::Refused(CredentialError::AllAccountsLimited)
        ));
    }
}

#[tokio::test]
async fn lease_freshness_revocation_and_account_identity_are_fenced() {
    for pool in [AccountPool::default(), AccountPool::AnthropicPlatform] {
        let rig = Rig::new().await;
        rig.register(pool).await;
        let request = registered(rig.prepare(&native_headers()).await);
        assert!(request.headers().is_ok());
        rig.clock.advance(AUTHORIZATION_TTL_MS);
        assert!(
            request.headers().is_err(),
            "no-expiry keys also lose authorization freshness"
        );
        drop(request);
        let mut request = registered(rig.prepare(&native_headers()).await);
        assert_eq!(rig.vault.state.lock().await.reads.len(), 2);
        rig.vault.state.lock().await.next_error = Some(CredentialError::Connectivity);
        rig.registry.revalidate(&mut request).await.unwrap();
        assert!(
            request.headers().is_ok(),
            "connectivity can retain still-fresh authorization"
        );
        rig.clock.advance(AUTHORIZATION_TTL_MS);
        rig.vault.state.lock().await.next_error = Some(CredentialError::Connectivity);
        assert_eq!(
            rig.registry.revalidate(&mut request).await.unwrap_err(),
            CredentialError::Connectivity
        );
        assert!(request.headers().is_err());
    }
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    let mut request = registered(rig.prepare(&native_headers()).await);
    rig.vault
        .state
        .lock()
        .await
        .records
        .get_mut("oauth-a")
        .unwrap()
        .candidate
        .account_id = Some("replacement-account".to_owned());
    assert_eq!(
        rig.registry.revalidate(&mut request).await.unwrap_err(),
        CredentialError::AccountMismatch
    );
    assert!(
        request.headers().is_err(),
        "replacement must evict immediately"
    );
}

#[tokio::test]
async fn lease_minimum_ttl_and_send_margin_are_not_guessed() {
    let rig = Rig::new().await;
    rig.vault
        .state
        .lock()
        .await
        .records
        .get_mut("oauth-a")
        .unwrap()
        .expiry = Some(599_999);
    assert_eq!(
        rig.registry
            .register(registration("token-a", "session-a", AccountPool::default()))
            .await
            .unwrap_err(),
        CredentialError::FreshnessUnsatisfied
    );
    assert_eq!(
        rig.vault.state.lock().await.reads,
        vec![("oauth-a".to_owned(), 600_000)],
        "one bounded TTL request, no force-refresh loop"
    );
    assert_eq!(CredentialLease::min_ttl_ms(700_000), 760_000);
    let lease = CredentialLease {
        credential_id: "credential".to_owned(),
        account_id: "account".to_owned(),
        auth_kind: AuthKind::AnthropicOAuth,
        record_version: 1,
        expires_at_ms: Some(300_000),
        authorized_at_ms: 0,
        secret: SecretBytes::new(SENTINEL.as_bytes().to_vec()),
    };
    assert!(
        !lease.usable_at(0, 120_000),
        "refresh before five-minute send margin"
    );
}

#[tokio::test]
async fn oauth_401_rereads_once_with_used_version_and_never_switches() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    let mut request = registered(rig.prepare(&native_headers()).await);
    let binding = request.binding().clone();
    {
        let mut state = rig.vault.state.lock().await;
        let record = state.records.get_mut("oauth-a").unwrap();
        record.version = 2;
        record.secret = b"new-synthetic-token".to_vec();
    }
    rig.registry
        .reread_after_401(&mut request, "/v1/messages", BODY)
        .await
        .unwrap();
    assert_eq!(request.binding(), &binding);
    assert_eq!(
        request.headers().unwrap()["authorization"],
        "Bearer new-synthetic-token"
    );
    assert_eq!(
        rig.registry
            .reread_after_401(&mut request, "/v1/messages", BODY)
            .await
            .unwrap_err(),
        CredentialError::AuthRetryExhausted
    );
    assert!(
        request.headers().is_err(),
        "a second 401 cannot produce another resend"
    );
    let state = rig.vault.state.lock().await;
    assert_eq!(state.reads.len(), 2);
    assert_eq!(
        state.reports,
        vec![AuthFailureReport {
            credential_id: "oauth-a".to_owned(),
            record_version: 1,
            provider_status: 401
        }]
    );
    assert_eq!(rig.router.choices.lock().await.len(), 1);
}

#[tokio::test]
async fn unchanged_oauth_version_and_static_key_401_never_resend() {
    for pool in [AccountPool::default(), AccountPool::AnthropicPlatform] {
        let rig = Rig::new().await;
        rig.register(pool).await;
        let mut request = registered(rig.prepare(&native_headers()).await);
        let binding = request.binding().clone();
        if pool == AccountPool::AnthropicPlatform {
            rig.vault
                .state
                .lock()
                .await
                .records
                .get_mut("key-a")
                .unwrap()
                .version = 2;
        }
        let expected = if pool == AccountPool::default() {
            CredentialError::VersionUnchanged
        } else {
            CredentialError::StaticKeyRejected
        };
        assert_eq!(
            rig.registry
                .reread_after_401(&mut request, "/v1/messages", BODY)
                .await
                .unwrap_err(),
            expected
        );
        assert!(
            request.headers().is_err(),
            "dead/unchanged credential cannot form a resend"
        );
        assert_eq!(request.binding(), &binding);
        assert_eq!(rig.vault.state.lock().await.reads.len(), 2);
        assert_eq!(rig.vault.state.lock().await.reports[0].record_version, 1);
        assert_eq!(rig.router.choices.lock().await.len(), 1);
    }
}

#[tokio::test]
async fn auth_retries_require_the_original_path_and_body_bytes() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    let mut request = registered(rig.prepare(&native_headers()).await);
    for (path, body) in [
        ("/v1/messages?changed", BODY),
        ("/v1/messages", b"changed body".as_slice()),
    ] {
        assert_eq!(
            rig.registry
                .reread_after_401(&mut request, path, body)
                .await
                .unwrap_err(),
            CredentialError::UnsafeReplay
        );
    }
    assert_eq!(rig.vault.state.lock().await.reads.len(), 1);
    assert!(rig.vault.state.lock().await.reports.is_empty());
}

#[tokio::test]
async fn native_shape_is_a_gate_not_a_body_renderer_and_all_endpoints_authenticate() {
    let rig = Rig::new().await;
    rig.register(AccountPool::default()).await;
    let input = native_headers();
    assert!(matches!(
        rig.registry
            .prepare(OutboundRequest {
                headers: &input,
                path: "/v1/messages",
                body: b"foreign text containing synthetic native identity",
                additional_betas: &[]
            })
            .await,
        RequestPlan::Refused(CredentialError::UnverifiedNativeShape)
    ));
    let request = registered(
        rig.registry
            .prepare(OutboundRequest {
                headers: &input,
                path: "/v1/models",
                body: b"",
                additional_betas: &[],
            })
            .await,
    );
    assert_eq!(
        request.headers().unwrap()["authorization"],
        format!("Bearer {SENTINEL}")
    );
    drop(request);
    let snapshot = BODY.to_vec();
    let _request = registered(rig.prepare(&input).await);
    assert_eq!(BODY, snapshot, "native bytes are only validated");
    assert_eq!(
        RejectUnverifiedShape.validate(AuthKind::AnthropicOAuth, BODY),
        Err(CredentialError::UnverifiedNativeShape)
    );
}

#[tokio::test]
async fn roster_filters_protocol_grants_identity_and_account_aliases() {
    let rig = Rig::new().await;
    rig.add("oauth-a-alias", "account-a", AuthKind::AnthropicOAuth)
        .await;
    for (id, alteration) in [
        ("foreign", 0),
        ("inactive", 1),
        ("ungranted", 2),
        ("missing-id", 3),
        ("wrong-adapter", 4),
    ] {
        rig.add(id, id, AuthKind::AnthropicOAuth).await;
        let mut state = rig.vault.state.lock().await;
        let candidate = &mut state.records.get_mut(id).unwrap().candidate;
        match alteration {
            0 => candidate.protocol = NativeProtocol::Other,
            1 => candidate.active = false,
            2 => candidate.can_read = false,
            3 => candidate.account_id = None,
            _ => candidate.refresh_adapter = RefreshAdapter::Other,
        }
    }
    rig.register(AccountPool::default()).await;
    assert_eq!(
        rig.router.choices.lock().await[0].2,
        vec!["oauth-a", "oauth-b"]
    );
}

#[tokio::test]
async fn sentinel_secret_never_appears_in_debug_errors_or_reports() {
    let rig = Rig::new().await;
    let receipt = rig.register(AccountPool::default()).await;
    let request = registered(rig.prepare(&native_headers()).await);
    let lease = request.guard.lease.as_ref().unwrap();
    let report = AuthFailureReport {
        credential_id: receipt.binding.credential_id.clone(),
        record_version: 1,
        provider_status: 401,
    };
    let attempt = AttemptReport {
        event_id: "event".to_owned(),
        admission_id: "admission".to_owned(),
        binding: receipt.binding.clone(),
        kind: ReportKind::Attempt,
        classification: AttemptClassification::AuthenticationFailure,
        observed_at_ms: 0,
    };
    let debug = format!(
        "{lease:?} {:?} {request:?} {receipt:?} {report:?} {attempt:?} {:?} {:?}",
        lease.secret,
        request.headers().unwrap(),
        registration("token-a", "session-a", AccountPool::default())
    );
    assert!(
        !debug.contains(SENTINEL),
        "secret absent from every Debug surface"
    );
    assert!(!format!("{:?}", RequestPlan::Registered(request)).contains(SENTINEL));
    rig.vault
        .state
        .lock()
        .await
        .records
        .get_mut("oauth-a")
        .unwrap()
        .secret = format!("{SENTINEL}\ninvalid").into_bytes();
    rig.clock.advance(AUTHORIZATION_TTL_MS);
    let error_plan = rig.prepare(&native_headers()).await;
    assert!(matches!(
        error_plan,
        RequestPlan::Refused(CredentialError::InvalidHeader)
    ));
    assert!(!format!("{error_plan:?}").contains(SENTINEL));
    assert_eq!(
        CredentialError::InvalidHeader.to_string(),
        "upstream_credential_unavailable"
    );
    assert_eq!(CredentialError::InvalidHeader.http_status(), 503);
}

#[tokio::test]
async fn session_permit_serializes_subagents_and_rechecks_expiry_after_waiting() {
    let rig = Arc::new(Rig::new().await);
    rig.register(AccountPool::default()).await;
    let first = registered(rig.prepare(&native_headers()).await);
    let next_rig = rig.clone();
    let mut next = tokio::spawn(async move { next_rig.prepare(&native_headers()).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), &mut next)
            .await
            .is_err(),
        "second request cannot overtake held generation"
    );
    rig.clock.advance(REGISTRATION_TTL_MS);
    drop(first);
    assert!(matches!(
        next.await.unwrap(),
        RequestPlan::Refused(CredentialError::RegistrationExpired)
    ));
}

#[tokio::test(start_paused = true)]
async fn registered_requests_wait_for_admission() {
    use std::{future::Future, task::Poll};
    let rig = Rig::new().await;
    rig.registry
        .register(registration(
            "token-a",
            "session-a",
            AccountPool::AnthropicSubscriptions,
        ))
        .await
        .unwrap();
    let headers = native_headers();
    let mut waiting = Box::pin(rig.registry.await_admission(&headers));
    std::future::poll_fn(|cx| {
        assert!(
            matches!(waiting.as_mut().poll(cx), Poll::Pending),
            "registered request forwarded before admission"
        );
        Poll::Ready(())
    })
    .await;
    rig.registry
        .report_admission(
            "attested-harness",
            b"token-a",
            "session-a",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    assert_eq!(waiting.await, Ok(true));
}

#[tokio::test(start_paused = true)]
async fn admission_wait_starts_at_first_request_and_late_admission_releases_retry() {
    let rig = Rig::new().await;
    rig.registry
        .register(registration(
            "token-a",
            "session-a",
            AccountPool::AnthropicSubscriptions,
        ))
        .await
        .unwrap();
    tokio::time::advance(std::time::Duration::from_secs(90)).await;
    let headers = native_headers();
    let started = tokio::time::Instant::now();
    assert_eq!(
        rig.registry.await_admission(&headers).await,
        Err(CredentialError::AdmissionTimeout)
    );
    assert_eq!(
        started.elapsed(),
        std::time::Duration::from_millis(ADMISSION_WAIT_MS)
    );
    rig.registry
        .report_admission(
            "attested-harness",
            b"token-a",
            "session-a",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    assert_eq!(rig.registry.await_admission(&headers).await, Ok(true));
}

#[tokio::test(start_paused = true)]
async fn admission_refusal_releases_waiter_and_renewal_never_reopens_it() {
    use std::{future::Future, task::Poll};
    let rig = Rig::new().await;
    rig.registry
        .register(registration(
            "token-a",
            "session-a",
            AccountPool::AnthropicSubscriptions,
        ))
        .await
        .unwrap();
    let headers = native_headers();
    let mut waiting = Box::pin(rig.registry.await_admission(&headers));
    std::future::poll_fn(|cx| {
        assert!(matches!(waiting.as_mut().poll(cx), Poll::Pending));
        Poll::Ready(())
    })
    .await;
    rig.registry
        .report_admission(
            "attested-harness",
            b"token-a",
            "session-a",
            AdmissionStatus::Refused,
        )
        .await
        .unwrap();
    assert_eq!(waiting.await, Err(CredentialError::AdmissionRefused));
    assert_eq!(
        rig.registry
            .renew("attested-harness", b"token-a", "session-a", 120_000)
            .await,
        Err(CredentialError::AdmissionRefused)
    );
    rig.registry
        .report_admission(
            "attested-harness",
            b"token-a",
            "session-a",
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    assert_eq!(
        rig.registry.await_admission(&headers).await,
        Err(CredentialError::AdmissionRefused)
    );
}

#[tokio::test]
async fn registration_renewal_and_unregister_do_not_wait_for_stream_lock() {
    let rig = Rig::new().await;
    rig.register(AccountPool::AnthropicSubscriptions).await;
    let headers = native_headers();
    let request = registered(rig.prepare(&headers).await);
    rig.clock.advance(90_000);
    assert_eq!(
        rig.registry
            .renew("attested-harness", b"token-a", "session-a", 120_000)
            .await,
        Ok(210_000)
    );
    rig.registry
        .unregister("attested-harness", b"token-a")
        .await
        .unwrap();
    assert_eq!(
        request.headers().unwrap_err(),
        CredentialError::RegistrationExpired
    );
}

#[tokio::test]
async fn unregistered_traffic_does_not_queue_behind_registration_warmup() {
    use std::{future::Future, task::Poll};
    struct BlockingRoster {
        vault: Arc<FakeVault>,
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }
    #[async_trait]
    impl CredentialProvider for BlockingRoster {
        async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError> {
            self.started.notify_one();
            self.release.notified().await;
            self.vault.roster().await
        }
        async fn get_scoped(&self, id: &str, ttl: u64) -> Result<CredentialLease, CredentialError> {
            self.vault.get_scoped(id, ttl).await
        }
        async fn report_auth_failure(&self, r: AuthFailureReport) -> Result<(), CredentialError> {
            self.vault.report_auth_failure(r).await
        }
    }
    let rig = Rig::new().await;
    let provider = Arc::new(BlockingRoster {
        vault: rig.vault.clone(),
        started: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let registry = Arc::new(MemoryInstanceRegistry::new(RegistryServices {
        clock: rig.clock.clone(),
        credentials: provider.clone(),
        router: rig.router.clone(),
        shape: Arc::new(FakeShape),
        header_timeout_ms: 120000,
    }));
    let registering = registry.clone();
    let task = tokio::spawn(async move {
        registering
            .register(registration(
                "token-a",
                "session-a",
                AccountPool::AnthropicSubscriptions,
            ))
            .await
            .unwrap()
    });
    provider.started.notified().await;
    let mut headers = HeaderMap::new();
    headers.insert("authorization", HeaderValue::from_static("user-owned"));
    let mut ordinary = Box::pin(registry.await_admission(&headers));
    std::future::poll_fn(|cx| {
        assert!(
            matches!(ordinary.as_mut().poll(cx), Poll::Ready(Ok(false))),
            "ordinary traffic queued behind a vault lookup"
        );
        Poll::Ready(())
    })
    .await;
    provider.release.notify_one();
    task.await.unwrap();
}

#[test]
fn unverified_native_shape_has_its_own_retryable_public_reason() {
    assert_eq!(
        CredentialError::UnverifiedNativeShape.public_reason(),
        "unverified_native_shape"
    );
    assert_eq!(CredentialError::UnverifiedNativeShape.http_status(), 503);
    assert_eq!(
        CredentialError::Connectivity.public_reason(),
        "upstream_credential_unavailable"
    );
}
