#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "../src/upstream_credential.rs"]
mod upstream_credential;

use async_trait::async_trait;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialGetTarget, CredentialResolverError,
    CredentialResolverFuture,
};
use hyper::{header::HeaderValue, HeaderMap};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use thalamus_core::upstream_credential::*;
use upstream_credential::{
    policy::{self, FrameOrigin},
    routing::{RoutingClient, RoutingTransport},
    vault::VaultClient,
    wire::{self, Admission, Pin},
};

const SECRET: &str = "synthetic-g1b-secret-never-record-this";
#[path = "support/codex_credentials.rs"]
mod codex_tests;
const BODY: &[u8] = br#"{"model":"claude-fixture","system":[{"type":"text","text":"synthetic Claude Code identity"}],"messages":[{"role":"user","content":"hi"}]}"#;
#[derive(Default)]
struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn row(id: &str, account: &str, platform: bool) -> Value {
    let mut row = json!({"id":id,"account_id":account,"categories":[if platform { "anthropic-platform" } else { "anthropic-native" }],"type":if platform { "apikey" } else { "oauth" },"serves":["anthropic"],"provider_ids":["anthropic"],"auth_method":if platform { "apikey" } else { "oauth" },"state":"active","record_version":1,"operations":["read"]});
    if !platform {
        row["refresh_adapter"] = json!("anthropic");
        row["plan_tier"] = json!("max_20x");
        row["plan_tier_source"] = json!("operator");
    }
    row
}
#[derive(Default)]
struct FakeVault {
    clock: Arc<TestClock>,
    gets: Mutex<Vec<(String, u64)>>,
    reports: AtomicU64,
    lists: AtomicU64,
    listing_override: Mutex<Option<Value>>,
    version: AtomicU64,
    mismatch: std::sync::atomic::AtomicBool,
    codex: std::sync::atomic::AtomicBool,
    refresh_payload: std::sync::atomic::AtomicBool,
    bump_on_report: std::sync::atomic::AtomicBool,
    unavailable: std::sync::atomic::AtomicBool,
    short_ttl: std::sync::atomic::AtomicBool,
    missing_account: std::sync::atomic::AtomicBool,
}
impl FakeVault {
    fn reply(&self, req: Value) -> Value {
        let p = &req["params"];
        match req["method"].as_str().unwrap() {
            "credential.list_scoped" => {
                if self.unavailable.load(Ordering::SeqCst) {
                    return json!({"error":{"code":"unavailable","message":SECRET}});
                }
                self.lists.fetch_add(1, Ordering::SeqCst);
                if let Some(listing) = self.listing_override.lock().unwrap().as_ref() {
                    return listing.clone();
                }
                if self.codex.load(Ordering::SeqCst) {
                    return codex_tests::listing();
                }
                let mut third_party = row("cursor", "foreign", false);
                third_party["refresh_adapter"] = json!("cursor");
                let mut missing = row("missing", "", false);
                missing["account_id"] = Value::Null;
                json!({"result":{"credentials":[row("oauth-a","a",false),row("oauth-a-alias","a",false),row("oauth-b","b",false),row("paid","p",true),third_party,missing],"view":"view-1","grant_tuples":[]}})
            }
            "credential.get_scoped" => {
                if self.unavailable.load(Ordering::SeqCst) {
                    return json!({"error":{"code":"unavailable","message":SECRET}});
                }
                let id = p["credential_id"].as_str().unwrap();
                let ttl = p["min_ttl_ms"].as_u64().unwrap();
                self.gets.lock().unwrap().push((id.to_owned(), ttl));
                let account = if self.mismatch.load(Ordering::SeqCst) {
                    "replacement"
                } else {
                    match id {
                        "oauth-a" | "oauth-a-alias" => "a",
                        "oauth-b" => "b",
                        "paid" => "p",
                        "chatgpt-a" | "chatgpt-a-alias" => "a",
                        "chatgpt-b" => "b",
                        "chatgpt-c" => "c",
                        _ => panic!("unexpected credential"),
                    }
                };
                let payload = if self.refresh_payload.load(Ordering::SeqCst) {
                    format!(r#"{{"access_token":"unused","refresh_token":"{SECRET}"}}"#)
                        .into_bytes()
                } else if self.codex.load(Ordering::SeqCst) {
                    codex_tests::token(account, self.version.load(Ordering::SeqCst)).into_bytes()
                } else {
                    SECRET.as_bytes().to_vec()
                };
                let expires = self.clock.now_ms()
                    + if self.short_ttl.load(Ordering::SeqCst) {
                        1
                    } else {
                        ttl + 1
                    };
                if self.missing_account.load(Ordering::SeqCst) {
                    return json!({"result":{"payload":SECRET.as_bytes(),"record_version":1,"expires_at_ms":expires}});
                }
                json!({"result":{"payload":payload,"record_version":self.version.load(Ordering::SeqCst)+1,"expires_at_ms":expires,"account_id":account}})
            }
            "credential.report_auth_failure" => {
                assert!(matches!(p["provider_status"].as_u64(), Some(401 | 403)));
                assert!(p.get("payload").is_none());
                self.reports.fetch_add(1, Ordering::SeqCst);
                if self.bump_on_report.load(Ordering::SeqCst) {
                    self.version.fetch_add(1, Ordering::SeqCst);
                }
                json!({"result":{"accepted":true}})
            }
            "test.stats" => {
                json!({"result":{"gets":self.gets.lock().unwrap().len(),"reports":self.reports.load(Ordering::SeqCst),"lists":self.lists.load(Ordering::SeqCst)}})
            }
            "test.advance" => {
                self.clock
                    .0
                    .store(p["now_ms"].as_u64().unwrap(), Ordering::SeqCst);
                json!({"result":{"accepted":true}})
            }
            "test.codex" => {
                self.codex.store(true, Ordering::SeqCst);
                for (name, flag) in [
                    ("unavailable", &self.unavailable),
                    ("short_ttl", &self.short_ttl),
                    ("missing_account", &self.missing_account),
                    ("mismatch", &self.mismatch),
                    ("bump_on_report", &self.bump_on_report),
                ] {
                    if let Some(value) = p[name].as_bool() {
                        flag.store(value, Ordering::SeqCst);
                    }
                }
                // Stands in for the vault refreshing a credential the gateway rejected:
                // a newer record version is the only thing that makes it usable again.
                if p["bump"].as_bool() == Some(true) {
                    self.version.fetch_add(1, Ordering::SeqCst);
                }
                json!({"result":{"accepted":true}})
            }
            _ => panic!("unexpected vault method"),
        }
    }
}
impl CredentialGetTarget for FakeVault {
    fn credential_get<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async { panic!("handle access is forbidden") })
    }
    fn credential_list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<Value, CredentialResolverError>> {
        Box::pin(async { Ok(self.reply(json!({"method":"credential.list_scoped","params":{}}))) })
    }
    fn credential_get_scoped_with_min_ttl<'a>(
        &'a self,
        id: &'a str,
        ttl: u64,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            Ok(self.reply(json!({"method":"credential.get_scoped","params":{"credential_id":id,"min_ttl_ms":ttl}})))
        })
    }
    fn credential_report_auth_failure<'a>(
        &'a self,
        id: &'a str,
        version: u64,
        status: u16,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            Ok(self.reply(json!({"method":"credential.report_auth_failure","params":{"credential_id":id,"record_version":version,"provider_status":status}})))
        })
    }
}
#[derive(Default)]
struct FakeRoutingState {
    pins: HashMap<String, (Pin, String, String)>,
    admissions: HashMap<String, String>,
    fences: std::collections::HashSet<String>,
    requests: Vec<Value>,
}
#[derive(Default)]
struct FakeRouting(Mutex<FakeRoutingState>);
impl FakeRouting {
    fn reply(&self, request: Value) -> Value {
        let mut state = self.0.lock().unwrap();
        let p = &request["params"];
        if request["method"] == "test.stats" {
            return json!({"result":{"calls":state.requests.len()}});
        }
        if request["method"] == "test.codex" {
            *state = FakeRoutingState::default();
            return json!({"result":{"accepted":true}});
        }
        let codex = p["caller"]["harness"] == "codex";
        assert_eq!(
            p["caller"],
            json!({"runner":"thalamus","harness":if codex { "codex" } else { "claude-code" }})
        );
        assert!(p.get("work_class").is_none());
        state.requests.push(request.clone());
        match request["method"].as_str().unwrap() {
            "route.account_for" => {
                let key = p["conversation_key"].as_str().unwrap();
                assert_eq!(key.starts_with("thalamus:codex:"), codex);
                assert_eq!(p["provider"], if codex { "openai" } else { "anthropic" });
                let old = state.pins.get(key).cloned();
                if matches!(p["mode"].as_str(), Some("renew" | "reassign")) {
                    assert_eq!(p["expected_pin"], json!(old.as_ref().unwrap().0));
                }
                let accounts = p["candidates"]["accounts"].as_array().unwrap();
                let chosen = old
                    .as_ref()
                    .and_then(|(_, a, c)| {
                        accounts.iter().find(|v| {
                            v["account_id"] == *a
                                && v["credential_id"] == *c
                                && !state.fences.contains(a)
                        })
                    })
                    .or_else(|| {
                        accounts
                            .iter()
                            .find(|v| !state.fences.contains(v["account_id"].as_str().unwrap()))
                    });
                let Some(chosen) = chosen else {
                    return json!({"code":"all_accounts_limited"});
                };
                let account = chosen["account_id"].as_str().unwrap().to_owned();
                let credential = chosen["credential_id"].as_str().unwrap().to_owned();
                let generation = old
                    .as_ref()
                    .map_or(1, |(p, a, _)| p.generation + u64::from(*a != account));
                let pin = Pin {
                    id: format!("pin-{key}"),
                    generation,
                };
                state.pins.insert(
                    key.to_owned(),
                    (pin.clone(), account.clone(), credential.clone()),
                );
                state.admissions.insert(
                    p["admission_id"].as_str().unwrap().to_owned(),
                    account.clone(),
                );
                json!({"result":{"admission":{"id":p["admission_id"],"state":"reserved"},"account":{"account_id":account,"credential_id":credential},"pin":{"id":pin.id,"generation":pin.generation,"mode":"conversation_lease","affinity_expires_at":700000000,"admission_valid_until":60000,"lease_valid_until":120000}}})
            }
            "route.account_observe" => {
                let admission = p["admission_id"].as_str().unwrap();
                assert_eq!(
                    state.admissions.get(admission).map(String::as_str),
                    p["served_account_id"].as_str()
                );
                if p["kind"] == "account_limit_exhausted" {
                    assert_eq!(p["upstream_origin"], "upstream");
                    state
                        .fences
                        .insert(p["served_account_id"].as_str().unwrap().to_owned());
                }
                json!({"result":{"accepted":true}})
            }
            _ => panic!("unexpected routing method"),
        }
    }
}
#[async_trait]
impl RoutingTransport for FakeRouting {
    async fn call(&self, body: Vec<u8>) -> Result<Value, CredentialError> {
        Ok(self.reply(serde_json::from_slice(&body).unwrap()))
    }
}

struct FixtureShape;
impl NativeShapeGate for FixtureShape {
    fn validate(&self, _: AuthKind, body: &[u8]) -> Result<(), CredentialError> {
        if body == BODY {
            Ok(())
        } else {
            Err(CredentialError::UnverifiedNativeShape)
        }
    }
    fn validate_cross_account_replay(
        &self,
        _: &AccountBinding,
        _: &AccountBinding,
        body: &[u8],
    ) -> Result<(), CredentialError> {
        self.validate(AuthKind::AnthropicOAuth, body)
    }
}
fn registry(
    vault: Arc<VaultClient>,
    routing: Arc<RoutingClient>,
    clock: Arc<dyn Clock>,
) -> MemoryInstanceRegistry {
    MemoryInstanceRegistry::new(RegistryServices {
        credentials: vault,
        router: routing,
        clock,
        shape: Arc::new(FixtureShape),
        header_timeout_ms: 120000,
    })
}
fn registration(session: &str) -> Registration {
    Registration {
        owner: "reserved:thalamus-harness".into(),
        instance_token: SecretBytes::new(format!("token-{session}").into_bytes()),
        native_session_id: session.into(),
        model: "claude-fixture".into(),
        lifetime_ms: 120000,
        pool: AccountPool::AnthropicSubscriptions,
    }
}
fn headers(session: &str, agent: Option<&str>) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        "x-ck-instance",
        HeaderValue::from_str(&format!("token-{session}")).unwrap(),
    );
    h.insert(
        "x-claude-code-session-id",
        HeaderValue::from_str(session).unwrap(),
    );
    h.insert("x-api-key", HeaderValue::from_static(DUMMY_API_KEY));
    h.insert(
        "user-agent",
        HeaderValue::from_static("claude-cli/native-test"),
    );
    if let Some(agent) = agent {
        h.insert(
            "x-claude-code-agent-id",
            HeaderValue::from_str(agent).unwrap(),
        );
    }
    h
}
async fn prepare(
    registry: &MemoryInstanceRegistry,
    session: &str,
    agent: Option<&str>,
) -> RegisteredRequest {
    registry
        .report_admission(
            "reserved:thalamus-harness",
            format!("token-{session}").as_bytes(),
            session,
            AdmissionStatus::Admitted,
        )
        .await
        .unwrap();
    match registry
        .prepare(OutboundRequest {
            headers: &headers(session, agent),
            path: "/v1/messages",
            body: BODY,
            additional_betas: &[],
        })
        .await
    {
        RequestPlan::Registered(req) => req,
        other => panic!("expected admission, got {other:?}"),
    }
}
fn report(
    binding: &AccountBinding,
    admission: &str,
    kind: ReportKind,
    classification: AttemptClassification,
    clock: &dyn Clock,
) -> AttemptReport {
    AttemptReport {
        event_id: format!("event-{admission}-{kind:?}"),
        admission_id: admission.into(),
        binding: binding.clone(),
        kind,
        classification,
        observed_at_ms: clock.now_ms(),
    }
}
fn quota(utilization: &'static str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        "anthropic-ratelimit-unified-5h-utilization",
        HeaderValue::from_static(utilization),
    );
    h.insert(
        "anthropic-ratelimit-unified-5h-reset",
        HeaderValue::from_static("3600"),
    );
    h.insert(
        "anthropic-ratelimit-unified-7d-utilization",
        HeaderValue::from_static("0.6"),
    );
    h.insert(
        "anthropic-ratelimit-unified-7d-reset",
        HeaderValue::from_static("7200"),
    );
    h
}
fn rig(
    allow_platform: bool,
) -> (
    Arc<FakeVault>,
    Arc<FakeRouting>,
    Arc<VaultClient>,
    Arc<RoutingClient>,
    std::path::PathBuf,
) {
    let fake = Arc::new(FakeVault::default());
    let vault = Arc::new(VaultClient::new(
        Arc::new(ClaustrumCredentialResolver::with_target(fake.clone(), 0)),
        fake.clock.clone(),
        allow_platform,
        120000,
    ));
    let routing_fake = Arc::new(FakeRouting::default());
    let path = thalamus_core::test_scratch_dir("credential-clients").join(format!(
        "{}-{}.json",
        std::process::id(),
        SCRATCH.fetch_add(1, Ordering::SeqCst)
    ));
    let routing = Arc::new(
        RoutingClient::new(
            routing_fake.clone(),
            vault.clone(),
            fake.clock.clone(),
            path.clone(),
        )
        .unwrap(),
    );
    (fake, routing_fake, vault, routing, path)
}
static SCRATCH: AtomicU64 = AtomicU64::new(1);

#[tokio::test]
async fn credential_background_affinity_subagents() {
    let (fake, router, vault, routing, path) = rig(false);
    let registry = registry(vault.clone(), routing.clone(), fake.clock.clone());
    let receipt = registry
        .register(registration("session-sticky"))
        .await
        .unwrap();
    assert_eq!(receipt.binding.account_id, "a");
    for agent in [None, Some("agent-one"), Some("agent-two")] {
        let request = prepare(&registry, "session-sticky", agent).await;
        assert_eq!(request.binding().account_id, "a");
        assert!(
            request.headers().unwrap()["authorization"].as_bytes()
                == format!("Bearer {SECRET}").as_bytes()
        );
        assert!(request.headers().unwrap()["authorization"].is_sensitive());
        assert_eq!(
            request.headers().unwrap()["user-agent"],
            "claude-cli/native-test"
        );
        assert!(!format!("{request:?}").contains(SECRET));
        let id = routing
            .admit(request.binding(), "claude-other-model", BODY.len() as u64)
            .await
            .unwrap();
        routing
            .observe_response(
                report(
                    request.binding(),
                    &id,
                    ReportKind::RunFinished,
                    AttemptClassification::Success,
                    fake.clock.as_ref(),
                ),
                &quota("0.7"),
                FrameOrigin::Upstream,
            )
            .await
            .unwrap();
    }
    assert_eq!(fake.gets.lock().unwrap().len(), 1);
    assert_eq!(fake.lists.load(Ordering::SeqCst), 1);
    assert_eq!(vault.health_gaps().await, 3);
    routing.flush_reports().await;
    assert_eq!(routing.dropped_reports(), 0);
    assert!(!serde_json::to_string(&router.0.lock().unwrap().requests)
        .unwrap()
        .contains(SECRET));
    assert!(!std::fs::read_to_string(&path).unwrap().contains(SECRET));
    let restored = RoutingClient::new(router, vault, fake.clock.clone(), path).unwrap();
    let rows = registry_services_roster(&fake, false).await;
    assert_eq!(
        restored
            .select("session-sticky", "claude-fixture", &rows)
            .await
            .unwrap(),
        "oauth-a"
    );
}
async fn registry_services_roster(fake: &Arc<FakeVault>, allow: bool) -> Vec<AccountCandidate> {
    VaultClient::new(
        Arc::new(ClaustrumCredentialResolver::with_target(fake.clone(), 0)),
        fake.clock.clone(),
        allow,
        120000,
    )
    .roster()
    .await
    .unwrap()
}

#[tokio::test]
async fn credential_exhaustion_fences_and_migrates() {
    let (fake, _, vault, routing, _) = rig(false);
    let registry = registry(vault, routing.clone(), fake.clock.clone());
    registry
        .register(registration("session-move"))
        .await
        .unwrap();
    let mut request = prepare(&registry, "session-move", None).await;
    let admission = routing
        .admit(request.binding(), "claude-fixture", 100)
        .await
        .unwrap();
    let exhausted = AttemptClassification::AccountLimit {
        reset_at_ms: Some(3600000),
    };
    routing
        .observe_response(
            report(
                request.binding(),
                &admission,
                ReportKind::Attempt,
                exhausted,
                fake.clock.as_ref(),
            ),
            &quota("1.0"),
            FrameOrigin::Upstream,
        )
        .await
        .unwrap();
    assert!(registry
        .switch_after_limit(
            &mut request,
            exhausted,
            ReplaySafety::RejectedBeforeDelivery,
            "claude-fixture",
            BODY
        )
        .await
        .unwrap());
    assert_eq!(request.binding().account_id, "b");
    drop(request);
    assert_eq!(
        prepare(&registry, "session-move", Some("subagent"))
            .await
            .binding()
            .account_id,
        "b"
    );
}

#[tokio::test]
async fn credential_401_accepted_unchanged_stops() {
    let (fake, _, vault, routing, _) = rig(false);
    let registry = registry(vault, routing, fake.clock.clone());
    registry
        .register(registration("session-auth"))
        .await
        .unwrap();
    let mut request = prepare(&registry, "session-auth", None).await;
    assert_eq!(
        registry
            .reread_after_401(&mut request, "/v1/messages", BODY)
            .await,
        Err(CredentialError::VersionUnchanged)
    );
    assert_eq!(fake.reports.load(Ordering::SeqCst), 1);
    assert_eq!(fake.gets.lock().unwrap().len(), 2);
    assert!(request.headers().is_err());
    assert_eq!(
        registry
            .reread_after_401(&mut request, "/v1/messages", BODY)
            .await,
        Err(CredentialError::AuthRetryExhausted)
    );
    assert_eq!(fake.reports.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn credential_expired_ttl_refreshes_before_send() {
    let (fake, _, vault, _, _) = rig(false);
    let first = vault.get_scoped("oauth-a", 600000).await.unwrap();
    fake.clock.0.store(700000, Ordering::SeqCst);
    assert!(!first.usable_at(fake.clock.now_ms(), 120000));
    let (a, b) = tokio::join!(
        vault.get_scoped("oauth-a", 600000),
        vault.get_scoped("oauth-a", 600000)
    );
    assert!(a.unwrap().usable_at(fake.clock.now_ms(), 120000));
    assert!(b.unwrap().usable_at(fake.clock.now_ms(), 120000));
    assert_eq!(fake.gets.lock().unwrap().len(), 2);
    assert!(fake
        .gets
        .lock()
        .unwrap()
        .iter()
        .all(|(_, ttl)| *ttl == 600000));
}

#[tokio::test]
async fn credential_every_subscription_limited_never_spends_paid_key() {
    let (fake, _, vault, routing, _) = rig(true);
    let rows = vault.roster().await.unwrap();
    assert!(rows
        .iter()
        .any(|c| c.auth_kind == AuthKind::AnthropicApiKey));
    assert_eq!(
        routing
            .select("session-all-limited", "claude-fixture", &rows)
            .await
            .unwrap(),
        "oauth-a"
    );
    for account in ["a", "b"] {
        let current = routing
            .select("session-all-limited", "claude-fixture", &rows)
            .await
            .unwrap();
        assert_eq!(current, format!("oauth-{account}"));
        let binding = wire::binding(
            "session-all-limited",
            rows.iter().find(|r| r.credential_id == current).unwrap(),
            if account == "a" { 0 } else { 1 },
        );
        let admission = routing
            .admit(&binding, "claude-fixture", 100)
            .await
            .unwrap();
        routing
            .observe_response(
                report(
                    &binding,
                    &admission,
                    ReportKind::Attempt,
                    AttemptClassification::AccountLimit {
                        reset_at_ms: Some(3600000),
                    },
                    fake.clock.as_ref(),
                ),
                &quota("1.0"),
                FrameOrigin::Upstream,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        routing
            .select("session-all-limited", "claude-fixture", &rows)
            .await,
        Err(CredentialError::AllAccountsLimited)
    );
    assert!(!fake.gets.lock().unwrap().iter().any(|(id, _)| id == "paid"));
}

#[tokio::test]
async fn credential_non_upstream_frame_cannot_fence() {
    let (fake, _, vault, routing, _) = rig(false);
    let rows = vault.roster().await.unwrap();
    routing
        .select("session-local", "claude-fixture", &rows)
        .await
        .unwrap();
    let binding = wire::binding("session-local", &rows[0], 0);
    let admission = routing
        .admit(&binding, "claude-fixture", 100)
        .await
        .unwrap();
    routing
        .observe_response(
            report(
                &binding,
                &admission,
                ReportKind::Attempt,
                AttemptClassification::AccountLimit {
                    reset_at_ms: Some(3600000),
                },
                fake.clock.as_ref(),
            ),
            &quota("1.0"),
            FrameOrigin::Local,
        )
        .await
        .unwrap();
    assert_eq!(
        routing
            .select("session-local", "claude-fixture", &rows)
            .await
            .unwrap(),
        "oauth-a"
    );
    assert!(policy::confirmed_fence(
        FrameOrigin::Upstream,
        &policy::quota_headers(&quota("0.999"))
    )
    .is_none());
}

#[test]
fn credential_shared_policy_and_safe_quota_headers() {
    let mut h = HeaderMap::new();
    h.append("anthropic-beta", HeaderValue::from_static("first,second"));
    h.append("anthropic-beta", HeaderValue::from_static("second,third"));
    policy::merge_betas(&mut h, &["third,fourth"], AuthKind::AnthropicOAuth).unwrap();
    assert_eq!(
        h["anthropic-beta"],
        "first,second,third,fourth,oauth-2025-04-20"
    );
    policy::merge_betas(&mut h, &[], AuthKind::AnthropicApiKey).unwrap();
    assert_eq!(h["anthropic-beta"], "first,second,third,fourth");
    h.insert(
        "anthropic-ratelimit-unified-secret-echo",
        HeaderValue::from_static(SECRET),
    );
    h.insert("authorization", HeaderValue::from_static(SECRET));
    assert!(!format!("{:?}", policy::quota_headers(&h)).contains(SECRET));
    assert!(!CredentialError::InvalidHeader.to_string().contains(SECRET));
    assert_eq!(
        policy::AnthropicPolicy::classify_response(
            AuthKind::AnthropicOAuth,
            429,
            &HeaderMap::new(),
            "rate_limit_error",
            0
        ),
        AttemptClassification::RateLimited
    );
    h.insert(
        "anthropic-ratelimit-unified-status",
        HeaderValue::from_static("rejected"),
    );
    h.insert(
        "anthropic-ratelimit-unified-reset",
        HeaderValue::from_static("3600"),
    );
    assert_eq!(
        policy::AnthropicPolicy::classify_response(AuthKind::AnthropicOAuth, 429, &h, "", 0),
        AttemptClassification::AccountLimit {
            reset_at_ms: Some(3600000)
        }
    );
    assert_eq!(
        policy::AnthropicPolicy::classify_response(
            AuthKind::AnthropicApiKey,
            400,
            &HeaderMap::new(),
            r#"{"error":{"type":"invalid_request_error","message":"Your credit balance is too low"}}"#,
            0
        ),
        AttemptClassification::AccountLimit { reset_at_ms: None }
    );
}

#[test]
fn credential_full_request_bytes_match_vectors() {
    let candidates = vec![AccountCandidate {
        credential_id: "oauth-a".into(),
        account_id: Some("a".into()),
        auth_kind: AuthKind::AnthropicOAuth,
        protocol: NativeProtocol::Anthropic,
        refresh_adapter: RefreshAdapter::Anthropic,
        active: true,
        can_read: true,
    }];
    let initial = wire::account_for(Admission {
        conversation_key: "cc-session",
        model: "claude-fixture",
        admission_id: "admit-1",
        mode: "admit",
        expected_pin: None,
        initial_input_bytes: 123,
        view: "view-1",
        candidates: &candidates,
    });
    assert_eq!(initial,br#"{"method":"route.account_for","params":{"admission_id":"admit-1","affinity_model":"claude-fixture","caller":{"harness":"claude-code","runner":"thalamus"},"candidates":{"accounts":[{"account_id":"a","credential_id":"oauth-a"}],"view_digest":"view-1"},"conversation_key":"cc-session","initial_input_bytes":123,"initial_input_estimated":true,"mode":"admit","model":"claude-fixture","provider":"anthropic"}}"#);
    let pin = Pin {
        id: "pin-1".into(),
        generation: 2,
    };
    for (mode,expected) in [
        ("renew",br#"{"method":"route.account_for","params":{"admission_id":"admit-2","affinity_model":"claude-fixture","caller":{"harness":"claude-code","runner":"thalamus"},"candidates":{"accounts":[{"account_id":"a","credential_id":"oauth-a"}],"view_digest":"view-1"},"conversation_key":"cc-session","expected_pin":{"generation":2,"id":"pin-1"},"initial_input_bytes":123,"initial_input_estimated":true,"mode":"renew","model":"claude-fixture","provider":"anthropic"}}"#.as_slice()),
        ("reassign",br#"{"method":"route.account_for","params":{"admission_id":"admit-2","affinity_model":"claude-fixture","caller":{"harness":"claude-code","runner":"thalamus"},"candidates":{"accounts":[{"account_id":"a","credential_id":"oauth-a"}],"view_digest":"view-1"},"conversation_key":"cc-session","expected_pin":{"generation":2,"id":"pin-1"},"initial_input_bytes":123,"initial_input_estimated":true,"mode":"reassign","model":"claude-fixture","provider":"anthropic"}}"#.as_slice()),
    ] {
        assert_eq!(wire::account_for(Admission {conversation_key:"cc-session",model:"claude-fixture",admission_id:"admit-2",mode,expected_pin:Some(&pin),initial_input_bytes:123,view:"view-1",candidates:&candidates}),expected);
    }
    let binding = wire::binding("cc-session", &candidates[0], 1);
    let headers = BTreeMap::from([
        (
            "anthropic-ratelimit-unified-5h-utilization".into(),
            "1.0".into(),
        ),
        ("anthropic-ratelimit-unified-5h-reset".into(), "3600".into()),
        (
            "anthropic-ratelimit-unified-7d-utilization".into(),
            "0.6".into(),
        ),
        ("anthropic-ratelimit-unified-7d-reset".into(), "7200".into()),
    ]);
    let mut r = AttemptReport {
        event_id: "event-1".into(),
        admission_id: "admit-1".into(),
        binding,
        kind: ReportKind::AdmissionStarted,
        classification: AttemptClassification::Success,
        observed_at_ms: 1234,
    };
    assert_eq!(wire::account_observe(&r,&BTreeMap::new(),false),br#"{"method":"route.account_observe","params":{"admission_id":"admit-1","caller":{"harness":"claude-code","runner":"thalamus"},"credential_id":"oauth-a","event_id":"event-1","kind":"admission_started","observed_at_ms":1234,"run_id":"admit-1","served_account_id":"a"}}"#);
    r.kind = ReportKind::Attempt;
    assert_eq!(wire::account_observe(&r,&headers,true),br#"{"method":"route.account_observe","params":{"admission_id":"admit-1","caller":{"harness":"claude-code","runner":"thalamus"},"credential_id":"oauth-a","event_id":"event-1","headers":{"anthropic-ratelimit-unified-5h-reset":"3600","anthropic-ratelimit-unified-5h-utilization":"1.0","anthropic-ratelimit-unified-7d-reset":"7200","anthropic-ratelimit-unified-7d-utilization":"0.6"},"kind":"attempt","observed_at_ms":1234,"served_account_id":"a","upstream_origin":"upstream"}}"#);
    r.kind = ReportKind::RunFinished;
    assert_eq!(wire::account_observe(&r,&headers,true),br#"{"method":"route.account_observe","params":{"admission_id":"admit-1","caller":{"harness":"claude-code","runner":"thalamus"},"credential_id":"oauth-a","event_id":"event-1","headers":{"anthropic-ratelimit-unified-5h-reset":"3600","anthropic-ratelimit-unified-5h-utilization":"1.0","anthropic-ratelimit-unified-7d-reset":"7200","anthropic-ratelimit-unified-7d-utilization":"0.6"},"kind":"run_finished","observed_at_ms":1234,"run_id":"admit-1","served_account_id":"a","terminal_reason":"success","upstream_origin":"upstream"}}"#);
    r.kind = ReportKind::AccountLimitExhausted;
    r.classification = AttemptClassification::AccountLimit {
        reset_at_ms: Some(3600000),
    };
    assert_eq!(wire::account_observe(&r,&headers,true),br#"{"method":"route.account_observe","params":{"admission_id":"admit-1","caller":{"harness":"claude-code","runner":"thalamus"},"credential_id":"oauth-a","event_id":"event-1","headers":{"anthropic-ratelimit-unified-5h-reset":"3600","anthropic-ratelimit-unified-5h-utilization":"1.0","anthropic-ratelimit-unified-7d-reset":"7200","anthropic-ratelimit-unified-7d-utilization":"0.6"},"kind":"account_limit_exhausted","observed_at_ms":1234,"resets_at_ms":3600000,"resets_at_source":"header","served_account_id":"a","upstream_origin":"upstream"}}"#);
}

#[cfg(unix)]
#[path = "../src/upstream_credential/real_daemon_tests.rs"]
mod real_daemon_tests;

#[tokio::test]
async fn credential_newer_auth_version_retries_once_same_account() {
    let (fake, _, vault, routing, _) = rig(false);
    let registry = registry(vault, routing, fake.clock.clone());
    registry
        .register(registration("session-new-version"))
        .await
        .unwrap();
    let mut request = prepare(&registry, "session-new-version", None).await;
    fake.version.store(1, Ordering::SeqCst);
    registry
        .reread_after_401(&mut request, "/v1/messages", BODY)
        .await
        .unwrap();
    assert_eq!(request.binding().account_id, "a");
    assert!(request.headers().is_ok());
    assert_eq!(
        registry
            .reread_after_401(&mut request, "/v1/messages", BODY)
            .await,
        Err(CredentialError::AuthRetryExhausted)
    );
    assert_eq!(fake.reports.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn credential_account_replacement_evicts_cached_secret() {
    let (fake, _, vault, _, _) = rig(false);
    vault.get_scoped("oauth-a", 600000).await.unwrap();
    fake.mismatch.store(true, Ordering::SeqCst);
    fake.clock.0.store(60000, Ordering::SeqCst);
    assert!(matches!(
        vault.get_scoped("oauth-a", 600000).await,
        Err(CredentialError::AccountMismatch)
    ));
    assert!(matches!(
        vault.get_scoped("oauth-a", 600000).await,
        Err(CredentialError::AccountMismatch)
    ));
    assert_eq!(fake.gets.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn credential_platform_requires_explicit_pool_and_configuration() {
    let (_, _, disabled, _, _) = rig(false);
    assert!(!disabled
        .roster()
        .await
        .unwrap()
        .iter()
        .any(|c| c.auth_kind == AuthKind::AnthropicApiKey));
    assert!(matches!(
        disabled.get_scoped("paid", 600000).await,
        Err(CredentialError::NotFound)
    ));
    let (fake, _, vault, routing, _) = rig(true);
    let registry = registry(vault, routing, fake.clock.clone());
    let mut explicit = registration("session-platform");
    explicit.pool = AccountPool::AnthropicPlatform;
    assert_eq!(
        registry
            .register(explicit)
            .await
            .unwrap()
            .binding
            .credential_id,
        "paid"
    );
    assert!(fake.gets.lock().unwrap().iter().all(|(id, _)| id == "paid"));
}

#[tokio::test]
async fn credential_unregistered_foreground_passes_login_without_lookup() {
    let (fake, _, vault, routing, _) = rig(false);
    let registry = registry(vault, routing, fake.clock.clone());
    let mut incoming = HeaderMap::new();
    incoming.append(
        "authorization",
        HeaderValue::from_static("Bearer original-foreground-login"),
    );
    incoming.append(
        "anthropic-beta",
        HeaderValue::from_static("native-first,native-second"),
    );
    incoming.append(
        "user-agent",
        HeaderValue::from_static("claude-cli/native-test"),
    );
    let result = registry
        .prepare(OutboundRequest {
            headers: &incoming,
            path: "/v1/messages",
            body: BODY,
            additional_betas: &[],
        })
        .await;
    let RequestPlan::Passthrough(headers) = result else {
        panic!("foreground request unexpectedly admitted");
    };
    assert_eq!(headers, incoming);
    assert_eq!(fake.gets.lock().unwrap().len(), 0);
    assert_eq!(fake.lists.load(Ordering::SeqCst), 0);
}
