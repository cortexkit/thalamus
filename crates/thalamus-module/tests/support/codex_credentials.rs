use super::*;
use cortexkit_chatgpt_policy::{Classification as C, ResetSource};
use upstream_credential::policy::{chatgpt_quota_headers, CodexClient};

pub(super) fn token(account: &str, version: u64) -> String {
    let payload = match account {
        "a" => "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJhIn0",
        "b" => "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJiIn0",
        "c" => "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJjIn0",
        _ => "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJyZXBsYWNlbWVudCJ9",
    };
    format!("e30.{payload}.{SECRET}-v{version}")
}
pub(super) fn listing() -> Value {
    let row = |id: &str, account: &str| json!({"id":id,"account_id":account,"categories":["openai-native"],"type":"oauth","serves":["openai"],"provider_ids":["openai"],"auth_method":"chatgpt","plan_tier":"pro","plan_tier_source":"detected","state":"active","record_version":1,"operations":["read"],"secret_extra":SECRET,"refresh_token":SECRET});
    let mut wrong_provider = row("foreign", "foreign");
    wrong_provider["provider_ids"] = json!(["anthropic"]);
    let mut wrong_auth = row("key", "paid");
    wrong_auth["auth_method"] = json!("apikey");
    let mut wrong_category = row("category", "other");
    wrong_category["categories"] = json!(["anthropic-native"]);
    let mut inactive = row("inactive", "inactive");
    inactive["state"] = json!("revoked");
    let mut no_read = row("no-read", "no-read");
    no_read["operations"] = json!(["list"]);
    let mut listing = json!({"result":{"credentials":[row("chatgpt-a","a"),row("chatgpt-a-alias","a"),row("chatgpt-b","b"),row("missing",""),wrong_provider,wrong_auth,wrong_category,inactive,no_read],"view":"codex-view","grant_tuples":[]}});
    if std::env::var_os("CREDENTIAL_CODEX_CONFORMANCE").is_some() {
        // A permanent plan refusal walls one account; two healthy alternatives
        // are still needed to exercise the later first-request limit switch.
        listing["result"]["credentials"]
            .as_array_mut()
            .unwrap()
            .push(row("chatgpt-c", "c"));
    }
    listing
}
struct CodexRig {
    fake: Arc<FakeVault>,
    router: Arc<FakeRouting>,
    vault: Arc<VaultClient>,
    routing: Arc<RoutingClient>,
    client: CodexClient,
    path: std::path::PathBuf,
}
impl CodexRig {
    fn new() -> Self {
        let fake = Arc::new(FakeVault::default());
        fake.codex.store(true, Ordering::SeqCst);
        let vault = Arc::new(VaultClient::new(
            Arc::new(ClaustrumCredentialResolver::with_target(fake.clone(), 0)),
            fake.clock.clone(),
            false,
            120000,
        ));
        let router = Arc::new(FakeRouting::default());
        let path = thalamus_core::test_scratch_dir("codex-credentials").join(format!(
            "{}-{}.json",
            std::process::id(),
            SCRATCH.fetch_add(1, Ordering::SeqCst)
        ));
        let routing = Arc::new(
            RoutingClient::new(
                router.clone(),
                vault.clone(),
                fake.clock.clone(),
                path.clone(),
            )
            .unwrap(),
        );
        let client = CodexClient::new(vault.clone(), routing.clone(), fake.clock.clone(), 120000);
        Self {
            fake,
            router,
            vault,
            routing,
            client,
            path,
        }
    }
    async fn begin(&self, body: &[u8]) -> Box<dyn CodexDispatch> {
        self.client
            .begin_conversation("thalamus:codex:thread", "gpt-5.4", body)
            .await
            .unwrap()
    }
}
const FIRST: &[u8] = br#"{ "input": [{"role":"user","content":"hi"}] }"#;
const CIPHERTEXT: &[u8] = br#"{"input":[{"type":"reasoning","encrypted_content":"opaque"}]}"#;
const LIMIT: &[u8] = br#"{"error":{"type":"usage_limit_reached","resets_at":60}}"#;

#[tokio::test]
async fn roster_filters_deduplicates_and_keeps_only_metadata() {
    let rig = CodexRig::new();
    let (rows, view) = rig.vault.codex_roster(false).await.unwrap();
    assert_eq!(view, "codex-view");
    assert_eq!(
        rows,
        vec![
            CodexCandidate {
                credential_id: "chatgpt-a".into(),
                account_id: "a".into(),
                plan_tier: Some("pro".into())
            },
            CodexCandidate {
                credential_id: "chatgpt-b".into(),
                account_id: "b".into(),
                plan_tier: Some("pro".into())
            }
        ]
    );
    assert_eq!(rig.vault.codex_health_gaps().await, 1);
    assert!(!format!("{rows:?}").contains(SECRET));
    assert!(!rig.client.status().await.to_string().contains(SECRET));
}

#[tokio::test]
async fn missing_and_blank_plan_tiers_remain_unknown() {
    for tier in [None, Some(""), Some("  ")] {
        let rig = CodexRig::new();
        let mut listing = listing();
        for row in listing["result"]["credentials"].as_array_mut().unwrap() {
            let row = row.as_object_mut().unwrap();
            row.remove("plan_tier_source");
            match tier {
                None => {
                    row.remove("plan_tier");
                }
                Some(tier) => {
                    row.insert("plan_tier".into(), json!(tier));
                }
            }
        }
        *rig.fake.listing_override.lock().unwrap() = Some(listing);
        let (rows, _) = rig.vault.codex_roster(false).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.plan_tier.is_none()));
        assert!(rig.fake.gets.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn typed_listing_decode_gaps_do_not_hide_healthy_codex_rows() {
    let rig = CodexRig::new();
    let mut listing = listing();
    let rows = listing["result"]["credentials"].as_array_mut().unwrap();
    let mut malformed = rows[0].clone();
    malformed["id"] = json!("malformed-tier");
    malformed["plan_tier"] = json!(42);
    rows.push(malformed);
    listing["result"]["grant_tuples"] = json!([{"operation":"read"}]);
    *rig.fake.listing_override.lock().unwrap() = Some(listing);
    let (rows, view) = rig.vault.codex_roster(false).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(view, "codex-view");
    assert_eq!(rig.vault.codex_health_gaps().await, 3);
}

#[tokio::test]
async fn warm_turn_makes_zero_vault_calls() {
    let rig = CodexRig::new();
    drop(rig.begin(FIRST).await);
    let lists = rig.fake.lists.load(Ordering::SeqCst);
    let gets = rig.fake.gets.lock().unwrap().len();
    rig.fake.clock.0.store(10000, Ordering::SeqCst);
    drop(rig.begin(FIRST).await);
    assert_eq!(rig.fake.lists.load(Ordering::SeqCst), lists);
    assert_eq!(rig.fake.gets.lock().unwrap().len(), gets);
    assert_eq!(rig.fake.gets.lock().unwrap()[0].1, 600000);
}
#[tokio::test]
async fn sk_key_401_never_reports_to_vault() {
    let rig = CodexRig::new();
    let mut dispatch = rig.begin(FIRST).await;
    let body = br#"{"error":{"message":"Incorrect API key provided: sk-backend","code":"invalid_api_key"}}"#;
    assert_eq!(
        dispatch.response(401, &HeaderMap::new(), Some(body)).await,
        Err(CredentialError::UpstreamTransient)
    );
    assert_eq!(rig.fake.reports.load(Ordering::SeqCst), 0);
    assert_eq!(rig.fake.gets.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn real_401_rereads_once_and_never_resends_a_dead_version() {
    let rig = CodexRig::new();
    let mut dispatch = rig.begin(FIRST).await;
    assert_eq!(
        dispatch.response(401, &HeaderMap::new(), Some(b"{}")).await,
        Err(CredentialError::Unavailable)
    );
    assert_eq!(rig.fake.gets.lock().unwrap().len(), 2);
    assert_eq!(rig.fake.reports.load(Ordering::SeqCst), 1);
    let rig = CodexRig::new();
    rig.fake.bump_on_report.store(true, Ordering::SeqCst);
    let mut dispatch = rig.begin(FIRST).await;
    assert!(dispatch
        .response(401, &HeaderMap::new(), Some(b"{}"))
        .await
        .unwrap());
    assert!(dispatch
        .response(401, &HeaderMap::new(), Some(b"{}"))
        .await
        .is_err());
    assert_eq!(rig.fake.gets.lock().unwrap().len(), 2);
    assert_eq!(rig.fake.reports.load(Ordering::SeqCst), 1);
    let rig = CodexRig::new();
    rig.fake.bump_on_report.store(true, Ordering::SeqCst);
    let mut dispatch = rig.begin(FIRST).await;
    rig.fake.mismatch.store(true, Ordering::SeqCst);
    assert!(dispatch
        .response(401, &HeaderMap::new(), Some(b"{}"))
        .await
        .is_err());
}
#[tokio::test]
async fn ciphertext_body_never_switches() {
    let rig = CodexRig::new();
    let mut dispatch = rig.begin(CIPHERTEXT).await;
    assert!(!dispatch
        .response(429, &HeaderMap::new(), Some(LIMIT))
        .await
        .unwrap());
    assert_eq!(dispatch.access().unwrap().account_id, "a");
    let decisions = rig.router.0.lock().unwrap();
    assert_eq!(
        decisions
            .requests
            .iter()
            .filter(|v| v["method"] == "route.account_for")
            .count(),
        1
    );
}
#[tokio::test]
async fn first_request_switches_with_the_stored_pin_and_generation() {
    let rig = CodexRig::new();
    let mut dispatch = rig.begin(FIRST).await;
    assert!(dispatch
        .response(429, &HeaderMap::new(), Some(LIMIT))
        .await
        .unwrap());
    assert_eq!(dispatch.access().unwrap().account_id, "b");
    let decisions = rig.router.0.lock().unwrap();
    let last = decisions
        .requests
        .iter()
        .rev()
        .find(|v| v["method"] == "route.account_for")
        .unwrap();
    assert_eq!(last["params"]["mode"], "reassign");
    assert_eq!(last["params"]["expected_pin"]["generation"], 1);
    assert_eq!(
        last["params"]["candidates"]["accounts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}
#[tokio::test]
async fn walls_honour_reset_and_unknown_walls_remain_closed() {
    let rig = CodexRig::new();
    let binding = rig
        .routing
        .codex_admit("thalamus:codex:one", "gpt-5.4", 10, false)
        .await
        .unwrap();
    rig.routing
        .codex_observe(
            &binding,
            BTreeMap::new(),
            C::AccountLimitExhausted {
                resets_at_ms: Some(60000),
                resets_at_source: Some(ResetSource::Body),
            },
        )
        .await
        .unwrap();
    rig.fake.clock.0.store(59999, Ordering::SeqCst);
    assert_eq!(rig.routing.codex_walls().await.get("a"), Some(&Some(60000)));
    rig.fake.clock.0.store(60000, Ordering::SeqCst);
    let next = rig
        .routing
        .codex_admit("thalamus:codex:two", "gpt-5.4", 10, false)
        .await
        .unwrap();
    assert_eq!(next.account_id, "a");
    rig.routing
        .codex_observe(&next, BTreeMap::new(), C::UsageNotIncluded)
        .await
        .unwrap();
    rig.fake.clock.0.store(10_000_000, Ordering::SeqCst);
    assert_eq!(rig.routing.codex_walls().await.get("a"), Some(&None));
}
#[tokio::test]
async fn refreshable_payload_never_becomes_an_access_header() {
    let rig = CodexRig::new();
    rig.fake.refresh_payload.store(true, Ordering::SeqCst);
    assert!(matches!(
        rig.client
            .begin_conversation("thalamus:codex:thread", "gpt-5.4", FIRST)
            .await,
        Err(CredentialError::InvalidHeader)
    ));
}

#[tokio::test]
async fn quota_observations_and_decision_journal_never_contain_secret_extras() {
    let rig = CodexRig::new();
    let mut dispatch = rig.begin(FIRST).await;
    let mut headers = HeaderMap::new();
    for name in [
        "authorization",
        "x-codex-promo-message",
        "x-codex-primary-used-percent",
        "x-codex-active-limit",
    ] {
        headers.insert(name, HeaderValue::from_static(SECRET));
    }
    headers.insert(
        "x-codex-secondary-used-percent",
        HeaderValue::from_static("42"),
    );
    assert_eq!(
        chatgpt_quota_headers(&headers),
        BTreeMap::from([("x-codex-secondary-used-percent".into(), "42".into())])
    );
    assert!(!dispatch.response(200, &headers, None).await.unwrap());
    drop(dispatch);
    rig.routing.flush_reports().await;
    assert!(!rig.client.status().await.to_string().contains(SECRET));
    assert!(!std::fs::read_to_string(&rig.path).unwrap().contains(SECRET));
    let requests = &rig.router.0.lock().unwrap().requests;
    assert!(!serde_json::to_string(requests).unwrap().contains(SECRET));
    assert!(requests
        .iter()
        .any(|v| v["params"]["headers"]["x-codex-secondary-used-percent"] == "42"));
}
#[tokio::test]
async fn ordinary_throttles_and_non_401_auth_codes_never_report_or_switch() {
    for status in [403, 429, 503] {
        let rig = CodexRig::new();
        let mut dispatch = rig.begin(FIRST).await;
        assert!(!dispatch
            .response(
                status,
                &HeaderMap::new(),
                Some(br#"{"error":{"code":"invalid_api_key"}}"#)
            )
            .await
            .unwrap());
        assert_eq!(rig.fake.reports.load(Ordering::SeqCst), 0);
        assert_eq!(rig.fake.gets.lock().unwrap().len(), 1);
        assert_eq!(dispatch.access().unwrap().account_id, "a");
    }
}
#[test]
fn published_policy_goldens_are_pinned_and_classified() {
    use sha2::{Digest, Sha256};
    let files = cortexkit_chatgpt_policy::vectors::FILES;
    assert_eq!(files.len(), 2);
    for (name, expected_hash) in [
        (
            "account_ids.json",
            "7140a4583c36081feb581f0cf90933f92d98ca3758d5928a620f689b878c0900",
        ),
        (
            "responses.json",
            "be2d4393cc833e478df60c0b8ba8da0f3d9a54c82d64f51758d0a1ee08619d15",
        ),
    ] {
        let text = files.iter().find(|(n, _)| *n == name).unwrap().1;
        assert_eq!(format!("{:x}", Sha256::digest(text)), expected_hash);
        let document: Value = serde_json::from_str(text).unwrap();
        assert!(document["vectors"].as_array().unwrap().len() >= 7);
        for vector in document["vectors"].as_array().unwrap() {
            if name == "account_ids.json" {
                let actual = cortexkit_chatgpt_policy::account_id(
                    vector["vault_account_id"].as_str(),
                    vector["access_token"].as_str().unwrap(),
                );
                assert_eq!(
                    actual.ok().as_deref(),
                    vector["expected"]["account_id"].as_str(),
                    "{}",
                    vector["name"]
                );
            } else {
                let headers: Vec<(&str, &str)> = vector["headers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| (v[0].as_str().unwrap(), v[1].as_str().unwrap()))
                    .collect();
                let now = std::time::UNIX_EPOCH
                    + std::time::Duration::from_millis(vector["now_ms"].as_u64().unwrap());
                let classification = cortexkit_chatgpt_policy::classify_response(
                    vector["status"].as_u64().unwrap() as u16,
                    headers,
                    vector["body"].as_str().unwrap(),
                    now,
                );
                let actual = match classification {
                    C::AccountLimitExhausted {
                        resets_at_ms,
                        resets_at_source,
                    } => {
                        json!({"class":"account_limit_exhausted","resets_at_ms":resets_at_ms,"resets_at_source":resets_at_source.map(|s| s.as_str())})
                    }
                    C::UsageNotIncluded => json!({"class":"usage_not_included"}),
                    C::AuthFailure => json!({"class":"auth_failure"}),
                    C::UpstreamKeyRejection => json!({"class":"upstream_key_rejection"}),
                    C::RateLimited => json!({"class":"rate_limited"}),
                    C::Overloaded => json!({"class":"overloaded"}),
                    C::Other => json!({"class":"other"}),
                };
                assert_eq!(actual, vector["expected"], "{}", vector["name"]);
            }
        }
    }
}
#[test]
fn codex_routing_wire_vectors_are_exact() {
    let candidates = vec![CodexCandidate {
        credential_id: "cred".into(),
        account_id: "acct".into(),
        plan_tier: Some("pro".into()),
    }];
    let body = wire::codex_account_for(wire::CodexAdmission {
        conversation_key: "thalamus:codex:thread",
        model: "gpt-5.4",
        admission_id: "admission",
        mode: "reassign",
        expected_pin: Some(&Pin {
            id: "pin".into(),
            generation: 3,
        }),
        initial_input_bytes: 42,
        view: "view",
        candidates: &candidates,
    });
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"method":"route.account_for","params":{"provider":"openai","model":"gpt-5.4","affinity_model":"gpt-5.4","conversation_key":"thalamus:codex:thread","caller":{"runner":"thalamus","harness":"codex"},"admission_id":"admission","mode":"reassign","expected_pin":{"id":"pin","generation":3},"initial_input_bytes":42,"initial_input_estimated":true,"candidates":{"view_digest":"view","accounts":[{"account_id":"acct","credential_id":"cred"}]}}})
    );
    let binding = wire::CodexBinding {
        conversation_key: "thalamus:codex:thread".into(),
        account_id: "acct".into(),
        credential_id: "cred".into(),
        generation: 4,
        admission_id: "admission".into(),
    };
    let body = wire::codex_account_observe(
        &binding,
        "event",
        100,
        "account_limit_exhausted",
        &BTreeMap::from([("x-codex-primary-used-percent".into(), "100".into())]),
        C::AccountLimitExhausted {
            resets_at_ms: Some(200),
            resets_at_source: Some(ResetSource::Body),
        },
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"method":"route.account_observe","params":{"event_id":"event","caller":{"runner":"thalamus","harness":"codex"},"kind":"account_limit_exhausted","admission_id":"admission","served_account_id":"acct","credential_id":"cred","observed_at_ms":100,"upstream_origin":"upstream","headers":{"x-codex-primary-used-percent":"100"},"resets_at_ms":200,"resets_at_source":"body"}})
    );
}
#[tokio::test]
async fn warm_registration_moves_to_thread_and_resume_retains_affinity() {
    let rig = CodexRig::new();
    rig.client
        .warm_registration("thalamus:codex:registration:digest", "gpt-5.4")
        .await
        .unwrap();
    rig.client
        .bind_registration(
            "thalamus:codex:registration:digest",
            "thalamus:codex:thread",
            "gpt-5.4",
        )
        .await
        .unwrap();
    drop(rig.begin(FIRST).await);
    assert_eq!(rig.fake.gets.lock().unwrap().len(), 1);
    assert!(!std::fs::read_to_string(&rig.path)
        .unwrap()
        .contains("registration:digest"));
    let mut dispatch = rig.begin(FIRST).await;
    assert!(dispatch
        .response(429, &HeaderMap::new(), Some(LIMIT))
        .await
        .unwrap());
    assert_eq!(dispatch.access().unwrap().account_id, "b");
    drop(dispatch);
    let recovered_routing = Arc::new(
        RoutingClient::new(
            rig.router.clone(),
            rig.vault.clone(),
            rig.fake.clock.clone(),
            rig.path.clone(),
        )
        .unwrap(),
    );
    let recovered = CodexClient::new(
        rig.vault.clone(),
        recovered_routing,
        rig.fake.clock.clone(),
        120000,
    );
    assert_eq!(
        recovered
            .begin_conversation("thalamus:codex:thread", "gpt-5.4", FIRST)
            .await
            .unwrap()
            .access()
            .unwrap()
            .account_id,
        "b"
    );
}

#[tokio::test]
async fn expired_roster_is_read_again_instead_of_latching_the_first_view() {
    let rig = CodexRig::new();
    rig.vault.codex_roster(false).await.unwrap();
    assert_eq!(rig.fake.lists.load(Ordering::SeqCst), 1);
    rig.fake.clock.0.store(59999, Ordering::SeqCst);
    rig.vault.codex_roster(false).await.unwrap();
    assert_eq!(rig.fake.lists.load(Ordering::SeqCst), 1);
    rig.fake.clock.0.store(60000, Ordering::SeqCst);
    rig.vault.codex_roster(false).await.unwrap();
    assert_eq!(rig.fake.lists.load(Ordering::SeqCst), 2);
}
#[tokio::test]
async fn stream_failure_walls_the_attempt_account_without_switching() {
    let rig = CodexRig::new();
    let mut dispatch = rig.begin(FIRST).await;
    dispatch
        .response(200, &HeaderMap::new(), None)
        .await
        .unwrap();
    dispatch.stream_chunk(
        b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"usage_limit_",
    );
    dispatch.stream_chunk(b"reached\"}}}\n\n");
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !rig.routing.codex_walls().await.contains_key("a") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(dispatch.access().unwrap().account_id, "a");
    assert_eq!(rig.fake.gets.lock().unwrap().len(), 1);
    rig.routing.flush_reports().await;
    assert!(rig
        .router
        .0
        .lock()
        .unwrap()
        .requests
        .iter()
        .any(|r| r["params"]["kind"] == "account_limit_exhausted"
            && r["params"]["served_account_id"] == "a"));
}
#[tokio::test]
async fn ciphertext_history_stays_sealed_after_restart_and_body_omission() {
    let rig = CodexRig::new();
    drop(rig.begin(CIPHERTEXT).await);
    let recovered_routing = Arc::new(
        RoutingClient::new(
            rig.router.clone(),
            rig.vault.clone(),
            rig.fake.clock.clone(),
            rig.path.clone(),
        )
        .unwrap(),
    );
    let recovered = CodexClient::new(
        rig.vault.clone(),
        recovered_routing,
        rig.fake.clock.clone(),
        120000,
    );
    let mut dispatch = recovered
        .begin_conversation("thalamus:codex:thread", "gpt-5.4", FIRST)
        .await
        .unwrap();
    assert!(!dispatch
        .response(429, &HeaderMap::new(), Some(LIMIT))
        .await
        .unwrap());
    assert_eq!(dispatch.access().unwrap().account_id, "a");
}
