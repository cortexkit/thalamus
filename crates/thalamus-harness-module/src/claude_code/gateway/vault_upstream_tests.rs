use super::*;
use cortexkit_claustrum_client::{decode_credential_reply, decode_list_scoped_reply};

const GET: &str =
    include_str!("../../../test-vectors/claustrum-gateway-keys-v1/gateway-get-scoped-v1.json");
const EMPTY: &str = include_str!(
    "../../../test-vectors/claustrum-gateway-keys-v1/gateway-get-scoped-empty-headers-v1.json"
);
const LIST: &str =
    include_str!("../../../test-vectors/claustrum-gateway-keys-v1/gateway-list-scoped-v1.json");
const EXPORT: &str =
    include_str!("../../../test-vectors/claustrum-gateway-keys-v1/gateway-list-json-v1.json");
/// The gateway credential the pinned samples list and serve.
pub(crate) const KEY: &str = "apikey:anthropic-gw-acme";
/// The provider id the samples list for [`KEY`]: the company gateway's own, which serves
/// `anthropic`.
pub(crate) const PROVIDER: &str = "anthropic-gw-acme";
pub(crate) const SECRET: &str = "vector-test-key";
pub(crate) const FIXED: &str = "private-fixed-header-sentinel";

fn choice() -> crate::routing::Choice {
    crate::routing::Choice {
        account_id: KEY.into(),
        credential_id: KEY.into(),
        paid_credits: false,
        method: Some(crate::routing::GATEWAY_METHOD.into()),
        provider: Some(PROVIDER.into()),
    }
}

/// A vault that lists and serves the pinned gateway samples beside [`FakeVault`]'s
/// subscriptions.
pub(crate) struct VectorVault {
    get: Mutex<Value>,
    list: Mutex<Value>,
    subscription: FakeVault,
    reads: Mutex<Vec<String>>,
}

impl VectorVault {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            get: Mutex::new(serde_json::from_str(GET).unwrap()),
            list: Mutex::new(serde_json::from_str(LIST).unwrap()),
            subscription: FakeVault::new(),
            reads: Mutex::default(),
        })
    }

    /// The samples' vault with [`KEY`]'s read pointed at a loopback stand-in company
    /// gateway at `authority`, under the path `/company`, with the fixed header
    /// `x-company: FIXED`.
    pub(crate) fn for_company(authority: &str) -> Arc<Self> {
        let vault = Self::new();
        {
            let mut get = vault.get.lock().unwrap();
            get["result"]["base_url"] = format!("http://{authority}/company").into();
            get["result"]["hosts"] = json!(["127.0.0.1"]);
            get["result"]["headers"] = json!({"x-company": FIXED});
        }
        vault
    }
}

impl CredentialResolver for VectorVault {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { panic!("gateway must use a scoped read") })
    }
    fn get_scoped<'a>(
        &'a self,
        id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        self.get_scoped_with_min_ttl(id, 0)
    }
    fn get_scoped_with_min_ttl<'a>(
        &'a self,
        id: &'a str,
        min_ttl: u64,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            self.reads.lock().unwrap().push(id.into());
            if id == KEY {
                decode_credential_reply(self.get.lock().unwrap().clone())
            } else {
                self.subscription.get_scoped_with_min_ttl(id, min_ttl).await
            }
        })
    }
    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        Box::pin(async move {
            let mut listing = decode_list_scoped_reply(self.list.lock().unwrap().clone())?;
            listing
                .credentials
                .extend(self.subscription.rows.lock().unwrap().clone());
            Ok(listing)
        })
    }
}

async fn vector_rig() -> (Rig, Provider, Arc<VectorVault>) {
    let company = provider().await;
    let vault = VectorVault::for_company(&company.authority);
    let rig = rig_with_source(FakeVault::new(), |_, _| Vault::new(vault.clone())).await;
    rig.sessions.answer([Admission::Chosen(choice())]);
    (rig, company, vault)
}

#[test]
fn pinned_vault_gateway_vectors_decode_into_the_forwarding_upstream() {
    for sample in [GET, EMPTY] {
        let read = decode_credential_reply(serde_json::from_str(sample).unwrap()).unwrap();
        let Upstream::Gateway(upstream) = super::super::vault_upstream::from_read(&read).unwrap()
        else {
            panic!("gateway")
        };
        assert_eq!(read.expose(), SECRET.as_bytes());
        assert_eq!(upstream.base_url, "http://[::1]:4000/v1");
        assert_eq!(upstream.hosts, ["[::1]"]);
        assert_eq!(upstream.auth.header, "authorization");
        assert!(matches!(upstream.auth.scheme, AuthScheme::Bearer));
        if sample == EMPTY {
            assert!(upstream.headers.is_empty());
        } else {
            assert_eq!(upstream.headers["x-a"], "a\"b\\c");
        }
    }
    let listing = decode_list_scoped_reply(serde_json::from_str(LIST).unwrap()).unwrap();
    assert!(listing.undecodable_credentials.is_empty());
    assert_eq!(listing.credentials.len(), 2);
    for (row, sample) in listing.credentials.iter().zip([GET, EMPTY]) {
        assert_eq!(
            row.auth_method.as_deref(),
            Some(crate::routing::GATEWAY_METHOD)
        );
        assert_eq!(row.provider_ids, ["anthropic-gw-acme"]);
        let read = decode_credential_reply(serde_json::from_str(sample).unwrap()).unwrap();
        assert!(super::super::vault_upstream::from_read(&read).is_ok());
    }
    // The CLI export is not a scoped response. Project its gateway rows into the
    // scoped read envelope to check the exported base URL and header field types with
    // the same client decoder, preserving the original vector's bytes on disk.
    let export: Value = serde_json::from_str(EXPORT).unwrap();
    for row in export["credentials"].as_array().unwrap().iter().take(2) {
        let mut get: Value = serde_json::from_str(GET).unwrap();
        get["result"]["base_url"] = row["base_url"].clone();
        get["result"]["headers"] = row["headers"].clone();
        let read = decode_credential_reply(get).unwrap();
        let Upstream::Gateway(upstream) = super::super::vault_upstream::from_read(&read).unwrap()
        else {
            panic!("gateway")
        };
        assert_eq!(upstream.base_url, row["base_url"]);
        assert_eq!(
            serde_json::to_value(upstream.headers).unwrap(),
            row["headers"]
        );
    }
}

#[tokio::test]
async fn routed_gateway_vault_source_forwards_only_to_the_company_and_bills_its_credential() {
    let (rig, company, vault) = vector_rig().await;
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(
        (
            answer.status,
            company.received.lock().unwrap().len(),
            rig.provider.received.lock().unwrap().len()
        ),
        (StatusCode::OK, 1, 0),
        "routed gateway must use the vault source, never subscription fallback"
    );
    assert!(
        rig.provider.received.lock().unwrap().is_empty(),
        "subscription upstream must not receive gateway traffic"
    );
    {
        let received = company.received.lock().unwrap();
        assert_eq!(received.len(), 1);
        let got = &received[0];
        assert!(got.path.starts_with("/company/v1/messages"));
        assert_eq!(got.headers["authorization"], format!("Bearer {SECRET}"));
        assert_eq!(got.headers["x-company"], FIXED);
        assert!(!got.headers.contains_key("x-api-key"));
        assert!(!got.headers.contains_key("x-app"));
        assert!(!got.headers["anthropic-beta"]
            .to_str()
            .unwrap()
            .contains("oauth-"));
        assert_eq!(got.body, model_view(&main_requests()[0].body).as_bytes());
    }
    assert_eq!(*vault.reads.lock().unwrap(), [KEY]);
    let report = eventually(|| rig.sessions.billing_reports().pop()).await;
    assert_eq!(report["provider"], "anthropic");
    assert_eq!(report["credential_id"], KEY);
    assert_eq!(report["account_id"], KEY);
    assert!(report.get("charge_basis").is_none(), "{report}");
    rig.sessions.answer([chosen("acct-1", ONE)]);
    assert_eq!(
        rig.send_captured(&main_requests()[0], |_| {}).await.status,
        StatusCode::OK
    );
    let subscription = rig.provider.received.lock().unwrap();
    assert_eq!(subscription.len(), 1);
    assert_eq!(subscription[0].headers["authorization"], "Bearer token-one");
    assert!(!subscription[0].headers.contains_key("x-company"));
    assert_eq!(company.received.lock().unwrap().len(), 1);
}

#[derive(Clone, Default)]
struct AllLogs(Arc<Mutex<Vec<String>>>);
impl crate::test_tracing::Capture for AllLogs {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visit<'a>(&'a mut String);
        impl tracing::field::Visit for Visit<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
        let mut line = String::new();
        event.record(&mut Visit(&mut line));
        self.0.lock().unwrap().push(line);
    }
}

fn no_secrets(text: &str) {
    for secret in [SECRET, FIXED] {
        assert!(!text.contains(secret), "sensitive material was printed");
    }
}

#[tokio::test]
async fn vault_gateway_debug_headers_errors_and_all_captured_logs_hide_values() {
    let logs = AllLogs::default();
    let _capture = crate::test_tracing::enter(logs.clone());
    let (rig, company, resolver) = vector_rig().await;
    let read = decode_credential_reply(resolver.get.lock().unwrap().clone()).unwrap();
    no_secrets(&format!("{read:?}"));
    let upstream = super::super::vault_upstream::from_read(&read).unwrap();
    no_secrets(&format!("{upstream:?}"));
    let Upstream::Gateway(gateway) = &upstream else {
        panic!("gateway")
    };
    no_secrets(&format!("{gateway:?}"));
    let vault = Vault::new(resolver.clone());
    let lease = credential::choose(&*rig.sessions, &vault, SESSION_REF, "claude-haiku-5-5")
        .await
        .unwrap()
        .lease;
    no_secrets(&format!("{lease:?} {:?}", lease.token));
    let headers = forward::upstream_headers(&HeaderMap::new(), &lease.token, &upstream).unwrap();
    no_secrets(&format!("{headers:?}"));
    assert!(headers["authorization"].is_sensitive());
    assert!(headers["x-company"].is_sensitive());
    assert_eq!(
        rig.send_captured(&main_requests()[0], |_| {}).await.status,
        StatusCode::OK
    );
    assert_eq!(company.received.lock().unwrap().len(), 1);
    let lines = logs.0.lock().unwrap();
    assert!(
        lines.iter().any(|line| line.contains("gateway request")),
        "capture must see the request log"
    );
    no_secrets(&format!("{lines:?}"));
    drop(lines);
    let mut malformed = resolver.get.lock().unwrap().clone();
    malformed["result"]["headers"] = json!({"x-company": {"secret": SECRET, "fixed": FIXED}});
    let error = decode_credential_reply(malformed).unwrap_err();
    no_secrets(&format!("{error:?} {error}"));
}

#[tokio::test]
async fn vault_gateway_refusals_are_named_and_never_send_or_fall_back() {
    let cases = [
        (
            "account_id",
            json!("another-account"),
            "gateway_account_mismatch",
        ),
        ("payload", json!([]), "gateway_auth_secret_invalid"),
        ("payload", json!([10]), "gateway_auth_secret_invalid"),
        ("base_url", Value::Null, "gateway_base_url_missing"),
        (
            "base_url",
            json!("http://example.com/company"),
            "gateway_transport_refused",
        ),
        (
            "base_url",
            json!("https://example.com/path?token=private-fixed-header-sentinel"),
            "gateway_base_url_invalid",
        ),
        (
            "base_url",
            json!("https://user:vector-test-key@example.com/path"),
            "gateway_base_url_invalid",
        ),
        (
            "base_url",
            json!("https://example.com/path#private-fixed-header-sentinel"),
            "gateway_base_url_invalid",
        ),
        (
            "base_url",
            json!("https://example.com:0/path"),
            "gateway_base_url_invalid",
        ),
        ("hosts", json!(["wrong.example"]), "gateway_hosts_mismatch"),
        ("hosts", Value::Null, "gateway_hosts_missing"),
        ("auth", Value::Null, "gateway_auth_missing"),
        (
            "auth",
            json!({"header":"authorization", "scheme":"key"}),
            "gateway_credential_decode_refused",
        ),
        (
            "auth",
            json!({"header":"bad header", "scheme":"raw"}),
            "gateway_auth_header_invalid",
        ),
        (
            "auth",
            json!({"header":"host", "scheme":"raw"}),
            "gateway_auth_header_invalid",
        ),
        ("headers", Value::Null, "gateway_headers_missing"),
        (
            "headers",
            json!({"Host": FIXED}),
            "gateway_fixed_header_refused",
        ),
        (
            "headers",
            json!({"Authorization": FIXED}),
            "gateway_fixed_header_refused",
        ),
        (
            "headers",
            json!({"X-API-KEY": "placeholder"}),
            "gateway_fixed_header_refused",
        ),
        (
            "headers",
            json!({"Content-Length": "4"}),
            "gateway_fixed_header_refused",
        ),
        (
            "headers",
            json!({"Connection": FIXED}),
            "gateway_fixed_header_refused",
        ),
        (
            "headers",
            json!({"x-company": "{\"secret\":\"vector-test-key\"}"}),
            "gateway_fixed_header_invalid",
        ),
        (
            "headers",
            json!({"x-company": "[private-fixed-header-sentinel]"}),
            "gateway_fixed_header_invalid",
        ),
        (
            "headers",
            json!({"x-company": "private-fixed-header-sentinel\r\nInjected: x"}),
            "gateway_fixed_header_invalid",
        ),
        (
            "headers",
            json!({"bad header": FIXED}),
            "gateway_fixed_header_invalid",
        ),
        (
            "headers",
            json!({"X-Company": "a", "x-company": "b"}),
            "gateway_fixed_header_invalid",
        ),
        (
            "invalid_key",
            json!({"status":401}),
            "gateway_credential_invalid_key",
        ),
    ];
    let logs = AllLogs::default();
    let _capture = crate::test_tracing::enter(logs.clone());
    for (field, value, name) in cases {
        let (rig, company, vault) = vector_rig().await;
        vault.get.lock().unwrap()["result"][field] = value;
        let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert!(!answer.status.is_success(), "{field}: {name}");
        let body = String::from_utf8(answer.body).unwrap();
        assert!(body.contains(name), "expected {name}, got {body}");
        no_secrets(&body);
        assert!(company.received.lock().unwrap().is_empty(), "{name}");
        assert!(
            rig.provider.received.lock().unwrap().is_empty(),
            "no subscription fallback: {name}"
        );
    }
    for field in [
        "base_url",
        "auth",
        "hosts",
        "headers",
        "invalid_key",
        "expires_at_ms",
        "record_version",
    ] {
        let (rig, company, vault) = vector_rig().await;
        vault.get.lock().unwrap()["result"][field] = json!({"malformed": {"value": FIXED}});
        let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert!(
            !answer.status.is_success(),
            "malformed present {field} was accepted"
        );
        let body = String::from_utf8(answer.body).unwrap();
        assert!(
            body.contains("gateway_credential_decode_refused"),
            "{field}: {body}"
        );
        no_secrets(&body);
        assert!(company.received.lock().unwrap().is_empty());
        assert!(rig.provider.received.lock().unwrap().is_empty());
    }
    no_secrets(&format!("{:?}", logs.0.lock().unwrap()));
}

#[tokio::test]
async fn gateway_method_is_required_and_gateway_is_never_an_own_subscription_fallback() {
    let (rig, company, _) = vector_rig().await;
    rig.sessions.answer([Admission::NoRouter]);
    assert_eq!(
        rig.send_captured(&main_requests()[0], |_| {}).await.status,
        StatusCode::OK
    );
    assert!(company.received.lock().unwrap().is_empty());
    assert_eq!(rig.provider.received.lock().unwrap().len(), 1);
    for method in [None, Some("apikey".into()), Some("oauth".into())] {
        let (rig, company, vault) = vector_rig().await;
        let mut selected = choice();
        selected.method = method;
        rig.sessions.answer([Admission::Chosen(selected)]);
        assert!(!rig
            .send_captured(&main_requests()[0], |_| {})
            .await
            .status
            .is_success());
        assert!(company.received.lock().unwrap().is_empty());
        assert!(rig.provider.received.lock().unwrap().is_empty());
        assert!(vault.reads.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn vault_gateway_auth_refusals_report_provider_codes_without_subscription_retry() {
    for (status, code) in [(401, "authentication_error"), (403, "permission_error")] {
        let (rig, company, vault) = vector_rig().await;
        let body = json!({"type":"error", "error":{"type":code,"message":format!("refused {SECRET} {FIXED}")}})
            .to_string().into_bytes();
        company.replies.lock().unwrap().push_back(Reply {
            status,
            headers: vec![
                ("content-type", "text/plain".into()),
                ("request-id", format!("req_{SECRET}")),
                ("x-company-error", FIXED.into()),
            ],
            body,
        });
        let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert_eq!(answer.status.as_u16(), status);
        no_secrets(std::str::from_utf8(&answer.body).unwrap());
        let local: Value = serde_json::from_slice(&answer.body).unwrap();
        assert_eq!(local["error"]["type"], code);
        assert!(local["error"]["message"]
            .as_str()
            .unwrap()
            .contains("company_credential_refused"));
        assert_eq!(answer.headers["content-type"], "application/json");
        assert!(!answer.headers.contains_key("request-id"));
        assert!(!answer.headers.contains_key("x-company-error"));
        let billed = eventually(|| rig.sessions.billing_reports().pop()).await;
        assert!(billed.get("provider_request_id").is_none(), "{billed:?}");
        let refusal = rig.sessions.credential_refusals.lock().unwrap()[0]
            .2
            .clone();
        assert_eq!(refusal.account, choice());
        assert_eq!(refusal.provider_code.as_deref(), Some(code));
        assert!(vault.subscription.failures.lock().unwrap().is_empty());
        assert_eq!(vault.reads.lock().unwrap().len(), 1);
        assert_eq!(company.received.lock().unwrap().len(), 1);
        assert!(rig.provider.received.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn only_allowlisted_response_headers_reach_claude_code() {
    let (rig, company, _) = vector_rig().await;
    let mut reply = default_reply();
    reply.headers.extend([
        ("x-company-debug", "not a client header".into()),
        ("set-cookie", "not a client cookie".into()),
        ("connection", "x-should-retry".into()),
        ("x-should-retry", "true".into()),
        ("retry-after-ms", "1234".into()),
    ]);
    company.replies.lock().unwrap().push_back(reply);
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(answer.headers["request-id"], "req_standin_1");
    assert_eq!(answer.headers["retry-after-ms"], "1234");
    assert!(!answer.headers.contains_key("x-company-debug"));
    assert!(!answer.headers.contains_key("set-cookie"));
    assert!(!answer.headers.contains_key("x-should-retry"));
}

#[tokio::test]
async fn vault_gateway_listing_ineligibility_refuses_before_any_secret_read() {
    for (field, value) in [
        ("auth_method", json!("apikey")),
        ("state", json!("revoked")),
        ("operations", json!(["list"])),
        ("categories", json!(["llm-provider"])),
        ("serves", json!(["openai"])),
        ("provider_ids", json!(["other-provider"])),
        ("account_id", json!("another-account")),
    ] {
        let (rig, company, vault) = vector_rig().await;
        vault.list.lock().unwrap()["result"]["credentials"][0][field] = value;
        let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
        assert!(
            String::from_utf8(answer.body)
                .unwrap()
                .contains("gateway_credential_ineligible"),
            "{field}"
        );
        assert!(vault.reads.lock().unwrap().is_empty());
        assert!(company.received.lock().unwrap().is_empty());
        assert!(rig.provider.received.lock().unwrap().is_empty());
    }
}
