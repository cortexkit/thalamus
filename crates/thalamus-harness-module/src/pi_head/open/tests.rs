use super::*;
use crate::runner::plan::{HeadPlan, HeadPlanSource};
use crate::runner::test_fakes as fakes;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct Source {
    calls: AtomicUsize,
    compaction: AtomicBool,
}
#[async_trait]
impl HeadPlanSource for Source {
    async fn plan(
        &self,
        _request: &crate::pi_head::OpenRequest,
    ) -> Result<HeadPlan, crate::runner::Refusal> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut plan: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
        ))
        .unwrap();
        if self.compaction.load(Ordering::SeqCst) {
            plan["compaction_item"] = json!({"provider":"magic-context"});
        }
        Ok(HeadPlan {
            plan: plan.as_object().unwrap().clone(),
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "core".into(),
                },
                scope_ref: "pi-head-test".into(),
                epoch: 1,
                project_id: None,
            },
        })
    }
}
struct Fixture {
    _dir: tempfile::TempDir,
    endpoint: Arc<Endpoint>,
    provider: Arc<fakes::FakeProvider>,
    source: Arc<Source>,
    health: Arc<crate::health::Health>,
}
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(PiHeadHost::new(ledger.clone()).unwrap());
    let provider = fakes::FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Frozen Pi system".into());
    let runner = Runner::pi_heads_with(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        host.clone(),
        Some(Arc::new(fakes::ProviderHandle(provider.clone()))),
    )
    .unwrap();
    let source = Arc::new(Source {
        calls: AtomicUsize::new(0),
        compaction: AtomicBool::new(false),
    });
    let health = Arc::new(crate::health::Health::default());
    let endpoint = Endpoint::new(
        runner,
        host,
        source.clone(),
        Arc::new(HealthLiveness(health.clone())),
    );
    Fixture {
        _dir: dir,
        endpoint,
        provider,
        source,
        health,
    }
}
fn payload(session: &str) -> Value {
    json!({"protocol_version":4,"request_id":uuid::Uuid::new_v4(),"session_id":session,
        "session_file":"/must-not-be-opened/pi.jsonl","cwd":"/project","pi_version":"1.4.0",
        "model":{"provider":"test","id":"pi-model","context_window":1000,"max_output_tokens":200}})
}
async fn open(f: &Fixture, session: &str) -> Value {
    let (status, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload(session))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(reply["accepted"], false, "{reply}");
    reply
}
fn reference(session: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: "thalamus-pi",
        harness: "pi",
        session,
    })
}

#[tokio::test]
async fn second_open_is_idempotent_and_refetches_nothing() {
    let f = fixture();
    let first = open(&f, "pi-one").await;
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 1);
    let fetches = f.provider.requests.lock().unwrap().len();
    assert_eq!(fetches, 2);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "changed text".into());
    let second = open(&f, "pi-one").await;
    assert_eq!(
        f.source.calls.load(Ordering::SeqCst),
        1,
        "second open refetched the plan"
    );
    assert_eq!(f.provider.requests.lock().unwrap().len(), fetches);
    assert_eq!(first["session_token"], second["session_token"]);
    assert_eq!(first["lineage"], second["lineage"]);
    assert_eq!(second["system_text"], "Frozen Pi system");
    assert_eq!(second["tools"].as_array().unwrap().len(), 8);
    assert!(second["tools"][0]["input_schema"].is_object());
    for field in [
        "first_ordinal",
        "cut",
        "acked",
        "view",
        "bounds",
        "ceiling",
        "cache_ttl",
        "render_tags",
    ] {
        assert!(second.get(field).is_some(), "missing {field}");
    }
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    assert!(record.awaiting_adopt && record.head);
    assert_eq!(
        record.launch.bootstrap.system.as_deref(),
        Some("Frozen Pi system")
    );
    assert_eq!(
        record.frozen["plan"]["composition_digest"],
        json!(record.baseline.composition_digest)
    );
    let limits = f
        .endpoint
        .host
        .model_limits(
            &record.key,
            &SessionId("pi-one".into()),
            &record.host_model.unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limits, Some((1000, Some(200))));
}

#[tokio::test]
async fn fetch_failure_leaves_session_unattached() {
    let f = fixture();
    f.provider.down.lock().unwrap().insert("aft".into());
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(reply["reason"], "fetch_unavailable");
    assert!(f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .is_none());
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
    assert!(f.endpoint.sessions.lock().unwrap().is_empty());
    assert_eq!(f.health.report().2["sessions"], json!({}));
    f.provider.down.lock().unwrap().clear();
    open(&f, "pi-one").await;
}

#[tokio::test]
async fn liveness_uses_bare_runner_and_detach_removes_row() {
    let f = fixture();
    open(&f, "pi-one").await;
    assert_eq!(
        f.health.report().2["sessions"]["pi-one"],
        json!({"runner":"thalamus-pi","session":"pi-one"})
    );
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    f.endpoint
        .host
        .stop(&record.key, &SessionId("pi-one".into()))
        .await
        .unwrap();
    assert_eq!(f.health.report().2["sessions"], json!({}));
}

#[tokio::test]
async fn boot_token_cannot_call_non_open_route() {
    let f = fixture();
    open(&f, "pi-one").await;
    let (status, _) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::EVENTS, payload("pi-one"))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn two_sessions_have_distinct_session_scoped_credentials() {
    let f = fixture();
    let (one, two) = tokio::join!(open(&f, "pi-one"), open(&f, "pi-two"));
    assert_ne!(one["session_token"], two["session_token"]);
    let token = one["session_token"].as_str().unwrap();
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
    let (status, _) = f
        .endpoint
        .exchange(token, shim_v4::EVENTS, payload("pi-two"))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 2);
    let mut events = payload("pi-one");
    events["batch"] = json!([]);
    assert_eq!(
        f.endpoint.exchange(token, shim_v4::EVENTS, events).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn restart_invalidates_credentials_and_reopens_without_refetch() {
    let f = fixture();
    let first = open(&f, "pi-one").await;
    let restarted = Endpoint::new(
        f.endpoint.runner.clone(),
        f.endpoint.host.clone(),
        f.source.clone(),
        Arc::new(HealthLiveness(f.health.clone())),
    );
    assert_ne!(f.endpoint.boot, restarted.boot);
    let token = first["session_token"].as_str().unwrap();
    assert_eq!(
        restarted
            .exchange(token, shim_v4::EVENTS, payload("pi-one"))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        restarted
            .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let (_, reopened) = restarted
        .exchange(&restarted.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_ne!(reopened["session_token"], first["session_token"]);
    assert_eq!(reopened["system_text"], "Frozen Pi system");
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn missing_or_invalid_model_limit_is_refused_before_fetch() {
    let f = fixture();
    for field in ["context_window", "max_output_tokens"] {
        for value in [Value::Null, json!(0), json!(-1), json!(1.5)] {
            let mut request = payload("pi-one");
            request["model"][field] = value;
            let (_, reply) = f
                .endpoint
                .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, request)
                .await;
            assert_eq!(reply["reason"], "model_limits_unknown");
        }
    }
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 0);
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runtime_plan_source_fails_closed() {
    let f = fixture();
    let endpoint = Endpoint::new(
        f.endpoint.runner.clone(),
        f.endpoint.host.clone(),
        Arc::new(crate::runner::plan::UnavailableHeadPlan),
        Arc::new(HealthLiveness(f.health.clone())),
    );
    let (_, reply) = endpoint
        .exchange(&endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(reply["reason"], "fetch_unavailable");
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn listener_publishes_private_discovery_and_serves_pi_only() {
    use std::os::unix::fs::PermissionsExt;
    let f = fixture();
    let path = f._dir.path().join("discovery.json");
    std::fs::write(&path, "stale").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let listener = listen(f.endpoint.clone(), path.clone()).await.unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let discovery: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let address = discovery["origin"]
        .as_str()
        .unwrap()
        .strip_prefix("http://")
        .unwrap();
    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    let body = payload("pi-one").to_string();
    let request = format!("POST /pi/open HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", discovery["token"].as_str().unwrap(), body.len());
    client.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    client.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let reply: Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert!(reply["session_token"].as_str().is_some());
    assert_eq!(
        f.endpoint
            .exchange(&f.endpoint.boot, shim_v4::OPEN, payload("pi-one"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    drop(listener);
    assert!(!path.exists());
}

#[tokio::test]
async fn simultaneous_opens_share_one_fetch_and_credential() {
    let f = fixture();
    let (first, second) = tokio::join!(open(&f, "pi-one"), open(&f, "pi-one"));
    assert_eq!(first["session_token"], second["session_token"]);
    assert_eq!(f.source.calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.provider.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn watch_observes_host_pushes_in_the_shared_transport_row() {
    let f = fixture();
    let opened = open(&f, "pi-one").await;
    let mut request = payload("pi-one");
    request["after_seq"] = opened["seq"].clone();
    let endpoint = f.endpoint.clone();
    let token = opened["session_token"].as_str().unwrap().to_owned();
    let watch =
        tokio::spawn(async move { endpoint.exchange(&token, shim_v4::WATCH, request).await });
    let record = f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .unwrap();
    f.endpoint
        .host
        .interrupt(&record.key, &SessionId("pi-one".into()))
        .await
        .unwrap();
    let (_, reply) = tokio::time::timeout(std::time::Duration::from_secs(5), watch)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["pushes"].as_array().unwrap().len(), 1);
    assert_eq!(reply["pushes"][0]["kind"], "interrupt");
}

#[tokio::test]
async fn compaction_plan_without_service_reports_admission_refusal() {
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let (_, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, payload("pi-one"))
        .await;
    assert_eq!(reply["accepted"], false);
    assert_eq!(reply["reason"], "invalid_params");
    assert_eq!(reply["detail"]["field"], "plan.compaction_item");
    assert!(f
        .endpoint
        .runner
        .session(&reference("pi-one"))
        .unwrap()
        .is_none());
    assert!(f.endpoint.host.attached.lock().unwrap().is_empty());
    assert!(f.provider.requests.lock().unwrap().is_empty());
}
