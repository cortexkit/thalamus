use super::*;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Notify,
};

pub(super) enum Delivery {
    Answer(Vec<u8>),
    Module(Vec<u8>),
    Lost,
    Late(Vec<u8>),
    Hold,
}
pub(super) struct Fake {
    pub opens: AtomicUsize,
    pub seen: std::sync::Mutex<Vec<Vec<u8>>>,
    pub cancellations: AtomicUsize,
    pub received: Notify,
    pub cancelled: Notify,
    pub closed: AtomicUsize,
    pub route_closed: Notify,
    pub script: std::sync::Mutex<VecDeque<Delivery>>,
}
impl Fake {
    pub fn new(script: impl IntoIterator<Item = Delivery>) -> Arc<Self> {
        Arc::new(Self {
            opens: AtomicUsize::new(0),
            seen: Default::default(),
            cancellations: AtomicUsize::new(0),
            received: Notify::new(),
            cancelled: Notify::new(),
            closed: AtomicUsize::new(0),
            route_closed: Notify::new(),
            script: std::sync::Mutex::new(script.into_iter().collect()),
        })
    }
    pub fn relay(self: &Arc<Self>, limit: usize) -> Arc<Relay> {
        Relay::new(Some(Arc::new(FakeProvider(self.clone()))), limit)
    }
}
struct FakeProvider(Arc<Fake>);
struct Closed(Arc<Fake>);
impl Drop for Closed {
    fn drop(&mut self) {
        self.0.closed.fetch_add(1, Ordering::SeqCst);
        self.0.route_closed.notify_one();
    }
}
#[async_trait]
impl Provider for FakeProvider {
    async fn open(
        &self,
        scoped: &SessionScope,
        root: &std::path::Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        assert_eq!(scoped, &scope());
        assert_eq!(root, std::path::Path::new("/relay-test"));
        assert_eq!(harness, "pi");
        assert_eq!(session, "session");
        self.0.opens.fetch_add(1, Ordering::SeqCst);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        let fake = self.0.clone();
        tokio::spawn(async move {
            let _closed = Closed(fake.clone());
            while let Ok(Some(request)) = read_frame(&mut server).await {
                if request.header.ty == FrameType::Cancel {
                    fake.cancellations.fetch_add(1, Ordering::SeqCst);
                    fake.cancelled.notify_one();
                    continue;
                }
                if request.header.ty != FrameType::Request {
                    continue;
                }
                fake.seen.lock().unwrap().push(request.body.clone());
                fake.received.notify_one();
                let delivery = fake
                    .script
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected MC call");
                let (ty, body) = match delivery {
                    Delivery::Answer(bytes) => (FrameType::Response, bytes),
                    Delivery::Module(bytes) => (FrameType::Error, bytes),
                    Delivery::Lost => return,
                    Delivery::Hold => continue,
                    Delivery::Late(bytes) => {
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        (FrameType::Response, bytes)
                    }
                };
                let response = Frame::build(
                    ty,
                    Flags::new(false, Priority::Interactive, false),
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    body,
                )
                .unwrap();
                if write_frame(&mut server, &response).await.is_err() {
                    return;
                }
            }
        });
        Ok(subc::start(client, 7, 9))
    }
}
pub(super) fn scope() -> SessionScope {
    serde_json::from_value(
        serde_json::json!({"owner":"reserved:prefrontal-core","ref":"relay-agent","epoch":11}),
    )
    .unwrap()
}
pub(super) fn session(relay: &Arc<Relay>, scoped: bool) -> Arc<Session> {
    relay.session(scoped.then(scope), "/relay-test".into(), "pi".into())
}
pub(super) async fn call(session: &Session, id: &str, bytes: Vec<u8>) -> Result<Reply, Code> {
    session
        .request(
            "session",
            id,
            bytes,
            Instant::now() + Duration::from_secs(3),
        )
        .await
}

#[tokio::test]
async fn byte_identity_including_non_utf8_and_near_cap() {
    let json = b"{ \"method\": \"transform.hook\", \"params\": {\"z\":1e0,\"a\":\"\\u0061\"} }\r\n"
        .to_vec();
    let invalid = vec![0xff, 0xfe, 0xc0, 0x80, 0, b'{', b'}'];
    let large = vec![0xf5; MAX_BYTES];
    let inputs = vec![json, invalid, large];
    let fake = Fake::new(inputs.iter().cloned().map(Delivery::Answer));
    let session = session(&fake.relay(GLOBAL_LIMIT), true);
    assert_eq!(fake.opens.load(Ordering::SeqCst), 0);
    for (index, bytes) in inputs.iter().enumerate() {
        assert_eq!(
            call(&session, &index.to_string(), bytes.clone()).await,
            Ok(Reply::Answer(bytes.clone()))
        );
    }
    assert!(
        *fake.seen.lock().unwrap() == inputs,
        "MC request bytes changed"
    );
    assert_eq!(fake.opens.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn no_scope_never_opens_a_route() {
    let fake = Fake::new([Delivery::Answer(vec![])]);
    let session = session(&fake.relay(GLOBAL_LIMIT), false);
    assert_eq!(
        call(&session, "id", b"{}".to_vec()).await,
        Err(Code::SessionScopeMissing)
    );
    assert_eq!(fake.opens.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn absent_config_is_off_and_refuses_without_route() {
    let config: crate::opencode::Config = serde_json::from_str("{}").unwrap();
    assert!(!config.mc_relay.enabled);
    let relay = Relay::configured(&config.mc_relay).unwrap();
    assert!(relay.provider.is_none());
    assert_eq!(
        call(&session(&relay, true), "id", vec![]).await,
        Err(Code::RelayUnavailable)
    );
    assert!(Relay::configured(&Config {
        enabled: true,
        connection_file: None
    })
    .is_err());
    assert!(
        serde_json::from_str::<crate::opencode::Config>(r#"{"mc_relay":{"typo":true}}"#).is_err()
    );
}

#[tokio::test]
async fn module_error_source_code_and_message_are_unchanged() {
    let bytes = b"{ \"code\":\"deadline\", \"message\":\"MC's exact message\",\"detail\":{\"z\":1,\"a\":2}}\n".to_vec();
    let fake = Fake::new([Delivery::Module(bytes.clone())]);
    assert_eq!(
        call(
            &session(&fake.relay(GLOBAL_LIMIT), true),
            "id",
            b"{}".to_vec()
        )
        .await,
        Ok(Reply::Module(bytes))
    );
}

#[tokio::test]
async fn deadline_drops_late_reply_and_cancels_original_correlation() {
    let fake = Fake::new([
        Delivery::Late(b"late".to_vec()),
        Delivery::Answer(b"fresh".to_vec()),
    ]);
    let session = session(&fake.relay(GLOBAL_LIMIT), true);
    assert_eq!(
        session
            .request(
                "session",
                "late",
                vec![],
                Instant::now() + Duration::from_millis(10)
            )
            .await,
        Err(Code::Deadline)
    );
    assert_eq!(
        call(&session, "fresh", vec![]).await,
        Ok(Reply::Answer(b"fresh".to_vec()))
    );
    tokio::time::timeout(Duration::from_secs(1), fake.cancelled.notified())
        .await
        .unwrap();
    assert_eq!(fake.cancellations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn explicit_abort_and_dropped_waiter_cancel_and_do_not_deliver_late() {
    let fake = Fake::new([
        Delivery::Late(b"late".to_vec()),
        Delivery::Hold,
        Delivery::Answer(b"fresh".to_vec()),
    ]);
    let session = session(&fake.relay(GLOBAL_LIMIT), true);
    let held = session.clone();
    let request = tokio::spawn(async move { call(&held, "abort", vec![]).await });
    fake.received.notified().await;
    session.cancel("abort");
    assert_eq!(request.await.unwrap(), Err(Code::Aborted));
    fake.cancelled.notified().await;
    let held = session.clone();
    let request = tokio::spawn(async move { call(&held, "drop", vec![]).await });
    fake.received.notified().await;
    request.abort();
    let _ = request.await;
    fake.cancelled.notified().await;
    assert_eq!(
        call(&session, "fresh", vec![]).await,
        Ok(Reply::Answer(b"fresh".to_vec()))
    );
    assert_eq!(fake.cancellations.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn concurrency_bounds_refuse_without_blocking_other_sessions() {
    let fake = Fake::new((0..6).map(|_| Delivery::Hold));
    let relay = fake.relay(SESSION_LIMIT + 1);
    let a = session(&relay, true);
    let b = session(&relay, true);
    let c = session(&relay, true);
    let mut tasks = Vec::new();
    for index in 0..SESSION_LIMIT {
        let a = a.clone();
        tasks.push(tokio::spawn(async move {
            call(&a, &index.to_string(), vec![]).await
        }));
        fake.received.notified().await;
    }
    assert_eq!(call(&a, "full", vec![]).await, Err(Code::RelayUnavailable));
    let held = b.clone();
    tasks.push(tokio::spawn(
        async move { call(&held, "other", vec![]).await },
    ));
    fake.received.notified().await;
    assert_eq!(
        call(&c, "global", vec![]).await,
        Err(Code::RelayUnavailable)
    );
    a.close();
    b.close();
    for task in tasks {
        assert_eq!(task.await.unwrap(), Err(Code::Aborted));
    }
    assert_eq!(relay.permits.available_permits(), SESSION_LIMIT + 1);
}

#[tokio::test]
async fn deadline_includes_lazy_open_and_missing_route_is_unavailable() {
    struct Hung;
    #[async_trait]
    impl Provider for Hung {
        async fn open(
            &self,
            _: &SessionScope,
            _: &std::path::Path,
            _: &str,
            _: &str,
        ) -> Result<Arc<dyn Route>, Failure> {
            std::future::pending().await
        }
    }
    let session = session(&Relay::new(Some(Arc::new(Hung)), GLOBAL_LIMIT), true);
    assert_eq!(
        session
            .request(
                "session",
                "open",
                vec![],
                Instant::now() + Duration::from_millis(5)
            )
            .await,
        Err(Code::Deadline)
    );
    let fake = Fake::new([Delivery::Lost]);
    assert_eq!(
        call(
            &super::tests::session(&fake.relay(GLOBAL_LIMIT), true),
            "lost",
            vec![]
        )
        .await,
        Err(Code::RelayUnavailable)
    );
}

#[tokio::test]
async fn cached_route_is_reopened_after_unavailable_and_closed_on_revocation() {
    let fake = Fake::new([Delivery::Lost, Delivery::Answer(b"fresh".to_vec())]);
    let session = session(&fake.relay(GLOBAL_LIMIT), true);
    assert_eq!(
        call(&session, "lost", vec![]).await,
        Err(Code::RelayUnavailable)
    );
    assert_eq!(session.diagnostics().snapshot()["failure_count"], 1);
    assert_eq!(
        session.diagnostics().snapshot()["last_failure"]["reason"],
        "frame_eof"
    );
    assert!(
        session.route.lock().await.is_none(),
        "failed route handle was retained"
    );
    assert_eq!(
        call(&session, "reopen", vec![]).await,
        Ok(Reply::Answer(b"fresh".to_vec()))
    );
    assert_eq!(fake.opens.load(Ordering::SeqCst), 2);
    assert_eq!(session.diagnostics().snapshot()["failure_count"], 1);
    session.close();
    tokio::time::timeout(Duration::from_secs(1), async {
        while fake.closed.load(Ordering::SeqCst) != 2 {
            fake.route_closed.notified().await;
        }
    })
    .await
    .expect("revocation must close the cached owner route");
    assert_eq!(call(&session, "closed", vec![]).await, Err(Code::Aborted));
    assert_eq!(fake.opens.load(Ordering::SeqCst), 2);
}

#[test]
fn scoped_route_body_names_mc_and_never_uses_bare_identity() {
    let body = subc::open_body(
        &scope(),
        std::path::Path::new("/relay-test"),
        "pi",
        "session",
        "nonce",
    );
    assert_eq!(
        body["scope"],
        serde_json::json!({"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"relay-agent","scope_epoch":11})
    );
    assert_eq!(
        body["target"],
        serde_json::json!({"kind":"tool_provider","module_id":"magic-context"})
    );
    assert_eq!(body["consumer_identity"]["module_id"], crate::MODULE_ID);
    assert_eq!(body["consumer_identity"]["launch_nonce"], "nonce");
    assert_eq!(body["identity"]["harness"], "pi");
    assert_eq!(body["role_versions"]["tool-provider"], "v1");
}

async fn http_socket(url: &str, token: &str, path: &str, headers: &str, body: &[u8]) -> TcpStream {
    use tokio::io::AsyncWriteExt;
    let mut socket = TcpStream::connect(url.strip_prefix("http://").unwrap())
        .await
        .unwrap();
    let head = format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\n{headers}\r\n", body.len());
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
    socket
}
async fn http_reply(mut socket: TcpStream) -> (String, Vec<u8>) {
    use tokio::io::AsyncReadExt;
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(4), socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    let split = bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP headers");
    (
        String::from_utf8(bytes[..split].to_vec()).unwrap(),
        bytes[split + 4..].to_vec(),
    )
}
fn mc_headers(session: &str, id: &str) -> String {
    let deadline = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        + 3000;
    format!("Content-Type: application/octet-stream\r\nx-thalamus-session: {session}\r\nx-thalamus-request-id: {id}\r\nx-thalamus-deadline-ms: {deadline}\r\nx-thalamus-project-root: /relay-test\r\n")
}
async fn admit(bridge: &crate::bridge::Bridge, launch: &crate::bridge::Launch) {
    let body = serde_json::json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000000","session_id":"session","plugin_version":"0.1.0","opencode_version":"1.18.35","capabilities":crate::lanes::Lane::V1.capabilities(false)}).to_string();
    let (_, bytes) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/admit",
            "Content-Type: application/json\r\n",
            body.as_bytes(),
        )
        .await,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["decision"],
        "allow"
    );
}

#[tokio::test]
async fn http_endpoint_preserves_bytes_errors_and_fences_session() {
    let bytes = vec![0xff, 0, b'{', b'}'];
    let module = b"{ \"code\": \"aborted\", \"message\": \"MC original\" }\n".to_vec();
    let fake = Fake::new([
        Delivery::Answer(bytes.clone()),
        Delivery::Module(module.clone()),
    ]);
    let bridge = crate::bridge::Bridge::start(Arc::new(crate::health::Health::default())).unwrap();
    let launch = bridge.launch().unwrap();
    let relay_session = session(&fake.relay(GLOBAL_LIMIT), true);
    launch.relay_scope(relay_session.clone());
    let id = "00000000-0000-4000-8000-000000000001";
    let (head, _) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/request",
            &mc_headers("session", id),
            &bytes,
        )
        .await,
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 401"));
    assert_eq!(fake.opens.load(Ordering::SeqCst), 0);
    admit(&bridge, &launch).await;
    let (head, actual) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/request",
            &mc_headers("session", id),
            &bytes,
        )
        .await,
    )
    .await;
    assert!(head.contains("x-thalamus-mc-source: answer"));
    assert_eq!(actual, bytes);
    let (_, missing_root) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/request",
            &mc_headers("session", id).replace("x-thalamus-project-root: /relay-test\r\n", ""),
            &bytes,
        )
        .await,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&missing_root).unwrap(),
        serde_json::json!({"source":"relay","code":"relay_unavailable"})
    );
    assert_eq!(
        relay_session.diagnostics().snapshot()["last_failure"]["reason"],
        "root_header_missing"
    );
    let (_, refused) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/request",
            &mc_headers("session", id).replace("/relay-test", "/another-project"),
            &bytes,
        )
        .await,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&refused).unwrap(),
        serde_json::json!({"source":"relay","code":"relay_unavailable"})
    );
    assert_eq!(fake.opens.load(Ordering::SeqCst), 1);
    assert_eq!(fake.seen.lock().unwrap().len(), 1);
    assert_eq!(
        relay_session.diagnostics().snapshot()["last_failure"]["reason"],
        "root_mismatch"
    );
    let (head, actual) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/request",
            &mc_headers("session", id),
            &bytes,
        )
        .await,
    )
    .await;
    assert!(head.contains("x-thalamus-mc-source: module"));
    assert_eq!(actual, module);
    bridge.revoke(&launch);
    let (head, _) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/request",
            &mc_headers("session", id),
            &bytes,
        )
        .await,
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 401"));
}

#[tokio::test]
async fn http_disconnect_cancels_inflight_and_cancel_endpoint_returns_aborted() {
    let fake = Fake::new([Delivery::Hold, Delivery::Hold]);
    let bridge = crate::bridge::Bridge::start(Arc::new(crate::health::Health::default())).unwrap();
    let launch = bridge.launch().unwrap();
    launch.relay_scope(session(&fake.relay(GLOBAL_LIMIT), true));
    admit(&bridge, &launch).await;
    let id = "00000000-0000-4000-8000-000000000001";
    let socket = http_socket(
        &bridge.url,
        &launch.token,
        "/bridge/v2/mc/request",
        &mc_headers("session", id),
        b"{}",
    )
    .await;
    fake.received.notified().await;
    drop(socket);
    tokio::time::timeout(Duration::from_secs(1), fake.cancelled.notified())
        .await
        .expect("disconnect must cancel MC");
    let socket = http_socket(
        &bridge.url,
        &launch.token,
        "/bridge/v2/mc/request",
        &mc_headers("session", id),
        b"{}",
    )
    .await;
    fake.received.notified().await;
    let (_, accepted) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/cancel",
            &mc_headers("session", id),
            b"",
        )
        .await,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&accepted).unwrap()["accepted"],
        true
    );
    let (_, aborted) = http_reply(socket).await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&aborted).unwrap(),
        serde_json::json!({"source":"relay","code":"aborted"})
    );
    tokio::time::timeout(Duration::from_secs(1), fake.cancelled.notified())
        .await
        .unwrap();
}

#[cfg(unix)]
#[test]
fn relay_root_accepts_same_directory_alias_but_not_another_project() {
    let root = std::env::temp_dir().join(format!("mc-relay-root-{}", uuid::Uuid::new_v4()));
    let project = root.join("project");
    let alias = root.join("alias");
    let other = root.join("other");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::os::unix::fs::symlink(&project, &alias).unwrap();
    let relay = Relay::new(None, GLOBAL_LIMIT);
    let session = relay.session(None, project, "opencode".into());
    assert!(session.accepts_root(alias.to_str().unwrap()));
    assert!(!session.accepts_root(other.to_str().unwrap()));
    assert!(!session.accepts_root("project"));
    std::fs::remove_dir_all(root).unwrap();
}

struct RefusingProvider;
#[async_trait]
impl Provider for RefusingProvider {
    async fn open(
        &self,
        scope: &SessionScope,
        root: &std::path::Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        tokio::spawn(async move {
            let request = read_frame(&mut server).await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()["op"],
                "route.open"
            );
            let frame = Frame::build(FrameType::Error, Flags::new(false, Priority::Interactive, false), 0, 0, request.header.corr,
                br#"{"code":"scope_not_carrier","message":"PRIVATE_PAYLOAD /private/root secret-nonce"}"#.to_vec()).unwrap();
            write_frame(&mut server, &frame).await.unwrap();
        });
        subc::bind(
            client,
            subc::open_body(scope, root, harness, session, "secret-nonce"),
        )
        .await
    }
}

#[tokio::test]
async fn route_open_refusal_records_one_safe_warning_and_session_health_without_changing_wire() {
    let warnings = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = warnings.clone();
    let relay = Relay::new(Some(Arc::new(RefusingProvider)), GLOBAL_LIMIT);
    let mut session = session(&relay, true);
    Arc::get_mut(&mut session).unwrap().diagnostics =
        Arc::new(Diagnostics::with_warning(move |event| {
            sink.lock().unwrap().push(event)
        }));
    let health = Arc::new(crate::health::Health::default());
    health.mc_relay_for("caller", &session.diagnostics());
    let other = Diagnostics::default();
    let other = Arc::new(other);
    health.mc_relay_for("other", &other);
    let bridge = crate::bridge::Bridge::start(health.clone()).unwrap();
    let launch = bridge.launch().unwrap();
    launch.relay_scope(session);
    admit(&bridge, &launch).await;
    let (_, answer) = http_reply(
        http_socket(
            &bridge.url,
            &launch.token,
            "/bridge/v2/mc/request",
            &mc_headers("session", "00000000-0000-4000-8000-000000000001"),
            b"PRIVATE_REQUEST",
        )
        .await,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&answer).unwrap(),
        serde_json::json!({"source":"relay","code":"relay_unavailable"})
    );
    assert_eq!(
        *warnings.lock().unwrap(),
        vec![
            serde_json::json!({"level":"warn","reason":"route_open_refused","code":"scope_not_carrier"})
        ]
    );
    let report = health.report().2;
    let status = &report["components"]["mc_relay"]["sessions"]["caller"];
    assert_eq!(status["failure_count"], 1);
    assert_eq!(status["last_failure"]["reason"], "route_open_refused");
    assert_eq!(status["last_failure"]["upstream_code"], "scope_not_carrier");
    assert!(status["last_failure"]["timestamp_ms"].as_u64().unwrap() > 0);
    assert_eq!(
        report["components"]["mc_relay"]["sessions"]["other"]["failure_count"],
        0
    );
    assert!(!report.to_string().contains("PRIVATE"));
    assert!(!report.to_string().contains("secret-nonce"));
    health.session_closed("caller");
    assert!(health.report().2["components"]["mc_relay"]["sessions"]["caller"].is_null());
}

#[tokio::test]
async fn module_refusal_records_safe_code_once_and_keeps_original_bytes() {
    let original = br#"{ "code":"host_lane_scope_missing", "message":"PRIVATE_PAYLOAD secret-nonce /private/path" }"#.to_vec();
    let fake = Fake::new([Delivery::Module(original.clone())]);
    let warnings = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = warnings.clone();
    let mut session = session(&fake.relay(GLOBAL_LIMIT), true);
    Arc::get_mut(&mut session).unwrap().diagnostics =
        Arc::new(Diagnostics::with_warning(move |event| {
            sink.lock().unwrap().push(event)
        }));
    assert_eq!(
        call(&session, "one", vec![]).await,
        Ok(Reply::Module(original))
    );
    assert_eq!(
        *warnings.lock().unwrap(),
        vec![
            serde_json::json!({"level":"warn","reason":"module_error","code":"host_lane_scope_missing"})
        ]
    );
    assert_eq!(session.diagnostics().snapshot()["failure_count"], 1);
}

#[test]
fn diagnostic_warning_sanitizes_upstream_code_and_never_logs_the_message() {
    let warnings = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = warnings.clone();
    let diagnostics = Diagnostics::with_warning(move |event| sink.lock().unwrap().push(event));
    diagnostics.record(Failure::upstream(
        "route_open_refused",
        br#"{"code":"unsafe\nsecret/path","message":"PRIVATE_PAYLOAD"}"#,
    ));
    assert_eq!(
        *warnings.lock().unwrap(),
        vec![
            serde_json::json!({"level":"warn","reason":"route_open_refused","code":"invalid_upstream_code"})
        ]
    );
    assert!(!diagnostics.snapshot().to_string().contains("PRIVATE"));
}

// Each probe runs with a fresh global subscriber and a private, redirected data home.
#[cfg(unix)]
fn fleet_log_child(name: &str) -> Option<std::path::PathBuf> {
    if let Some(root) = std::env::var_os("CK_HARNESS_LOG_PROBE_ROOT") {
        return Some(root.into());
    }
    let root = std::env::temp_dir().join(format!("harness-logs-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).unwrap();
    let output = std::process::Command::new("sh")
        .args(["-c", "umask 002; exec \"$@\"", "--"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env("CK_HARNESS_LOG_PROBE_ROOT", &root)
        .env("XDG_DATA_HOME", &root)
        .env("HOME", &root)
        .env_remove("CK_LOG")
        .output()
        .unwrap();
    let _ = std::fs::remove_dir_all(root);
    assert!(
        output.status.success(),
        "logger probe {name} failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    None
}

#[cfg(unix)]
fn fleet_log_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let files: Vec<_> = std::fs::read_dir(root.join("cortexkit/thalamus-harness/logs"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(!files.is_empty(), "the logger must create a real segment");
    files
}

#[test]
#[cfg(unix)]
fn fleet_logs_are_owner_only_under_permissive_umask() {
    use std::os::unix::fs::PermissionsExt;
    let Some(root) =
        fleet_log_child("mc_relay::tests::fleet_logs_are_owner_only_under_permissive_umask")
    else {
        return;
    };
    let probe = root.join("umask-probe");
    std::fs::create_dir(&probe).unwrap();
    assert_eq!(
        std::fs::metadata(probe).unwrap().permissions().mode() & 0o777,
        0o775,
        "child must run under umask 002"
    );
    let dir = root.join("cortexkit/thalamus-harness/logs");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o775)).unwrap();
    let handle = crate::logging::install().expect("fleet logger installed");
    tracing::info!(target: "lifecycle", reason = "permission_probe", "logger permission probe");
    drop(handle);
    let directory_mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
    let files = fleet_log_files(&root);
    let file_modes: Vec<_> = files
        .iter()
        .map(|path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777)
        .collect();
    assert!(directory_mode == 0o700 && file_modes.iter().all(|mode| *mode == 0o600), "owner-only permissions required under umask 002: directory={directory_mode:o}, files={file_modes:?}");
    assert!(files.iter().any(|path| std::fs::read_to_string(path)
        .unwrap()
        .contains("permission_probe")));
}

#[tokio::test]
#[cfg(unix)]
async fn fleet_log_records_relay_failure_once() {
    let Some(root) = fleet_log_child("mc_relay::tests::fleet_log_records_relay_failure_once")
    else {
        return;
    };
    let handle = crate::logging::install().expect("fleet logger installed");
    let relay = Relay::new(Some(Arc::new(RefusingProvider)), GLOBAL_LIMIT);
    let session = session(&relay, true);
    assert_eq!(
        call(&session, "one", b"PRIVATE_REQUEST".to_vec()).await,
        Err(Code::RelayUnavailable)
    );
    drop(handle);
    let rendered: String = fleet_log_files(&root)
        .iter()
        .map(|path| std::fs::read_to_string(path).unwrap())
        .collect();
    let failures: Vec<_> = rendered
        .lines()
        .filter(|line| line.contains("route_open_refused"))
        .collect();
    assert_eq!(
        failures.len(),
        1,
        "one failure must produce one real log record: {rendered}"
    );
    assert!(failures[0].contains("thalamus-harness"), "{rendered}");
    assert!(failures[0].contains("scope_not_carrier"), "{rendered}");
}

#[tokio::test]
#[cfg(unix)]
async fn fleet_logs_exclude_planted_secrets() {
    let Some(root) = fleet_log_child("mc_relay::tests::fleet_logs_exclude_planted_secrets") else {
        return;
    };
    let handle = crate::logging::install().expect("fleet logger installed");
    let secret = "PLANTED-SECRET-password-token-prompt";
    let original =
        serde_json::to_vec(&serde_json::json!({"code":"host_lane_scope_missing","message":secret}))
            .unwrap();
    let fake = Fake::new([Delivery::Module(original.clone())]);
    let session = session(&fake.relay(GLOBAL_LIMIT), true);
    assert_eq!(
        call(&session, "secret-call", secret.as_bytes().to_vec()).await,
        Ok(Reply::Module(original))
    );
    let health = Arc::new(crate::health::Health::default());
    health.host(Some(secret.into()));
    health.storage(Some(secret.into()));
    health.outbox(Some(secret.into()));
    health.bridge(Some(secret.into()));
    health.observation(Some(secret.into()));
    health.magic_context_failure(secret);
    crate::logging::ui_failure(&thalamus_harness::mc_ui::UiError::relay(
        thalamus_harness::mc_ui::RelayCode::NotAdmitted,
        secret,
    ));
    crate::logging::ui_failure(&thalamus_harness::mc_ui::UiError {
        origin: thalamus_harness::mc_ui::ErrorOrigin::Module {
            code: secret.into(),
        },
        retryable: false,
        request_id: Some(secret.into()),
        command_id: Some(secret.into()),
        job_id: Some(secret.into()),
        message: secret.into(),
    });
    let bridge = crate::bridge::Bridge::start(health).unwrap();
    let launch = bridge.launch().unwrap();
    admit(&bridge, &launch).await;
    crate::logging::refusal(
        "management",
        &serde_json::json!({"ok":false,"error":{"session_moving":{"holder":secret}}}),
    );
    drop(handle);
    let rendered: String = fleet_log_files(&root)
        .iter()
        .map(|path| std::fs::read_to_string(path).unwrap())
        .collect();
    assert!(
        rendered.contains("module_error") && rendered.contains("host_lane_scope_missing"),
        "positive failure control: {rendered}"
    );
    for forbidden in [
        secret,
        launch.token.as_str(),
        "secret-nonce",
        "PRIVATE_REQUEST",
    ] {
        assert!(
            !rendered.contains(forbidden),
            "a secret reached a fleet log"
        );
    }
}
