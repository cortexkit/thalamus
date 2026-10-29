use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    BindIdentity, Flags, Frame, FrameType, Principal, Priority,
};
use thalamus_app_reader::{
    display::DisplayPartType,
    display_events::DisplayInput,
    source::{Anchor, Head, HistoryPage, ReadError, Row},
};
use tokio::{
    io::{AsyncWriteExt, DuplexStream},
    sync::{mpsc, watch},
};

#[derive(Default)]
struct FakeSource {
    reads: AtomicUsize,
    stalled: AtomicBool,
    head_started: tokio::sync::Notify,
    head_release: tokio::sync::Notify,
    changes: watch::Sender<u64>,
}

impl FakeSource {
    fn page(&self) -> HistoryPage {
        self.reads.fetch_add(1, Ordering::SeqCst);
        HistoryPage {
            rows: vec![Row {
                mid: "m1".into(),
                ordinal: Some(1),
                written_at: Some(42),
                display: json!({"role":"user", "text":"hello", "clientMessageId":"phone-1", "blockSummaries":[], "parts":[]}),
            }],
            history_version: Some(1),
            ..Default::default()
        }
    }
}

#[async_trait]
impl TranscriptSource for FakeSource {
    fn harness(&self) -> &'static str {
        "opencode"
    }
    async fn head(&self) -> Result<Head, ReadError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.stalled.load(Ordering::SeqCst) {
            self.head_started.notify_one();
            self.head_release.notified().await;
        }
        Ok(Head {
            first_ordinal: Some(1),
            history_version: Some(1),
            ..Default::default()
        })
    }
    async fn newest(&self, _: u32) -> Result<HistoryPage, ReadError> {
        Ok(self.page())
    }
    async fn older(&self, _: &Anchor, _: u32) -> Result<HistoryPage, ReadError> {
        Ok(self.page())
    }
    async fn newer(&self, _: &str, _: u32) -> Result<HistoryPage, ReadError> {
        Ok(HistoryPage {
            rows: vec![],
            ..self.page()
        })
    }
    async fn exact(&self, _: &Anchor) -> Result<Option<Row>, ReadError> {
        Ok(self.page().rows.pop())
    }
    fn changes(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
    fn activity(&self) -> Option<(&'static str, i64)> {
        Some(("idle", 42))
    }
}

#[derive(Default)]
struct FakeResolver {
    source: Arc<FakeSource>,
    resolutions: AtomicUsize,
}

#[async_trait]
impl SourceResolver for FakeResolver {
    async fn resolve(
        &self,
        session: &str,
        _: Option<&str>,
    ) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError> {
        self.resolutions.fetch_add(1, Ordering::SeqCst);
        Ok((session == "s").then(|| self.source.clone() as Arc<dyn TranscriptSource>))
    }
}

/// Serve one request on `method` through the module's own handler, as the device
/// route does, and return the body of the handler's first frame: a read's
/// `{"result":…}` reply or a watch's first notice.
pub(crate) async fn serve(app: &Arc<AppReader>, method: &str, params: &Value) -> Vec<u8> {
    serve_on_channel(app, method, params, 1).await
}

pub(crate) async fn serve_on_channel(
    app: &Arc<AppReader>,
    method: &str,
    params: &Value,
    channel: u16,
) -> Vec<u8> {
    let frame = serve_frame(app, method, params, channel, Duration::from_secs(5)).await;
    let expected = if method == TRANSCRIPT_WATCH {
        FrameType::StreamData
    } else {
        FrameType::Response
    };
    assert_eq!(
        frame.header.ty,
        expected,
        "{method}: {}",
        String::from_utf8_lossy(&frame.body)
    );
    frame.body
}

pub(crate) async fn serve_frame(
    app: &Arc<AppReader>,
    method: &str,
    params: &Value,
    channel: u16,
    response_timeout: Duration,
) -> Frame {
    let request = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        channel,
        1,
        1,
        json!({"method":method, "params":params})
            .to_string()
            .into_bytes(),
    )
    .unwrap();
    let binding = (
        Some(Principal::Reserved {
            module_id: "callosum".into(),
        }),
        RouteTarget::ManagementSurface {
            module_id: crate::MODULE_ID.into(),
        },
        None,
        Some(BindIdentity::new(
            "/workspace/device",
            "phone:test",
            "caller",
        )),
        None,
    );
    let (tx, mut rx) = mpsc::channel(16);
    let mut connection = Connection::new(app.clone());
    connection
        .dispatch(
            request,
            Some(binding),
            method.into(),
            params.clone(),
            None,
            &tx,
        )
        .await
        .unwrap();
    let frame = tokio::time::timeout(response_timeout, rx.recv())
        .await
        .unwrap()
        .unwrap();
    connection.end_route(channel, 1);
    while connection.jobs.join_next().await.is_some() {}
    while connection.reads.join_next().await.is_some() {}
    frame
}

#[tokio::test(start_paused = true)]
async fn reader_capture_survives_reads_started_before_collector_installation() {
    // Other tests may install logging before this request starts. A separate
    // process preserves the order: start without logging, then install capture.
    const CHILD: &str = "THALAMUS_READER_CAPTURE_STARTUP_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "app_reader::tests::reader_capture_survives_reads_started_before_collector_installation",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "isolated reader capture failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let resolver = Arc::new(FakeResolver::default());
    resolver.source.stalled.store(true, Ordering::SeqCst);
    let app = Arc::new(AppReader::new(resolver.clone()));
    let old_app = app.clone();
    let started_before_capture = tokio::spawn(async move {
        serve(
            &old_app,
            TRANSCRIPT_PAGE,
            &json!({"session":"s", "limit":1}),
        )
        .await
    });
    tokio::time::timeout(
        Duration::from_secs(1),
        resolver.source.head_started.notified(),
    )
    .await
    .unwrap();

    let (log, _capture) = super::observe::tests::capture();
    resolver.source.stalled.store(false, Ordering::SeqCst);
    resolver.source.head_release.notify_one();
    started_before_capture.await.unwrap();
    serve(&app, TRANSCRIPT_PAGE, &json!({"session":"s", "limit":1})).await;
    let text = log.text();
    assert_eq!(
        text.matches("app reader request finished").count(),
        2,
        "{text}"
    );
}

/// A runner session behind the app send: a worker's (when `worker` is set), whose
/// plan grants only steers, or a head's. A held steer expires once `expired` is set.
#[derive(Default)]
struct FakeSends {
    opened: AtomicUsize,
    calls: AtomicUsize,
    worker: AtomicBool,
    expired: AtomicBool,
}

struct FakeSendTarget(Arc<FakeSends>, resolve::SessionRef);

#[async_trait]
impl send::SendTarget for FakeSendTarget {
    fn reference(&self) -> &resolve::SessionRef {
        &self.1
    }
    async fn call(&self, method: &'static str, params: Value) -> Result<Value, send::RunnerError> {
        self.0.calls.fetch_add(1, Ordering::SeqCst);
        if method == "session.head" {
            return Ok(json!({"last_run_state": {"run_id": "r1", "state": "active"}}));
        }
        if method == "role.describe" {
            return Ok(serde_json::to_value(
                cortexkit_role_llm_runner::describe::RoleDescribe::default(),
            )
            .unwrap());
        }
        let starts = params["delivery"]
            .as_array()
            .is_some_and(|modes| modes.contains(&json!("idle_start")));
        if self.0.worker.load(Ordering::SeqCst) && starts {
            return Err(send::RunnerError::Refused {
                code: "invalid_params".into(),
                message: "the session's plan does not let module thalamus-harness start runs"
                    .into(),
                detail: Some(json!({"field": "delivery"})),
            });
        }
        if self.0.expired.load(Ordering::SeqCst) {
            return Ok(json!({"state": "expired"}));
        }
        Ok(if starts {
            json!({"state": "active", "run_id": "r1"})
        } else {
            json!({"state": "pending", "submission_id": "sub-1"})
        })
    }
}

struct SharedSends(Arc<FakeSends>);

#[async_trait]
impl send::SendTargets for SharedSends {
    async fn open(
        &self,
        session: &str,
        _: Option<&str>,
    ) -> Result<Arc<dyn send::SendTarget>, ReadError> {
        self.0.opened.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(FakeSendTarget(
            self.0.clone(),
            resolve::SessionRef {
                runner: "broca".into(),
                session: session.into(),
            },
        )))
    }
}

fn binding(harness: &str) -> RouteBinding {
    (
        Some(Principal::Reserved {
            module_id: "callosum".into(),
        }),
        RouteTarget::ManagementSurface {
            module_id: crate::MODULE_ID.into(),
        },
        None,
        Some(BindIdentity::new("/project", harness, "caller")),
        None,
    )
}

fn frame(ty: FrameType, channel: u16, epoch: u32, corr: u64, body: Value) -> Frame {
    Frame::build_with_version(
        subc_protocol::PROTOCOL_VERSION,
        ty,
        Flags::new(false, Priority::Passive, false),
        channel,
        epoch,
        corr,
        if matches!(ty, FrameType::Goodbye | FrameType::Cancel | FrameType::Ping) {
            vec![]
        } else {
            serde_json::to_vec(&body).unwrap()
        },
    )
    .unwrap()
}

struct Harness {
    input: DuplexStream,
    output: mpsc::Receiver<Frame>,
    task: tokio::task::JoinHandle<Result<(), crate::Error>>,
    app: Arc<AppReader>,
    resolver: Arc<FakeResolver>,
    sends: Arc<FakeSends>,
}

impl Harness {
    fn new() -> Self {
        let resolver = Arc::new(FakeResolver::default());
        let sends = Arc::new(FakeSends::default());
        let sender = send::Sender::new(Arc::new(SharedSends(sends.clone())), None);
        let app = Arc::new(AppReader::with_sender(resolver.clone(), Arc::new(sender)));
        let (input, mut reader) = tokio::io::duplex(1024 * 1024);
        let (tx, output) = mpsc::channel(256);
        let serving = app.clone();
        let task = tokio::spawn(async move {
            crate::wire::serve_with_app_reader(&mut reader, &tx, Arc::default(), serving).await
        });
        Self {
            input,
            output,
            task,
            app,
            resolver,
            sends,
        }
    }

    async fn send(&mut self, frame: Frame) {
        subc_transport::write_frame(&mut self.input, &frame)
            .await
            .unwrap();
    }
    async fn next(&mut self) -> Frame {
        self.next_within(3).await
    }
    async fn next_within(&mut self, seconds: u64) -> Frame {
        tokio::time::timeout(std::time::Duration::from_secs(seconds), self.output.recv())
            .await
            .expect("the frame loop must reply or end the stream")
            .expect("egress remains open")
    }
    async fn bind(&mut self, channel: u16, epoch: u32, binding: RouteBinding) {
        let mut body = json!({"op":"route.bind", "route_channel":channel,
            "epoch":epoch, "principal":binding.0, "target":binding.1, "scope":binding.2, "identity":binding.3});
        if let Some(operator_app) = binding.4 {
            body["operator_app"] = serde_json::to_value(operator_app).unwrap();
        }
        self.send(frame(FrameType::Request, 0, 0, 9000, body)).await;
        let ack = self.next().await;
        assert_eq!(
            ack.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&ack.body)
        );
        assert_eq!(ack.header.corr, 9000);
    }
    async fn request(&mut self, method: &str, corr: u64, params: Value) {
        self.send(frame(
            FrameType::Request,
            7,
            1,
            corr,
            json!({"method": method,"params":params}),
        ))
        .await;
    }
    async fn barrier(&mut self) {
        self.send(frame(FrameType::Ping, 0, 0, 9999, Value::Null))
            .await;
        assert_eq!(self.next().await.header.ty, FrameType::Pong);
    }
    async fn finish(mut self) {
        self.send(frame(FrameType::Goodbye, 0, 0, 0, Value::Null))
            .await;
        self.task.await.unwrap().unwrap();
        assert_eq!(self.app.watches.open_count(), 0);
    }
}

fn params(method: &str, session: &str) -> Value {
    if method == SEND {
        json!({"session":session, "text":"hello", "clientMessageId":"m1"})
    } else if method == TRANSCRIPT_WATCH {
        json!({"session":session,"claim":{"heldFloorMessageId":"m1","sinceMessageId":"m1","heldVersion":"history:1"}})
    } else {
        json!({"session":session})
    }
}

fn body(frame: &Frame) -> Value {
    serde_json::from_slice(&frame.body).unwrap()
}

#[derive(Default)]
struct FailingConsumerConnect(AtomicUsize);

#[async_trait]
impl broca::SourceConnector for FailingConsumerConnect {
    async fn connect(&self) -> Result<Arc<broca::BrocaSources>, ReadError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(ReadError::new(
            "provider_unavailable",
            "injected daemon consumer connect failure",
        ))
    }
}

#[tokio::test]
async fn startup_serves_health_when_app_consumer_connect_fails_and_reads_retry() {
    let connector = Arc::new(FailingConsumerConnect::default());
    let resolver = Arc::new(broca::LazyBrocaSources::new(connector.clone()));
    let (mut input, mut reader) = tokio::io::duplex(64 * 1024);
    let (tx, mut output) = mpsc::channel(16);
    let health = Arc::new(crate::health::Health::default());
    health.connected(true);
    let task = tokio::spawn(async move {
        crate::wire::serve_with_lazy_app_reader(&mut reader, &tx, health, resolver).await
    });
    async fn next(output: &mut mpsc::Receiver<Frame>) -> Frame {
        tokio::time::timeout(std::time::Duration::from_secs(3), output.recv())
            .await
            .expect("optional reader connectivity cannot stall serving")
            .expect("optional reader connectivity cannot stop the module")
    }
    subc_transport::write_frame(
        &mut input,
        &frame(FrameType::Request, 0, 0, 1, json!({"op":"health.check"})),
    )
    .await
    .unwrap();
    let initial = next(&mut output).await;
    assert_eq!(initial.header.ty, FrameType::Response);
    assert_eq!(initial.header.corr, 1);
    assert!(body(&initial)["status"].is_string());
    assert_eq!(connector.0.load(Ordering::SeqCst), 0);
    let binding = binding("fed-phone:test");
    subc_transport::write_frame(&mut input, &frame(FrameType::Request, 0, 0, 2, json!({"op":"route.bind", "route_channel":7,
        "epoch":1, "principal":binding.0, "target":binding.1, "scope":binding.2, "identity":binding.3}))).await.unwrap();
    assert_eq!(next(&mut output).await.header.ty, FrameType::Response);
    for corr in [3, 4] {
        subc_transport::write_frame(&mut input, &frame(FrameType::Request, 7, 1, corr,
            json!({"method":TRANSCRIPT_PAGE, "params":{"session":"alfonso:s1", "harness":"broca"}}))).await.unwrap();
        let refused = next(&mut output).await;
        assert_eq!(refused.header.ty, FrameType::Error);
        assert_eq!(refused.header.corr, corr);
        assert_eq!(body(&refused)["code"], "provider_unavailable");
    }
    assert_eq!(connector.0.load(Ordering::SeqCst), 2);
    subc_transport::write_frame(
        &mut input,
        &frame(FrameType::Request, 0, 0, 5, json!({"op":"health.check"})),
    )
    .await
    .unwrap();
    let after = next(&mut output).await;
    assert_eq!(after.header.ty, FrameType::Response);
    assert_eq!(after.header.corr, 5);
    assert_eq!(body(&after)["status"], body(&initial)["status"]);
    assert_eq!(connector.0.load(Ordering::SeqCst), 2);
    subc_transport::write_frame(&mut input, &frame(FrameType::Goodbye, 0, 0, 0, Value::Null))
        .await
        .unwrap();
    task.await.unwrap().unwrap();
}

#[test]
fn the_manifest_declares_every_watch_as_a_subscribable_stream() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    let surface = manifest["provides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["role"] == "management_surface")
        .expect("management surface");
    assert_eq!(
        surface["concurrency"],
        serde_json::to_value(Concurrency::ModuleManaged).unwrap()
    );
    for name in METHODS {
        let op = surface["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["name"] == name)
            .unwrap();
        assert_eq!(op["kind"], "query");
    }
    assert_eq!(manifest["operation_delivery"][TRANSCRIPT_WATCH], "watch");
    assert_eq!(manifest["operation_delivery"][DISPLAY_WATCH], "watch");
    assert!(manifest["operation_delivery"][TRANSCRIPT_PAGE].is_null());
    assert!(manifest["operation_delivery"][DISPLAY_READ].is_null());
    assert!(manifest["operation_delivery"][DETAILS].is_null());
}

#[test]
fn the_manifest_requests_operator_app_route_stamps() {
    for declare_agent_data in [false, true] {
        let manifest =
            serde_json::to_value(crate::wire::manifest_declaring(None, declare_agent_data))
                .unwrap();
        assert!(manifest["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .contains(&json!("operator-app/v1")));
    }
}

fn desktop_binding() -> RouteBinding {
    let mut b = binding("desktop");
    b.0 = Some(Principal::Unverified);
    b.4 = Some(subc_protocol::peer::OperatorApp::new(
        "alfonso-desktop",
        123,
    ));
    b
}

#[test]
fn verified_desktop_admits_each_of_the_five_reads_as_operator() {
    let b = desktop_binding();
    for method in [
        "session.transcript_page",
        "session.transcript_watch",
        "session.display_read",
        "session.display_watch",
        "session.details",
    ] {
        assert_eq!(
            admit(Some(&b), method).unwrap(),
            Caller::Operator,
            "{method}"
        );
    }
}

/// The stamp alone admits only reads: a stamped route whose principal earns no admission
/// of its own is refused everything else.
fn assert_desktop_refuses(method: &str) {
    let b = desktop_binding();
    let refusal = admit(Some(&b), method).unwrap_err();
    assert_eq!(refusal.code, "carrier_op_not_permitted", "{method}");
    assert_eq!(
        refusal.message,
        format!(
            "principal {:?} is not permitted to call {method}",
            b.0.as_ref()
        )
    );
}

/// While direct callers are admitted for development, the stamp changes nothing for a
/// desktop that connects directly: its sends, Stop and uploads keep the development
/// admission they have today.
#[test]
fn the_stamp_keeps_the_development_admission_of_a_direct_desktop() {
    let mut b = desktop_binding();
    b.0 = Some(Principal::Direct);
    for method in [SEND, STOP].into_iter().chain(uploads::METHODS) {
        assert_eq!(
            admit(Some(&b), method).unwrap(),
            Caller::Device {
                class: "direct".into(),
                fingerprint: DEVELOPMENT_DIRECT_FINGERPRINT.into(),
            },
            "{method}"
        );
    }
}

#[test]
fn verified_desktop_refuses_send() {
    assert_desktop_refuses("session.enqueue_user_message");
}

#[test]
fn verified_desktop_refuses_stop() {
    assert_desktop_refuses("session.stop");
}

#[test]
fn verified_desktop_refuses_each_upload_operation() {
    for method in [
        "upload.begin",
        "upload.chunk",
        "upload.finish",
        "upload.abort",
        "upload.status",
    ] {
        assert_desktop_refuses(method);
    }
}

#[test]
fn verified_desktop_refuses_unknown_operations() {
    assert_desktop_refuses("session.future_read");
}

#[test]
fn another_operator_app_keeps_existing_admission_rules() {
    let mut b = desktop_binding();
    b.4 = Some(subc_protocol::peer::OperatorApp::new("another-app", 123));
    for method in METHODS
        .into_iter()
        .chain([SEND, STOP])
        .chain(uploads::METHODS)
    {
        assert_eq!(
            admit(Some(&b), method).unwrap_err().code,
            "carrier_op_not_permitted"
        );
        b.0 = Some(Principal::Direct);
        assert_eq!(
            admit(Some(&b), method).unwrap(),
            Caller::Device {
                class: "direct".into(),
                fingerprint: DEVELOPMENT_DIRECT_FINGERPRINT.into(),
            }
        );
        b.0 = Some(Principal::Unverified);
    }
}

#[test]
fn an_absent_operator_app_keeps_existing_admission_rules() {
    let mut b = desktop_binding();
    b.4 = None;
    for method in METHODS
        .into_iter()
        .chain([SEND, STOP])
        .chain(uploads::METHODS)
    {
        assert_eq!(
            admit(Some(&b), method).unwrap_err().code,
            "carrier_op_not_permitted"
        );
        b.0 = Some(Principal::Direct);
        assert_eq!(
            admit(Some(&b), method).unwrap(),
            Caller::Device {
                class: "direct".into(),
                fingerprint: DEVELOPMENT_DIRECT_FINGERPRINT.into(),
            }
        );
        b.0 = Some(Principal::Unverified);
    }
}

#[test]
fn verified_desktop_is_admitted_only_on_our_management_surface() {
    let mut b = desktop_binding();
    for target in [
        RouteTarget::ManagementSurface {
            module_id: "other".into(),
        },
        RouteTarget::InternalService {
            module_id: crate::MODULE_ID.into(),
            service_id: "other".into(),
        },
    ] {
        b.1 = target;
        for method in METHODS {
            assert_eq!(
                admit(Some(&b), method).unwrap_err().code,
                "carrier_op_not_permitted"
            );
        }
    }
}

#[tokio::test]
async fn operator_app_route_bind_stamp_reaches_app_reader_admission() {
    for method in METHODS
        .into_iter()
        .chain([SEND, STOP])
        .chain(uploads::METHODS)
    {
        let mut h = Harness::new();
        h.app.display.ingest("s", DisplayInput::TurnEnd);
        h.app.display.ingest("s", DisplayInput::Reset);
        h.bind(7, 1, desktop_binding()).await;
        h.request(method, 1, params(method, "s")).await;
        let reply = h.next().await;
        if METHODS.contains(&method) {
            assert_eq!(
                reply.header.ty,
                if method.ends_with("watch") {
                    FrameType::StreamData
                } else {
                    FrameType::Response
                },
                "{method}: {}",
                body(&reply)
            );
        } else {
            assert_eq!(reply.header.ty, FrameType::Error, "{method}");
            assert_eq!(body(&reply)["code"], "carrier_op_not_permitted", "{method}");
            assert_eq!(h.resolver.resolutions.load(Ordering::SeqCst), 0);
            assert_eq!(h.sends.opened.load(Ordering::SeqCst), 0);
        }
        h.finish().await;
    }
}

#[tokio::test]
async fn rebind_without_operator_app_does_not_retain_desktop_admission() {
    let mut h = Harness::new();
    h.bind(7, 1, desktop_binding()).await;
    let mut unstamped = desktop_binding();
    unstamped.4 = None;
    h.bind(7, 2, unstamped).await;
    h.send(frame(
        FrameType::Request,
        7,
        2,
        1,
        json!({"method": TRANSCRIPT_PAGE, "params": params(TRANSCRIPT_PAGE, "s")}),
    ))
    .await;
    let reply = h.next().await;
    assert_eq!(reply.header.ty, FrameType::Error);
    assert_eq!(body(&reply)["code"], "carrier_op_not_permitted");
    assert_eq!(h.resolver.resolutions.load(Ordering::SeqCst), 0);
    h.finish().await;
}

#[tokio::test]
async fn app_reads_admit_unscoped_callosum_routes_and_development_direct_callers() {
    let mut cases = vec![];
    for label in [
        "operator",
        "fed-phone:fp",
        "fed-sim:fp",
        "fed-desktop:fp",
        "fed-future-device:fp",
    ] {
        cases.push((label, binding(label), true));
    }
    // A plain local direct caller is admitted while apps are in development.
    let mut direct = binding("fed-phone:spoofed");
    direct.0 = Some(Principal::Direct);
    cases.push(("direct", direct, true));
    let mut unverified = binding("fed-phone:spoofed");
    unverified.0 = Some(Principal::Unverified);
    cases.push(("unverified", unverified, false));
    let mut absent = binding("fed-sim:spoofed");
    absent.0 = None;
    cases.push(("unattested", absent, false));
    for module in ["prefrontal-core", "thalamus-harness", "other"] {
        let mut b = binding("fed-phone:spoofed");
        b.0 = Some(Principal::Reserved {
            module_id: module.into(),
        });
        cases.push((module, b, false));
    }
    let mut scoped = binding("fed-phone:fp");
    scoped.2 = Some(ScopeStamp::new(
        Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        "scope",
        1,
        ScopeKind::Worker,
    ));
    cases.push(("scoped", scoped, false));
    let mut wrong = binding("operator");
    wrong.1 = RouteTarget::ManagementSurface {
        module_id: "other".into(),
    };
    cases.push(("wrong module", wrong, false));
    let mut service = binding("operator");
    service.1 = RouteTarget::InternalService {
        module_id: crate::MODULE_ID.into(),
        service_id: "other".into(),
    };
    cases.push(("wrong surface", service, false));
    for (label, b, allowed) in cases {
        for method in METHODS.into_iter().chain([SEND]) {
            let mut h = Harness::new();
            h.app.display.ingest("s", DisplayInput::TurnEnd);
            h.app.display.ingest("s", DisplayInput::Reset);
            h.bind(7, 1, b.clone()).await;
            h.request(method, 1, params(method, "s")).await;
            let reply = h.next().await;
            if allowed {
                assert_eq!(
                    reply.header.ty,
                    if method.ends_with("watch") {
                        FrameType::StreamData
                    } else {
                        FrameType::Response
                    },
                    "{label} {method}: {}",
                    body(&reply)
                );
                if method.starts_with("session.transcript") || method == DETAILS {
                    assert!(h.resolver.source.reads.load(Ordering::SeqCst) > 0);
                }
                if method == SEND {
                    assert_eq!(body(&reply)["result"]["ok"], true, "{label}");
                    assert_eq!(h.sends.calls.load(Ordering::SeqCst), 3, "{label}");
                }
            } else {
                assert_eq!(reply.header.ty, FrameType::Error, "{label} {method}");
                assert_eq!(
                    body(&reply)["code"],
                    "carrier_op_not_permitted",
                    "{label} {method}"
                );
                assert_eq!(h.resolver.resolutions.load(Ordering::SeqCst), 0);
                assert_eq!(h.resolver.source.reads.load(Ordering::SeqCst), 0);
                // A refused send reaches neither the session lookup nor a runner.
                assert_eq!(h.sends.opened.load(Ordering::SeqCst), 0, "{label}");
                assert_eq!(h.sends.calls.load(Ordering::SeqCst), 0, "{label}");
            }
            h.finish().await;
        }
    }
}

#[tokio::test]
async fn refused_callers_cannot_probe_session_existence_or_request_validity() {
    for method in METHODS.into_iter().chain([SEND]) {
        let mut h = Harness::new();
        let mut b = binding("fed-phone:spoofed");
        b.0 = Some(Principal::Unverified);
        h.bind(7, 1, b).await;
        let mut refusals = vec![];
        for params in [
            params(method, "s"),
            params(method, "missing"),
            json!({"session":42,"principal":"callosum"}),
            Value::Null,
        ] {
            h.request(method, 1, params).await;
            let reply = h.next().await;
            assert_eq!(reply.header.ty, FrameType::Error);
            refusals.push(body(&reply));
        }
        assert!(refusals.iter().all(|reply| reply == &refusals[0]));
        assert_eq!(refusals[0]["code"], "carrier_op_not_permitted");
        assert_eq!(h.resolver.resolutions.load(Ordering::SeqCst), 0);
        assert_eq!(h.resolver.source.reads.load(Ordering::SeqCst), 0);
        assert_eq!(h.app.watches.open_count(), 0);
        assert_eq!(h.sends.opened.load(Ordering::SeqCst), 0);
        assert_eq!(h.sends.calls.load(Ordering::SeqCst), 0);
        h.finish().await;
    }
}

#[test]
fn a_development_direct_caller_is_a_device_only_on_this_modules_surface() {
    let mut direct = binding("anything");
    direct.0 = Some(Principal::Direct);
    // Uploads accept it: its fingerprint is the shared development one.
    assert_eq!(
        crate::app_reader::admit(Some(&direct), "upload.begin").unwrap(),
        crate::app_reader::Caller::Device {
            class: "direct".into(),
            fingerprint: crate::app_reader::DEVELOPMENT_DIRECT_FINGERPRINT.into(),
        }
    );
    let mut elsewhere = direct.clone();
    elsewhere.1 = RouteTarget::ManagementSurface {
        module_id: "other".into(),
    };
    assert_eq!(
        crate::app_reader::admit(Some(&elsewhere), "upload.begin")
            .unwrap_err()
            .code,
        "carrier_op_not_permitted"
    );
}

#[test]
fn the_send_is_advertised_as_a_mutation_beside_the_reads() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    let surface = manifest["provides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["role"] == "management_surface")
        .unwrap();
    let send = surface["operations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["name"] == SEND)
        .expect("the send is advertised");
    assert_eq!(send["kind"], "mutate");
    assert!(manifest["operation_delivery"][SEND].is_null());
}

/// A worker steer no run takes expires, and the app's transcript watch on that
/// session carries the late outcome as its own notice.
#[tokio::test(start_paused = true)]
async fn an_expired_worker_steer_is_reported_on_the_sessions_transcript_watch() {
    let mut h = Harness::new();
    h.sends.worker.store(true, Ordering::SeqCst);
    h.bind(7, 1, binding("fed-phone:fp")).await;
    h.request(TRANSCRIPT_WATCH, 1, params(TRANSCRIPT_WATCH, "s"))
        .await;
    assert_eq!(h.next().await.header.ty, FrameType::StreamData);
    h.request(SEND, 2, params(SEND, "s")).await;
    let receipt = h.next().await;
    assert_eq!(receipt.header.ty, FrameType::Response);
    assert_eq!(body(&receipt)["result"]["ok"], true);
    h.barrier().await;
    h.sends.expired.store(true, Ordering::SeqCst);
    // Wake the follow of the fake's expired steer without paying its real interval.
    tokio::time::advance(Duration::from_secs(60)).await;
    let mut notice = None;
    for _ in 0..4 {
        let frame = h.next_within(15).await;
        if frame.header.corr == 1 && body(&frame).get("sendOutcome").is_some() {
            notice = Some(body(&frame));
            break;
        }
    }
    let notice = notice.expect("the late outcome reaches the watch");
    assert_eq!(notice["sendOutcome"]["code"], "steer_expired");
    assert_eq!(notice["sendOutcome"]["clientMessageId"], "m1");
    assert_eq!(notice["sendOutcome"]["session"], "s");
    assert_eq!(notice["sendOutcome"]["terminal"], true);
    h.finish().await;
}

#[tokio::test]
async fn the_thirty_third_watch_is_refused_and_slots_free_when_watches_end() {
    let mut h = Harness::new();
    h.bind(7, 1, binding("fed-phone:fp")).await;
    for corr in 1..=32 {
        h.request(DISPLAY_WATCH, corr, params(DISPLAY_WATCH, "s"))
            .await;
    }
    h.barrier().await;
    assert_eq!(h.app.watches.open_count(), 32);
    h.request(DISPLAY_WATCH, 33, params(DISPLAY_WATCH, "s"))
        .await;
    let refusal = h.next().await;
    assert_eq!(refusal.header.ty, FrameType::Error);
    assert_eq!(body(&refusal)["code"], "watch_capacity");
    h.send(frame(FrameType::Cancel, 7, 1, 1, Value::Null)).await;
    let ended = h.next().await;
    assert_eq!(ended.header.ty, FrameType::StreamEnd);
    assert_eq!(ended.header.corr, 1);
    h.request(DISPLAY_WATCH, 34, params(DISPLAY_WATCH, "s"))
        .await;
    h.barrier().await;
    assert_eq!(h.app.watches.open_count(), 32);
    h.finish().await;
}

async fn open_both(h: &mut Harness) {
    h.bind(7, 1, binding("fed-sim:fp")).await;
    h.request(TRANSCRIPT_WATCH, 1, params(TRANSCRIPT_WATCH, "s"))
        .await;
    assert_eq!(h.next().await.header.ty, FrameType::StreamData);
    h.request(DISPLAY_WATCH, 2, params(DISPLAY_WATCH, "s"))
        .await;
    h.barrier().await;
    assert_eq!(h.app.watches.open_count(), 2);
}

async fn ends(h: &mut Harness) {
    let mut corrs = vec![];
    for _ in 0..2 {
        let reply = h.next().await;
        assert_eq!(reply.header.ty, FrameType::StreamEnd);
        assert!(reply.body.is_empty());
        corrs.push(reply.header.corr);
    }
    corrs.sort();
    assert_eq!(corrs, [1, 2]);
}

#[tokio::test]
async fn cancel_ends_only_the_matching_watch() {
    let mut h = Harness::new();
    open_both(&mut h).await;
    h.send(frame(FrameType::Cancel, 7, 9, 1, Value::Null)).await;
    h.barrier().await;
    assert_eq!(h.app.watches.open_count(), 2);
    for corr in [1, 2] {
        h.send(frame(FrameType::Cancel, 7, 1, corr, Value::Null))
            .await;
        let ended = h.next().await;
        assert_eq!(ended.header.ty, FrameType::StreamEnd);
        assert_eq!(ended.header.corr, corr);
    }
    h.finish().await;
}

#[tokio::test]
async fn a_goodbye_on_the_route_ends_its_watches() {
    let mut h = Harness::new();
    open_both(&mut h).await;
    h.send(frame(FrameType::Goodbye, 7, 1, 0, Value::Null))
        .await;
    ends(&mut h).await;
    h.request(DISPLAY_READ, 3, params(DISPLAY_READ, "s")).await;
    assert_eq!(body(&h.next().await)["code"], "unknown_channel");
    h.finish().await;
}

#[tokio::test]
async fn a_rebind_of_the_channel_ends_the_old_watches() {
    let mut h = Harness::new();
    open_both(&mut h).await;
    h.send(frame(FrameType::Request, 0, 0, 9000, json!({"op":"route.bind","route_channel":7,"epoch":2,
        "principal":binding("operator").0,"target":binding("operator").1,"identity":binding("operator").3}))).await;
    let mut corrs = vec![];
    for _ in 0..3 {
        let reply = h.next().await;
        if reply.header.channel == 0 {
            assert_eq!(reply.header.ty, FrameType::Response);
        } else {
            assert_eq!(reply.header.ty, FrameType::StreamEnd);
            corrs.push(reply.header.corr);
        }
    }
    corrs.sort();
    assert_eq!(corrs, [1, 2]);
    h.request(DISPLAY_READ, 3, params(DISPLAY_READ, "s")).await;
    assert_eq!(body(&h.next().await)["code"], "stale_route_epoch");
    h.send(frame(
        FrameType::Request,
        7,
        2,
        4,
        json!({"method":DISPLAY_READ,"params":{"session":"s"}}),
    ))
    .await;
    assert_eq!(h.next().await.header.ty, FrameType::Response);
    h.finish().await;
}

#[tokio::test]
async fn route_closing_stops_admission_and_route_closed_ends_watches() {
    let mut h = Harness::new();
    open_both(&mut h).await;
    h.send(frame(
        FrameType::Push,
        0,
        0,
        0,
        json!({"op":"route.closing","channels":[7]}),
    ))
    .await;
    h.request(DISPLAY_READ, 3, params(DISPLAY_READ, "s")).await;
    assert_eq!(body(&h.next().await)["code"], "route_closing");
    assert_eq!(h.app.watches.open_count(), 2);
    h.app.display.ingest("s", DisplayInput::Reset);
    assert_eq!(h.next().await.header.ty, FrameType::StreamData);
    h.send(frame(
        FrameType::Push,
        0,
        0,
        0,
        json!({"op":"route.closed","channels":[7],"terminal":true}),
    ))
    .await;
    ends(&mut h).await;
    h.finish().await;
}

#[tokio::test]
async fn route_closed_without_closing_is_terminal() {
    let mut h = Harness::new();
    open_both(&mut h).await;
    h.send(frame(
        FrameType::Push,
        0,
        0,
        0,
        json!({"op":"route.closed","channels":[7]}),
    ))
    .await;
    ends(&mut h).await;
    h.finish().await;
}

#[tokio::test]
async fn module_shutdown_ends_every_open_watch_with_stream_end() {
    let mut h = Harness::new();
    open_both(&mut h).await;
    h.send(frame(FrameType::Goodbye, 0, 0, 0, Value::Null))
        .await;
    ends(&mut h).await;
    h.task.await.unwrap().unwrap();
    assert_eq!(h.app.watches.open_count(), 0);
}

#[tokio::test]
async fn connection_loss_ends_every_watch() {
    let mut h = Harness::new();
    open_both(&mut h).await;
    h.input.shutdown().await.unwrap();
    ends(&mut h).await;
    h.task.await.unwrap().unwrap();
    assert_eq!(h.app.watches.open_count(), 0);
}

#[tokio::test]
async fn cancel_interrupts_a_stalled_transcript_source_read() {
    let mut h = Harness::new();
    h.resolver.source.stalled.store(true, Ordering::SeqCst);
    h.bind(7, 1, binding("operator")).await;
    h.request(TRANSCRIPT_WATCH, 1, params(TRANSCRIPT_WATCH, "s"))
        .await;
    h.barrier().await;
    h.send(frame(FrameType::Cancel, 7, 1, 1, Value::Null)).await;
    assert_eq!(h.next().await.header.ty, FrameType::StreamEnd);
    h.finish().await;
}

#[tokio::test]
async fn display_watchers_share_one_live_projection_and_reads_do_not_create_it() {
    let mut h = Harness::new();
    h.bind(7, 1, binding("operator")).await;
    h.request(DISPLAY_READ, 9, params(DISPLAY_READ, "s")).await;
    assert_eq!(
        body(&h.next().await),
        json!({"result":{"absent":"no_ring_attached"}})
    );
    assert!(h.app.display.projection("s").is_none());
    for corr in [1, 2] {
        h.request(DISPLAY_WATCH, corr, params(DISPLAY_WATCH, "s"))
            .await;
    }
    h.barrier().await;
    assert!(h.app.display.projection("s").is_none());
    let a = h.app.display.attach("s");
    let b = h.app.display.attach("s");
    assert!(Arc::ptr_eq(&a, &b));
    h.app.display.ingest(
        "s",
        DisplayInput::Delta {
            mid: "m1".into(),
            text: "hello".into(),
            part_type: DisplayPartType::Text,
        },
    );
    let first = h.next().await;
    let second = h.next().await;
    assert_eq!(first.header.ty, FrameType::StreamData);
    assert_ne!(first.header.corr, second.header.corr);
    assert_eq!(body(&first), body(&second));
    assert_eq!(body(&first)["frame"]["chunk"], "hello");
    h.request(DISPLAY_READ, 9, params(DISPLAY_READ, "s")).await;
    assert_eq!(body(&h.next().await)["result"], body(&first));
    h.finish().await;
}

#[tokio::test(start_paused = true)]
async fn display_hub_reset_discards_pending_text_and_its_stale_timer() {
    let hub = Arc::new(display_hub::DisplayHub::default());
    let mut changes = hub.changes("s");
    let projection = hub.attach("s");
    assert!(changes.has_changed().unwrap());
    changes.borrow_and_update();
    hub.ingest(
        "s",
        DisplayInput::Delta {
            mid: "m1".into(),
            text: "old".into(),
            part_type: DisplayPartType::Text,
        },
    );
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_millis(100)).await;
    hub.ingest("s", DisplayInput::Reset);
    hub.ingest(
        "s",
        DisplayInput::Delta {
            mid: "m1".into(),
            text: "new".into(),
            part_type: DisplayPartType::Text,
        },
    );
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_millis(200)).await;
    tokio::task::yield_now().await;
    let before_new_timer = serde_json::to_value(projection.display_read(None)).unwrap();
    assert_eq!(before_new_timer["frame"]["kind"], "display_gap");
    tokio::time::advance(std::time::Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    let after_new_timer = serde_json::to_value(projection.display_read(None)).unwrap();
    assert_eq!(after_new_timer["frame"]["chunk"], "new");
    hub.remove("s");
    assert!(hub.projection("s").is_none());
    assert!(changes.has_changed().unwrap());
}

/// A resolver that knows no session: every lookup is refused `session_unknown`, as for
/// a session no runner this reader serves hosts.
struct Unknown;

#[async_trait]
impl SourceResolver for Unknown {
    async fn resolve(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError> {
        Err(
            ReadError::new("session_unknown", "no runner this reader serves hosts it")
                .with_detail(json!({"runner": null})),
        )
    }
}

/// A watch on a session the reader refuses ends at once with that refusal, both kinds,
/// and the opening is logged like a read, with its outcome.
#[tokio::test]
async fn a_watch_on_a_refused_session_ends_at_once_and_is_logged() {
    let app = Arc::new(AppReader::new(Arc::new(Unknown)));
    for method in [DISPLAY_WATCH, TRANSCRIPT_WATCH] {
        let (log, _capture) = super::observe::tests::capture();
        let mut request = params(method, "ses_gone");
        request["harness"] = json!("opencode");
        let frame = serve_frame(&app, method, &request, 1, Duration::from_secs(5)).await;
        assert_eq!(
            frame.header.ty,
            FrameType::Error,
            "{method}: {}",
            String::from_utf8_lossy(&frame.body)
        );
        let error = String::from_utf8_lossy(&frame.body).into_owned();
        assert!(error.contains("session_unknown"), "{method}: {error}");
        let text = log.text();
        assert!(
            text.contains(&format!("method={method}"))
                && text.contains("outcome=\"session_unknown\"")
                && text.contains("level=WARN"),
            "{method}: {text}"
        );
    }
}
