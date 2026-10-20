//! A mock OpenCode 2 server with the measured 2.0.26 behaviour the runner depends on:
//! `{data: …}` envelopes, admission by message ID that answers a repeated ID with the
//! ORIGINAL stored input (even when the repeat carries other text), inputs that wait in an
//! inbox while an execution runs, typed history rows newest first with cursors, stored `idle`
//! rows carrying each execution's outcome, an interrupt that reports what it did, and the web
//! app's 200 `text/html` for every unknown path.
use super::*;
use bytes::Bytes;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use tokio::{net::TcpListener, task::JoinHandle};

const SESSION: &str = "/api/session/ses_mock";

#[derive(Default)]
struct MockState {
    created: u64,
    seq: u64,
    /// Oldest first, in admission (delivery) order, as OpenCode 2 stores it.
    history: Vec<Value>,
    /// Admitted inputs not yet delivered to a step.
    inbox: Vec<Value>,
    busy: bool,
    writes: Vec<(String, Value)>,
    calls: Vec<String>,
    /// How the mock answers a prompt or synthetic write: 0 replies normally; 1 admits (stores)
    /// the input, then delays the reply past the runner's HTTP timeout; 2 delays without
    /// admitting; 3 admits, then drops the connection; 4 drops without admitting; 5 admits,
    /// then answers with the web app's HTML instead of JSON.
    write_mode: u8,
    /// Keep a new input in the inbox even when idle, as the host does for the moments
    /// between admission and the execution's first step.
    hold_delivery: bool,
    /// Answer message reads with 404, as for an input not yet delivered.
    hide_rows: bool,
    status_unavailable: bool,
    /// Echo no model at session create, as a host that ignored the requested model would.
    drop_model: bool,
    created_with: Value,
    /// Empty executions woken when an already-admitted ID is offered again to an idle
    /// session (see `admit`).
    empty_wakes: usize,
    delay_route: String,
    message_reads: usize,
    message_delay_on: usize,
    sse: Vec<Value>,
    preflight_clock: Option<Arc<TestClock>>,
    preflight_recheck: Option<Arc<Recheck>>,
}
struct Mock {
    state: Arc<Mutex<MockState>>,
    endpoint: ServerEndpoint,
    task: JoinHandle<()>,
}
impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn reply(status: u16, value: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&value).unwrap())))
        .unwrap()
}
fn html() -> Response<Full<Bytes>> {
    Response::builder()
        .header("content-type", "text/html")
        .body(Full::new(Bytes::from_static(b"<!doctype html>")))
        .unwrap()
}
fn row_of(item: &Value, created: u64) -> Value {
    json!({"id": item["id"], "time": {"created": created}, "type": item["type"], "text": item["payload"]["text"]})
}
impl MockState {
    fn tick(&mut self) -> u64 {
        self.created += 1;
        self.created
    }
    fn find(&self, id: &Value) -> Option<Value> {
        self.inbox.iter().find(|item| item["id"] == *id).cloned().or_else(|| {
            self.history
                .iter()
                .find(|row| row["id"] == *id)
                .map(|row| json!({"id": row["id"], "sessionID": "ses_mock", "time": row["time"], "type": row["type"], "payload": {"text": row["text"]}, "delivery": "steer"}))
        })
    }
    /// On OpenCode 2.0.26, admitting a known ID returned its stored row without appending a
    /// duplicate, but an idle session still started an empty execution. The adapter must wait
    /// for that run's normal lifecycle to settle even though no message was added; see the host
    /// record at `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md` §3.3.
    fn admit(&mut self, route: &str, body: &Value) -> Value {
        if let Some(original) = self.find(&body["id"]) {
            if !self.busy {
                self.busy = true;
                self.empty_wakes += 1;
            }
            return original;
        }
        let created = self.tick();
        let item = json!({
            "id": body["id"], "sessionID": "ses_mock", "time": {"created": created},
            "type": if route.ends_with("/synthetic") { "synthetic" } else { "user" },
            "payload": {"text": body["text"]}, "delivery": body["delivery"],
        });
        let resume = body["resume"] != false;
        if self.busy || self.hold_delivery || !resume {
            self.inbox.push(item.clone());
        } else {
            self.history.push(row_of(&item, created));
        }
        if resume {
            self.busy = true;
        }
        item
    }
    /// The next step takes every waiting input, the way a steer joins after a tool result.
    fn step(&mut self) {
        for item in std::mem::take(&mut self.inbox) {
            let created = self.tick();
            self.history.push(row_of(&item, created));
        }
    }
    fn assistant(&mut self, error: Option<&str>) {
        let created = self.tick();
        let mut row = json!({"id": format!("msg_asst_{created}"), "time": {"created": created}, "type": "assistant", "content": [], "finish": "stop"});
        if let Some(error) = error {
            row["finish"] = json!("error");
            row["error"] = json!({"type": error});
        }
        self.history.push(row);
    }
    fn idle(&mut self, outcome: &str) {
        let created = self.tick();
        self.history.push(json!({"id": format!("msg_idle_{created}"), "time": {"created": created}, "type": "idle", "outcome": outcome}));
        self.busy = false;
    }
    fn event(&mut self, kind: &str) -> Value {
        self.seq += 1;
        json!({"id": format!("evt_{}", self.seq), "type": kind, "data": {"sessionID": "ses_mock"}, "durable": {"aggregateID": "ses_mock", "seq": self.seq, "version": 1}})
    }
}
async fn serve(
    state: Arc<Mutex<MockState>>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, std::io::Error> {
    assert_eq!(
        request.headers()["authorization"],
        "Basic b3BlbmNvZGU6c2VjcmV0"
    );
    let path = request.uri().path().to_owned();
    let query = request.uri().query().unwrap_or("").to_owned();
    let method = request.method().as_str().to_owned();
    let bytes = request.into_body().collect().await.unwrap().to_bytes();
    let body: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    let message_read = method == "GET" && path.starts_with(&format!("{SESSION}/message/"));
    let (delay, mode) = {
        let mut s = state.lock().unwrap();
        s.calls.push(format!("{method} {path}"));
        if message_read {
            s.message_reads += 1;
            if s.message_reads == 1 {
                if let Some(clock) = &s.preflight_clock {
                    clock.0.store(161, Ordering::SeqCst);
                }
                if let Some(recheck) = &s.preflight_recheck {
                    recheck.mode.store(1, Ordering::SeqCst);
                }
            }
        }
        let delay =
            s.delay_route == path || (message_read && s.message_delay_on == s.message_reads);
        (delay, s.write_mode)
    };
    if delay {
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    let write = method == "POST"
        && (path == format!("{SESSION}/prompt") || path == format!("{SESSION}/synthetic"));
    if write {
        let item = {
            let mut s = state.lock().unwrap();
            s.writes.push((path.clone(), body.clone()));
            (mode != 2 && mode != 4).then(|| s.admit(&path, &body))
        };
        match mode {
            1 | 2 => tokio::time::sleep(Duration::from_millis(400)).await,
            3 | 4 => return Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
            5 => return Ok(html()),
            _ => {}
        }
        return Ok(reply(200, json!({"data": item})));
    }
    let mut s = state.lock().unwrap();
    let response = match (method.as_str(), path.as_str()) {
        ("POST", "/api/session") => {
            assert_eq!(body["title"], "Managed conversation");
            s.created_with = body.clone();
            let mut session = json!({"id": "ses_mock", "location": body["location"]});
            if !s.drop_model && !body["model"].is_null() {
                session["model"] = body["model"].clone();
            }
            reply(200, json!({"data": session}))
        }
        ("GET", SESSION) => reply(200, json!({"data": {"id": "ses_mock"}})),
        ("GET", "/api/session/active") => {
            if s.status_unavailable {
                reply(503, json!({}))
            } else {
                reply(
                    200,
                    json!({"data": if s.busy { json!({"ses_mock": {"type": "running"}}) } else { json!({}) }}),
                )
            }
        }
        ("GET", _) if path == format!("{SESSION}/inbox") => reply(200, json!({"data": s.inbox})),
        ("GET", _) if path == format!("{SESSION}/message") => {
            let param = |name: &str| {
                query
                    .split('&')
                    .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
                    .map(str::to_owned)
            };
            let limit: usize = param("limit").unwrap().parse().unwrap();
            assert!(limit <= 200, "2.0.26 refuses a limit above 200");
            let offset: usize = param("cursor").map_or(0, |cursor| cursor.parse().unwrap());
            let newest: Vec<Value> = s.history.iter().rev().cloned().collect();
            let end = newest.len().min(offset + limit);
            let next = (end < newest.len()).then(|| end.to_string());
            reply(
                200,
                json!({"data": newest[offset.min(end)..end], "cursor": {"next": next, "previous": null}}),
            )
        }
        ("GET", _) if message_read => {
            let id = path.rsplit('/').next().unwrap();
            match s.history.iter().find(|row| row["id"] == id) {
                Some(row) if !s.hide_rows => reply(200, json!({"data": row})),
                _ => reply(
                    404,
                    json!({"_tag": "MessageNotFoundError", "messageID": id}),
                ),
            }
        }
        ("POST", _) if path == format!("{SESSION}/interrupt") => {
            if s.busy {
                s.assistant(Some("aborted"));
                s.idle("interrupted");
                reply(200, json!({"interrupted": true}))
            } else {
                reply(200, json!({"interrupted": false}))
            }
        }
        ("GET", "/api/event") => {
            let frames = s
                .sse
                .iter()
                .map(|event| format!("data: {event}\r\n\r\n"))
                .collect::<String>();
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(Full::new(Bytes::from(frames)))
                .unwrap()
        }
        // Every path OpenCode 2 does not route falls through to its web app.
        _ => html(),
    };
    Ok(response)
}
impl Mock {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = ServerEndpoint {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            password: "secret".into(),
        };
        let state = Arc::new(Mutex::new(MockState::default()));
        let shared = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let (io, _) = listener.accept().await.unwrap();
                let shared = shared.clone();
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(io),
                            service_fn(move |request| serve(shared.clone(), request)),
                        )
                        .await;
                });
            }
        });
        Self {
            state,
            endpoint,
            task,
        }
    }
    fn with<T>(&self, change: impl FnOnce(&mut MockState) -> T) -> T {
        change(&mut self.state.lock().unwrap())
    }
    /// End the running execution: the next step takes every input waiting in the inbox,
    /// an assistant reply is stored (an errored one for "failed"), then the `idle` row
    /// carrying the outcome.
    fn finish(&self, outcome: &str) {
        self.with(|s| {
            s.step();
            s.assistant((outcome == "failed").then_some("provider.invalid-request"));
            s.idle(outcome);
        })
    }
}
struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.load(Ordering::SeqCst))
    }
}
struct Recheck {
    mode: AtomicU8,
    calls: AtomicU64,
}
#[async_trait::async_trait]
impl Currentness for Recheck {
    async fn still_current(
        &self,
        _: &DeliveryId,
        _: &SessionId,
        _: DeliveryClass,
    ) -> Result<bool, CurrentnessError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode.load(Ordering::SeqCst) {
            0 => Ok(true),
            1 => Ok(false),
            2 => Err(CurrentnessError::Unavailable),
            _ => std::future::pending().await,
        }
    }
}
fn cap<T>(value: T) -> Capability<T> {
    Capability::Host { value }
}
fn facts() -> HostFacts {
    HostFacts {
        scope: ScopeFacts {
            scope: ScopeId("scope".into()),
            authority_owner: "reserved:prefrontal-core".into(),
            owner_authorized: true,
            kind: ScopeKind::Head {
                agent_id: "agent".into(),
            },
        },
        capabilities: Capabilities {
            runner: cap(false),
            bridge: cap(true),
            steer: cap(None),
            steer_interrupts_tools: cap(true),
            queue: cap(None),
            start_turn_idle: cap(false),
            interrupt: cap(false),
            transcript_pages: cap(true),
            turn_end_quality: cap(Quality::None),
            hooks: cap(vec![]),
            tools: cap(ToolEntry::Native),
            replaces_builtins: cap(BTreeMap::new()),
            tool_loading: cap(ToolLoading {
                can_defer_definitions: false,
                module_tools: AlwaysLoaded::Native,
                mid_session_changes: false,
            }),
            system_notice: cap(SystemNoticeMode::Unsupported),
            ui_notice: cap(true),
            wire_only: cap(vec![WireOnly::HistoryTransform]),
            emulated_history: cap(EmulatedHistory::NoPersistence),
        },
    }
}
struct TestAdmission;
impl Admission for TestAdmission {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        true
    }
}
fn options() -> RunnerOptions {
    RunnerOptions {
        project_root: None,
        admission: Arc::new(TestAdmission),
        open_timeout: Duration::from_millis(100),
        http_timeout: Duration::from_millis(100),
        currentness_timeout: Duration::from_millis(30),
        maintenance_interval: None,
        ..RunnerOptions::default()
    }
}
type Events = broadcast::Receiver<Result<AdapterEvent, EventsError>>;
struct Fixture {
    mock: Mock,
    runner: Runner,
    ledger: Arc<Mutex<Ledger>>,
    /// Every receipt change the ledger committed since the fixture opened it.
    changes: Arc<Mutex<Vec<thalamus_harness::ledger::ReceiptChange>>>,
    clock: Arc<TestClock>,
    recheck: Arc<Recheck>,
    handle: SessionHandle,
    store: Arc<cortexkit_store::SqliteStore>,
    events: Events,
}
fn open_ledger(name: &str) -> (Arc<cortexkit_store::SqliteStore>, Arc<Mutex<Ledger>>) {
    let scratch = thalamus_core::test_scratch_dir(name);
    std::fs::create_dir_all(&scratch).unwrap();
    let descriptor = StorageDescriptor {
        module_id: "thalamus-harness".into(),
        storage_namespace: "harness".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: scratch.join("ledger.sqlite").to_string_lossy().into_owned(),
        },
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let ledger = Arc::new(Mutex::new(
        Ledger::open(store.clone(), HoldLimit(60)).unwrap(),
    ));
    (store, ledger)
}
fn host() -> HostHandle {
    HostHandle {
        id: HostId("private".into()),
        harness: HarnessIdentity::Opencode,
    }
}
fn plan() -> LaunchPlan {
    LaunchPlan {
        arguments: vec![],
        permission_rules: vec![],
    }
}
impl Fixture {
    async fn new() -> Self {
        Self::with_options(options()).await
    }
    async fn with_options(options: RunnerOptions) -> Self {
        let mock = Mock::start().await;
        let (store, ledger) = open_ledger("opencode-runner-v2");
        let changes = Arc::new(Mutex::new(Vec::new()));
        let sink = changes.clone();
        ledger
            .lock()
            .unwrap()
            .on_receipt_change(Arc::new(move |change| {
                sink.lock().unwrap().push(change.clone())
            }));
        let clock = Arc::new(TestClock(AtomicU64::new(100)));
        let recheck = Arc::new(Recheck {
            mode: AtomicU8::new(0),
            calls: AtomicU64::new(0),
        });
        let runner = Runner::new(
            mock.endpoint.clone(),
            ledger.clone(),
            recheck.clone(),
            clock.clone(),
            facts(),
            options,
        )
        .unwrap();
        let handle = runner.open_session(&host(), &plan()).await.unwrap();
        let events = runner
            .session(&handle)
            .unwrap()
            .lock()
            .await
            .events
            .subscribe();
        Self {
            mock,
            runner,
            ledger,
            changes,
            clock,
            recheck,
            handle,
            store,
            events,
        }
    }
    /// The outcomes the ledger recorded (landed, not sent or unknown), in commit order.
    fn outcomes(&self) -> Vec<thalamus_harness::ledger::ReceiptChange> {
        self.changes
            .lock()
            .unwrap()
            .iter()
            .filter(|change| change.receipt.state.reports_outcome())
            .cloned()
            .collect()
    }
    fn request(&self, id: &str, class: DeliveryClass, origin: DeliveryOrigin) -> DeliveryRequest {
        DeliveryRequest {
            delivery_id: DeliveryId(id.into()),
            session: self.handle.id.clone(),
            class,
            origin,
            text: "<notice>exact\0bytes\ncafé 🧭\n</notice>".into(),
            caller: DeliveryCaller::Core,
            hold_limit: None,
        }
    }
    async fn send(&self, id: &str, class: DeliveryClass) -> Receipt {
        self.runner
            .submit(
                &self.handle,
                self.request(id, class, DeliveryOrigin::Person),
            )
            .await
            .unwrap()
    }
    async fn notice(&self, id: &str, class: DeliveryClass) -> Receipt {
        self.runner
            .submit(
                &self.handle,
                self.request(id, class, DeliveryOrigin::SystemNotice),
            )
            .await
            .unwrap()
    }
    fn receipt(&self, id: &str) -> Receipt {
        self.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
    }
    fn writes(&self) -> usize {
        self.mock.state.lock().unwrap().writes.len()
    }
    fn rows_with_id(&self, id: &str) -> usize {
        let id = self.receipt(id).host_metadata.unwrap().message_id.0;
        self.mock
            .with(|s| s.history.iter().filter(|row| row["id"] == id).count())
    }
    async fn ingest(&self, generation: u64, frame: u64, event: Value) {
        self.runner
            .ingest(
                &self.handle,
                EventStamp {
                    generation,
                    sequence: frame,
                },
                event,
            )
            .await
            .unwrap()
    }
    async fn checkpoint(&self) -> Checkpoint {
        self.runner
            .session(&self.handle)
            .unwrap()
            .lock()
            .await
            .checkpoint
            .clone()
    }
    /// Every adapter event emitted since the last call.
    fn emitted(&mut self) -> Vec<AdapterEventKind> {
        let mut kinds = Vec::new();
        while let Ok(event) = self.events.try_recv() {
            let event = event.unwrap();
            assert_eq!(event.quality, Quality::Strong);
            kinds.push(event.kind);
        }
        kinds
    }
}
fn turn_ends(kinds: &[AdapterEventKind]) -> Vec<(TurnId, TurnOutcome)> {
    kinds
        .iter()
        .filter_map(|kind| match kind {
            AdapterEventKind::TurnEnded { turn_id, outcome } => Some((turn_id.clone(), *outcome)),
            _ => None,
        })
        .collect()
}
fn turn_starts(kinds: &[AdapterEventKind]) -> Vec<TurnId> {
    kinds
        .iter()
        .filter_map(|kind| match kind {
            AdapterEventKind::TurnStarted { turn_id } => Some(turn_id.clone()),
            _ => None,
        })
        .collect()
}
fn landed(state: &ReceiptState) -> bool {
    matches!(
        state,
        ReceiptState::Landed {
            via: LandedVia::Native,
            evidence: LandedEvidence::HostHistory { .. }
        }
    )
}

#[tokio::test]
async fn admission_reply_and_typed_row_must_both_match_before_landing() {
    let mut f = Fixture::new().await;
    let request = f.request("person", DeliveryClass::Steer, DeliveryOrigin::Person);
    let receipt = f.send("person", DeliveryClass::Steer).await;
    assert!(landed(&receipt.state), "{:?}", receipt.state);
    let ids = receipt.host_metadata.clone().unwrap();
    assert_eq!(ids.encoding, ENCODING);
    let (route, body) = f.mock.with(|s| s.writes[0].clone());
    assert_eq!(route, "/api/session/ses_mock/prompt");
    assert_eq!(
        body,
        json!({"id": ids.message_id.0, "text": request.text, "delivery": "steer", "resume": true})
    );
    assert_eq!(
        f.mock
            .with(|s| s.history[0]["text"].clone())
            .as_str()
            .unwrap()
            .as_bytes(),
        request.text.as_bytes()
    );
    assert!(matches!(
        f.emitted().as_slice(),
        [AdapterEventKind::DeliveryLanded { .. }]
    ));
    // An idle session turns the input into a turn the runner now holds open.
    assert!(f.checkpoint().await.active);
    let calls = f.mock.with(|s| s.calls.len());
    assert_eq!(f.send("person", DeliveryClass::Steer).await, receipt);
    let mut changed = request;
    changed.text.push('!');
    assert!(f.runner.submit(&f.handle, changed).await.is_err());
    assert_eq!(
        f.mock.with(|s| s.calls.len()),
        calls,
        "a settled retry contacted the host"
    );
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn an_input_waiting_in_the_inbox_lands_only_when_history_shows_it() {
    let f = Fixture::new().await;
    f.mock.with(|s| s.hold_delivery = true);
    let waiting = f.send("waiting", DeliveryClass::Steer).await;
    assert_eq!(
        waiting.state,
        ReceiptState::HandedToHost,
        "an admission reply alone is not landing"
    );
    assert!(
        f.checkpoint().await.reconciled,
        "an input the inbox holds is not unresolved"
    );
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    let id = waiting.host_metadata.unwrap().message_id.0;
    let delivered = f.mock.with(|s| {
        s.step();
        let mut event = s.event("session.inbox.delivered");
        event["data"]["inboxID"] = json!(id);
        event
    });
    f.ingest(generation, 1, delivered).await;
    assert!(landed(&f.receipt("waiting").state));
    assert_eq!(f.writes(), 1);
}
/// A 2.0.26 probe returned the original stored row and HTTP 200 when another input reused its
/// ID. That row can have different text or origin, so neither status nor row presence proves
/// the newly offered bytes landed; the check compares both before deciding. The host observation
/// is recorded in `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md` §8.
#[tokio::test]
async fn repeated_id_with_changed_text_is_outcome_unknown_never_landed() {
    // Another input already waits in the inbox under the ID this delivery will offer, so the
    // pre-write history read finds nothing and only the admission reply can tell.
    let f = Fixture::new().await;
    let request = f.request("collision", DeliveryClass::Steer, DeliveryOrigin::Person);
    let ids = ids::allocate(f.clock.now()).unwrap();
    {
        let mut ledger = f.ledger.lock().unwrap();
        ledger.accept(request.clone(), f.clock.now()).unwrap();
        ledger
            .bind_host_metadata(&request.delivery_id, ids.clone())
            .unwrap();
    }
    f.mock.with(|s| {
        s.hold_delivery = true;
        s.admit(
            "/api/session/ses_mock/prompt",
            &json!({"id": ids.message_id.0, "text": "OTHER BYTES", "delivery": "steer", "resume": true}),
        );
    });
    let receipt = f.runner.submit(&f.handle, request.clone()).await.unwrap();
    assert_eq!(
        receipt.state,
        ReceiptState::OutcomeUnknown,
        "a repeated ID with changed text must never land"
    );
    assert_eq!(f.writes(), 1);
    assert!(
        !f.checkpoint().await.active,
        "a collision left a turn open for input that was never admitted"
    );
    // Even once the other input reaches history, its row cannot resolve this delivery.
    f.mock.finish("succeeded");
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(
        f.runner.submit(&f.handle, request).await.unwrap().state,
        ReceiptState::OutcomeUnknown,
        "a repeated ID with changed text must never land"
    );
    assert_eq!(f.writes(), 1, "a collision was offered again");
    assert!(f
        .outcomes()
        .iter()
        .all(|change| change.receipt.state == ReceiptState::OutcomeUnknown));

    // A row already stored under the ID with other bytes, or the right bytes under the
    // wrong origin, is caught before any write.
    for (text, kind) in [("OTHER BYTES", "user"), ("", "synthetic")] {
        let g = Fixture::new().await;
        let request = g.request("stored", DeliveryClass::Steer, DeliveryOrigin::Person);
        let ids = ids::allocate(g.clock.now()).unwrap();
        {
            let mut ledger = g.ledger.lock().unwrap();
            ledger.accept(request.clone(), g.clock.now()).unwrap();
            ledger
                .bind_host_metadata(&request.delivery_id, ids.clone())
                .unwrap();
        }
        let text = if text.is_empty() {
            request.text.clone()
        } else {
            text.to_owned()
        };
        g.mock.with(|s| {
            s.history.push(
                json!({"id": ids.message_id.0, "time": {"created": 1}, "type": kind, "text": text}),
            )
        });
        assert_eq!(
            g.runner.submit(&g.handle, request).await.unwrap().state,
            ReceiptState::OutcomeUnknown,
            "a stored {kind} row with other bytes or origin landed"
        );
        assert_eq!(g.writes(), 0);
    }
}
/// A 2.0.26 probe showed that re-admitting an ID returns the existing row rather than appending
/// another one. After a lost acknowledgment, retrying with that same ID therefore lands one
/// message; host notes are in `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md` §8.
#[tokio::test]
async fn a_lost_reply_is_offered_again_under_the_same_id_and_lands_exactly_once() {
    let f = Fixture::new().await;
    f.mock.with(|s| s.write_mode = 4);
    assert_eq!(
        f.send("lost", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    assert_eq!(
        f.send("queued", DeliveryClass::Queue).await.state,
        ReceiptState::Accepted
    );
    f.mock.with(|s| s.write_mode = 3);
    let first = f.receipt("lost").host_metadata;
    let receipt = f.send("lost", DeliveryClass::Steer).await;
    assert!(landed(&receipt.state), "{:?}", receipt.state);
    assert_eq!(receipt.host_metadata, first, "a retry changed the host ID");
    assert_eq!(f.writes(), 2);
    assert_eq!(f.rows_with_id("lost"), 1);
    f.mock.with(|s| s.write_mode = 0);
    assert!(landed(&f.send("lost", DeliveryClass::Steer).await.state));
    assert_eq!(f.writes(), 2, "a landed delivery was offered again");
    let outcomes = f.outcomes();
    assert_eq!(outcomes.len(), 2);
    assert_eq!(outcomes[0].receipt.state, ReceiptState::OutcomeUnknown);
    assert!(outcomes[1].resolves_unknown() && landed(&outcomes[1].receipt.state));
    f.mock.finish("succeeded");
    f.runner.reconcile(&f.handle).await.unwrap();
    assert!(landed(&f.receipt("queued").state));

    // The host admitted the input but its reply arrived after the runner's HTTP timeout:
    // the history read confirms it, so it is not offered again.
    let g = Fixture::new().await;
    g.mock.with(|s| s.write_mode = 1);
    assert!(landed(&g.send("stalled", DeliveryClass::Steer).await.state));
    assert_eq!(g.writes(), 1);
}
#[tokio::test]
async fn queue_waits_for_execution_end_and_rechecks_at_handoff() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    let held = f.send("queued", DeliveryClass::Queue).await;
    assert_eq!(
        held.state,
        ReceiptState::Accepted,
        "queued work started before execution end"
    );
    assert!(held.host_metadata.is_none(), "queue IDs allocated early");
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 1, "queued work started before execution end");
    f.mock.finish("succeeded");
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 2);
    assert!(landed(&f.receipt("queued").state));
    // The released queue item became the next turn. A newly queued item waits for that turn
    // to end, and currentness is asked again at its handoff.
    f.send("queued_two", DeliveryClass::Queue).await;
    let calls = f.recheck.calls.load(Ordering::SeqCst);
    f.recheck.mode.store(1, Ordering::SeqCst);
    f.mock.finish("succeeded");
    f.runner.reconcile(&f.handle).await.unwrap();
    assert!(f.recheck.calls.load(Ordering::SeqCst) > calls);
    assert_eq!(
        f.receipt("queued_two").state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(f.writes(), 2);
}
#[tokio::test]
async fn busy_steer_joins_the_running_turn_and_lands_when_delivered() {
    let mut f = Fixture::new().await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.send("initial", DeliveryClass::Steer).await;
    let started = f.mock.with(|s| s.event("session.execution.started"));
    f.ingest(generation, 1, started).await;
    let epoch = f.checkpoint().await.epoch;
    let steer = f.send("busy_steer", DeliveryClass::Steer).await;
    assert_eq!(steer.state, ReceiptState::HandedToHost);
    assert_eq!(
        f.checkpoint().await.epoch,
        epoch,
        "a busy steer opened another turn"
    );
    f.send("queued", DeliveryClass::Queue).await;
    assert_eq!(f.writes(), 2);
    let id = steer.host_metadata.unwrap().message_id.0;
    let delivered = f.mock.with(|s| {
        s.step();
        let mut event = s.event("session.inbox.delivered");
        event["data"]["inboxID"] = json!(id);
        event
    });
    f.ingest(generation, 2, delivered).await;
    assert!(landed(&f.receipt("busy_steer").state));
    f.mock.finish("succeeded");
    let end = f.mock.with(|s| s.event("session.execution.succeeded"));
    f.ingest(generation, 3, end).await;
    assert_eq!(f.writes(), 3);
    let kinds = f.emitted();
    assert_eq!(turn_starts(&kinds).len(), 1);
    assert_eq!(
        turn_ends(&kinds),
        vec![(turn_starts(&kinds)[0].clone(), TurnOutcome::Succeeded)]
    );
    assert!(!f
        .mock
        .with(|s| s.calls.iter().any(|call| call.ends_with("/interrupt"))));
}
#[tokio::test]
async fn an_execution_ending_before_the_latest_steer_is_delivered_does_not_release_the_queue() {
    let mut f = Fixture::new().await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.send("initial", DeliveryClass::Steer).await;
    let started = f.mock.with(|s| s.event("session.execution.started"));
    f.ingest(generation, 1, started).await;
    f.send("racing_steer", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    // The execution ends without taking the steer; the host runs another execution for it.
    let end = f.mock.with(|s| {
        s.assistant(None);
        s.idle("succeeded");
        s.busy = true;
        s.step();
        s.event("session.execution.succeeded")
    });
    f.ingest(generation, 2, end).await;
    assert_eq!(
        f.writes(),
        2,
        "an execution that never took the latest steer released the queue"
    );
    assert!(landed(&f.receipt("racing_steer").state));
    let started = f.mock.with(|s| s.event("session.execution.started"));
    f.ingest(generation, 3, started).await;
    f.mock.finish("succeeded");
    let end = f.mock.with(|s| s.event("session.execution.succeeded"));
    f.ingest(generation, 4, end).await;
    assert_eq!(f.writes(), 3);
    let kinds = f.emitted();
    let starts = turn_starts(&kinds);
    let ends = turn_ends(&kinds);
    assert_eq!(starts.len(), 2, "{kinds:?}");
    assert_eq!(
        ends.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
        starts,
        "each execution is exactly one turn"
    );
}
#[tokio::test]
async fn notices_use_the_synthetic_lane_and_never_send_resume_false() {
    let f = Fixture::new().await;
    let idle_notice = f.notice("idle_notice", DeliveryClass::Steer).await;
    assert_eq!(
        f.mock.with(|s| s.writes[0].1["resume"].clone()),
        json!(true),
        "a notice was sent with resume false"
    );
    assert!(landed(&idle_notice.state), "{:?}", idle_notice.state);
    assert!(
        f.mock.with(|s| s.busy) && f.checkpoint().await.active,
        "a notice to an idle session did not become a turn"
    );
    let epoch = f.checkpoint().await.epoch;
    assert_eq!(
        f.notice("busy_notice", DeliveryClass::Steer).await.state,
        ReceiptState::HandedToHost
    );
    assert_eq!(f.checkpoint().await.epoch, epoch);
    assert_eq!(
        f.notice("queued_notice", DeliveryClass::Queue).await.state,
        ReceiptState::Accepted
    );
    f.mock.finish("succeeded");
    f.runner.reconcile(&f.handle).await.unwrap();
    for id in ["idle_notice", "busy_notice", "queued_notice"] {
        assert!(landed(&f.receipt(id).state), "{id}");
        let message = f.receipt(id).host_metadata.unwrap().message_id.0;
        assert_eq!(
            f.mock.with(|s| s
                .history
                .iter()
                .find(|row| row["id"] == message)
                .map(|row| row["type"].clone())),
            Some(json!("synthetic")),
            "{id} was stored as a person's turn"
        );
    }
    let writes = f.mock.with(|s| s.writes.clone());
    assert_eq!(writes.len(), 3);
    for (route, body) in writes {
        assert_eq!(route, "/api/session/ses_mock/synthetic");
        assert_eq!(body["resume"], true, "a notice was sent with resume false");
    }
}
#[tokio::test]
async fn interrupt_reports_what_it_did_and_the_outcome_comes_from_history() {
    let mut f = Fixture::new().await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.send("running", DeliveryClass::Steer).await;
    let started = f.mock.with(|s| s.event("session.execution.started"));
    f.ingest(generation, 1, started).await;
    f.send("queued", DeliveryClass::Queue).await;
    assert_eq!(f.runner.interrupt(&f.handle, "stop").await, Ok(Done));
    assert_eq!(
        f.writes(),
        1,
        "the interrupt reply alone released the queue"
    );
    let end = f.mock.with(|s| s.event("session.execution.interrupted"));
    f.ingest(generation, 2, end).await;
    let kinds = f.emitted();
    assert_eq!(turn_ends(&kinds).len(), 1);
    assert_eq!(turn_ends(&kinds)[0].1, TurnOutcome::Interrupted);
    assert_eq!(f.writes(), 2);
    f.mock.finish("succeeded");
    f.runner.reconcile(&f.handle).await.unwrap();
    f.emitted();
    // Idle: the host answers `interrupted: false`, a truthful no-op that ends nothing.
    assert_eq!(f.runner.interrupt(&f.handle, "stop").await, Ok(Done));
    f.runner.reconcile(&f.handle).await.unwrap();
    assert!(
        turn_ends(&f.emitted()).is_empty(),
        "an idle interrupt ended a turn"
    );
    assert_eq!(
        f.mock.with(|s| s
            .calls
            .iter()
            .filter(|call| *call == "POST /api/session/ses_mock/interrupt")
            .count()),
        2
    );
}
#[tokio::test]
async fn provider_failure_and_refusal_end_their_turn_failed_from_the_stored_outcome() {
    for refused in [false, true] {
        let mut f = Fixture::new().await;
        let generation = f.runner.begin_stream(&f.handle).await.unwrap();
        f.send("active", DeliveryClass::Steer).await;
        let started = f.mock.with(|s| s.event("session.execution.started"));
        f.ingest(generation, 1, started).await;
        f.send("queued", DeliveryClass::Queue).await;
        let end = f.mock.with(|s| {
            // A model-send refusal fails the execution before any model call, so no
            // assistant row is ever stored; a provider failure stores an errored one.
            if !refused {
                s.assistant(Some("provider.invalid-request"));
            }
            s.idle("failed");
            s.event("session.execution.failed")
        });
        f.ingest(generation, 2, end).await;
        let kinds = f.emitted();
        assert_eq!(
            turn_ends(&kinds)
                .iter()
                .map(|(_, outcome)| *outcome)
                .collect::<Vec<_>>(),
            vec![TurnOutcome::Failed],
            "refused {refused}"
        );
        assert_eq!(f.writes(), 2, "refused {refused}: queue not released");
    }
}
/// The v2 host persists an `idle` history row, so the runner can recover a terminal missed
/// during stream loss. Each row is consumed once, and `close_turn` ignores an already closed
/// epoch, preventing a late frame from emitting a duplicate turn end. Host notes are in
/// `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md` §8.
#[tokio::test]
async fn stream_drop_reconciles_from_history_without_a_duplicate_or_lost_turn_end() {
    let mut f = Fixture::new().await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.send("active", DeliveryClass::Steer).await;
    let started = f.mock.with(|s| s.event("session.execution.started"));
    f.ingest(generation, 1, started.clone()).await;
    f.send("queued", DeliveryClass::Queue).await;
    let session = f.runner.session(&f.handle).unwrap();
    let mut adapter_events = session.lock().await.events.subscribe();
    // The execution ends while the stream is down; its terminal frame never arrives.
    f.mock.finish("succeeded");
    let missed = f.mock.with(|s| s.event("session.execution.succeeded"));
    f.runner
        .stream_dropped(&f.handle, generation)
        .await
        .unwrap();
    let exit = loop {
        let event = adapter_events.try_recv().unwrap().unwrap();
        if matches!(
            &event.kind,
            AdapterEventKind::HostExited {
                reason: ExitReason::TransportLost
            }
        ) {
            break event.kind;
        }
    };
    assert_eq!(
        exit,
        AdapterEventKind::HostExited {
            reason: ExitReason::TransportLost,
        }
    );
    let kinds = f.emitted();
    let first = turn_starts(&kinds);
    assert_eq!(first.len(), 1);
    assert_eq!(
        turn_ends(&kinds),
        vec![(first[0].clone(), TurnOutcome::Succeeded)],
        "the end missed while the stream was down was lost"
    );
    assert_eq!(f.writes(), 2);
    // Reconnected: the missed frame arrives late, an old frame repeats, history is read again.
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.ingest(generation, 1, missed).await;
    f.ingest(generation, 2, started).await;
    f.runner.reconcile(&f.handle).await.unwrap();
    let next = f.mock.with(|s| s.event("session.execution.started"));
    f.ingest(generation, 3, next).await;
    let kinds = f.emitted();
    assert!(
        turn_ends(&kinds).is_empty(),
        "a reconnect repeated a turn end: {kinds:?}"
    );
    let second = turn_starts(&kinds);
    assert_eq!(second.len(), 1);
    assert_ne!(second[0], first[0]);
    f.mock.finish("succeeded");
    let end = f.mock.with(|s| s.event("session.execution.succeeded"));
    f.ingest(generation, 4, end).await;
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(
        turn_ends(&f.emitted()),
        vec![(second[0].clone(), TurnOutcome::Succeeded)]
    );
}

#[tokio::test]
async fn stream_drop_without_process_status_reports_unknown_reason() {
    let f = Fixture::new().await;
    let session = f.runner.session(&f.handle).unwrap();
    let mut adapter_events = session.lock().await.events.subscribe();
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.mock.with(|state| state.status_unavailable = true);
    assert!(f
        .runner
        .stream_dropped(&f.handle, generation)
        .await
        .is_err());
    let exit = loop {
        let event = adapter_events.try_recv().unwrap().unwrap();
        if matches!(
            &event.kind,
            AdapterEventKind::HostExited {
                reason: ExitReason::Unknown
            }
        ) {
            break event.kind;
        }
    };
    assert_eq!(
        exit,
        AdapterEventKind::HostExited {
            reason: ExitReason::Unknown,
        }
    );
}
#[tokio::test]
async fn repeated_and_stale_stream_frames_are_dropped() {
    let mut f = Fixture::new().await;
    let old = f.runner.begin_stream(&f.handle).await.unwrap();
    let current = f.runner.begin_stream(&f.handle).await.unwrap();
    let started = f.mock.with(|s| s.event("session.execution.started"));
    f.ingest(old, 7, started.clone()).await;
    assert!(
        !f.checkpoint().await.active,
        "an old generation's frame applied"
    );
    f.ingest(current, 2, started.clone()).await;
    assert_eq!(turn_starts(&f.emitted()).len(), 1);
    let sequence = f.checkpoint().await.sequence;
    f.ingest(current, 1, started.clone()).await;
    f.ingest(current, 3, started).await;
    assert_eq!(
        f.checkpoint().await.sequence,
        sequence,
        "a repeated durable sequence applied twice"
    );
    let mut other = f.mock.with(|s| s.event("session.execution.started"));
    other["data"]["sessionID"] = json!("ses_other");
    f.ingest(current, 4, other).await;
    assert_eq!(f.checkpoint().await.sequence, sequence);
    f.runner.stream_dropped(&f.handle, old).await.unwrap();
    assert_eq!(f.checkpoint().await.generation, current);
}
#[tokio::test]
async fn restart_sweep_then_resume_resolves_receipts_from_history() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("busy_steer", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    let sequence = f.checkpoint().await.sequence;
    let swept = f
        .ledger
        .lock()
        .unwrap()
        .restart_sweep(f.clock.now())
        .unwrap();
    assert_eq!(swept.len(), 1);
    assert_eq!(f.receipt("busy_steer").state, ReceiptState::OutcomeUnknown);
    let resumed = Runner::new(
        f.mock.endpoint.clone(),
        f.ledger.clone(),
        f.recheck.clone(),
        f.clock.clone(),
        facts(),
        options(),
    )
    .unwrap();
    let handle = resumed
        .resume_session(&f.handle.host, &f.handle.native_id)
        .await
        .unwrap();
    assert_eq!(handle, f.handle);
    // The busy steer still waits in the host inbox, so the host holds it: it is not offered
    // again, and it does not hold back the queue as an unresolved delivery would.
    assert_eq!(f.receipt("busy_steer").state, ReceiptState::OutcomeUnknown);
    assert_eq!(f.writes(), 2);
    let mut events = resumed
        .session(&handle)
        .unwrap()
        .lock()
        .await
        .events
        .subscribe();
    f.mock.finish("succeeded");
    resumed.reconcile(&handle).await.unwrap();
    assert!(landed(&f.receipt("busy_steer").state));
    assert!(f
        .outcomes()
        .iter()
        .any(|change| change.resolves_unknown()
            && change.receipt.request.delivery_id.0 == "busy_steer"));
    assert_eq!(f.rows_with_id("busy_steer"), 1);
    assert_eq!(f.writes(), 3, "the queue was not released exactly once");
    let mut ends = 0;
    while let Ok(event) = events.try_recv() {
        let event = event.unwrap();
        assert!(
            event.sequence > sequence,
            "a restart reused an event sequence"
        );
        ends += usize::from(matches!(event.kind, AdapterEventKind::TurnEnded { .. }));
    }
    assert_eq!(ends, 1);
}
#[tokio::test]
async fn currentness_timeout_is_never_current() {
    let f = Fixture::new().await;
    f.recheck.mode.store(3, Ordering::SeqCst);
    assert_eq!(
        f.send("held", DeliveryClass::Steer).await.state,
        ReceiptState::Accepted,
        "currentness timeout was treated as current"
    );
    assert_eq!(f.writes(), 0);
    f.clock.0.store(161, Ordering::SeqCst);
    assert_eq!(
        f.send("held", DeliveryClass::Steer).await.state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    assert_eq!(f.writes(), 0);
}
#[tokio::test]
async fn unreachable_currentness_holds_then_can_be_rechecked() {
    let f = Fixture::new().await;
    f.recheck.mode.store(2, Ordering::SeqCst);
    assert_eq!(
        f.send("held", DeliveryClass::Steer).await.state,
        ReceiptState::Accepted
    );
    f.recheck.mode.store(0, Ordering::SeqCst);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert!(landed(&f.receipt("held").state));
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn handoff_rechecks_currentness_and_deadline_after_the_history_read() {
    let f = Fixture::new().await;
    f.mock
        .with(|s| s.preflight_recheck = Some(f.recheck.clone()));
    assert_eq!(
        f.send("policy_changed", DeliveryClass::Steer).await.state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(f.writes(), 0);
    let g = Fixture::new().await;
    g.mock.with(|s| s.preflight_clock = Some(g.clock.clone()));
    assert_eq!(
        g.send("expired", DeliveryClass::Steer).await.state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    assert_eq!(g.writes(), 0);
}
#[tokio::test]
async fn read_timeouts_hold_before_the_write_and_defer_landing_after_it() {
    let f = Fixture::new().await;
    f.mock.with(|s| s.message_delay_on = 1);
    assert_eq!(
        f.send("preflight", DeliveryClass::Steer).await.state,
        ReceiptState::Accepted
    );
    assert_eq!(f.writes(), 0);
    assert!(landed(
        &f.send("preflight", DeliveryClass::Steer).await.state
    ));
    let g = Fixture::new().await;
    g.mock.with(|s| s.message_delay_on = 2);
    assert_eq!(
        g.send("landing", DeliveryClass::Steer).await.state,
        ReceiptState::HandedToHost
    );
    assert!(!g.checkpoint().await.reconciled);
    g.runner.reconcile(&g.handle).await.unwrap();
    assert!(landed(&g.receipt("landing").state));
    assert_eq!(g.writes(), 1);
}
#[tokio::test]
async fn html_is_never_admission_evidence() {
    // OpenCode 2 serves its web app for unknown paths, so an HTML 200 proves nothing; an
    // independent history read can still confirm the bytes.
    let f = Fixture::new().await;
    f.mock.with(|s| s.write_mode = 5);
    assert!(landed(&f.send("html", DeliveryClass::Steer).await.state));
    let g = Fixture::new().await;
    g.mock.with(|s| {
        s.write_mode = 5;
        s.hide_rows = true;
    });
    assert_eq!(
        g.send("html", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    assert_eq!(g.writes(), 1);
    assert!(
        !g.checkpoint().await.reconciled,
        "an unconfirmed write did not fence the queue"
    );
}
#[tokio::test]
async fn endpoint_rejects_public_unauthenticated_and_path_scoped_servers() {
    let f = Fixture::new().await;
    for (base_url, password) in [
        ("http://example.com:80", "secret"),
        ("https://127.0.0.1:1234", "secret"),
        ("http://127.0.0.1:1234/path", "secret"),
        ("http://127.0.0.1:1234?query", "secret"),
        ("http://127.0.0.1", "secret"),
        ("http://127.0.0.1:1234", ""),
    ] {
        assert!(Runner::new(
            ServerEndpoint {
                base_url: base_url.into(),
                password: password.into()
            },
            f.ledger.clone(),
            f.recheck.clone(),
            f.clock.clone(),
            facts(),
            options()
        )
        .is_err());
    }
}
struct SwitchAdmission(AtomicBool);
impl Admission for SwitchAdmission {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
#[tokio::test]
async fn outer_fence_refuses_handoff_after_plugin_admission_is_revoked() {
    let f = Fixture::new().await;
    let admission = Arc::new(SwitchAdmission(AtomicBool::new(true)));
    let runner = Runner::new(
        f.mock.endpoint.clone(),
        f.ledger.clone(),
        f.recheck.clone(),
        f.clock.clone(),
        facts(),
        RunnerOptions {
            admission: admission.clone(),
            ..options()
        },
    )
    .unwrap();
    let handle = runner
        .resume_session(&f.handle.host, &f.handle.native_id)
        .await
        .unwrap();
    admission.0.store(false, Ordering::SeqCst);
    for origin in [DeliveryOrigin::Person, DeliveryOrigin::SystemNotice] {
        let mut request = f.request("outer-fence", DeliveryClass::Steer, origin);
        request.delivery_id = DeliveryId(format!("outer-fence-{origin:?}"));
        assert!(
            matches!(
                runner.submit(&handle, request).await,
                Err(RunnerError::NotAdmitted)
            ),
            "outer fence allowed a handoff"
        );
    }
    assert_eq!(f.writes(), 0, "unadmitted input reached the host");
}
#[tokio::test]
async fn runner_cannot_admit_a_session_without_recorded_plugin_admission() {
    let f = Fixture::new().await;
    let runner = Runner::new(
        f.mock.endpoint.clone(),
        f.ledger.clone(),
        f.recheck.clone(),
        f.clock.clone(),
        facts(),
        RunnerOptions {
            admission: Arc::new(Unadmitted),
            ..options()
        },
    )
    .unwrap();
    assert!(matches!(
        runner
            .resume_session(&f.handle.host, &f.handle.native_id)
            .await,
        Err(ResumeSessionError::NotAdmitted)
    ));
    assert_eq!(
        runner.open_session(&f.handle.host, &plan()).await,
        Err(OpenSessionError::NotAdmitted)
    );
    assert_eq!(f.writes(), 0);
}
#[tokio::test]
async fn facts_report_the_measured_lane_and_close_keeps_host_history() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.mock.finish("succeeded");
    let facts = f.runner.host_facts(&f.handle).await.unwrap();
    let c = &facts.capabilities;
    assert!(*c.runner.value());
    assert_eq!(*c.steer.value(), Some(LandedVia::Native));
    assert!(!*c.steer_interrupts_tools.value());
    assert_eq!(*c.queue.value(), Some(QueueMode::Emulated));
    assert!(*c.start_turn_idle.value());
    assert!(*c.interrupt.value());
    assert!(!*c.transcript_pages.value());
    assert_eq!(*c.turn_end_quality.value(), Quality::Strong);
    assert_eq!(*c.system_notice.value(), SystemNoticeMode::Native);
    assert!(!*c.ui_notice.value());
    // Plugin and launch cells are the caller's verified facts, not the runner's.
    assert_eq!(*c.wire_only.value(), vec![WireOnly::HistoryTransform]);
    assert_eq!(facts.scope, self::facts().scope);
    let history = f.runner.history(&f.handle).await.unwrap();
    assert_eq!(
        history
            .iter()
            .map(|row| row["type"].clone())
            .collect::<Vec<_>>(),
        vec![json!("user"), json!("assistant"), json!("idle")]
    );
    assert_eq!(
        f.runner.read_transcript(&f.handle, None).await,
        Err(ReadTranscriptError::TranscriptPagesUnsupported)
    );
    assert_eq!(
        f.runner.compact(&f.handle, "compact").await,
        Err(CompactError::CompactUnsupported)
    );
    assert_eq!(
        f.runner.notify_ui(&f.handle, "toast").await,
        Err(NotifyUiError::UiNoticeUnsupported)
    );
    f.runner.close_session(&f.handle).await.unwrap();
    assert_eq!(f.mock.with(|s| s.history.len()), 3);
    assert!(!f
        .mock
        .with(|s| s.calls.iter().any(|call| call.starts_with("DELETE"))));
    assert_eq!(
        f.runner.session_status(&f.handle).await.unwrap(),
        SessionStatus::Closed
    );
    assert!(f
        .runner
        .submit(
            &f.handle,
            f.request("closed", DeliveryClass::Steer, DeliveryOrigin::Person)
        )
        .await
        .is_err());
}
#[tokio::test]
async fn history_is_paged_to_the_baseline_and_read_once() {
    let mut f = Fixture::new().await;
    f.mock.with(|s| {
        for index in 0..450 {
            s.history.push(json!({"id": format!("msg_row_{index:04}"), "time": {"created": 1}, "type": "user", "text": "x"}));
        }
        s.idle("succeeded");
    });
    let history = f.runner.history(&f.handle).await.unwrap();
    assert_eq!(history.len(), 451);
    assert_eq!(history[0]["id"], "msg_row_0000");
    assert_eq!(history[450]["type"], "idle");
    // The unseen execution behind the old idle row is reported once, then never again.
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(turn_ends(&f.emitted()).len(), 1);
    let reads = |f: &Fixture| {
        f.mock.with(|s| {
            s.calls
                .iter()
                .filter(|call| *call == "GET /api/session/ses_mock/message")
                .count()
        })
    };
    f.mock.with(|s| s.idle("succeeded"));
    let before = reads(&f);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(reads(&f) - before, 1, "reconcile read past the baseline");
    assert_eq!(turn_ends(&f.emitted()).len(), 1);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert!(turn_ends(&f.emitted()).is_empty());
}
#[tokio::test]
async fn actual_event_stream_turns_one_execution_into_one_turn() {
    use tokio_stream::StreamExt;
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    f.mock.with(|s| {
        let started = s.event("session.execution.started");
        s.step();
        s.assistant(None);
        s.idle("succeeded");
        let end = s.event("session.execution.succeeded");
        s.sse = vec![started, end.clone(), end];
    });
    let mut stream = f.runner.events(&f.handle).await.unwrap();
    let mut starts = 0;
    let mut ends = 0;
    loop {
        let event = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap();
        match event {
            Ok(event) => {
                assert_eq!(event.quality, Quality::Strong);
                starts += usize::from(matches!(event.kind, AdapterEventKind::TurnStarted { .. }));
                ends += usize::from(matches!(event.kind, AdapterEventKind::TurnEnded { .. }));
            }
            Err(_) => break,
        }
    }
    // The queued item's own execution is running when the stream ends, so it has started.
    assert_eq!((starts, ends), (2, 1));
    assert_eq!(f.writes(), 2);
}
#[tokio::test]
async fn open_session_applies_the_model_at_create() {
    let model = ModelRef {
        id: "probe".into(),
        provider_id: "probe".into(),
    };
    let f = Fixture::with_options(RunnerOptions {
        model: Some(model.clone()),
        ..options()
    })
    .await;
    assert_eq!(
        f.mock.with(|s| s.created_with["model"].clone()),
        json!({"id": "probe", "providerID": "probe"})
    );
    f.mock.with(|s| s.drop_model = true);
    assert_eq!(
        f.runner.open_session(&host(), &plan()).await,
        Err(OpenSessionError::TransportUnavailable),
        "a session created without the requested model was admitted"
    );
}
#[tokio::test]
async fn automatic_maintenance_expires_held_work_even_with_unreachable_host() {
    let f = Fixture::new().await;
    f.recheck.mode.store(2, Ordering::SeqCst);
    f.send("held", DeliveryClass::Steer).await;
    let runner = Runner::new(
        f.mock.endpoint.clone(),
        f.ledger.clone(),
        f.recheck.clone(),
        f.clock.clone(),
        facts(),
        RunnerOptions {
            maintenance_interval: Some(Duration::from_millis(10)),
            ..options()
        },
    )
    .unwrap();
    let handle = runner
        .resume_session(&f.handle.host, &f.handle.native_id)
        .await
        .unwrap();
    f.mock
        .with(|s| s.delay_route = "/api/session/active".into());
    f.clock.0.store(161, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut ticks = tokio::time::interval(Duration::from_millis(5));
        while f.receipt("held").state == ReceiptState::Accepted {
            ticks.tick().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        f.receipt("held").state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    assert_eq!(f.writes(), 0);
    runner.close_session(&handle).await.unwrap();
}
#[tokio::test]
async fn checkpoint_survives_ledger_reopen_under_its_own_key() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    let reopened = Ledger::open(f.store.clone(), HoldLimit(60)).unwrap();
    let saved: Checkpoint = reopened
        .adapter_checkpoint(CHECKPOINT_KEY, &f.handle.id)
        .unwrap()
        .unwrap();
    assert_eq!(saved.handle, f.handle);
    assert!(saved.active);
    assert_eq!(CHECKPOINT_KEY, "opencode-v2");
    assert!(reopened
        .adapter_checkpoint::<Value>("opencode-v1", &f.handle.id)
        .unwrap()
        .is_none());
}
