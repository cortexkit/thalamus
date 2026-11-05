use super::*;
use bytes::Bytes;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use tokio::{net::TcpListener, task::JoinHandle};

#[derive(Default)]
struct MockState {
    created: u64,
    fixed_created: Option<u64>,
    rows: BTreeMap<String, Value>,
    writes: Vec<(String, Value)>,
    /// The body of every `POST /session`.
    opened: Vec<Value>,
    busy: bool,
    write_mode: u8,
    exact_reads: usize,
    exact_delay_on: usize,
    delay_route: String,
    hide_row: bool,
    html_notice: bool,
    status_unavailable: bool,
    sse: Vec<Value>,
    calls: Vec<String>,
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
fn persist(state: &mut MockState, body: &Value) -> Value {
    let id = body["messageID"].as_str().unwrap().to_owned();
    let mut part = body["parts"][0].clone();
    part["sessionID"] = json!("ses_mock");
    part["messageID"] = json!(id);
    state.created += 1;
    let created = state.fixed_created.unwrap_or(state.created);
    let row = state.rows.entry(id.clone()).or_insert_with(
        || json!({"info": {"id": id, "sessionID": "ses_mock", "role": "user"}, "parts": []}),
    );
    // OpenCode v1 writes re-enter the model loop and accumulate text for a repeated ID;
    // the mock must expose that duplicate rather than pretending the write is idempotent.
    row["parts"].as_array_mut().unwrap().push(part);
    row["info"]["time"] = json!({"created":created});
    row.clone()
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
    let query = request.uri().query().map(str::to_owned);
    let method = request.method().as_str().to_owned();
    let bytes = request.into_body().collect().await.unwrap().to_bytes();
    let body: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    let (delay, mode) = {
        let mut s = state.lock().unwrap();
        s.calls.push(format!(
            "{method} {path}{}",
            query.as_ref().map(|q| format!("?{q}")).unwrap_or_default()
        ));
        let exact = method == "GET" && path.starts_with("/session/ses_mock/message/");
        if exact {
            s.exact_reads += 1;
            if s.exact_reads == 1 {
                if let Some(clock) = &s.preflight_clock {
                    clock.0.store(161, Ordering::SeqCst);
                }
                if let Some(recheck) = &s.preflight_recheck {
                    recheck.mode.store(1, Ordering::SeqCst);
                }
            }
        }
        let delay = s.delay_route == path || (exact && s.exact_delay_on == s.exact_reads);
        (delay, s.write_mode)
    };
    if delay {
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    if method == "POST" && (path.ends_with("/prompt_async") || path.ends_with("/message")) {
        {
            let mut s = state.lock().unwrap();
            s.writes.push((path.clone(), body.clone()));
            if path.ends_with("/prompt_async") {
                s.busy = true;
            }
            if mode == 0 || mode == 2 {
                persist(&mut s, &body);
            }
        }
        if mode == 3 {
            let state = state.clone();
            let body = body.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(250)).await;
                persist(&mut state.lock().unwrap(), &body);
            });
        }
        if mode == 4 {
            return Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        }
        if mode != 0 {
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
        if path.ends_with("/prompt_async") {
            return Ok(Response::builder()
                .status(204)
                .body(Full::new(Bytes::new()))
                .unwrap());
        }
        let mut s = state.lock().unwrap();
        if s.html_notice {
            return Ok(Response::builder()
                .header("content-type", "text/html")
                .body(Full::new(Bytes::from_static(b"<!doctype html>")))
                .unwrap());
        }
        let row = s
            .rows
            .get(body["messageID"].as_str().unwrap())
            .cloned()
            .unwrap_or_else(|| persist(&mut s, &body));
        return Ok(reply(200, row));
    }
    let mut s = state.lock().unwrap();
    let response = match (method.as_str(), path.as_str()) {
        ("POST", "/session") => {
            assert_eq!(body["title"], "Managed conversation");
            s.opened.push(body.clone());
            reply(200, json!({"id": "ses_mock"}))
        }
        ("GET", "/session/ses_mock") => reply(200, json!({"id": "ses_mock"})),
        ("GET", "/session/status") => {
            if s.status_unavailable {
                reply(503, json!({}))
            } else {
                reply(
                    200,
                    if s.busy {
                        json!({"ses_mock": {"type":"busy"}})
                    } else {
                        json!({})
                    },
                )
            }
        }
        ("GET", "/session/ses_mock/message") => {
            let mut rows: Vec<Value> = s.rows.values().cloned().collect();
            rows.sort_by_key(|row| {
                (
                    row["info"]["time"]["created"].as_u64().unwrap_or(0),
                    row["info"]["id"].as_str().unwrap().to_owned(),
                )
            });
            if let Some(query) = &query {
                assert_eq!(query, "limit=2", "unexpected runner list query");
                rows = rows.into_iter().rev().take(2).collect();
                rows.reverse();
            }
            reply(200, json!(rows))
        }
        ("POST", "/session/ses_mock/abort") => {
            s.busy = false;
            reply(200, json!(true))
        }
        ("GET", "/event") => {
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
        ("GET", _) if path.starts_with("/session/ses_mock/message/") => {
            let id = path.rsplit('/').next().unwrap();
            if s.hide_row {
                reply(404, json!({"name":"MessageNotFoundError"}))
            } else {
                s.rows
                    .get(id)
                    .map(|row| reply(200, row.clone()))
                    .unwrap_or_else(|| reply(404, json!({"name":"MessageNotFoundError"})))
            }
        }
        _ => reply(404, Value::Null),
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
    fn finish(&self, name: &str, error: Option<&str>) {
        let mut state = self.state.lock().unwrap();
        state.busy = false;
        let mut info =
            json!({"id": name, "sessionID": "ses_mock", "role": "assistant", "finish": "stop"});
        info["parentID"] = state
            .writes
            .last()
            .map(|(_, body)| body["messageID"].clone())
            .unwrap_or(Value::Null);
        state.created += 1;
        info["time"] = json!({"created":state.fixed_created.unwrap_or(state.created)});
        if let Some(error) = error {
            info["error"] = json!({"name": error});
        }
        state
            .rows
            .insert(name.into(), json!({"info":info, "parts": []}));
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
#[async_trait]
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
            runner: cap(true),
            bridge: cap(true),
            steer: cap(None),
            steer_interrupts_tools: cap(false),
            queue: cap(None),
            start_turn_idle: cap(true),
            interrupt: cap(true),
            transcript_pages: cap(false),
            turn_end_quality: cap(Quality::Weak),
            hooks: cap(vec![]),
            tools: cap(ToolEntry::Native),
            replaces_builtins: cap(BTreeMap::new()),
            tool_loading: cap(ToolLoading {
                can_defer_definitions: false,
                module_tools: AlwaysLoaded::Native,
                mid_session_changes: false,
            }),
            system_notice: cap(SystemNoticeMode::Unsupported),
            ui_notice: cap(false),
            wire_only: cap(vec![]),
            emulated_history: cap(EmulatedHistory::NoPersistence),
        },
    }
}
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
impl Fixture {
    async fn new() -> Self {
        let mock = Mock::start().await;
        let scratch = crate::test_scratch_dir("opencode-runner");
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
            options(),
        )
        .unwrap();
        let handle = runner
            .open_session(
                &HostHandle {
                    id: HostId("private".into()),
                    harness: HarnessIdentity::Opencode,
                },
                &LaunchPlan {
                    arguments: vec![],
                    permission_rules: vec![],
                },
            )
            .await
            .unwrap();
        Self {
            mock,
            runner,
            ledger,
            changes,
            clock,
            recheck,
            handle,
            store,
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
            template: None,
            caller: DeliveryCaller::Core,
            hold_limit: None,
            model: None,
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
    fn receipt(&self, id: &str) -> Receipt {
        self.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
    }
    fn bind_ids(&self, request: &DeliveryRequest) -> HostDeliveryMetadata {
        let mut ledger = self.ledger.lock().unwrap();
        ledger.accept(request.clone(), self.clock.now()).unwrap();
        let ids = ids::allocate(request, self.clock.now(), &[]).unwrap();
        ledger
            .bind_host_metadata(&request.delivery_id, ids.clone())
            .unwrap();
        ids
    }
    fn writes(&self) -> usize {
        self.mock.state.lock().unwrap().writes.len()
    }
    async fn idle(&self, generation: u64, sequence: u64) {
        self.runner
            .ingest(
                &self.handle,
                EventStamp {
                    generation,
                    sequence,
                },
                json!({"type":"session.idle", "properties":{"sessionID":"ses_mock"}}),
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn launch_permission_rules_deny_each_named_permission_at_session_creation() {
    let f = Fixture::new().await;
    // The fixture's own open names no rules: the session is created with OpenCode's
    // own permissions.
    assert!(f.mock.state.lock().unwrap().opened[0]
        .get("permission")
        .is_none());
    let host = HostHandle {
        id: HostId("private".into()),
        harness: HarnessIdentity::Opencode,
    };
    f.runner
        .open_session(
            &host,
            &LaunchPlan {
                arguments: vec![],
                permission_rules: vec!["*".into()],
            },
        )
        .await
        .unwrap();
    assert_eq!(
        f.mock.state.lock().unwrap().opened[1]["permission"],
        json!([{"permission": "*", "pattern": "*", "action": "deny"}])
    );
    // An empty rule names nothing and is refused before any request.
    let refused = f
        .runner
        .open_session(
            &host,
            &LaunchPlan {
                arguments: vec![],
                permission_rules: vec![String::new()],
            },
        )
        .await;
    assert!(matches!(refused, Err(OpenSessionError::InvalidLaunchPlan)));
    assert_eq!(f.mock.state.lock().unwrap().opened.len(), 2);
}

#[tokio::test]
async fn person_204_requires_exact_history_and_resolved_retry_has_no_io() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().hide_row = true;
    let first = f.send("person", DeliveryClass::Steer).await;
    assert_eq!(
        first.state,
        ReceiptState::HandedToHost,
        "204 is not landing"
    );
    f.mock.state.lock().unwrap().hide_row = false;
    let landed = f.send("person", DeliveryClass::Steer).await;
    assert_eq!(
        landed.state,
        ReceiptState::Landed {
            via: LandedVia::Native,
            evidence: LandedEvidence::HostHistory {
                message_id: first.host_metadata.as_ref().unwrap().message_id.clone()
            }
        }
    );
    let calls = f.mock.state.lock().unwrap().calls.len();
    assert_eq!(f.send("person", DeliveryClass::Steer).await, landed);
    assert_eq!(f.mock.state.lock().unwrap().calls.len(), calls);
    assert_eq!(f.writes(), 1);
    assert_eq!(landed.host_metadata.unwrap().encoding, ENCODING);
    let mut changed = f.request("person", DeliveryClass::Steer, DeliveryOrigin::Person);
    changed.text.push('!');
    assert!(f.runner.submit(&f.handle, changed).await.is_err());
    assert_eq!(f.mock.state.lock().unwrap().calls.len(), calls);
}
#[tokio::test]
async fn ambiguous_write_never_blindly_resends() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().write_mode = 1;
    assert_eq!(
        f.send("ambiguous", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    f.mock.state.lock().unwrap().write_mode = 0;
    assert_eq!(
        f.send("ambiguous", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown,
        "404 after timeout must stay unknown"
    );
    assert_eq!(f.writes(), 1, "blind resend duplicated a v1 write");
    let outcomes = f.outcomes();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].receipt.state, ReceiptState::OutcomeUnknown);
}
#[tokio::test]
async fn timed_out_write_can_land_by_later_history_resolution() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().write_mode = 1;
    assert_eq!(
        f.send("late", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    let body = f.mock.state.lock().unwrap().writes[0].1.clone();
    persist(&mut f.mock.state.lock().unwrap(), &body);
    assert!(matches!(
        f.send("late", DeliveryClass::Steer).await.state,
        ReceiptState::Landed { .. }
    ));
    let outcomes = f.outcomes();
    assert_eq!(outcomes.len(), 2);
    assert!(!outcomes[0].resolves_unknown());
    assert!(outcomes[1].resolves_unknown());
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn ambiguous_but_persisted_write_is_read_back_not_repeated() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().write_mode = 2;
    assert!(matches!(
        f.send("persisted", DeliveryClass::Steer).await.state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn exact_preflight_and_canonical_origin_reject_conflicting_history() {
    for mismatch in 0..6 {
        let f = Fixture::new().await;
        let request = f.request("conflict", DeliveryClass::Steer, DeliveryOrigin::Person);
        let ids = f.bind_ids(&request);
        let body = json!({"messageID":ids.message_id.0, "parts":[{"id": ids.part_id, "type":"text", "text":request.text, "synthetic":false}]});
        let mut row = persist(&mut f.mock.state.lock().unwrap(), &body);
        match mismatch {
            0 => row["parts"][0]["text"] = json!("other bytes"),
            1 => row["parts"][0]["synthetic"] = json!(true),
            2 => row["info"]["sessionID"] = json!("ses_other"),
            3 => {
                let part = row["parts"][0].clone();
                row["parts"].as_array_mut().unwrap().push(part);
            }
            4 => row["parts"][0]["id"] = json!("prt_other"),
            _ => row["info"]["role"] = json!("assistant"),
        }
        f.mock
            .state
            .lock()
            .unwrap()
            .rows
            .insert(ids.message_id.0, row);
        assert_eq!(
            f.runner.submit(&f.handle, request).await.unwrap().state,
            ReceiptState::OutcomeUnknown,
            "mismatched canonical row {mismatch}"
        );
        assert_eq!(f.writes(), 0);
    }
}
#[tokio::test]
async fn preexisting_exact_history_lands_without_write() {
    let f = Fixture::new().await;
    let request = f.request("existing", DeliveryClass::Steer, DeliveryOrigin::Person);
    let ids = f.bind_ids(&request);
    persist(
        &mut f.mock.state.lock().unwrap(),
        &json!({"messageID":ids.message_id.0, "parts":[{"id":ids.part_id, "type":"text", "text":request.text, "synthetic":false}]}),
    );
    assert!(matches!(
        f.runner.submit(&f.handle, request).await.unwrap().state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(f.writes(), 0);
}
#[tokio::test]
async fn mock_repeated_message_id_really_duplicates_text() {
    let f = Fixture::new().await;
    let body = json!({"messageID":"msg_duplicate", "parts":[{"id":"prt_duplicate", "type":"text", "text":"twice"}]});
    // These bounds only stop a mock HTTP request from hanging; the test asserts no timing.
    f.runner
        .inner
        .http
        .write(
            "/session/ses_mock/prompt_async",
            body.clone(),
            true,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    f.runner
        .inner
        .http
        .write(
            "/session/ses_mock/prompt_async",
            body,
            true,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(
        f.mock.state.lock().unwrap().rows["msg_duplicate"]["parts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}
#[tokio::test]
async fn queue_waits_for_epoch_end_and_rechecks_at_handoff() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    assert_eq!(
        f.send("queued", DeliveryClass::Queue).await.state,
        ReceiptState::Accepted,
        "queued work started before epoch end"
    );
    assert_eq!(f.writes(), 1);
    assert_eq!(f.recheck.calls.load(Ordering::SeqCst), 2);
    f.recheck.mode.store(1, Ordering::SeqCst);
    f.mock.finish("zz_end", None);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(
        f.receipt("queued").state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn repeated_idle_does_not_drain_next_epoch() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued_one", DeliveryClass::Queue).await;
    f.send("queued_two", DeliveryClass::Queue).await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.mock.finish("zz_first", None);
    f.idle(generation, 1).await;
    assert_eq!(f.writes(), 2);
    f.idle(generation, 2).await;
    f.idle(generation, 3).await;
    assert_eq!(f.writes(), 2, "repeated idle drained the next epoch");
    assert_eq!(f.receipt("queued_two").state, ReceiptState::Accepted);
    f.mock.finish("zz_second", None);
    f.idle(generation, 4).await;
    assert_eq!(f.writes(), 3);
}
#[tokio::test]
async fn notice_never_uses_person_origin() {
    let f = Fixture::new().await;
    let request = f.request("notice", DeliveryClass::Steer, DeliveryOrigin::SystemNotice);
    let receipt = f.runner.submit(&f.handle, request.clone()).await.unwrap();
    assert!(
        matches!(
            receipt.state,
            ReceiptState::Landed {
                via: LandedVia::Emulated,
                ..
            }
        ),
        "notice origin was not preserved"
    );
    let state = f.mock.state.lock().unwrap();
    assert_eq!(
        state.writes[0].0, "/session/ses_mock/message",
        "notice was sent as a person prompt"
    );
    assert_eq!(
        state.writes[0].1["parts"][0]["synthetic"], true,
        "notice lost synthetic origin"
    );
    assert_eq!(
        state.writes[0].1["parts"][0]["text"]
            .as_str()
            .unwrap()
            .as_bytes(),
        request.text.as_bytes()
    );
    assert_eq!(state.writes[0].1["noReply"], true);
    assert!(!state.busy);
}
#[tokio::test]
async fn ambiguous_notice_retries_only_read_history() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().write_mode = 1;
    let request = f.request(
        "notice_lost",
        DeliveryClass::Queue,
        DeliveryOrigin::SystemNotice,
    );
    assert_eq!(
        f.runner
            .submit(&f.handle, request.clone())
            .await
            .unwrap()
            .state,
        ReceiptState::OutcomeUnknown
    );
    f.mock.state.lock().unwrap().write_mode = 0;
    assert_eq!(
        f.runner
            .submit(&f.handle, request.clone())
            .await
            .unwrap()
            .state,
        ReceiptState::OutcomeUnknown
    );
    assert_eq!(f.writes(), 1);
    let body = f.mock.state.lock().unwrap().writes[0].1.clone();
    persist(&mut f.mock.state.lock().unwrap(), &body);
    assert!(matches!(
        f.runner.submit(&f.handle, request).await.unwrap().state,
        ReceiptState::Landed {
            via: LandedVia::Emulated,
            ..
        }
    ));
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
    assert!(matches!(
        f.receipt("held").state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn preflight_timeout_holds_and_landing_timeout_is_unknown() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().exact_delay_on = 1;
    assert_eq!(
        f.send("preflight", DeliveryClass::Steer).await.state,
        ReceiptState::Accepted
    );
    assert_eq!(f.writes(), 0);
    f.mock.state.lock().unwrap().exact_delay_on = 0;
    assert!(matches!(
        f.send("preflight", DeliveryClass::Steer).await.state,
        ReceiptState::Landed { .. }
    ));
    let g = Fixture::new().await;
    g.mock.state.lock().unwrap().exact_delay_on = 2;
    assert_eq!(
        g.send("landing", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    g.mock.state.lock().unwrap().exact_delay_on = 0;
    assert!(matches!(
        g.send("landing", DeliveryClass::Steer).await.state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(g.writes(), 1);
}

#[tokio::test]
async fn stream_drop_reconciles_status_history_and_unresolved_ids_before_queue() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().hide_row = true;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    f.mock.finish("zz_end", None);
    let session = f.runner.session(&f.handle).unwrap();
    let mut adapter_events = session.lock().await.events.subscribe();
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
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
    assert_eq!(
        f.writes(),
        1,
        "unresolved ID must fence the queue after a stream drop"
    );
    let calls = f.mock.state.lock().unwrap().calls.clone();
    assert!(calls.iter().any(|path| path == "GET /session/status"));
    assert!(calls
        .iter()
        .any(|path| path == "GET /session/ses_mock/message?limit=2"));
    assert_eq!(f.receipt("active").state, ReceiptState::OutcomeUnknown);
    f.mock.state.lock().unwrap().hide_row = false;
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 2);
    assert!(matches!(
        f.receipt("active").state,
        ReceiptState::Landed { .. }
    ));
}

#[tokio::test]
async fn stream_drop_without_process_status_reports_unknown_reason() {
    let f = Fixture::new().await;
    let session = f.runner.session(&f.handle).unwrap();
    let mut adapter_events = session.lock().await.events.subscribe();
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.mock.state.lock().unwrap().status_unavailable = true;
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
async fn actual_sse_idle_repeats_and_eof_are_reconciled() {
    use tokio_stream::StreamExt;
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued_one", DeliveryClass::Queue).await;
    f.send("queued_two", DeliveryClass::Queue).await;
    f.mock.finish("zz_end", None);
    f.mock.state.lock().unwrap().sse =
        vec![json!({"type":"session.idle", "properties":{"sessionID":"ses_mock"}}); 2];
    let mut stream = f.runner.events(&f.handle).await.unwrap();
    let mut ends = 0;
    loop {
        // This only stops a hung event stream; elapsed time is not under test.
        let event = tokio::time::timeout(Duration::from_secs(30), stream.next())
            .await
            .unwrap()
            .unwrap();
        match event {
            Ok(event) => {
                assert_eq!(event.quality, Quality::Weak);
                if matches!(event.kind, AdapterEventKind::TurnEnded { .. }) {
                    ends += 1;
                }
            }
            Err(_) => break,
        }
    }
    assert_eq!(ends, 1);
    assert_eq!(f.writes(), 2);
    assert_eq!(f.receipt("queued_two").state, ReceiptState::Accepted);
}
#[tokio::test]
async fn idle_never_claims_success_and_retains_abort_error() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    let mut events = lock.lock().await.events.subscribe();
    f.runner.interrupt(&f.handle, "cancel").await.unwrap();
    f.idle(generation, 1).await;
    assert_eq!(f.writes(), 1, "idle preceded terminal assistant evidence");
    assert!(events.try_recv().is_err());
    f.mock.finish("zz_abort", Some("MessageAbortedError"));
    f.idle(generation, 2).await;
    let start = events.try_recv().unwrap().unwrap();
    assert!(matches!(start.kind, AdapterEventKind::TurnStarted { .. }));
    let end = events.try_recv().unwrap().unwrap();
    assert!(matches!(
        end.kind,
        AdapterEventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        }
    ));
    assert_eq!(end.quality, Quality::Weak);
    assert_eq!(f.writes(), 2);
}
#[tokio::test]
async fn provider_error_must_agree_with_final_history() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    f.runner.ingest(&f.handle, EventStamp { generation, sequence:1 }, json!({"type":"session.error", "properties":{"sessionID":"ses_mock", "error":{"name":"APIError"}}})).await.unwrap();
    f.mock.finish("zz_error", None);
    f.idle(generation, 2).await;
    assert_eq!(
        f.writes(),
        1,
        "earlier failure disagreed with a successful terminal row"
    );
    f.mock.finish("zz_error", Some("APIError"));
    f.idle(generation, 3).await;
    assert_eq!(f.writes(), 2);
}
#[tokio::test]
async fn a_prompt_refused_before_its_first_step_ends_its_turn_and_releases_the_queue() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    let mut events = lock.lock().await.events.subscribe();
    // OpenCode stored the prompt, then refused it before any model step: it never
    // went busy, wrote no assistant row, and reported the refusal only as an error.
    f.mock.state.lock().unwrap().busy = false;
    f.runner
        .ingest(
            &f.handle,
            EventStamp {
                generation,
                sequence: 1,
            },
            json!({"type":"session.error", "properties":{"sessionID":"ses_mock",
                "error":{"name":"UnknownError", "data":{"message":"Model not found"}}}}),
        )
        .await
        .unwrap();
    let mut ended = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let AdapterEventKind::TurnEnded { outcome, .. } = event.unwrap().kind {
            ended.push(outcome);
        }
    }
    assert_eq!(ended, vec![TurnOutcome::Failed]);
    assert_eq!(
        f.writes(),
        2,
        "the queued prompt is posted once the turn ends"
    );
}
/// A step a plugin refused in a hook leaves an assistant row that is never written to:
/// no part, no completion, no finish, no error. After the host reports that error and
/// goes idle, the turn ends as failed, so the next queued prompt is posted.
#[tokio::test]
async fn a_step_refused_in_a_hook_ends_its_turn_and_releases_the_queue() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    let mut events = lock.lock().await.events.subscribe();
    {
        let mut state = f.mock.state.lock().unwrap();
        state.busy = false;
        let parent = state
            .writes
            .last()
            .map(|(_, body)| body["messageID"].clone())
            .unwrap_or(Value::Null);
        state.created += 1;
        let created = state.created;
        state.rows.insert(
            "dead_step".into(),
            json!({"info": {"id": "dead_step", "sessionID": "ses_mock", "role": "assistant",
                "parentID": parent, "time": {"created": created}}, "parts": []}),
        );
    }
    f.runner
        .ingest(
            &f.handle,
            EventStamp {
                generation,
                sequence: 1,
            },
            json!({"type":"session.error", "properties":{"sessionID":"ses_mock",
                "error":{"name":"UnknownError", "data":{"message":"THALAMUS_MODEL_SEND_REFUSED"}}}}),
        )
        .await
        .unwrap();
    let mut ended = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let AdapterEventKind::TurnEnded { outcome, .. } = event.unwrap().kind {
            ended.push(outcome);
        }
    }
    assert_eq!(ended, vec![TurnOutcome::Failed]);
    assert_eq!(
        f.writes(),
        2,
        "the queued prompt is posted once the turn ends"
    );
}
/// Host housekeeping can report busy without a user message. It must neither
/// publish turn events nor leave an active turn that blocks the next queued prompt.
#[tokio::test]
async fn a_busy_report_no_turn_follows_does_not_hold_the_queue() {
    let f = Fixture::new().await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    let mut events = lock.lock().await.events.subscribe();
    f.runner
        .ingest(
            &f.handle,
            EventStamp {
                generation,
                sequence: 1,
            },
            json!({"type":"session.status", "properties":{"sessionID":"ses_mock", "status":{"type":"busy"}}}),
        )
        .await
        .unwrap();
    assert!(!lock.lock().await.checkpoint.active);
    assert!(events.try_recv().is_err());
    f.mock.state.lock().unwrap().busy = false;
    f.idle(generation, 2).await;
    assert!(events.try_recv().is_err());
    assert!(!lock.lock().await.checkpoint.active);
    f.send("queued", DeliveryClass::Queue).await;
    assert_eq!(f.writes(), 1, "the queued prompt is posted");
}

#[tokio::test]
async fn end_of_turn_busy_echo_does_not_publish_a_phantom_turn() {
    let f = Fixture::new().await;
    f.send("real", DeliveryClass::Steer).await;
    let generation = f.runner.begin_stream(&f.handle).await.unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    let mut events = lock.lock().await.events.subscribe();
    let busy = json!({"type":"session.status", "properties":{"sessionID":"ses_mock", "status":{"type":"busy"}}});
    f.runner
        .ingest(
            &f.handle,
            EventStamp {
                generation,
                sequence: 1,
            },
            busy.clone(),
        )
        .await
        .unwrap();
    f.mock.finish("zz_real", None);
    let completed = f.mock.state.lock().unwrap().rows["zz_real"]["info"].clone();
    let user = completed["parentID"].as_str().unwrap().to_owned();
    // Replay the host's final assistant update, busy, idle, session.idle, and
    // delayed summary update to the original user row, in that order. A plugin
    // observation can reconcile the finished turn before SSE consumes the busy.
    let tail = [
        json!({"type":"message.updated", "properties":{"sessionID":"ses_mock", "info":completed}}),
        busy,
        json!({"type":"session.status", "properties":{"sessionID":"ses_mock", "status":{"type":"idle"}}}),
        json!({"type":"session.idle", "properties":{"sessionID":"ses_mock"}}),
        json!({"type":"message.updated", "properties":{"sessionID":"ses_mock", "info":{"id":user,"role":"user","summary":{"title":"Summary"}}}}),
    ];
    for (index, event) in tail.into_iter().enumerate() {
        if index == 1 {
            f.runner.observe(&f.handle, event.clone()).await.unwrap();
        }
        f.runner
            .ingest(
                &f.handle,
                EventStamp {
                    generation,
                    sequence: index as u64 + 2,
                },
                event,
            )
            .await
            .unwrap();
    }
    let mut turns = Vec::new();
    while let Ok(event) = events.try_recv() {
        turns.push(event.unwrap().kind);
    }
    eprintln!("end-of-turn replay: {turns:?}");
    assert_eq!(
        turns.len(),
        2,
        "one real turn must not acquire a phantom started/stopped pair: {turns:?}"
    );
    let AdapterEventKind::TurnStarted { turn_id } = &turns[0] else {
        panic!("{turns:?}")
    };
    assert!(
        matches!(&turns[1], AdapterEventKind::TurnEnded { turn_id: ended, outcome: TurnOutcome::Succeeded } if ended == turn_id)
    );
    assert!(!lock.lock().await.checkpoint.active);
}

#[tokio::test]
async fn reconciled_busy_echo_does_not_announce_or_hold_an_epoch() {
    let f = Fixture::new().await;
    f.send("real", DeliveryClass::Steer).await;
    f.mock.finish("zz_real", None);
    f.runner.reconcile(&f.handle).await.unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    let mut events = lock.lock().await.events.subscribe();
    f.mock.state.lock().unwrap().busy = true;
    f.runner.reconcile(&f.handle).await.unwrap();
    assert!(
        !lock.lock().await.checkpoint.active,
        "a status read alone reserved an epoch"
    );
    assert!(events.try_recv().is_err());
    f.send("queued", DeliveryClass::Queue).await;
    assert_eq!(f.writes(), 2, "a status-only busy must not hold the queue");
}

#[tokio::test]
async fn a_restored_parentless_epoch_with_no_turn_is_discarded_silently() {
    for busy in [false, true] {
        let f = Fixture::new().await;
        let lock = f.runner.session(&f.handle).unwrap();
        let mut events = lock.lock().await.events.subscribe();
        {
            let mut state = lock.lock().await;
            f.runner.reserve_epoch(&mut state).unwrap();
        }
        f.mock.state.lock().unwrap().busy = busy;
        f.runner.reconcile(&f.handle).await.unwrap();
        assert!(!lock.lock().await.checkpoint.active);
        assert!(
            events.try_recv().is_err(),
            "a restored no-turn epoch published turn events"
        );
        f.send("queued", DeliveryClass::Queue).await;
        assert_eq!(f.writes(), 1);
    }
}

#[tokio::test]
async fn admission_during_a_busy_echo_does_not_invent_a_turn() {
    let f = Fixture::new().await;
    f.send("real", DeliveryClass::Steer).await;
    f.mock.finish("zz_real", None);
    f.mock.state.lock().unwrap().busy = true;
    let runner = Runner::new(
        f.mock.endpoint.clone(),
        f.ledger.clone(),
        f.recheck.clone(),
        f.clock.clone(),
        facts(),
        options(),
    )
    .unwrap();
    // Admit without a saved checkpoint, as if the host first attached after the
    // real turn finished while OpenCode still reported busy.
    let mut handle = f.handle.clone();
    handle.host.id = HostId("fresh-admission".into());
    let handle = runner
        .resume_session(&handle.host, &handle.native_id)
        .await
        .unwrap();
    let lock = runner.session(&handle).unwrap();
    let state = lock.lock().await;
    assert!(!state.checkpoint.active);
    assert_eq!(state.checkpoint.epoch, 0);
    assert_eq!(state.checkpoint.sequence, 0);
}

#[tokio::test]
async fn typed_turn_announces_at_busy_and_does_not_read_history_per_step() {
    for reconcile in [false, true] {
        let f = Fixture::new().await;
        let generation = f.runner.begin_stream(&f.handle).await.unwrap();
        let lock = f.runner.session(&f.handle).unwrap();
        let mut events = lock.lock().await.events.subscribe();
        {
            let mut state = f.mock.state.lock().unwrap();
            persist(
                &mut state,
                &json!({"messageID":"typed", "parts":[{"type":"text","text":"hello"}]}),
            );
            state.busy = true;
            state.calls.clear();
        }
        let busy = json!({"type":"session.status", "properties":{"sessionID":"ses_mock", "status":{"type":"busy"}}});
        if reconcile {
            f.runner.reconcile(&f.handle).await.unwrap();
        } else {
            f.runner
                .ingest(
                    &f.handle,
                    EventStamp {
                        generation,
                        sequence: 1,
                    },
                    busy.clone(),
                )
                .await
                .unwrap();
        }
        let started = events.try_recv().unwrap().unwrap();
        assert!(matches!(started.kind, AdapterEventKind::TurnStarted { .. }));
        assert!(lock.lock().await.checkpoint.active);
        let reads = f
            .mock
            .state
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter(|call| call.starts_with("GET /session/ses_mock/message"))
            .count();
        assert_eq!(reads, 1, "busy without an epoch reads history once");
        for sequence in 2..5 {
            f.runner
                .ingest(
                    &f.handle,
                    EventStamp {
                        generation,
                        sequence,
                    },
                    busy.clone(),
                )
                .await
                .unwrap();
        }
        assert_eq!(
            f.mock
                .state
                .lock()
                .unwrap()
                .calls
                .iter()
                .filter(|call| call.starts_with("GET /session/ses_mock/message"))
                .count(),
            reads
        );
        assert!(
            events.try_recv().is_err(),
            "model steps must not start new turns"
        );
        f.send("queued", DeliveryClass::Queue).await;
        assert_eq!(f.writes(), 0);
        {
            let mut state = f.mock.state.lock().unwrap();
            // A second message typed in the app steers the same native loop. Its
            // final assistant parents that latest user row, not the original one.
            persist(
                &mut state,
                &json!({"messageID":"typed-steer", "parts":[{"type":"text","text":"also this"}]}),
            );
            state.created += 1;
            let created = state.created;
            state.rows.insert("typed-final".into(), json!({"info":{"id":"typed-final","sessionID":"ses_mock","role":"assistant","parentID":"typed-steer","finish":"stop","time":{"created":created}},"parts":[]}));
            state.busy = false;
        }
        f.idle(generation, 5).await;
        let ended = events.try_recv().unwrap().unwrap();
        assert!(matches!(
            ended.kind,
            AdapterEventKind::TurnEnded {
                outcome: TurnOutcome::Succeeded,
                ..
            }
        ));
        assert_eq!(
            f.writes(),
            1,
            "a native typed steer must not hold the queued prompt"
        );
    }
}
#[tokio::test]
async fn stale_stream_frames_and_nonmonotonic_reports_are_dropped() {
    let f = Fixture::new().await;
    let old = f.runner.begin_stream(&f.handle).await.unwrap();
    let current = f.runner.begin_stream(&f.handle).await.unwrap();
    let busy = json!({"type":"session.status", "properties":{"sessionID":"ses_mock", "status":{"type":"busy"}}});
    f.runner
        .ingest(
            &f.handle,
            EventStamp {
                generation: old,
                sequence: 100,
            },
            busy.clone(),
        )
        .await
        .unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    assert!(!lock.lock().await.checkpoint.active);
    f.runner
        .ingest(
            &f.handle,
            EventStamp {
                generation: current,
                sequence: 2,
            },
            busy.clone(),
        )
        .await
        .unwrap();
    let sequence = lock.lock().await.checkpoint.sequence;
    f.runner
        .ingest(
            &f.handle,
            EventStamp {
                generation: current,
                sequence: 1,
            },
            busy,
        )
        .await
        .unwrap();
    assert_eq!(lock.lock().await.checkpoint.sequence, sequence);
    f.runner.stream_dropped(&f.handle, old).await.unwrap();
    assert_eq!(lock.lock().await.checkpoint.generation, current);
}
#[tokio::test]
async fn restart_preserves_receipts_sequences_and_queue_epoch() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    let lock = f.runner.session(&f.handle).unwrap();
    let sequence = lock.lock().await.checkpoint.sequence;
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
    assert_eq!(f.writes(), 1);
    assert!(
        resumed
            .session(&handle)
            .unwrap()
            .lock()
            .await
            .checkpoint
            .sequence
            >= sequence
    );
    f.mock.finish("zz_end", None);
    resumed.reconcile(&handle).await.unwrap();
    assert_eq!(f.writes(), 2);
    assert!(
        resumed
            .session(&handle)
            .unwrap()
            .lock()
            .await
            .checkpoint
            .sequence
            > sequence
    );
}
#[tokio::test]
async fn reconciliation_timeouts_block_queue_and_all_control_io_is_bounded() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    f.mock.finish("zz_end", None);
    for path in ["/session/status", "/session/ses_mock/message"] {
        f.mock.state.lock().unwrap().delay_route = path.into();
        assert!(f.runner.reconcile(&f.handle).await.is_err());
        assert_eq!(f.writes(), 1);
        assert_eq!(f.receipt("queued").state, ReceiptState::Accepted);
    }
    f.mock.state.lock().unwrap().delay_route = "/session/ses_mock/abort".into();
    assert_eq!(
        f.runner.interrupt(&f.handle, "abort").await,
        Err(InterruptError::TransportUnavailable)
    );
    f.mock.state.lock().unwrap().delay_route = "/session/ses_mock".into();
    assert_eq!(
        f.runner
            .resume_session(&f.handle.host, &f.handle.native_id)
            .await,
        Err(ResumeSessionError::TransportUnavailable)
    );
    f.mock.state.lock().unwrap().delay_route = "/session".into();
    assert_eq!(
        f.runner
            .open_session(
                &f.handle.host,
                &LaunchPlan {
                    arguments: vec![],
                    permission_rules: vec![]
                }
            )
            .await,
        Err(OpenSessionError::TransportUnavailable)
    );
    f.mock.state.lock().unwrap().delay_route.clear();
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 2);
}
#[tokio::test]
async fn transcript_is_complete_close_retains_host_history_and_unsupported_operations_refuse() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.mock.finish("zz_end", None);
    let history = f.runner.history(&f.handle).await.unwrap();
    assert_eq!(history.len(), 2);
    assert!(history.iter().any(|row| row["info"]["role"] == "assistant"));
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
    assert!(!*f
        .runner
        .host_facts(&f.handle)
        .await
        .unwrap()
        .capabilities
        .transcript_pages
        .value());
    f.runner.close_session(&f.handle).await.unwrap();
    assert_eq!(f.mock.state.lock().unwrap().rows.len(), 2);
    assert!(!f
        .mock
        .state
        .lock()
        .unwrap()
        .calls
        .iter()
        .any(|call| call.starts_with("DELETE")));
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
async fn notice_html_is_not_acceptance_and_queue_notice_waits_for_boundary() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    let request = f.request("notice", DeliveryClass::Queue, DeliveryOrigin::SystemNotice);
    assert_eq!(
        f.runner.submit(&f.handle, request).await.unwrap().state,
        ReceiptState::Accepted
    );
    f.mock.finish("zz_end", None);
    f.mock.state.lock().unwrap().html_notice = true;
    f.runner.reconcile(&f.handle).await.unwrap();
    // An HTML response cannot confirm persistence. A separate history GET that matches
    // the exact ID, bytes and origin can still confirm the delivery independently.
    assert!(matches!(
        f.receipt("notice").state,
        ReceiptState::Landed {
            via: LandedVia::Emulated,
            ..
        }
    ));
    assert_eq!(f.writes(), 2);
}
#[tokio::test]
async fn endpoint_rejects_public_unauthenticated_and_path_scoped_servers() {
    let f = Fixture::new().await;
    for base_url in [
        "http://example.com:80",
        "https://127.0.0.1:1234",
        "http://127.0.0.1:1234/path",
        "http://127.0.0.1:1234?query",
        "http://127.0.0.1",
    ] {
        assert!(Runner::new(
            ServerEndpoint {
                base_url: base_url.into(),
                password: "secret".into()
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

#[tokio::test]
async fn handoff_rechecks_currentness_and_deadline_after_preflight() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().preflight_recheck = Some(f.recheck.clone());
    assert_eq!(
        f.send("policy_changed", DeliveryClass::Steer).await.state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(f.writes(), 0);
    let g = Fixture::new().await;
    g.mock.state.lock().unwrap().preflight_clock = Some(g.clock.clone());
    assert_eq!(
        g.send("expired", DeliveryClass::Steer).await.state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    assert_eq!(g.writes(), 0);
}
#[tokio::test]
async fn previous_terminal_assistant_cannot_end_a_new_prompt_epoch() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().rows.insert("zz_previous".into(), json!({"info":{"id":"zz_previous", "sessionID":"ses_mock", "parentID":"msg_previous", "role":"assistant", "finish":"stop"}, "parts":[]}));
    f.send("new_prompt", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    f.mock.state.lock().unwrap().busy = false;
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(
        f.writes(),
        1,
        "previous assistant ended the new optimistic epoch"
    );
    assert_eq!(f.receipt("queued").state, ReceiptState::Accepted);
    f.mock.finish("zz_current", None);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 2);
}
#[tokio::test]
async fn automatic_maintenance_expires_held_work_even_with_unreachable_host() {
    let f = Fixture::new().await;
    f.recheck.mode.store(2, Ordering::SeqCst);
    f.send("held", DeliveryClass::Steer).await;
    let mut opts = options();
    opts.maintenance_interval = Some(Duration::from_millis(10));
    let runner = Runner::new(
        f.mock.endpoint.clone(),
        f.ledger.clone(),
        f.recheck.clone(),
        f.clock.clone(),
        facts(),
        opts,
    )
    .unwrap();
    let handle = runner
        .resume_session(&f.handle.host, &f.handle.native_id)
        .await
        .unwrap();
    f.mock.state.lock().unwrap().delay_route = "/session/status".into();
    f.clock.0.store(161, Ordering::SeqCst);
    // This only stops a stuck maintenance poll; elapsed time is not under test.
    tokio::time::timeout(Duration::from_secs(30), async {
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
async fn host_metadata_is_immutable_and_survives_ledger_reopen() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().exact_delay_on = 1;
    let receipt = f.send("metadata", DeliveryClass::Steer).await;
    let mut changed = receipt.host_metadata.clone().unwrap();
    changed.encoding.push_str("-changed");
    assert!(matches!(
        f.ledger
            .lock()
            .unwrap()
            .bind_host_metadata(&receipt.request.delivery_id, changed),
        Err(LedgerError::Refused(
            LedgerRefusal::DeliveryIdMetadataMismatch
        ))
    ));
    assert_eq!(f.receipt("metadata"), receipt);
    let reopened = Ledger::open(f.store.clone(), HoldLimit(60)).unwrap();
    assert_eq!(
        reopened
            .record(&receipt.request.delivery_id)
            .unwrap()
            .unwrap(),
        receipt
    );
    let saved: Checkpoint = reopened
        .adapter_checkpoint(CHECKPOINT_KEY, &f.handle.id)
        .unwrap()
        .unwrap();
    assert_eq!(saved.handle, f.handle);
    assert!(f.outcomes().is_empty());
}
#[tokio::test]
async fn html_without_exact_history_evidence_remains_unknown() {
    let f = Fixture::new().await;
    {
        let mut state = f.mock.state.lock().unwrap();
        state.html_notice = true;
        state.hide_row = true;
    }
    let request = f.request("html", DeliveryClass::Steer, DeliveryOrigin::SystemNotice);
    assert_eq!(
        f.runner.submit(&f.handle, request).await.unwrap().state,
        ReceiptState::OutcomeUnknown
    );
    assert_eq!(f.writes(), 1);
}

#[tokio::test]
async fn dropped_write_connection_is_unknown_without_blind_retry() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().write_mode = 4;
    assert_eq!(
        f.send("dropped", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    f.mock.state.lock().unwrap().write_mode = 0;
    assert_eq!(
        f.send("dropped", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn delayed_inflight_commit_resolves_after_an_initial_404() {
    let f = Fixture::new().await;
    f.mock.state.lock().unwrap().write_mode = 3;
    assert_eq!(
        f.send("inflight", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    let id = f.receipt("inflight").host_metadata.unwrap().message_id.0;
    // This only stops a stuck mock-state poll; elapsed time is not under test.
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut ticks = tokio::time::interval(Duration::from_millis(10));
        while !f.mock.state.lock().unwrap().rows.contains_key(&id) {
            ticks.tick().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        f.send("inflight", DeliveryClass::Steer).await.state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn stream_handshake_timeout_reconciles_before_queue_handoff() {
    use tokio_stream::StreamExt;
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    f.mock.finish("zz_end", None);
    f.mock.state.lock().unwrap().delay_route = "/event".into();
    let mut stream = f.runner.events(&f.handle).await.unwrap();
    loop {
        // This only stops a hung event stream; elapsed time is not under test.
        if tokio::time::timeout(Duration::from_secs(30), stream.next())
            .await
            .unwrap()
            .unwrap()
            .is_err()
        {
            break;
        }
    }
    assert_eq!(f.writes(), 2);
    assert!(matches!(
        f.receipt("queued").state,
        ReceiptState::Landed { .. }
    ));
}

#[tokio::test]
async fn version_one_receipts_upgrade_without_changing_states() {
    let f = Fixture::new().await;
    let scratch = crate::test_scratch_dir("opencode-v1-ledger-upgrade");
    std::fs::create_dir_all(&scratch).unwrap();
    let descriptor = StorageDescriptor {
        module_id: "thalamus-harness".into(),
        storage_namespace: "harness".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: scratch.join("store.sqlite").to_string_lossy().into_owned(),
        },
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    store
        .migrate(HARNESS_LEDGER_NAMESPACE, &MIGRATIONS[..1])
        .unwrap();
    let legacy = Receipt {
        request: f.request("legacy", DeliveryClass::Queue, DeliveryOrigin::Person),
        state: ReceiptState::Accepted,
        accepted_at: Timestamp(0),
        hold_deadline: Timestamp(60),
        updated_at: Timestamp(0),
        host_metadata: None,
    };
    let json = serde_json::to_string(&legacy).unwrap();
    assert!(!json.contains("host_metadata"));
    store.with_conn(|connection| {
        connection.execute("INSERT INTO harness_delivery (id, session, state, receipt, caller_namespace, caller_id) VALUES (?1, ?2, 'accepted', ?3, 'core', ?1)", (&legacy.request.delivery_id.0, &legacy.request.session.0, &json))?;
        Ok(())
    }).unwrap();
    let mut upgraded = Ledger::open(store.clone(), HoldLimit(60)).unwrap();
    store.with_conn(|connection| {
        let mut query = connection.prepare("SELECT version FROM cortexkit_schema_version WHERE namespace = ?1 ORDER BY version")?;
        let versions = query.query_map([HARNESS_LEDGER_NAMESPACE], |row| row.get::<_, u32>(0))?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(versions, vec![1, 2, 3, 4, 5]);
        for table in ["harness_callback_refusal", "harness_adapter_checkpoint"] {
            assert!(connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name = ?1 AND type = 'table')", [table], |row| row.get::<_, bool>(0))?);
        }
        Ok(())
    }).unwrap();
    assert_eq!(
        upgraded
            .record(&legacy.request.delivery_id)
            .unwrap()
            .unwrap(),
        legacy
    );
    let bound = upgraded
        .bind_host_metadata(
            &legacy.request.delivery_id,
            ids::allocate(&legacy.request, f.clock.now(), &[]).unwrap(),
        )
        .unwrap();
    assert_eq!(bound.state, ReceiptState::Accepted);
    upgraded
        .save_adapter_checkpoint(CHECKPOINT_KEY, &f.handle.id, &json!({"sequence":42}))
        .unwrap();
    assert_eq!(
        upgraded
            .adapter_checkpoint::<Value>(CHECKPOINT_KEY, &f.handle.id)
            .unwrap(),
        Some(json!({"sequence":42}))
    );
}

#[tokio::test]
async fn busy_native_steer_keeps_epoch_and_reconciles_latest_parent_history() {
    let f = Fixture::new().await;
    f.send("initial", DeliveryClass::Steer).await;
    f.runner.reconcile(&f.handle).await.unwrap();
    let lock = f.runner.session(&f.handle).unwrap();
    let epoch = lock.lock().await.checkpoint.epoch;
    f.send("busy_steer", DeliveryClass::Steer).await;
    assert_eq!(lock.lock().await.checkpoint.epoch, epoch);
    f.send("queued", DeliveryClass::Queue).await;
    assert_eq!(f.writes(), 2);
    f.mock.finish("zz_steered", None);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 3);
    assert!(!f
        .mock
        .state
        .lock()
        .unwrap()
        .calls
        .iter()
        .any(|path| path.ends_with("/abort")));
}
#[tokio::test]
async fn a_terminal_race_cannot_end_epoch_before_latest_steer_is_consumed() {
    let f = Fixture::new().await;
    f.send("initial", DeliveryClass::Steer).await;
    f.mock.finish("zz_initial", None);
    f.send("racing_steer", DeliveryClass::Steer).await;
    f.send("queued", DeliveryClass::Queue).await;
    f.mock.state.lock().unwrap().busy = false;
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(
        f.writes(),
        2,
        "old terminal assistant released the queue ahead of the latest handoff"
    );
    f.mock.finish("zz_racing", None);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 3);
}

#[tokio::test]
async fn steer_after_abort_waits_for_the_aborted_epoch_outcome() {
    let f = Fixture::new().await;
    f.send("initial", DeliveryClass::Steer).await;
    f.runner.interrupt(&f.handle, "stop").await.unwrap();
    assert_eq!(
        f.send("after_abort", DeliveryClass::Steer).await.state,
        ReceiptState::Accepted
    );
    assert_eq!(f.writes(), 1);
    f.mock.finish("zz_aborted", Some("MessageAbortedError"));
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 2);
    assert!(matches!(
        f.receipt("after_abort").state,
        ReceiptState::Landed {
            via: LandedVia::Native,
            ..
        }
    ));
}
#[tokio::test]
async fn busy_notice_can_be_the_terminal_assistant_parent_without_becoming_a_person() {
    let f = Fixture::new().await;
    f.send("initial", DeliveryClass::Steer).await;
    let notice = f.request(
        "busy_notice",
        DeliveryClass::Steer,
        DeliveryOrigin::SystemNotice,
    );
    assert!(matches!(
        f.runner.submit(&f.handle, notice).await.unwrap().state,
        ReceiptState::Landed {
            via: LandedVia::Emulated,
            ..
        }
    ));
    f.send("queued", DeliveryClass::Queue).await;
    f.mock.finish("zz_notice_parent", None);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 3);
    assert_eq!(
        f.mock.state.lock().unwrap().writes[1].0,
        "/session/ses_mock/message"
    );
}

#[tokio::test]
async fn ascending_host_ids_preserve_tied_timestamp_handoff_order() {
    let f = Fixture::new().await;
    f.clock.0.store(1_700_000_000_000, Ordering::SeqCst);
    let before = "msg_bcfe5680006400000000000000";
    {
        let mut state = f.mock.state.lock().unwrap();
        state.fixed_created = Some(1_700_000_000_000);
        persist(
            &mut state,
            &json!({"messageID":before, "parts":[{"id":"prt_bcfe5680006500000000000000", "type":"text", "text":"earlier host message"}]}),
        );
    }
    let delivered = f.send("delivery/example", DeliveryClass::Steer).await;
    assert!(matches!(delivered.state, ReceiptState::Landed { .. }));
    let ids = delivered.host_metadata.unwrap();
    let history = f.runner.history(&f.handle).await.unwrap();
    let old = history
        .iter()
        .position(|row| row["info"]["id"] == before)
        .unwrap();
    let new = history
        .iter()
        .position(|row| row["info"]["id"] == ids.message_id.0)
        .unwrap();
    assert_eq!(
        history[old]["info"]["time"]["created"],
        history[new]["info"]["time"]["created"]
    );
    assert!(
        old < new,
        "native timestamp tie sorted a delivery before its prior host message"
    );
    assert!(ids.message_id.0.as_str() > before);
    assert_eq!(f.writes(), 1);
}
#[tokio::test]
async fn held_queue_has_no_host_ids_and_first_handoff_ids_survive_retry_and_resume() {
    let f = Fixture::new().await;
    f.send("active", DeliveryClass::Steer).await;
    let held = f.send("queued", DeliveryClass::Queue).await;
    assert_eq!(held.state, ReceiptState::Accepted);
    assert!(
        held.host_metadata.is_none(),
        "queue IDs were allocated before first handoff"
    );
    f.mock.finish("zz_end", None);
    f.mock.state.lock().unwrap().write_mode = 1;
    f.runner.reconcile(&f.handle).await.unwrap();
    let unknown = f.receipt("queued");
    assert_eq!(unknown.state, ReceiptState::OutcomeUnknown);
    let ids = unknown.host_metadata.unwrap();
    f.clock.0.store(150, Ordering::SeqCst);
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
    let receipt = resumed
        .submit(
            &handle,
            f.request("queued", DeliveryClass::Queue, DeliveryOrigin::Person),
        )
        .await
        .unwrap();
    assert_eq!(receipt.state, ReceiptState::OutcomeUnknown);
    assert_eq!(receipt.host_metadata, Some(ids));
    assert_eq!(f.writes(), 2);
}

struct SwitchAdmission(std::sync::atomic::AtomicBool);
impl Admission for SwitchAdmission {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
#[tokio::test]
async fn outer_fence_refuses_handoff_after_plugin_admission_is_revoked() {
    let fixture = Fixture::new().await;
    let admission = Arc::new(SwitchAdmission(std::sync::atomic::AtomicBool::new(true)));
    let runner = Runner::new(
        fixture.mock.endpoint.clone(),
        fixture.ledger.clone(),
        fixture.recheck.clone(),
        fixture.clock.clone(),
        facts(),
        RunnerOptions {
            admission: admission.clone(),
            ..options()
        },
    )
    .unwrap();
    let handle = runner
        .resume_session(&fixture.handle.host, &fixture.handle.native_id)
        .await
        .unwrap();
    admission.0.store(false, Ordering::SeqCst);
    let result = runner
        .submit(
            &handle,
            fixture.request("outer-fence", DeliveryClass::Steer, DeliveryOrigin::Person),
        )
        .await;
    assert!(
        matches!(result, Err(RunnerError::NotAdmitted)),
        "outer fence allowed prompt handoff"
    );
    assert!(
        fixture.mock.state.lock().unwrap().writes.is_empty(),
        "unadmitted prompt reached host"
    );
}
#[tokio::test]
async fn runner_cannot_admit_a_session_without_recorded_plugin_admission() {
    let fixture = Fixture::new().await;
    let runner = Runner::new(
        fixture.mock.endpoint.clone(),
        fixture.ledger.clone(),
        fixture.recheck.clone(),
        fixture.clock.clone(),
        facts(),
        RunnerOptions {
            admission: Arc::new(Unadmitted),
            ..options()
        },
    )
    .unwrap();
    let result = runner
        .resume_session(&fixture.handle.host, &fixture.handle.native_id)
        .await;
    assert!(
        matches!(result, Err(ResumeSessionError::NotAdmitted)),
        "session admitted without plugin admission"
    );
    assert!(fixture.mock.state.lock().unwrap().writes.is_empty());
}

#[tokio::test]
async fn steady_step_reads_no_host_history() {
    let f = Fixture::new().await;
    {
        let mut state = f.mock.state.lock().unwrap();
        for index in 0..20_000 {
            let id = format!("old-{index:05}");
            state.rows.insert(id.clone(), json!({"info":{"id":id,"sessionID":"ses_mock","role":"user","time":{"created":index}},"parts":[{"type":"text","text":"old bytes"}]}));
        }
        state.calls.clear();
    }
    for _ in 0..3 {
        assert_eq!(
            f.runner.model_state(&f.handle).await.unwrap(),
            SessionStatus::Idle
        );
    }
    let state = f.mock.state.lock().unwrap();
    assert_eq!(
        state
            .calls
            .iter()
            .filter(|call| call.starts_with("GET /session/ses_mock/message"))
            .count(),
        0,
        "model-state polling read message history: {:?}",
        state.calls
    );
    assert_eq!(state.calls.len(), 3);
}

#[tokio::test]
async fn reserved_native_ids_survive_maintenance_and_post_only_when_released() {
    let f = Fixture::new().await;
    let request = f.request("staged", DeliveryClass::Steer, DeliveryOrigin::Person);
    let prepared = f
        .runner
        .prepare_ids(&f.handle, request.clone())
        .await
        .unwrap();
    let ids = prepared.host_metadata.clone().expect("reserved native ids");
    assert_eq!(prepared.state, ReceiptState::Accepted);
    assert_eq!(f.writes(), 0);
    f.runner.reconcile(&f.handle).await.unwrap();
    assert_eq!(f.writes(), 0, "maintenance bypassed staging");
    let retry = f
        .runner
        .prepare_ids(&f.handle, request.clone())
        .await
        .unwrap();
    assert_eq!(retry.host_metadata, Some(ids.clone()));
    let delivered = f.runner.submit(&f.handle, request).await.unwrap();
    assert!(matches!(delivered.state, ReceiptState::Landed { .. }));
    assert_eq!(delivered.host_metadata, Some(ids));
    assert_eq!(f.writes(), 1);
}
