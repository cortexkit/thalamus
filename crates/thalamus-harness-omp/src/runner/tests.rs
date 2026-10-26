use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::{mpsc, oneshot},
};
use tokio_stream::StreamExt;

fn fixture(index: usize) -> Value {
    serde_json::from_str(
        include_str!("../../fixtures/measured.jsonl")
            .lines()
            .nth(index)
            .unwrap(),
    )
    .unwrap()
}
struct ClockNow(AtomicU64);
impl Clock for ClockNow {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.load(Ordering::SeqCst))
    }
}
struct Gate(AtomicBool);
impl Admission for Gate {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
struct Recheck {
    current: AtomicBool,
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
        Ok(self.current.load(Ordering::SeqCst))
    }
}
struct FakeState {
    data: Value,
    commands: Vec<Value>,
    resume: Vec<Option<NativeSession>>,
    events: Option<mpsc::UnboundedSender<Value>>,
    exit: Option<oneshot::Sender<ExitReason>>,
    refuse: bool,
    drop_ack: bool,
}
struct Fake {
    state: Arc<Mutex<FakeState>>,
}
#[async_trait]
impl Launcher for Fake {
    async fn launch(
        &self,
        _: &HostHandle,
        resume: Option<&NativeSession>,
    ) -> Result<OmpStdio, LaunchError> {
        let (stdin, input) = tokio::io::duplex(64 * 1024);
        let (mut output, stdout) = tokio::io::duplex(64 * 1024);
        let (events, mut rx) = mpsc::unbounded_channel();
        let (exit, exited) = oneshot::channel();
        {
            let mut s = self.state.lock().unwrap();
            s.resume.push(resume.cloned());
            s.events = Some(events);
            s.exit = Some(exit);
        }
        let state = self.state.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(input).lines();
            loop {
                let value = tokio::select! {
                    event = rx.recv() => match event { Some(value) => value, None => break },
                    line = lines.next_line() => {
                        let Ok(Some(line)) = line else { break; };
                        let command: Value = serde_json::from_str(&line).unwrap();
                        let mut s = state.lock().unwrap(); s.commands.push(command.clone());
                        let mut reply = match command["type"].as_str().unwrap() {
                            "get_state" => { let mut value: Value = serde_json::from_str(include_str!("../../fixtures/state-projection.json")).unwrap(); value["data"] = s.data.clone(); value },
                            "prompt" if s.drop_ack => continue,
                            "prompt" if s.refuse => json!({"type":"response", "command":"prompt", "success":false, "error":"refused"}),
                            "prompt" => fixture(1),
                            "abort_and_restore_queue" => fixture(6),
                            _ => panic!("unexpected wire command {command}"),
                        };
                        reply["id"] = command["id"].clone(); reply
                    }
                };
                let mut bytes = serde_json::to_vec(&value).unwrap();
                bytes.push(b'\n');
                if output.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
        Ok(OmpStdio {
            stdin: Box::new(stdin),
            stdout: Box::new(stdout),
            exited: Box::pin(async move { exited.await.unwrap_or(ExitReason::Unknown) }),
        })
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
            steer_interrupts_tools: cap(false),
            queue: cap(None),
            start_turn_idle: cap(false),
            interrupt: cap(false),
            transcript_pages: cap(false),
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
            ui_notice: cap(false),
            wire_only: cap(vec![]),
            emulated_history: cap(EmulatedHistory::NoPersistence),
        },
    }
}
fn host() -> HostHandle {
    HostHandle {
        id: HostId("private".into()),
        harness: HarnessIdentity::Omp,
    }
}
fn plan() -> LaunchPlan {
    LaunchPlan {
        arguments: vec![],
        permission_rules: vec![],
    }
}
struct Fixture {
    runner: Runner,
    ledger: Arc<Mutex<Ledger>>,
    fake: Arc<Fake>,
    current: Arc<Recheck>,
    gate: Arc<Gate>,
    clock: Arc<ClockNow>,
    handle: SessionHandle,
    events: EventStream,
    seen: Vec<AdapterEvent>,
    file: std::path::PathBuf,
    _dir: tempfile::TempDir,
}
impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("native.jsonl");
        let mut state: Value =
            serde_json::from_str(include_str!("../../fixtures/state-projection.json")).unwrap();
        state["data"]["sessionFile"] = json!(file);
        std::fs::write(
            &file,
            format!(
                "{}\n",
                json!({"type":"session", "version":3, "id":state["data"]["sessionId"]})
            ),
        )
        .unwrap();
        let store = Arc::new(
            cortexkit_store::open_sqlite(&StorageDescriptor {
                module_id: "thalamus-harness".into(),
                storage_namespace: "harness".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: dir
                        .path()
                        .join("ledger.sqlite")
                        .to_string_lossy()
                        .into_owned(),
                },
            })
            .unwrap(),
        );
        let ledger = Arc::new(Mutex::new(Ledger::open(store, HoldLimit(60_000)).unwrap()));
        let fake = Arc::new(Fake {
            state: Arc::new(Mutex::new(FakeState {
                data: state["data"].clone(),
                commands: vec![],
                resume: vec![],
                events: None,
                exit: None,
                refuse: false,
                drop_ack: false,
            })),
        });
        let current = Arc::new(Recheck {
            current: AtomicBool::new(true),
            calls: AtomicU64::new(0),
        });
        let gate = Arc::new(Gate(AtomicBool::new(true)));
        let clock = Arc::new(ClockNow(AtomicU64::new(100)));
        let runner = Runner::new(
            ledger.clone(),
            current.clone(),
            clock.clone(),
            fake.clone(),
            facts(),
            RunnerOptions {
                admission: gate.clone(),
                rpc_timeout: Duration::from_millis(100),
                currentness_timeout: Duration::from_millis(100),
                maintenance_interval: None,
                transcript_page_entries: 2,
            },
        );
        let handle = runner.open_session(&host(), &plan()).await.unwrap();
        let events = runner.events(&handle).await.unwrap();
        Self {
            runner,
            ledger,
            fake,
            current,
            gate,
            clock,
            handle,
            events,
            seen: vec![],
            file,
            _dir: dir,
        }
    }
    fn request(
        &self,
        id: &str,
        text: &str,
        class: DeliveryClass,
        origin: DeliveryOrigin,
    ) -> DeliveryRequest {
        DeliveryRequest {
            delivery_id: DeliveryId(id.into()),
            session: self.handle.id.clone(),
            class,
            text: text.into(),
            origin,
            caller: DeliveryCaller::Core,
            hold_limit: None,
        }
    }
    async fn send(&self, id: &str, text: &str, class: DeliveryClass) -> Receipt {
        self.runner
            .submit(
                &self.handle,
                self.request(id, text, class, DeliveryOrigin::Person),
            )
            .await
            .unwrap()
    }
    fn receipt(&self, id: &str) -> ReceiptState {
        self.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .state
    }
    fn wire(&self) -> Vec<Value> {
        self.fake
            .state
            .lock()
            .unwrap()
            .commands
            .iter()
            .filter(|v| v["type"] == "prompt")
            .cloned()
            .collect()
    }
    fn input(&self, value: Value) {
        self.fake
            .state
            .lock()
            .unwrap()
            .events
            .as_ref()
            .unwrap()
            .send(value)
            .unwrap();
    }
    async fn frame(&mut self, value: Value) {
        self.input(value);
        self.flush().await;
    }
    async fn flush(&mut self) {
        self.input(json!({"type":"tool_execution_end", "toolCallId":"barrier", "isError":false}));
        tokio::time::timeout(Duration::from_secs(3), async {
            loop { let event = self.events.next().await.unwrap().unwrap(); let done = matches!(&event.kind, AdapterEventKind::ToolEnded { call_id, .. } if call_id == "barrier"); self.seen.push(event); if done { break; } }
        }).await.expect("event pump barrier");
    }
    fn state(&self, settled: bool) {
        let mut s = self.fake.state.lock().unwrap();
        s.data["isSettled"] = json!(settled);
        s.data["isStreaming"] = json!(!settled);
    }
    async fn start(&mut self) {
        self.state(false);
        self.frame(json!({"type":"agent_start"})).await;
    }
    fn append(&self, id: &str, text: &str) {
        use std::io::Write;
        let parent = self
            .rows()
            .last()
            .map(|v| v["id"].clone())
            .unwrap_or(Value::Null);
        writeln!(std::fs::OpenOptions::new().append(true).open(&self.file).unwrap(), "{}", json!({"type":"message", "id":id, "parentId":parent, "message":{"role":"user", "content":[{"type":"text", "text":text}]}})).unwrap();
    }
    fn rows(&self) -> Vec<Value> {
        std::fs::read_to_string(&self.file)
            .unwrap()
            .lines()
            .skip(1)
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    async fn result(&mut self, wire_index: usize, fixture_index: usize, settled: bool) {
        let mut value = fixture(fixture_index);
        value["id"] = self.wire()[wire_index]["id"].clone();
        value["sessionSettled"] = json!(settled);
        self.frame(value).await;
    }
    async fn settle(&mut self) {
        self.state(true);
        self.frame(fixture(5)).await;
    }
    fn ends(&self) -> Vec<TurnOutcome> {
        self.seen
            .iter()
            .filter_map(|e| match e.kind {
                AdapterEventKind::TurnEnded { outcome, .. } => Some(outcome),
                _ => None,
            })
            .collect()
    }
    async fn crash(&mut self, reason: ExitReason) {
        self.fake
            .state
            .lock()
            .unwrap()
            .exit
            .take()
            .unwrap()
            .send(reason)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let event = self.events.next().await.unwrap().unwrap();
                let done = matches!(event.kind, AdapterEventKind::HostExited { .. });
                self.seen.push(event);
                if done {
                    break;
                }
            }
        })
        .await
        .unwrap();
    }
}
fn landed(state: &ReceiptState) -> bool {
    matches!(state, ReceiptState::Landed { .. })
}

#[tokio::test]
async fn native_mapping_and_projection_ids_never_become_cursors() {
    let mut f = Fixture::new().await;
    f.append("anchor01", "old");
    let handle = f.handle.clone();
    assert_ne!(handle.id.0, handle.native_id.0);
    assert_eq!(handle.native_id.0, "01a1440e-2086-70d5-969b-1875646fadbf");
    f.send("d", "IDLE_STEER", DeliveryClass::Steer).await;
    f.start().await;
    f.frame(fixture(9)).await;
    assert!(!landed(&f.receipt("d")));
    let checkpoint = f
        .ledger
        .lock()
        .unwrap()
        .adapter_checkpoint::<Checkpoint>(CHECKPOINT, &handle.id)
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.cursor.as_deref(), Some("anchor01"));
    assert_eq!(
        checkpoint.anchors[&DeliveryId("d".into())].leaf.as_deref(),
        Some("anchor01")
    );
    assert_eq!(checkpoint.native.file, f.file);
    f.append("durable2", "IDLE_STEER");
    f.frame(fixture(9)).await;
    assert!(
        matches!(f.receipt("d"), ReceiptState::Landed { evidence:LandedEvidence::HostHistory { message_id:MessageId(ref id) }, .. } if id == "durable2")
    );
    assert!(f
        .runner
        .transcript(&handle, Some(&TranscriptCursor("msg-1".into())))
        .await
        .is_err());
}

#[tokio::test]
async fn prompt_result_false_never_releases_module_queue() {
    let mut f = Fixture::new().await;
    f.send("active", "hold", DeliveryClass::Steer).await;
    f.start().await;
    f.send("queued", "later", DeliveryClass::Queue).await;
    f.result(0, 2, false).await;
    f.runner.tick(&f.handle).await.unwrap();
    assert_eq!(f.wire().len(), 1);
    assert_eq!(f.receipt("queued"), ReceiptState::Accepted);
    assert_eq!(f.current.calls.load(Ordering::SeqCst), 1);
    f.settle().await;
    assert_eq!(f.wire().len(), 2);
    assert_eq!(f.current.calls.load(Ordering::SeqCst), 2);
    assert_eq!(f.wire()[1]["streamingBehavior"], "followUp");
    f.send("third", "still held", DeliveryClass::Queue).await;
    assert_eq!(f.wire().len(), 2);
    let mut local = Fixture::new().await;
    local.send("local", "/local", DeliveryClass::Steer).await;
    local.send("queued", "held", DeliveryClass::Queue).await;
    local.result(0, 3, false).await;
    local.runner.tick(&local.handle).await.unwrap();
    assert_eq!(local.wire().len(), 1);
}

#[tokio::test]
async fn agent_end_cannot_end_turn_and_settlement_needs_state_confirmation() {
    let mut f = Fixture::new().await;
    f.send("d", "hold", DeliveryClass::Steer).await;
    f.start().await;
    f.frame(json!({"type":"agent_end", "isTerminal":true, "yielded":true}))
        .await;
    assert!(f.ends().is_empty());
    f.frame(fixture(5)).await;
    assert!(f.ends().is_empty());
    f.state(true);
    f.fake.state.lock().unwrap().data["hasPendingAsyncWork"] = json!(true);
    f.runner.tick(&f.handle).await.unwrap();
    f.flush().await;
    assert!(f.ends().is_empty());
    {
        let mut s = f.fake.state.lock().unwrap();
        s.data["hasPendingAsyncWork"] = json!(false);
        s.data["isCompacting"] = json!(true);
    }
    f.runner.tick(&f.handle).await.unwrap();
    f.flush().await;
    assert!(f.ends().is_empty());
    f.fake.state.lock().unwrap().data["isCompacting"] = json!(false);
    f.frame(json!({"type":"message_end", "message":{"role":"assistant", "stopReason":"stop"}}))
        .await;
    f.result(0, 2, true).await;
    assert!(f.ends().is_empty());
    f.runner.tick(&f.handle).await.unwrap();
    f.flush().await;
    assert_eq!(f.ends(), vec![TurnOutcome::Succeeded]);
    assert!(f.seen.iter().all(|event| event.quality == Quality::Weak));
}

#[tokio::test]
async fn stale_queue_is_rechecked_only_at_real_handoff() {
    let mut f = Fixture::new().await;
    f.send("d", "hold", DeliveryClass::Steer).await;
    f.start().await;
    f.send("q", "stale", DeliveryClass::Queue).await;
    f.current.current.store(false, Ordering::SeqCst);
    f.settle().await;
    assert_eq!(
        f.receipt("q"),
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(f.wire().len(), 1);
}

#[tokio::test]
async fn local_command_and_early_abort_close_deliveries_without_inventing_turns() {
    for fixture_index in [3, 4] {
        let mut f = Fixture::new().await;
        f.send("local", "/local-command", DeliveryClass::Steer)
            .await;
        f.send("q", "after local", DeliveryClass::Queue).await;
        f.result(0, fixture_index, true).await;
        assert_eq!(f.receipt("local"), ReceiptState::OutcomeUnknown);
        assert_eq!(f.wire().len(), 2);
        assert!(f.ends().is_empty());
        assert!(!f
            .seen
            .iter()
            .any(|e| matches!(e.kind, AdapterEventKind::TurnStarted { .. })));
    }
}

#[tokio::test]
async fn ambiguous_persisted_matches_never_count_as_landed() {
    let mut f = Fixture::new().await;
    f.send("one", "identical", DeliveryClass::Steer).await;
    f.start().await;
    f.append("row1", "identical");
    f.append("row2", "identical");
    f.settle().await;
    assert_eq!(f.receipt("one"), ReceiptState::OutcomeUnknown);
    f.runner.tick(&f.handle).await.unwrap();
    assert_eq!(f.receipt("one"), ReceiptState::OutcomeUnknown);
}

#[tokio::test]
async fn twin_sends_with_one_stored_copy_stay_unknown_across_restart() {
    let mut f = Fixture::new().await;
    f.send("one", "twins", DeliveryClass::Steer).await;
    f.start().await;
    f.send("two", "twins", DeliveryClass::Steer).await;
    f.append("row1", "twins");
    f.crash(ExitReason::Killed).await;
    assert_eq!(f.receipt("one"), ReceiptState::OutcomeUnknown);
    assert_eq!(f.receipt("two"), ReceiptState::OutcomeUnknown);
    f.state(true);
    let handle = f
        .runner
        .resume_session(&host(), &f.handle.native_id)
        .await
        .unwrap();
    assert_eq!(handle, f.handle);
    assert_eq!(f.receipt("one"), ReceiptState::OutcomeUnknown);
    assert_eq!(f.receipt("two"), ReceiptState::OutcomeUnknown);
}

#[tokio::test]
async fn duplicate_send_and_crash_between_handoff_and_landing_never_resend() {
    let mut f = Fixture::new().await;
    f.fake.state.lock().unwrap().drop_ack = true;
    let receipt = f.send("d", "after crash", DeliveryClass::Steer).await;
    assert_eq!(receipt.state, ReceiptState::OutcomeUnknown);
    f.send("d", "after crash", DeliveryClass::Steer).await;
    assert_eq!(f.wire().len(), 1);
    f.crash(ExitReason::Exited).await;
    assert_eq!(f.receipt("d"), ReceiptState::OutcomeUnknown);
    // Persist after the exit observation to exercise resume's independent file read.
    f.append("landed1", "after crash");
    f.fake.state.lock().unwrap().drop_ack = false;
    f.state(true);
    let resumed = f
        .runner
        .resume_session(&host(), &f.handle.native_id)
        .await
        .unwrap();
    assert_eq!(resumed, f.handle);
    assert!(landed(&f.receipt("d")));
    assert_eq!(f.wire().len(), 1);
    let state = f.fake.state.lock().unwrap();
    assert_eq!(
        state.resume[1],
        Some(NativeSession {
            id: f.handle.native_id.0.clone(),
            file: f.file.clone()
        })
    );
}

#[tokio::test]
async fn notices_need_delivery_detail_and_exact_bytes_after_anchor() {
    let mut f = Fixture::new().await;
    let text = "  exact\nnotice  ";
    f.runner
        .submit(
            &f.handle,
            f.request(
                "notice",
                text,
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
            ),
        )
        .await
        .unwrap();
    assert_eq!(f.wire()[0]["message"], "/thalamus-notice notice");
    use std::io::Write;
    writeln!(std::fs::OpenOptions::new().append(true).open(&f.file).unwrap(), "{}", json!({"type":"custom_message", "id":"notice1", "parentId":null, "customType":NOTICE_CUSTOM_TYPE, "details":{"delivery_id":"notice"}, "content":text})).unwrap();
    f.result(0, 3, true).await;
    assert!(landed(&f.receipt("notice")));
    assert!(f.ends().is_empty());
    f.runner
        .submit(
            &f.handle,
            f.request(
                "wrong",
                text,
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
            ),
        )
        .await
        .unwrap();
    writeln!(std::fs::OpenOptions::new().append(true).open(&f.file).unwrap(), "{}", json!({"type":"custom_message", "id":"notice2", "parentId":"notice1", "customType":NOTICE_CUSTOM_TYPE, "details":{"delivery_id":"wrong"}, "content":"trimmed"})).unwrap();
    f.result(1, 3, true).await;
    assert_eq!(f.receipt("wrong"), ReceiptState::OutcomeUnknown);
}

#[tokio::test]
async fn interrupt_combines_abort_and_withdraws_only_never_handed_queue() {
    let mut f = Fixture::new().await;
    f.send("d", "hold", DeliveryClass::Steer).await;
    f.start().await;
    f.send("native", "RESTORE_FOLLOW", DeliveryClass::Steer)
        .await;
    f.send("module", "waiting", DeliveryClass::Queue).await;
    f.runner.interrupt_session(&f.handle).await.unwrap();
    assert_eq!(
        f.receipt("module"),
        ReceiptState::NotSent {
            reason: NotSentReason::WithdrawnByInterrupt
        }
    );
    assert_eq!(f.receipt("native"), ReceiptState::OutcomeUnknown);
    let checkpoint = f
        .ledger
        .lock()
        .unwrap()
        .adapter_checkpoint::<Checkpoint>(CHECKPOINT, &f.handle.id)
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.restored[0].follow_up[0].text, "RESTORE_FOLLOW");
    assert_eq!(
        f.fake
            .state
            .lock()
            .unwrap()
            .commands
            .iter()
            .filter(|c| c["type"] == "abort_and_restore_queue")
            .count(),
        1
    );
    f.result(0, 4, false).await;
    assert!(f.ends().is_empty());
    f.settle().await;
    assert_eq!(f.ends(), vec![TurnOutcome::Interrupted]);
}

#[tokio::test]
async fn new_activity_during_settle_keeps_the_turn_and_queue_held() {
    let mut f = Fixture::new().await;
    f.send("d", "first", DeliveryClass::Steer).await;
    f.start().await;
    f.send("q", "held", DeliveryClass::Queue).await;
    f.frame(fixture(5)).await;
    f.frame(json!({"type":"agent_start"})).await;
    f.state(true);
    f.runner.tick(&f.handle).await.unwrap();
    f.flush().await;
    assert!(f.ends().is_empty());
    assert_eq!(f.wire().len(), 1);
    assert_eq!(f.receipt("q"), ReceiptState::Accepted);
    f.settle().await;
    assert_eq!(f.ends().len(), 1);
    assert_eq!(f.wire().len(), 2);
    assert_eq!(f.wire()[1]["message"], "held");
    assert_eq!(f.receipt("q"), ReceiptState::HandedToHost);
}

#[tokio::test]
async fn host_loss_reconciles_disk_not_acceptance_or_message_projection() {
    let mut f = Fixture::new().await;
    f.send("d", "IDLE_STEER", DeliveryClass::Steer).await;
    f.start().await;
    f.frame(fixture(9)).await;
    f.crash(ExitReason::TransportLost).await;
    assert_eq!(f.receipt("d"), ReceiptState::OutcomeUnknown);
    assert!(f.ends().is_empty());
    assert!(f.seen.iter().any(|event| event.kind
        == AdapterEventKind::HostExited {
            reason: ExitReason::TransportLost
        }));
}

#[tokio::test]
async fn admission_expiry_and_conservative_capabilities() {
    let mut f = Fixture::new().await;
    let facts = f.runner.host_facts(&f.handle).await.unwrap();
    assert_eq!(*facts.capabilities.turn_end_quality.value(), Quality::Weak);
    assert_eq!(
        *facts.capabilities.system_notice.value(),
        SystemNoticeMode::Unsupported
    );
    f.gate.0.store(false, Ordering::SeqCst);
    assert!(matches!(
        f.runner
            .submit(
                &f.handle,
                f.request("d", "blocked", DeliveryClass::Steer, DeliveryOrigin::Person)
            )
            .await,
        Err(RunnerError::NotAdmitted)
    ));
    assert!(f.wire().is_empty());
    f.gate.0.store(true, Ordering::SeqCst);
    f.clock.0.store(70_000, Ordering::SeqCst);
    f.runner.tick(&f.handle).await.unwrap();
    assert_eq!(
        f.receipt("d"),
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    f.flush().await;
}

#[tokio::test]
async fn prompt_refusal_and_failed_provider_keep_typed_shared_outcomes() {
    let mut f = Fixture::new().await;
    f.fake.state.lock().unwrap().refuse = true;
    assert_eq!(
        f.send("refused", "no", DeliveryClass::Steer).await.state,
        ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused {
                refusal: DeliverError::TransportUnavailable
            }
        }
    );
    f.fake.state.lock().unwrap().refuse = false;
    f.runner.tick(&f.handle).await.unwrap();
    f.send("run", "fail", DeliveryClass::Queue).await;
    f.start().await;
    f.frame(json!({"type":"message_end", "message":{"role":"assistant", "stopReason":"error"}}))
        .await;
    let mut result = fixture(2);
    result["id"] = f.wire()[1]["id"].clone();
    result["status"] = json!("error");
    result["sessionSettled"] = json!(true);
    f.frame(result).await;
    assert!(f.ends().is_empty());
    f.settle().await;
    assert_eq!(f.ends(), vec![TurnOutcome::Failed]);
}

#[tokio::test]
async fn pre_anchor_equal_text_and_torn_history_are_not_landing_evidence() {
    let mut f = Fixture::new().await;
    f.append("before", "same");
    f.send("d", "same", DeliveryClass::Steer).await;
    f.result(0, 3, true).await;
    assert_eq!(f.receipt("d"), ReceiptState::OutcomeUnknown);
    f.send("next", "persisted", DeliveryClass::Steer).await;
    use std::io::Write;
    write!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(&f.file)
            .unwrap(),
        "{{\"type\":\"message\",\"id\":\"partial"
    )
    .unwrap();
    f.result(1, 3, true).await;
    assert_eq!(f.receipt("next"), ReceiptState::OutcomeUnknown);
}

#[tokio::test]
async fn native_file_mapping_cannot_change_on_resume() {
    let mut f = Fixture::new().await;
    f.send("d", "pending", DeliveryClass::Steer).await;
    f.crash(ExitReason::Killed).await;
    let mut wrong = f.fake.state.lock().unwrap().data.clone();
    wrong["sessionFile"] = json!(f.file.with_file_name("other.jsonl"));
    f.fake.state.lock().unwrap().data = wrong;
    assert!(matches!(
        f.runner.resume_session(&host(), &f.handle.native_id).await,
        Err(ResumeSessionError::NotAdmitted)
    ));
    assert_eq!(f.receipt("d"), ReceiptState::OutcomeUnknown);
    assert_eq!(f.wire().len(), 1);
}

#[tokio::test]
async fn busy_steer_uses_native_behavior_and_every_exit_stays_typed() {
    for reason in [
        ExitReason::Stopped,
        ExitReason::Killed,
        ExitReason::Exited,
        ExitReason::TransportLost,
        ExitReason::AttachFailed,
        ExitReason::Unknown,
    ] {
        let mut f = Fixture::new().await;
        f.send("d", "idle", DeliveryClass::Steer).await;
        f.start().await;
        f.send("busy", "steer", DeliveryClass::Steer).await;
        assert_eq!(f.wire()[1]["streamingBehavior"], "steer");
        f.crash(reason).await;
        assert!(f
            .seen
            .iter()
            .any(|e| e.kind == AdapterEventKind::HostExited { reason }));
        assert_eq!(f.receipt("busy"), ReceiptState::OutcomeUnknown);
    }
}
