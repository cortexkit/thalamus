use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use thalamus_harness::ledger::{DeliveryCaller, HoldLimit};
use tokio::io::{duplex, DuplexStream, ReadHalf, WriteHalf};

struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.load(Ordering::SeqCst))
    }
}
struct Policy {
    answer: Mutex<Result<bool, CurrentnessError>>,
    calls: AtomicUsize,
    stall: AtomicBool,
    advance: AtomicU64,
    clock: Arc<TestClock>,
}
#[async_trait]
impl Currentness for Policy {
    async fn still_current(
        &self,
        _: &DeliveryId,
        _: &SessionId,
        _: DeliveryClass,
    ) -> Result<bool, CurrentnessError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.stall.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let advance = self.advance.load(Ordering::SeqCst);
        if advance > 0 {
            self.clock.0.store(advance, Ordering::SeqCst);
        }
        self.answer.lock().unwrap().clone()
    }
}
struct Admit(AtomicBool);
impl Admission for Admit {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
#[derive(Default)]
struct History(Mutex<HashMap<Uuid, (String, Landing)>>);
impl LandingReader for History {
    fn landing(&self, uuid: Uuid, text: &str) -> Landing {
        self.0
            .lock()
            .unwrap()
            .get(&uuid)
            .map(|(stored, landing)| {
                if stored == text {
                    landing.clone()
                } else {
                    Landing::Conflict
                }
            })
            .unwrap_or(Landing::Absent)
    }
}
struct ConsentPolicy {
    asks: Mutex<Vec<ConsentAsk>>,
    stall: AtomicBool,
}
#[async_trait]
impl Consent for ConsentPolicy {
    async fn decide(&self, ask: ConsentAsk) -> PermissionDecision {
        let input = ask.input.clone();
        self.asks.lock().unwrap().push(ask);
        if self.stall.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        PermissionDecision::Allow {
            updated_input: input,
        }
    }
}

struct FakeCli {
    read: BufReader<ReadHalf<DuplexStream>>,
    write: WriteHalf<DuplexStream>,
}
impl FakeCli {
    async fn recv(&mut self) -> Value {
        let mut line = String::new();
        // This only stops a hung fake CLI read; elapsed time is not under test.
        tokio::time::timeout(Duration::from_secs(30), self.read.read_line(&mut line))
            .await
            .expect("CLI write deadline")
            .unwrap();
        serde_json::from_str(&line).expect("runner writes LF JSON frames")
    }
    async fn send(&mut self, value: Value) {
        self.write
            .write_all(format!("{value}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn no_write(&mut self, reason: &str) {
        let mut line = String::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), self.read.read_line(&mut line))
                .await
                .is_err(),
            "{reason}: {line}"
        );
    }
}
struct Fixture {
    session: Session,
    task: JoinHandle<Result<(), RunnerError>>,
    cli: FakeCli,
    events: broadcast::Receiver<Event>,
    observed: Vec<Event>,
    ledger: Arc<Mutex<Ledger>>,
    clock: Arc<TestClock>,
    policy: Arc<Policy>,
    admission: Arc<Admit>,
    history: Arc<History>,
    consent: Arc<ConsentPolicy>,
    _dir: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        Self::options(RunnerOptions::default())
    }
    fn options(mut options: RunnerOptions) -> Self {
        options.maintenance_interval = Duration::from_secs(3600);
        options.ping_interval = Duration::from_secs(3600);
        let dir = tempfile::tempdir().unwrap();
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
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let policy = Arc::new(Policy {
            answer: Mutex::new(Ok(true)),
            calls: AtomicUsize::new(0),
            stall: AtomicBool::new(false),
            advance: AtomicU64::new(0),
            clock: clock.clone(),
        });
        let admission = Arc::new(Admit(AtomicBool::new(true)));
        let history = Arc::new(History::default());
        let consent = Arc::new(ConsentPolicy {
            asks: Mutex::new(Vec::new()),
            stall: AtomicBool::new(false),
        });
        let (runner, cli) = duplex(65536);
        let (read, write) = tokio::io::split(runner);
        let (session, task) = Runner::spawn(
            SessionId("session".into()),
            NativeSessionId("native".into()),
            read,
            write,
            Seams {
                ledger: ledger.clone(),
                clock: clock.clone(),
                currentness: policy.clone(),
                admission: admission.clone(),
                landing: history.clone(),
                consent: consent.clone(),
            },
            options,
        )
        .unwrap();
        let events = session.events();
        let (read, write) = tokio::io::split(cli);
        Self {
            session,
            task,
            cli: FakeCli {
                read: BufReader::new(read),
                write,
            },
            events,
            observed: Vec::new(),
            ledger,
            clock,
            policy,
            admission,
            history,
            consent,
            _dir: dir,
        }
    }
    fn request(&self, id: &str, class: DeliveryClass) -> DeliveryRequest {
        DeliveryRequest {
            delivery_id: DeliveryId(id.into()),
            session: SessionId("session".into()),
            class,
            origin: DeliveryOrigin::Person,
            text: format!("body:{id}"),
            caller: DeliveryCaller::Core,
            hold_limit: None,
        }
    }
    async fn offer(&mut self, id: &str, class: DeliveryClass) -> Receipt {
        self.session.deliver(self.request(id, class)).await.unwrap()
    }
    fn receipt(&self, id: &str) -> Receipt {
        self.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
    }
    async fn lifecycle(&mut self, id: &str, state: &str) {
        self.cli.send(json!({"type":"command_lifecycle", "command_uuid":prompt_uuid(&DeliveryId(id.into())), "state":state})).await;
    }
    async fn result(&mut self, reason: &str, is_error: bool) {
        self.cli.send(json!({"type":"result", "subtype":"success", "terminal_reason":reason, "is_error":is_error})).await;
    }
    async fn barrier(&mut self) {
        let marker = Uuid::new_v4();
        self.cli
            .send(json!({"type":"system", "subtype":"compact_boundary", "uuid":marker}))
            .await;
        loop {
            // This only stops a hung event stream; elapsed time is not under test.
            let event = tokio::time::timeout(Duration::from_secs(30), self.events.recv())
                .await
                .expect("frame processing deadline")
                .unwrap();
            let reached =
                matches!(&event, Event::CompactBoundary { uuid: Some(uuid) } if *uuid == marker);
            self.observed.push(event);
            if reached {
                break;
            }
        }
    }
    fn ends(&self) -> Vec<Outcome> {
        self.observed
            .iter()
            .filter_map(|e| match e {
                Event::TurnEnded { outcome, .. } => Some(outcome.clone()),
                _ => None,
            })
            .collect()
    }
    async fn start(&mut self, id: &str) {
        self.offer(id, DeliveryClass::Steer).await;
        let sent = self.cli.recv().await;
        assert_eq!(
            sent["uuid"],
            prompt_uuid(&DeliveryId(id.into())).to_string()
        );
        self.lifecycle(id, "started").await;
        self.barrier().await;
    }
    async fn finish(&mut self, id: &str) {
        self.result("completed", false).await;
        self.lifecycle(id, "completed").await;
        self.barrier().await;
    }
    async fn close(self) {
        self.session.host_exited(ExitReason::Stopped).await.unwrap();
        self.task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn control_never_now() {
    let mut f = Fixture::new();
    f.start("first").await;
    f.offer("steer", DeliveryClass::Steer).await;
    let sent = f.cli.recv().await;
    assert_ne!(
        sent["priority"], "now",
        "steer wrote cancelling priority now"
    );
    assert_eq!(sent["priority"], "next");
    assert_eq!(sent["message"]["content"], "body:steer");
    f.close().await;
}

#[tokio::test]
async fn control_early_abort_does_not_end_turn() {
    for reason in ["aborted_tools", "aborted_streaming"] {
        let mut f = Fixture::new();
        f.start("first").await;
        f.lifecycle("first", "completed").await;
        f.result(reason, false).await;
        f.barrier().await;
        assert!(
            f.ends().is_empty(),
            "early aborted result ended module turn"
        );
        assert_eq!(f.session.liveness(), Liveness::Active);
        f.result("completed", false).await;
        f.barrier().await;
        assert_eq!(f.ends(), vec![Outcome::Completed]);
        f.close().await;
    }
}

#[tokio::test]
async fn control_queue_waits_for_turn_end_and_rechecks() {
    let mut f = Fixture::new();
    f.start("first").await;
    assert_eq!(
        f.offer("queue", DeliveryClass::Queue).await.state,
        ReceiptState::Accepted,
        "queue item released before turn end"
    );
    assert_eq!(
        f.policy.calls.load(Ordering::SeqCst),
        1,
        "held queue performed handoff recheck early"
    );
    f.cli.no_write("queue item released before turn end").await;
    f.result("completed", false).await;
    f.barrier().await;
    assert!(
        f.ends().is_empty(),
        "result ended turn before final lifecycle"
    );
    f.cli
        .no_write("queue item released before final lifecycle")
        .await;
    *f.policy.answer.lock().unwrap() = Ok(false);
    f.lifecycle("first", "completed").await;
    f.barrier().await;
    assert_eq!(f.ends(), vec![Outcome::Completed]);
    assert_eq!(
        f.receipt("queue").state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(f.policy.calls.load(Ordering::SeqCst), 2);
    f.cli.no_write("stale queued item was written").await;
    f.close().await;
}

#[tokio::test]
async fn three_cli_queued_prompts_end_one_module_turn() {
    let mut f = Fixture::new();
    f.start("one").await;
    for id in ["two", "three"] {
        f.offer(id, DeliveryClass::Steer).await;
        f.cli.recv().await;
        f.lifecycle(id, "queued").await;
    }
    f.finish("one").await;
    assert!(f.ends().is_empty());
    f.lifecycle("two", "started").await;
    f.finish("two").await;
    assert!(f.ends().is_empty());
    f.lifecycle("three", "started").await;
    f.finish("three").await;
    assert_eq!(f.ends(), vec![Outcome::Completed]);
    assert_eq!(
        f.observed
            .iter()
            .filter(|e| matches!(e, Event::TurnStarted { .. }))
            .count(),
        1
    );
    assert_eq!(f.session.liveness(), Liveness::Idle);
    f.close().await;
}

#[tokio::test]
async fn interrupt_keeps_cli_steers_and_module_queue() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.offer("next", DeliveryClass::Steer).await;
    f.cli.recv().await;
    f.lifecycle("next", "queued").await;
    f.offer("held", DeliveryClass::Queue).await;
    f.session.interrupt().await.unwrap();
    let control = f.cli.recv().await;
    assert_eq!(control["request"]["subtype"], "interrupt");
    let next = prompt_uuid(&DeliveryId("next".into()));
    f.cli.send(json!({"type":"control_response", "response":{"subtype":"success", "request_id":control["request_id"], "response":{"still_queued":[next]}}})).await;
    f.lifecycle("one", "cancelled").await;
    f.cli.send(json!({"type":"result", "subtype":"error_during_execution", "terminal_reason":"aborted_streaming", "is_error":true})).await;
    f.barrier().await;
    assert!(f.ends().is_empty());
    assert!(f.observed.contains(&Event::InterruptAcknowledged {
        still_queued: vec![next]
    }));
    assert_eq!(f.receipt("next").state, ReceiptState::HandedToHost);
    assert_eq!(f.receipt("held").state, ReceiptState::Accepted);
    f.lifecycle("next", "started").await;
    f.finish("next").await;
    assert_eq!(f.ends(), vec![Outcome::Completed]);
    assert_eq!(f.cli.recv().await["message"]["content"], "body:held");
    assert_eq!(f.receipt("held").state, ReceiptState::HandedToHost);
    f.lifecycle("held", "started").await;
    f.finish("held").await;
    assert_eq!(
        f.ends().len(),
        2,
        "session did not remain usable after interrupt"
    );
    f.close().await;
}

#[tokio::test]
async fn explicit_interrupt_outcome_is_interrupted() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.session.interrupt().await.unwrap();
    f.cli.recv().await;
    f.cli.send(json!({"type":"result", "subtype":"error_during_execution", "terminal_reason":"aborted_streaming", "is_error":true})).await;
    f.lifecycle("one", "cancelled").await;
    f.barrier().await;
    assert_eq!(f.ends(), vec![Outcome::Interrupted]);
    f.close().await;
}

#[tokio::test]
async fn provider_success_subtype_is_still_failed() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.cli.send(json!({"type":"result", "subtype":"success", "terminal_reason":"api_error", "is_error":true, "api_error_status":400})).await;
    f.lifecycle("one", "completed").await;
    f.barrier().await;
    assert_eq!(
        f.ends(),
        vec![Outcome::Failed(Failure::Provider { status: Some(400) })]
    );
    f.close().await;
}

#[tokio::test]
async fn context_and_execution_error_outcomes() {
    for reason in ["prompt_too_long", "blocking_limit", "unknown"] {
        let mut f = Fixture::new();
        f.start("one").await;
        f.cli.send(json!({"type":"result", "subtype":"error_max_turns", "terminal_reason":reason, "is_error":true})).await;
        f.lifecycle("one", "completed").await;
        f.barrier().await;
        let failure = if reason == "unknown" {
            Failure::Execution
        } else {
            Failure::Context
        };
        assert_eq!(f.ends(), vec![Outcome::Failed(failure)]);
        f.close().await;
    }
}

#[tokio::test]
async fn child_exit_mid_turn_preserves_unknown_handoffs() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.offer("held", DeliveryClass::Queue).await;
    f.session.host_exited(ExitReason::Exited).await.unwrap();
    (&mut f.task).await.unwrap().unwrap();
    assert_eq!(f.session.liveness(), Liveness::Gone);
    let mut ended = false;
    let mut exited = false;
    while let Ok(event) = f.events.try_recv() {
        ended |= event
            == Event::TurnEnded {
                epoch: 1,
                outcome: Outcome::Failed(Failure::HostExited),
            };
        exited |= matches!(
            event,
            Event::HostExited {
                reason: ExitReason::Exited
            }
        );
    }
    assert!(
        ended && exited,
        "child exit did not fail the outstanding turn"
    );
    assert_eq!(f.receipt("one").state, ReceiptState::OutcomeUnknown);
    assert_eq!(
        f.receipt("held").state,
        ReceiptState::NotSent {
            reason: NotSentReason::HostExitedBeforeLanding
        }
    );
    assert!(matches!(
        f.session
            .deliver(f.request("late", DeliveryClass::Steer))
            .await,
        Err(RunnerError::ActorStopped)
    ));
}

#[tokio::test]
async fn stable_uuid_retry_and_history_are_receipt_authority() {
    let mut f = Fixture::new();
    let request = f.request("id", DeliveryClass::Steer);
    let uuid = prompt_uuid(&request.delivery_id);
    assert_eq!(uuid.to_string(), "984849db-82c3-5bdd-9693-f838f0d6a7b3");
    assert_ne!(uuid, prompt_uuid(&DeliveryId("other".into())));
    f.session.deliver(request.clone()).await.unwrap();
    let first = f.cli.recv().await;
    f.session.deliver(request.clone()).await.unwrap();
    let retry = f.cli.recv().await;
    assert_eq!(first["uuid"], retry["uuid"], "retry changed the send key");
    f.lifecycle("id", "queued").await;
    f.barrier().await;
    f.session.deliver(request.clone()).await.unwrap();
    f.cli
        .no_write("acknowledged CLI queue was blindly resent")
        .await;
    f.cli.send(json!({"type":"result", "subtype":"success", "terminal_reason":"completed", "is_error":false, "user_message_uuids":[uuid]})).await;
    f.lifecycle("id", "completed").await;
    f.barrier().await;
    assert_eq!(
        f.receipt("id").state,
        ReceiptState::HandedToHost,
        "stream hint was mistaken for landing evidence"
    );
    let row = MessageId("folded-row".into());
    f.history.0.lock().unwrap().insert(
        uuid,
        (request.text.clone(), Landing::Landed { row: row.clone() }),
    );
    let receipt = f.session.deliver(request.clone()).await.unwrap();
    assert_eq!(
        receipt.state,
        ReceiptState::Landed {
            via: LandedVia::Native,
            evidence: LandedEvidence::HostHistory {
                message_id: row.clone()
            }
        }
    );
    assert_eq!(f.session.deliver(request.clone()).await.unwrap(), receipt);
    f.cli
        .no_write("landed retry produced a second message")
        .await;
    let mut changed = request;
    changed.text.push('!');
    assert!(matches!(
        f.session.deliver(changed).await,
        Err(RunnerError::Ledger(_))
    ));
    f.close().await;
}

#[tokio::test]
async fn notices_are_byte_exact_and_emulated() {
    let mut f = Fixture::new();
    let mut request = f.request("notice", DeliveryClass::Steer);
    request.origin = DeliveryOrigin::SystemNotice;
    request.text = "[notice]\n/compact @file\u{2028}sanitized".into();
    f.session.deliver(request.clone()).await.unwrap();
    let sent = f.cli.recv().await;
    assert_eq!(sent["message"]["content"], request.text);
    assert_eq!(sent["client_composed"], true);
    assert!(sent.get("isSynthetic").is_none());
    assert!(sent.get("priority").is_none());
    f.history.0.lock().unwrap().insert(
        prompt_uuid(&request.delivery_id),
        (
            request.text,
            Landing::Landed {
                row: MessageId("notice-row".into()),
            },
        ),
    );
    f.session.maintain().await.unwrap();
    assert!(matches!(
        f.receipt("notice").state,
        ReceiptState::Landed {
            via: LandedVia::Emulated,
            ..
        }
    ));
    f.close().await;
}

#[tokio::test]
async fn compaction_precedes_held_deliveries() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.offer("held", DeliveryClass::Queue).await;
    f.cli.send(json!({"type":"result", "subtype":"success", "terminal_reason":"completed", "is_error":false,
        "usage":{"input_tokens":1_000, "cache_read_input_tokens":149_000}})).await;
    f.lifecycle("one", "completed").await;
    f.barrier().await;
    let compact = f.cli.recv().await;
    assert_eq!(
        compact["message"]["content"], "/compact",
        "held delivery overtook compaction"
    );
    assert!(compact.get("client_composed").is_none());
    assert_eq!(f.receipt("held").state, ReceiptState::Accepted);
    f.cli
        .no_write("held delivery released during compaction")
        .await;
    let uuid = compact["uuid"].clone();
    f.cli
        .send(json!({"type":"command_lifecycle", "command_uuid":uuid, "state":"started"}))
        .await;
    f.result("completed", false).await;
    f.cli
        .send(json!({"type":"command_lifecycle", "command_uuid":uuid, "state":"completed"}))
        .await;
    f.barrier().await;
    let queued = f.cli.recv().await;
    assert_eq!(queued["message"]["content"], "body:held");
    assert!(queued.get("priority").is_none());
    f.history.0.lock().unwrap().insert(
        prompt_uuid(&DeliveryId("held".into())),
        (
            "body:held".into(),
            Landing::Landed {
                row: MessageId("held-row".into()),
            },
        ),
    );
    f.session.maintain().await.unwrap();
    assert!(matches!(
        f.receipt("held").state,
        ReceiptState::Landed {
            via: LandedVia::Emulated,
            ..
        }
    ));
    f.close().await;
}

#[tokio::test]
async fn manual_compact_waits_for_turn_end() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.session.compact().await.unwrap();
    f.cli
        .no_write("manual compaction interrupted active turn")
        .await;
    f.finish("one").await;
    assert_eq!(f.cli.recv().await["message"]["content"], "/compact");
    assert_eq!(
        f.ledger
            .lock()
            .unwrap()
            .session_receipts(&SessionId("session".into()))
            .unwrap()
            .len(),
        1,
        "compaction created a delivery receipt"
    );
    f.close().await;
}

#[tokio::test]
async fn unavailable_recheck_expires_without_a_write() {
    let mut f = Fixture::new();
    *f.policy.answer.lock().unwrap() = Err(CurrentnessError::Unavailable);
    assert_eq!(
        f.offer("held", DeliveryClass::Queue).await.state,
        ReceiptState::Accepted
    );
    f.clock.0.store(60_000, Ordering::SeqCst);
    f.session.maintain().await.unwrap();
    assert_eq!(
        f.receipt("held").state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    f.cli
        .no_write("unavailable policy authorized a write")
        .await;
    f.close().await;
}

#[tokio::test]
async fn admission_is_rechecked_before_handoff() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.offer("held", DeliveryClass::Queue).await;
    f.admission.0.store(false, Ordering::SeqCst);
    f.finish("one").await;
    assert!(matches!(
        f.receipt("held").state,
        ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused { .. }
        }
    ));
    f.cli.no_write("lost admission did not fence handoff").await;
    f.close().await;
}

#[tokio::test]
async fn permission_round_trip_and_attribution() {
    let mut f = Fixture::new();
    f.cli.send(json!({"type":"control_request", "request_id":"permission", "request":{"subtype":"can_use_tool", "tool_use_id":"tool", "agentID":"worker", "tool_name":"Write", "input":{"file_path":"a"}, "title":"Write a", "description":"Edit file"}})).await;
    let answer = f.cli.recv().await;
    assert_eq!(answer["response"]["request_id"], "permission");
    assert_eq!(
        answer["response"]["response"],
        json!({"behavior":"allow", "updatedInput":{"file_path":"a"}})
    );
    assert_eq!(
        f.session.owners().owner("tool"),
        Some(AgentRef("worker".into()))
    );
    let asks = f.consent.asks.lock().unwrap().clone();
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0].session, SessionId("session".into()));
    assert_eq!(asks[0].tool_use_id, "tool");
    assert_eq!(asks[0].agent_id.as_deref(), Some("worker"));
    assert_eq!(asks[0].title.as_deref(), Some("Write a"));
    assert_eq!(asks[0].description.as_deref(), Some("Edit file"));
    f.cli.send(json!({"type":"assistant", "parent_tool_use_id":"tool", "message":{"content":[{"type":"tool_use", "id":"child"}]}})).await;
    f.barrier().await;
    assert_eq!(
        f.session.owners().owner("child"),
        Some(AgentRef("worker".into()))
    );
    f.close().await;
}

#[tokio::test]
async fn permission_deadline_denies_without_blocking_interrupt() {
    let mut f = Fixture::options(RunnerOptions {
        consent_timeout: Duration::from_millis(50),
        ..RunnerOptions::default()
    });
    f.consent.stall.store(true, Ordering::SeqCst);
    f.start("one").await;
    f.cli.send(json!({"type":"control_request", "request_id":"permission", "request":{"subtype":"can_use_tool", "tool_use_id":"tool", "tool_name":"Write", "input":{}}})).await;
    f.barrier().await;
    f.session.interrupt().await.unwrap();
    assert_eq!(f.cli.recv().await["request"]["subtype"], "interrupt");
    let answer = f.cli.recv().await;
    assert_eq!(
        answer["response"]["response"],
        json!({"behavior":"deny", "message":"Permission deadline expired."})
    );
    f.close().await;
}

#[tokio::test]
async fn questions_and_dialogs_fail_closed() {
    let mut f = Fixture::new();
    for (request, expected) in [
        (
            json!({"subtype":"can_use_tool", "tool_use_id":"ask", "tool_name":"AskUserQuestion", "input":{"questions":[]}}),
            "Interactive questions are unavailable; ask the person in text.",
        ),
        (
            json!({"subtype":"dialog", "kind":"resume_return"}),
            "Unsupported permission request.",
        ),
    ] {
        f.cli
            .send(json!({"type":"control_request", "request_id":"unsupported", "request":request}))
            .await;
        let reply = f.cli.recv().await;
        assert_eq!(
            reply["response"]["response"],
            json!({"behavior":"deny", "message":expected})
        );
    }
    assert!(f.consent.asks.lock().unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn liveness_ping_lapses_then_recovers() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.clock.0.store(3_600_000, Ordering::SeqCst);
    f.session.maintain().await.unwrap();
    let ping = f.cli.recv().await;
    assert_eq!(ping["request"]["subtype"], "get_context_usage");
    f.clock.0.store(3_605_000, Ordering::SeqCst);
    f.session.maintain().await.unwrap();
    assert_eq!(f.session.liveness(), Liveness::Lapsed);
    f.cli.send(json!({"type":"control_response", "response":{"subtype":"success", "request_id":"unrelated", "response":{}}})).await;
    f.barrier().await;
    assert_eq!(
        f.session.liveness(),
        Liveness::Lapsed,
        "unrelated control response counted as a ping"
    );
    f.cli.send(json!({"type":"control_response", "response":{"subtype":"success", "request_id":ping["request_id"], "response":{"usedTokens":150_000}}})).await;
    f.barrier().await;
    assert_eq!(f.session.liveness(), Liveness::Active);
    f.finish("one").await;
    assert_eq!(f.cli.recv().await["message"]["content"], "/compact");
    assert_eq!(f.session.turn_end_quality(), Quality::Weak);
    f.close().await;
}

#[tokio::test]
async fn final_result_race_and_unsolicited_work_do_not_release_queue() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.offer("held", DeliveryClass::Queue).await;
    f.result("completed", false).await;
    f.barrier().await;
    f.offer("race", DeliveryClass::Steer).await;
    f.cli.recv().await;
    f.lifecycle("one", "completed").await;
    f.lifecycle("race", "started").await;
    f.lifecycle("race", "completed").await;
    f.barrier().await;
    assert!(f.ends().is_empty(), "new write inherited the old result");
    f.cli
        .no_write("result/write race released module queue")
        .await;
    let background = Uuid::new_v4();
    f.cli
        .send(json!({"type":"command_lifecycle", "command_uuid":background, "state":"started"}))
        .await;
    f.result("completed", false).await;
    f.barrier().await;
    f.cli
        .no_write("background work was ignored by turn end")
        .await;
    f.cli
        .send(json!({"type":"command_lifecycle", "command_uuid":background, "state":"completed"}))
        .await;
    f.barrier().await;
    assert_eq!(f.ends(), vec![Outcome::Completed]);
    assert_eq!(f.cli.recv().await["message"]["content"], "body:held");
    f.close().await;
}

#[tokio::test]
async fn conflicting_landing_stays_unknown_after_death() {
    let mut f = Fixture::new();
    f.start("one").await;
    f.history.0.lock().unwrap().insert(
        prompt_uuid(&DeliveryId("one".into())),
        (
            "different bytes".into(),
            Landing::Landed {
                row: MessageId("bad".into()),
            },
        ),
    );
    f.lifecycle("one", "completed").await;
    f.barrier().await;
    assert_eq!(f.receipt("one").state, ReceiptState::OutcomeUnknown);
    f.session.host_exited(ExitReason::Exited).await.unwrap();
    (&mut f.task).await.unwrap().unwrap();
    assert_eq!(
        f.receipt("one").state,
        ReceiptState::OutcomeUnknown,
        "unmeasured queue replay was treated as not sent"
    );
}

#[tokio::test]
async fn process_monitor_reason_is_preserved_in_host_exit_event() {
    for reason in [
        ExitReason::Exited,
        ExitReason::Killed,
        ExitReason::Stopped,
        ExitReason::TransportLost,
        ExitReason::Unknown,
    ] {
        let mut f = Fixture::new();
        f.session.host_exited(reason).await.unwrap();
        (&mut f.task).await.unwrap().unwrap();
        assert_eq!(f.events.try_recv().unwrap(), Event::HostExited { reason });
    }
}

#[tokio::test]
async fn currentness_timeout_and_expiry_during_recheck_never_grant() {
    let mut f = Fixture::options(RunnerOptions {
        currentness_timeout: Duration::from_millis(10),
        ..RunnerOptions::default()
    });
    f.policy.stall.store(true, Ordering::SeqCst);
    assert_eq!(
        f.offer("timeout", DeliveryClass::Steer).await.state,
        ReceiptState::Accepted
    );
    f.cli
        .no_write("timed-out currentness granted handoff")
        .await;
    f.clock.0.store(60_000, Ordering::SeqCst);
    f.session.maintain().await.unwrap();
    assert_eq!(
        f.receipt("timeout").state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    f.policy.stall.store(false, Ordering::SeqCst);
    f.policy.advance.store(120_000, Ordering::SeqCst);
    assert_eq!(
        f.offer("expired", DeliveryClass::Steer).await.state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    f.cli
        .no_write("expired hold granted handoff after recheck")
        .await;
    f.close().await;
}

#[tokio::test]
async fn restart_never_rewrites_unknown_queue_but_resolves_exact_history() {
    let mut f = Fixture::new();
    let changes = Arc::new(Mutex::new(Vec::new()));
    let sink = changes.clone();
    f.ledger.lock().unwrap().on_receipt_change(Arc::new(
        move |change: &thalamus_harness::ledger::ReceiptChange| {
            sink.lock().unwrap().push(change.clone())
        },
    ));
    f.start("one").await;
    f.session.host_exited(ExitReason::Exited).await.unwrap();
    (&mut f.task).await.unwrap().unwrap();
    let (runner, cli) = duplex(65536);
    let (read, write) = tokio::io::split(runner);
    let (session, task) = Runner::spawn(
        SessionId("session".into()),
        NativeSessionId("native".into()),
        read,
        write,
        Seams {
            ledger: f.ledger.clone(),
            currentness: f.policy.clone(),
            clock: f.clock.clone(),
            admission: f.admission.clone(),
            landing: f.history.clone(),
            consent: f.consent.clone(),
        },
        RunnerOptions {
            maintenance_interval: Duration::from_secs(3600),
            ping_interval: Duration::from_secs(3600),
            ..RunnerOptions::default()
        },
    )
    .unwrap();
    f.session = session;
    f.task = task;
    let (read, write) = tokio::io::split(cli);
    f.cli = FakeCli {
        read: BufReader::new(read),
        write,
    };
    assert_eq!(
        f.offer("one", DeliveryClass::Steer).await.state,
        ReceiptState::OutcomeUnknown
    );
    f.cli
        .no_write("unknown queue-only UUID was rewritten on resume")
        .await;
    f.history.0.lock().unwrap().insert(
        prompt_uuid(&DeliveryId("one".into())),
        (
            "body:one".into(),
            Landing::Landed {
                row: MessageId("recovered".into()),
            },
        ),
    );
    assert!(matches!(
        f.offer("one", DeliveryClass::Steer).await.state,
        ReceiptState::Landed {
            evidence: LandedEvidence::HostHistory { .. },
            ..
        }
    ));
    let outcomes = changes
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.receipt.state.reports_outcome())
        .map(|c| (c.receipt.state.clone(), c.resolves_unknown()))
        .collect::<Vec<_>>();
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                (ReceiptState::OutcomeUnknown, false),
                (ReceiptState::Landed { .. }, true)
            ]
        ),
        "unknown and its resolution were not both recorded: {outcomes:?}"
    );
    f.close().await;
}

#[tokio::test]
async fn dropping_last_session_handle_stops_actor_even_with_consent_open() {
    let mut f = Fixture::new();
    f.consent.stall.store(true, Ordering::SeqCst);
    f.cli.send(json!({"type":"control_request", "request_id":"open", "request":{"subtype":"can_use_tool", "tool_use_id":"tool", "tool_name":"Write", "input":{}}})).await;
    f.barrier().await;
    drop(f.session);
    // This only stops a stuck actor shutdown; elapsed time is not under test.
    tokio::time::timeout(Duration::from_secs(30), f.task)
        .await
        .expect("actor retained its own mailbox")
        .unwrap()
        .unwrap();
}
