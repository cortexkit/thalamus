use super::fake::*;
use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use tokio_stream::StreamExt;

pub(super) struct TestClock(pub(super) AtomicU64);
impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.load(Ordering::SeqCst))
    }
}
/// Answers the currentness recheck by `mode`: 0 still current, 1 no longer current,
/// 2 recheck unavailable.
pub(super) struct Recheck {
    pub(super) mode: AtomicU8,
    pub(super) calls: AtomicU64,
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
            _ => Err(CurrentnessError::Unavailable),
        }
    }
}
pub(super) struct Gate(pub(super) AtomicBool);
impl Admission for Gate {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
fn cap<T>(value: T) -> Capability<T> {
    Capability::Host { value }
}
pub(super) fn facts() -> HostFacts {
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
            transcript_pages: cap(false),
            turn_end_quality: cap(Quality::None),
            hooks: cap(vec![]),
            tools: cap(ToolEntry::Native),
            replaces_builtins: cap(BTreeMap::new()),
            tool_loading: cap(ToolLoading {
                can_defer_definitions: true,
                module_tools: AlwaysLoaded::Native,
                mid_session_changes: true,
            }),
            system_notice: cap(SystemNoticeMode::Native),
            ui_notice: cap(true),
            wire_only: cap(vec![WireOnly::HistoryTransform]),
            emulated_history: cap(EmulatedHistory::NoPersistence),
        },
    }
}
pub(super) fn host() -> HostHandle {
    HostHandle {
        id: HostId("private".into()),
        harness: HarnessIdentity::Pi,
    }
}
pub(super) fn plan() -> LaunchPlan {
    LaunchPlan {
        arguments: vec![],
        permission_rules: vec![],
    }
}
fn options(gate: Arc<Gate>) -> RunnerOptions {
    RunnerOptions {
        session_id: None,
        admission: gate,
        open_timeout: Duration::from_secs(2),
        rpc_timeout: Duration::from_secs(2),
        currentness_timeout: Duration::from_millis(100),
        liveness_window: Duration::from_millis(100),
        maintenance_interval: None,
        transcript_page_entries: 200,
    }
}
// These bounds only stop a hung fake runner; elapsed time is not under test.
const WAIT: Duration = Duration::from_secs(30);
const ALLOWED_COMMANDS: &[&str] = &["prompt", "get_state", "get_entries", "abort", "clear_queue"];

/// Fails if anything the runner wrote is a bare `steer`/`follow_up`, a command outside the
/// runner's set, or a prompt without `streamingBehavior`. Returns the number of prompts.
pub(super) fn assert_wire_clean(wire: &[u8]) -> usize {
    let mut prompts = 0;
    for line in wire.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
        let record: Value = serde_json::from_slice(line).expect("runner wrote a non-JSON record");
        let kind = record["type"].as_str().unwrap_or_default();
        assert!(
            kind != "steer" && kind != "follow_up",
            "bare steer or follow_up on the wire: {record}"
        );
        assert!(
            ALLOWED_COMMANDS.contains(&kind),
            "unexpected command: {record}"
        );
        if kind == "prompt" {
            prompts += 1;
            assert!(
                matches!(
                    record["streamingBehavior"].as_str(),
                    Some("steer" | "followUp")
                ),
                "prompt without streamingBehavior: {record}"
            );
        }
    }
    prompts
}

struct Fixture {
    runner: Runner,
    ledger: Arc<Mutex<Ledger>>,
    store: Arc<cortexkit_store::SqliteStore>,
    clock: Arc<TestClock>,
    recheck: Arc<Recheck>,
    gate: Arc<Gate>,
    launcher: Arc<FakeLauncher>,
    handle: SessionHandle,
    events: EventStream,
    seen: Vec<AdapterEventKind>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        Self::with(Script::default(), |_| {}).await
    }
    async fn with(script: Script, tune: impl FnOnce(&mut RunnerOptions)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let descriptor = StorageDescriptor {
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
        };
        let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
        let ledger = Arc::new(Mutex::new(
            Ledger::open(store.clone(), HoldLimit(60_000)).unwrap(),
        ));
        let clock = Arc::new(TestClock(AtomicU64::new(100)));
        let recheck = Arc::new(Recheck {
            mode: AtomicU8::new(0),
            calls: AtomicU64::new(0),
        });
        let gate = Arc::new(Gate(AtomicBool::new(true)));
        let launcher = Arc::new(FakeLauncher::default());
        *launcher.next.lock().unwrap() = script;
        let mut options = options(gate.clone());
        tune(&mut options);
        let runner = Runner::new(
            ledger.clone(),
            recheck.clone(),
            clock.clone(),
            launcher.clone(),
            facts(),
            options,
        );
        let handle = runner.open_session(&host(), &plan()).await.unwrap();
        let events = runner.events(&handle).await.unwrap();
        Self {
            runner,
            ledger,
            store,
            clock,
            recheck,
            gate,
            launcher,
            handle,
            events,
            seen: Vec::new(),
            _dir: dir,
        }
    }
    fn fake(&self) -> Arc<FakePi> {
        self.launcher.last()
    }
    fn request(
        &self,
        id: &str,
        class: DeliveryClass,
        origin: DeliveryOrigin,
        text: &str,
    ) -> DeliveryRequest {
        DeliveryRequest {
            delivery_id: DeliveryId(id.into()),
            session: self.handle.id.clone(),
            class,
            origin,
            text: text.into(),
            caller: DeliveryCaller::Core,
            hold_limit: None,
        }
    }
    async fn steer(&self, id: &str, text: &str) -> Receipt {
        self.runner
            .submit(
                &self.handle,
                self.request(id, DeliveryClass::Steer, DeliveryOrigin::Person, text),
            )
            .await
            .unwrap()
    }
    async fn queue(&self, id: &str, text: &str) -> Receipt {
        self.runner
            .submit(
                &self.handle,
                self.request(id, DeliveryClass::Queue, DeliveryOrigin::Person, text),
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
    async fn until_receipt(&self, id: &str, wanted: impl Fn(&ReceiptState) -> bool) -> Receipt {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let receipt = self.receipt(id);
            if wanted(&receipt.state) {
                return receipt;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "receipt {id} never reached the wanted state: {:?}",
                receipt.state
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    async fn until_fake(&self, wanted: impl Fn(&FakeState) -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while !wanted(&self.fake().lock()) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "fake Pi never reached the wanted state"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    /// Read events until one matches, keeping every event seen.
    async fn until_event(
        &mut self,
        wanted: impl Fn(&AdapterEventKind) -> bool,
    ) -> AdapterEventKind {
        loop {
            let event = tokio::time::timeout(WAIT, self.events.next())
                .await
                .expect("no matching adapter event")
                .expect("event stream ended")
                .expect("event stream failed");
            self.seen.push(event.kind.clone());
            if wanted(&event.kind) {
                return event.kind;
            }
        }
    }
    /// Events arriving within `quiet`, without waiting for a particular one.
    async fn drain_events(&mut self, quiet: Duration) {
        while let Ok(Some(Ok(event))) = tokio::time::timeout(quiet, self.events.next()).await {
            self.seen.push(event.kind);
        }
    }
    fn prompts_with(&self, text: &str) -> Vec<Value> {
        self.fake()
            .wire()
            .into_iter()
            .filter(|record| record["type"] == "prompt" && record["message"] == text)
            .collect()
    }
    fn count(&self, wanted: impl Fn(&AdapterEventKind) -> bool) -> usize {
        self.seen.iter().filter(|kind| wanted(kind)).count()
    }
}

fn landed(state: &ReceiptState) -> bool {
    matches!(state, ReceiptState::Landed { .. })
}
fn turn_ended(kind: &AdapterEventKind) -> bool {
    matches!(kind, AdapterEventKind::TurnEnded { .. })
}
fn turn_started(kind: &AdapterEventKind) -> bool {
    matches!(kind, AdapterEventKind::TurnStarted { .. })
}
fn entry_id(fake: &FakePi, wanted: impl Fn(&Value) -> bool) -> String {
    fake.lock()
        .entries
        .iter()
        .find(|entry| wanted(entry))
        .expect("entry missing from the fake session")["id"]
        .as_str()
        .unwrap()
        .to_owned()
}
fn user_text(entry: &Value) -> Option<&str> {
    (entry["message"]["role"] == "user")
        .then(|| entry["message"]["content"][0]["text"].as_str())
        .flatten()
}

#[tokio::test]
async fn steer_while_idle_starts_a_turn_and_lands_natively() {
    let mut f = Fixture::new().await;
    let text = "HELLO\u{2028}line two\ncafé 🧭";
    let receipt = f.steer("d1", text).await;
    assert_eq!(receipt.state, ReceiptState::HandedToHost);
    let ended = f.until_event(turn_ended).await;
    let receipt = f.until_receipt("d1", landed).await;
    let entry = entry_id(&f.fake(), |e| user_text(e) == Some(text));
    assert_eq!(
        receipt.state,
        ReceiptState::Landed {
            via: LandedVia::Native,
            evidence: LandedEvidence::HostHistory {
                message_id: MessageId(entry)
            }
        }
    );
    let AdapterEventKind::TurnEnded { turn_id, outcome } = ended else {
        unreachable!()
    };
    assert_eq!(outcome, TurnOutcome::Succeeded);
    assert_eq!(
        f.seen.first(),
        Some(&AdapterEventKind::TurnStarted {
            turn_id: turn_id.clone()
        })
    );
    let landed_at = f
        .seen
        .iter()
        .position(|k| matches!(k, AdapterEventKind::DeliveryLanded { .. }))
        .expect("no delivery_landed event");
    assert!(
        landed_at < f.seen.len() - 1,
        "landing reported after the turn ended"
    );
    assert_eq!((f.count(turn_started), f.count(turn_ended)), (1, 1));
    assert!(f.seen.iter().any(|k| matches!(
        k,
        AdapterEventKind::MessageAppended {
            usage: Some(ProviderUsage {
                input_tokens: 11,
                cache_read_tokens: Some(3),
                ..
            }),
            ..
        }
    )));
    let prompts = f.prompts_with(text);
    assert_eq!(prompts.len(), 1);
    assert_eq!(prompts[0]["streamingBehavior"], "steer");
}

#[tokio::test]
async fn steers_joining_a_run_keep_its_turn_id_and_settle_once() {
    let mut f = Fixture::with(
        Script {
            hold: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("first", "TOOL_TURN first").await;
    f.until_fake(|s| {
        s.entries
            .iter()
            .any(|e| user_text(e) == Some("TOOL_TURN first"))
    })
    .await;
    let second = f.steer("second", "SECOND").await;
    assert_eq!(second.state, ReceiptState::HandedToHost);
    f.fake().release();
    let ended = f.until_event(turn_ended).await;
    f.until_receipt("first", landed).await;
    f.until_receipt("second", landed).await;
    assert_eq!(f.fake().lock().settles, 1);
    assert_eq!(f.fake().lock().runs, 1, "the steer started its own run");
    assert_eq!((f.count(turn_started), f.count(turn_ended)), (1, 1));
    let started = f.seen.iter().find(|k| turn_started(k)).unwrap().clone();
    let (
        AdapterEventKind::TurnStarted { turn_id: a },
        AdapterEventKind::TurnEnded { turn_id: b, .. },
    ) = (started, ended)
    else {
        unreachable!()
    };
    assert_eq!(a, b);
    assert!(f
        .seen
        .iter()
        .any(|k| matches!(k, AdapterEventKind::ToolStarted { tool, .. } if tool == "bash")));
    assert!(f.seen.iter().any(|k| matches!(
        k,
        AdapterEventKind::ToolEnded {
            succeeded: true,
            ..
        }
    )));
    // The steer joined after the tool batch, inside the same run.
    let entries = f.fake().lock().entries.clone();
    let tool = entries
        .iter()
        .position(|e| e["message"]["role"] == "toolResult")
        .unwrap();
    let steer = entries
        .iter()
        .position(|e| user_text(e) == Some("SECOND"))
        .unwrap();
    assert!(tool < steer);
}

#[tokio::test]
async fn wire_never_carries_bare_steer_or_follow_up() {
    let mut script = Script {
        hold: true,
        ..Script::default()
    };
    script.notices.insert("n1".into(), "NOTICE BYTES".into());
    let mut f = Fixture::with(script, |_| {}).await;
    // Idle steer: the case a bare `steer` would strand.
    f.steer("idle", "IDLE STEER").await;
    assert_wire_clean(&f.fake().lock().wire.clone());
    f.until_fake(|s| s.runs == 1).await;
    f.steer("busy", "BUSY STEER").await;
    f.queue("queued", "QUEUED").await;
    f.runner
        .submit(
            &f.handle,
            f.request(
                "n1",
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
                "NOTICE BYTES",
            ),
        )
        .await
        .unwrap();
    assert_wire_clean(&f.fake().lock().wire.clone());
    f.fake().release();
    for id in ["idle", "busy", "queued", "n1"] {
        f.until_receipt(id, landed).await;
    }
    f.until_event(turn_ended).await;
    f.until_event(turn_ended).await;
    // Idle queue delivery, interrupt, transcript and maintenance write commands too.
    f.queue("idle-queue", "IDLE QUEUE").await;
    f.until_receipt("idle-queue", landed).await;
    f.until_event(turn_ended).await;
    f.runner.interrupt_session(&f.handle).await.unwrap();
    f.runner.transcript(&f.handle, None).await.unwrap();
    f.runner.tick(&f.handle).await.unwrap();
    let prompts = assert_wire_clean(&f.fake().lock().wire.clone());
    assert_eq!(prompts, 5, "every delivery is exactly one prompt");
    let state = f.fake();
    let state = state.lock();
    assert!(
        state.steering.is_empty() && state.follow_up.is_empty(),
        "work stranded in Pi's queue"
    );
}

#[tokio::test]
async fn queue_is_held_until_confirmed_settle_then_rechecked() {
    let mut f = Fixture::with(
        Script {
            hold: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("run", "RUN").await;
    f.until_fake(|s| s.runs == 1).await;
    let held = f.queue("q", "QUEUED").await;
    assert_eq!(
        held.state,
        ReceiptState::Accepted,
        "queue delivery handed over during the run"
    );
    assert!(
        f.prompts_with("QUEUED").is_empty(),
        "queue delivery handed over during the run"
    );
    assert_eq!(f.recheck.calls.load(Ordering::SeqCst), 1);
    f.fake().release();
    let receipt = f.until_receipt("q", landed).await;
    assert!(matches!(
        receipt.state,
        ReceiptState::Landed {
            via: LandedVia::Emulated,
            ..
        }
    ));
    assert_eq!(
        f.recheck.calls.load(Ordering::SeqCst),
        2,
        "no recheck at the handoff"
    );
    assert_eq!(f.prompts_with("QUEUED")[0]["streamingBehavior"], "followUp");
    // Handed over after the first run settled, so it ran as a run of its own.
    assert_eq!(f.fake().lock().runs, 2);
    f.until_event(turn_ended).await;
    f.until_event(turn_ended).await;
    assert_eq!(f.count(turn_started), 2);
}

#[tokio::test]
async fn queue_recheck_at_settle_refuses_stale_delivery() {
    let f = Fixture::with(
        Script {
            hold: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("run", "RUN").await;
    f.until_fake(|s| s.runs == 1).await;
    f.queue("q", "STALE").await;
    f.recheck.mode.store(1, Ordering::SeqCst);
    f.fake().release();
    let receipt = f
        .until_receipt("q", |s| !matches!(s, ReceiptState::Accepted))
        .await;
    assert_eq!(
        receipt.state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        },
        "stale delivery was not refused at the handoff"
    );
    assert!(
        f.prompts_with("STALE").is_empty(),
        "a stale delivery reached Pi"
    );
}

#[tokio::test]
async fn hold_limit_expiry_is_not_sent_without_handoff() {
    let mut f = Fixture::with(
        Script {
            hold: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("run", "RUN").await;
    f.until_fake(|s| s.runs == 1).await;
    let mut request = f.request("q", DeliveryClass::Queue, DeliveryOrigin::Person, "EXPIRES");
    request.hold_limit = Some(HoldLimit(10));
    f.runner.submit(&f.handle, request).await.unwrap();
    f.clock.0.fetch_add(100, Ordering::SeqCst);
    f.runner.tick(&f.handle).await.unwrap();
    assert_eq!(
        f.receipt("q").state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        },
        "held delivery outlived its hold limit"
    );
    f.fake().release();
    f.until_event(turn_ended).await;
    assert!(f.prompts_with("EXPIRES").is_empty());
}

#[tokio::test]
async fn notice_lands_by_details_delivery_id() {
    let text = "NOTICE\u{2028}bytes\ncafé 🧭";
    let mut script = Script::default();
    script.notices.insert("n1".into(), text.into());
    let mut f = Fixture::with(script, |_| {}).await;
    f.runner
        .submit(
            &f.handle,
            f.request(
                "n1",
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
                text,
            ),
        )
        .await
        .unwrap();
    let receipt = f.until_receipt("n1", landed).await;
    let entry = entry_id(&f.fake(), |e| e["type"] == "custom_message");
    assert_eq!(
        receipt.state,
        ReceiptState::Landed {
            via: LandedVia::Native,
            evidence: LandedEvidence::HostHistory {
                message_id: MessageId(entry)
            }
        }
    );
    let wire = f.fake().wire();
    let prompt = wire.iter().find(|r| r["type"] == "prompt").unwrap();
    assert_eq!(prompt["message"], "/thalamus-notice n1");
    // The bytes travel through the bridge by delivery id, never in command arguments.
    assert!(!serde_json::to_string(&wire).unwrap().contains("NOTICE"));
    f.until_event(turn_ended).await;
}

#[tokio::test]
async fn notice_with_different_bytes_stays_outcome_unknown() {
    let mut script = Script {
        alter_notice_bytes: true,
        ..Script::default()
    };
    script.notices.insert("n1".into(), "EXACT".into());
    let mut f = Fixture::with(script, |_| {}).await;
    f.runner
        .submit(
            &f.handle,
            f.request(
                "n1",
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
                "EXACT",
            ),
        )
        .await
        .unwrap();
    f.until_event(turn_ended).await;
    assert!(f
        .fake()
        .lock()
        .entries
        .iter()
        .any(|e| e["details"]["delivery_id"] == "n1"));
    assert_eq!(
        f.receipt("n1").state,
        ReceiptState::OutcomeUnknown,
        "notice with different bytes landed"
    );
}

#[tokio::test]
async fn notice_command_missing_is_not_sent() {
    let f = Fixture::with(
        Script {
            no_notice_command: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    let receipt = f
        .runner
        .submit(
            &f.handle,
            f.request(
                "n1",
                DeliveryClass::Steer,
                DeliveryOrigin::SystemNotice,
                "TEXT",
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        receipt.state,
        ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused {
                refusal: DeliverError::SystemNoticeUnsupported
            }
        },
        "unhandled notice command was not refused"
    );
}

#[tokio::test]
async fn identical_text_ambiguity_stays_outcome_unknown() {
    let mut f = Fixture::with(
        Script {
            hold: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("run", "RUN").await;
    f.until_fake(|s| s.runs == 1).await;
    f.steer("x1", "SAME").await;
    f.steer("x2", "SAME").await;
    f.steer("y1", "TWIN").await;
    // Another writer of the session adds the same text after the anchor.
    f.fake()
        .push_entry(json!({"type": "message", "message": {"role": "user", "content": "TWIN"}}));
    f.fake().release();
    f.until_event(turn_ended).await;
    f.until_receipt("run", landed).await;
    let copies = |text: &str| {
        f.fake()
            .lock()
            .entries
            .iter()
            .filter(|e| {
                super::delivery::text_of(&e["message"]["content"]).as_deref() == Some(text)
                    && e["message"]["role"] == "user"
            })
            .count()
    };
    // Both copies really are in history: the ambiguity, not absence, keeps them unknown.
    assert_eq!((copies("SAME"), copies("TWIN")), (2, 2));
    for id in ["x1", "x2", "y1"] {
        assert_eq!(
            f.receipt(id).state,
            ReceiptState::OutcomeUnknown,
            "ambiguous delivery {id} landed"
        );
    }
}

#[tokio::test]
async fn one_stored_copy_of_twin_texts_stays_outcome_unknown() {
    let mut f = Fixture::with(
        Script {
            hold: true,
            swallow_once: Some("SAME".into()),
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("run", "RUN").await;
    f.until_fake(|s| s.runs == 1).await;
    f.steer("x1", "SAME").await;
    f.steer("x2", "SAME").await;
    f.fake().release();
    f.until_event(turn_ended).await;
    let stored = f
        .fake()
        .lock()
        .entries
        .iter()
        .filter(|e| user_text(e) == Some("SAME"))
        .count();
    assert_eq!(stored, 1);
    // The one copy could be either delivery's, so neither may claim it.
    for id in ["x1", "x2"] {
        assert_eq!(
            f.receipt(id).state,
            ReceiptState::OutcomeUnknown,
            "twin delivery {id} landed on a copy it cannot own"
        );
    }
}

#[tokio::test]
async fn prompt_refusal_is_not_sent() {
    let mut f = Fixture::with(
        Script {
            refuse_prompts: Some("input handler refused".into()),
            ..Script::default()
        },
        |_| {},
    )
    .await;
    let receipt = f.steer("r", "REFUSED").await;
    assert_eq!(
        receipt.state,
        ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused {
                refusal: DeliverError::TransportUnavailable
            }
        },
        "refused prompt was not recorded as not sent"
    );
    f.drain_events(Duration::from_millis(100)).await;
    assert_eq!(f.count(turn_started), 0);
}

#[tokio::test]
async fn unadmitted_session_never_writes_prompt() {
    let f = Fixture::new().await;
    f.gate.0.store(false, Ordering::SeqCst);
    let refused = f
        .runner
        .submit(
            &f.handle,
            f.request(
                "u",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
                "UNFENCED",
            ),
        )
        .await;
    assert!(
        matches!(refused, Err(RunnerError::NotAdmitted)),
        "unadmitted session accepted a handoff: {refused:?}"
    );
    assert!(
        f.prompts_with("UNFENCED").is_empty(),
        "text sent to an unadmitted session"
    );
    assert_eq!(f.receipt("u").state, ReceiptState::Accepted);
}

#[tokio::test]
async fn prompt_during_settle_keeps_one_turn() {
    let mut f = Fixture::with(
        Script {
            defer_after_settle: Some("DEFERRED".into()),
            hold_deferred: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("first", "FIRST").await;
    // The first run has settled and Pi is already running the deferred prompt.
    f.until_fake(|s| s.settles == 1 && s.runs == 2).await;
    f.drain_events(Duration::from_millis(200)).await;
    assert_eq!(
        f.count(turn_ended),
        0,
        "turn ended at the first of two settles"
    );
    f.fake().release();
    let ended = f.until_event(turn_ended).await;
    assert_eq!(f.fake().lock().settles, 2);
    assert_eq!(
        f.count(turn_started),
        1,
        "the deferred run opened a second turn"
    );
    let AdapterEventKind::TurnStarted { turn_id: started } = f.seen[0].clone() else {
        panic!("first event was not turn_started: {:?}", f.seen[0])
    };
    assert!(
        matches!(ended, AdapterEventKind::TurnEnded { turn_id, outcome: TurnOutcome::Succeeded } if turn_id == started)
    );
}

#[tokio::test]
async fn work_after_settle_holds_turn_end_until_idle() {
    let mut f = Fixture::with(
        Script {
            compact_after_settle: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("first", "FIRST").await;
    f.until_fake(|s| s.settles == 1).await;
    f.drain_events(Duration::from_millis(200)).await;
    assert_eq!(
        f.count(turn_ended),
        0,
        "turn ended while Pi was still compacting"
    );
    f.fake().finish_compaction().await;
    f.until_event(turn_ended).await;
}

#[tokio::test]
async fn provider_failure_ends_the_turn_failed() {
    let mut f = Fixture::new().await;
    f.steer("fail", "FAIL_BYTES").await;
    let ended = f.until_event(turn_ended).await;
    assert!(matches!(
        ended,
        AdapterEventKind::TurnEnded {
            outcome: TurnOutcome::Failed,
            ..
        }
    ));
    // A failed turn still stored the person's text, so the delivery landed.
    f.until_receipt("fail", landed).await;
}

#[test]
fn outcome_rule_follows_the_settle_flag_then_the_stop_reason() {
    use turns::outcome;
    assert_eq!(outcome(true, Some("stop")), TurnOutcome::Interrupted);
    assert_eq!(outcome(false, Some("stop")), TurnOutcome::Succeeded);
    assert_eq!(outcome(false, Some("aborted")), TurnOutcome::Interrupted);
    for failed in [Some("error"), Some("length"), None] {
        assert_eq!(outcome(false, failed), TurnOutcome::Failed);
    }
}

#[tokio::test]
async fn interrupt_clears_queue_then_aborts_and_resolves_withdrawn() {
    let mut f = Fixture::with(
        Script {
            hold: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("run", "RUN").await;
    f.until_fake(|s| s.runs == 1).await;
    f.steer("w", "WITHDRAWN").await;
    f.queue("q", "AFTER").await;
    f.runner.interrupt_session(&f.handle).await.unwrap();
    let wire = f.fake().wire();
    let at = |kind: &str| wire.iter().position(|r| r["type"] == kind);
    assert!(
        at("clear_queue").is_some() && at("clear_queue") < at("abort"),
        "abort before clear_queue"
    );
    assert_eq!(f.receipt("w").state, ReceiptState::OutcomeUnknown);
    assert_eq!(
        f.runner.withdrawn_by_interrupt(&f.handle).await.unwrap(),
        vec![DeliveryId("w".into())]
    );
    let ended = f.until_event(turn_ended).await;
    assert!(matches!(
        ended,
        AdapterEventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        }
    ));
    f.until_receipt("run", landed).await;
    // The module-held queue item was never in Pi's queue; it goes once the run has settled.
    f.until_receipt("q", landed).await;
    assert!(!f
        .fake()
        .lock()
        .entries
        .iter()
        .any(|e| user_text(e) == Some("WITHDRAWN")));
}

#[tokio::test]
async fn restart_reconciles_from_the_anchor() {
    let f = Fixture::with(
        Script {
            silent: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    let old = f.fake();
    f.steer("lands", "LANDS").await;
    f.until_fake(|s| s.settles == 1).await;
    old.lock().script.swallow_user_text = true;
    f.steer("lost", "LOST").await;
    f.until_fake(|s| s.settles == 2).await;
    // Silent: the runner saw no events, so both are still only handed over.
    assert_eq!(f.receipt("lands").state, ReceiptState::HandedToHost);
    // The module dies; its child exits with it, and a new module sweeps the ledger.
    old.exit(ExitReason::Unknown).await;
    while f.runner.liveness(&f.handle).await.unwrap().unwrap().state
        != thalamus_harness::liveness::Liveness::Gone
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut restarted = Ledger::open(f.store.clone(), HoldLimit(60_000)).unwrap();
    restarted.restart_sweep(f.clock.now()).unwrap();
    let changes = Arc::new(Mutex::new(Vec::new()));
    let sink = changes.clone();
    restarted.on_receipt_change(Arc::new(
        move |change: &thalamus_harness::ledger::ReceiptChange| {
            sink.lock().unwrap().push(change.clone())
        },
    ));
    for id in ["lands", "lost"] {
        assert_eq!(f.receipt(id).state, ReceiptState::OutcomeUnknown);
    }
    let runner = Runner::new(
        Arc::new(Mutex::new(restarted)),
        f.recheck.clone(),
        f.clock.clone(),
        f.launcher.clone(),
        facts(),
        options(f.gate.clone()),
    );
    let handle = runner
        .resume_session(&host(), &f.handle.native_id)
        .await
        .unwrap();
    assert_eq!(handle, f.handle);
    let entry = entry_id(&f.fake(), |e| user_text(e) == Some("LANDS"));
    assert_eq!(
        f.receipt("lands").state,
        ReceiptState::Landed {
            via: LandedVia::Native,
            evidence: LandedEvidence::HostHistory {
                message_id: MessageId(entry)
            }
        },
        "resumed runner did not land the delivery from its anchor"
    );
    assert_eq!(f.receipt("lost").state, ReceiptState::OutcomeUnknown);
    assert!(changes
        .lock()
        .unwrap()
        .iter()
        .any(|c| c.resolves_unknown() && c.receipt.request.delivery_id.0 == "lands"));
    assert!(
        f.fake().wire().iter().all(|r| r["type"] != "prompt"),
        "resumed runner re-sent"
    );
}

#[tokio::test]
async fn host_exit_marks_gone_and_unknown() {
    let mut f = Fixture::with(
        Script {
            hold: true,
            swallow_user_text: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.steer("h", "HELD").await;
    f.until_fake(|s| s.runs == 1).await;
    f.fake().exit(ExitReason::Killed).await;
    let exited = f
        .until_event(|k| matches!(k, AdapterEventKind::HostExited { .. }))
        .await;
    assert_eq!(
        exited,
        AdapterEventKind::HostExited {
            reason: ExitReason::Killed
        }
    );
    assert!(f.seen.iter().any(|k| matches!(
        k,
        AdapterEventKind::TurnEnded {
            outcome: TurnOutcome::Failed,
            ..
        }
    )));
    assert_eq!(f.receipt("h").state, ReceiptState::OutcomeUnknown);
    assert_eq!(
        f.runner.liveness(&f.handle).await.unwrap().unwrap().state,
        thalamus_harness::liveness::Liveness::Gone
    );
    let refused = f
        .runner
        .submit(
            &f.handle,
            f.request(
                "after",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
                "AFTER",
            ),
        )
        .await;
    assert!(matches!(refused, Err(RunnerError::Gone)), "{refused:?}");
}

#[tokio::test]
async fn host_exit_preserves_available_wait_status_classifications() {
    for reason in [
        ExitReason::Exited,
        ExitReason::Killed,
        ExitReason::Stopped,
        ExitReason::Unknown,
    ] {
        let mut f = Fixture::with(Script::default(), |_| {}).await;
        f.fake().exit(reason).await;
        let exited = f
            .until_event(|kind| matches!(kind, AdapterEventKind::HostExited { .. }))
            .await;
        assert_eq!(exited, AdapterEventKind::HostExited { reason });
    }
}

#[tokio::test]
async fn rpc_eof_while_the_recorded_process_is_alive_is_transport_lost() {
    let mut child = tokio::process::Command::new("sleep")
        .arg("30")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let process_identity = thalamus_harness::process_identity::read_identity(child.id().unwrap())
        .unwrap()
        .unwrap();
    let mut f = Fixture::with(
        Script {
            process_identity: Some(process_identity),
            ..Script::default()
        },
        |_| {},
    )
    .await;
    f.fake().drop_transport().await;
    let exited = f
        .until_event(|kind| matches!(kind, AdapterEventKind::HostExited { .. }))
        .await;
    assert_eq!(
        exited,
        AdapterEventKind::HostExited {
            reason: ExitReason::TransportLost,
        }
    );
    child.kill().await.unwrap();
    let _ = child.wait().await;
}

#[tokio::test]
async fn liveness_tracks_runs_and_lapses_when_get_state_stalls() {
    use thalamus_harness::liveness::Liveness;
    let mut f = Fixture::with(
        Script {
            hold: true,
            ..Script::default()
        },
        |_| {},
    )
    .await;
    let state = |f: &Fixture| {
        let runner = f.runner.clone();
        let handle = f.handle.clone();
        async move { runner.liveness(&handle).await.unwrap().unwrap().state }
    };
    assert_eq!(state(&f).await, Liveness::Idle);
    f.steer("a", "RUN").await;
    assert_eq!(state(&f).await, Liveness::Active);
    f.fake().release();
    f.until_event(turn_ended).await;
    assert_eq!(state(&f).await, Liveness::Idle);
    f.fake().lock().script.hold = true;
    f.steer("b", "RUN AGAIN").await;
    f.until_fake(|s| s.runs == 2).await;
    f.fake().lock().script.stall_get_state = true;
    f.runner.tick(&f.handle).await.unwrap();
    assert_eq!(state(&f).await, Liveness::Lapsed);
}

#[tokio::test]
async fn transcript_pages_follow_the_active_branch() {
    let f = Fixture::with(Script::default(), |o| o.transcript_page_entries = 2).await;
    let fake = f.fake();
    let user = |text: &str| json!({"type": "message", "message": {"role": "user", "content": [{"type": "text", "text": text}]}});
    let a = fake.push_entry(user("A"));
    let reply = fake
        .push_entry(json!({"type": "message", "message": {"role": "assistant", "content": []}}));
    fake.push_entry(user("ABANDONED"));
    let notice = fake.push_entry(json!({"type": "custom_message", "customType": NOTICE_CUSTOM_TYPE, "content": "NOTE", "parentId": reply}));
    let b = fake.push_entry(
        json!({"type": "message", "message": {"role": "user", "content": "B"}, "parentId": notice}),
    );
    let mut pages = Vec::new();
    let mut cursor = None;
    loop {
        let page = f
            .runner
            .transcript(&f.handle, cursor.as_ref())
            .await
            .unwrap();
        pages.push(page.messages);
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    let flat: Vec<_> = pages
        .concat()
        .into_iter()
        .map(|m| (m.id.0, m.origin, m.bytes))
        .collect();
    assert_eq!(
        flat,
        vec![
            (a, DeliveryOrigin::Person, b"A".to_vec()),
            (notice, DeliveryOrigin::SystemNotice, b"NOTE".to_vec()),
            (b, DeliveryOrigin::Person, b"B".to_vec()),
        ]
    );
    assert_eq!(pages.len(), 3, "two entries examined per page");
    assert_eq!(
        f.runner
            .transcript(&f.handle, Some(&TranscriptCursor("no-such-entry".into())))
            .await,
        Err(ReadTranscriptError::InvalidCursor)
    );
}

#[tokio::test]
async fn retry_after_uncertain_handoff_never_resends() {
    let f = Fixture::with(
        Script {
            drop_prompt_responses: true,
            ..Script::default()
        },
        |o| o.rpc_timeout = Duration::from_millis(200),
    )
    .await;
    let first = f.steer("r", "UNANSWERED").await;
    assert_eq!(first.state, ReceiptState::HandedToHost);
    let retry = f.steer("r", "UNANSWERED").await;
    assert!(
        matches!(
            retry.state,
            ReceiptState::HandedToHost | ReceiptState::Landed { .. }
        ),
        "{:?}",
        retry.state
    );
    f.until_receipt("r", landed).await;
    f.steer("r", "UNANSWERED").await;
    assert_eq!(
        f.prompts_with("UNANSWERED").len(),
        1,
        "an uncertain delivery was sent again"
    );
}

#[tokio::test]
async fn host_facts_report_the_pi_lane() {
    let f = Fixture::new().await;
    let facts = f.runner.host_facts(&f.handle).await.unwrap();
    let c = &facts.capabilities;
    assert_eq!(*c.steer.value(), Some(LandedVia::Native));
    assert_eq!(*c.queue.value(), Some(QueueMode::Emulated));
    assert!(!*c.steer_interrupts_tools.value());
    assert!(*c.transcript_pages.value() && *c.interrupt.value() && *c.runner.value());
    assert_eq!(*c.turn_end_quality.value(), Quality::Weak);
    assert!(!*c.ui_notice.value());
    assert_eq!(
        f.runner.compact(&f.handle, "x").await,
        Err(CompactError::CompactUnsupported)
    );
    assert!(f.handle.native_id.0.starts_with("thalamus-"));
}

#[tokio::test]
async fn close_ends_the_child_and_resume_reattaches() {
    let f = Fixture::new().await;
    f.runner.close_session(&f.handle).await.unwrap();
    // Closing stdin is how Pi is asked to exit.
    tokio::time::timeout(WAIT, async {
        while !f.fake().out_closed().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("Pi never saw stdin close");
    assert!(matches!(
        f.runner
            .submit(
                &f.handle,
                f.request("x", DeliveryClass::Steer, DeliveryOrigin::Person, "X")
            )
            .await,
        Err(RunnerError::NotAdmitted)
    ));
    let handle = f
        .runner
        .resume_session(&host(), &f.handle.native_id)
        .await
        .unwrap();
    assert_eq!(handle, f.handle);
    assert_eq!(f.launcher.fakes.lock().unwrap().len(), 2);
    assert_eq!(
        f.runner
            .resume_session(&host(), &NativeSessionId("never-created".into()))
            .await,
        Err(ResumeSessionError::SessionGone)
    );
}
