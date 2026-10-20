use super::fake::*;
use super::*;
use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use thalamus_harness::ledger::ReceiptChange;

pub(super) struct TestClock(pub(super) AtomicU64);
impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.load(Ordering::SeqCst))
    }
}
/// Answers the currentness recheck by `mode`: 0 still current, 1 no longer current,
/// 2 recheck unavailable.
#[derive(Default)]
pub(super) struct Recheck {
    pub(super) mode: AtomicU8,
    pub(super) calls: AtomicU64,
}
impl Currentness for Recheck {
    fn still_current(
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
            bridge: cap(false),
            steer: cap(None),
            steer_interrupts_tools: cap(true),
            queue: cap(None),
            start_turn_idle: cap(false),
            interrupt: cap(false),
            transcript_pages: cap(false),
            turn_end_quality: cap(Quality::None),
            hooks: cap(vec![]),
            tools: cap(ToolEntry::Mcp),
            replaces_builtins: cap(BTreeMap::new()),
            tool_loading: cap(ToolLoading {
                can_defer_definitions: true,
                module_tools: AlwaysLoaded::Native,
                mid_session_changes: false,
            }),
            system_notice: cap(SystemNoticeMode::Native),
            ui_notice: cap(true),
            wire_only: cap(vec![]),
            emulated_history: cap(EmulatedHistory::NoPersistence),
        },
    }
}
/// Hands every launch the fixture front from `crate::config::test_front`.
struct FixedFront;
impl ToolFronts for FixedFront {
    fn front(
        &self,
        _: &HostHandle,
        _: &LaunchMode,
    ) -> Result<crate::config::ToolFrontBinding, LaunchError> {
        Ok(crate::config::test_front())
    }
}
pub(super) fn host() -> HostHandle {
    HostHandle {
        id: HostId("private".into()),
        harness: HarnessIdentity::Codex,
    }
}
pub(super) fn open_ledger(path: &Path) -> (Arc<SqliteStore>, Arc<Mutex<Ledger>>) {
    let descriptor = StorageDescriptor {
        module_id: "thalamus-harness".into(),
        storage_namespace: "harness".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let ledger = Arc::new(Mutex::new(
        Ledger::open(store.clone(), HoldLimit(60_000)).unwrap(),
    ));
    (store, ledger)
}
/// Record every receipt change `ledger` commits from now on.
pub(super) fn record_changes(ledger: &Arc<Mutex<Ledger>>) -> Arc<Mutex<Vec<ReceiptChange>>> {
    let changes = Arc::new(Mutex::new(Vec::new()));
    let sink = changes.clone();
    lock(ledger).on_receipt_change(Arc::new(move |change: &ReceiptChange| {
        lock(&sink).push(change.clone())
    }));
    changes
}
fn options() -> RunnerOptions {
    // Fake events are already queued; these bounds only matter for the real host.
    RunnerOptions {
        rpc_timeout: Duration::from_secs(5),
        turn_event_timeout: Duration::from_secs(5),
    }
}

struct Fixture {
    runner: Runner,
    ledger: Arc<Mutex<Ledger>>,
    /// Every receipt change the current ledger committed since it was opened.
    changes: Arc<Mutex<Vec<ReceiptChange>>>,
    store: Arc<SqliteStore>,
    clock: Arc<TestClock>,
    recheck: Arc<Recheck>,
    launcher: Arc<FakeLauncher>,
    handle: SessionHandle,
    events: broadcast::Receiver<Result<AdapterEvent, EventsError>>,
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = open_ledger(&dir.path().join("ledger.sqlite"));
        let changes = record_changes(&ledger);
        let clock = Arc::new(TestClock(AtomicU64::new(100)));
        let recheck = Arc::new(Recheck::default());
        let launcher = Arc::new(FakeLauncher::default());
        let runner = Runner::new(
            ledger.clone(),
            recheck.clone(),
            clock.clone(),
            launcher.clone(),
            facts(),
            options(),
        );
        let handle = runner.attach(&host(), LaunchMode::Start).unwrap();
        let events = runner
            .with_session(&handle, |state| Ok(state.events.subscribe()))
            .unwrap();
        Self {
            runner,
            ledger,
            changes,
            store,
            clock,
            recheck,
            launcher,
            handle,
            events,
            dir,
        }
    }
    /// Simulate a module restart: drop the runner and its ledger, reopen the same SQLite
    /// file, and resume the thread on a new app-server process.
    fn restart(self) -> Self {
        let Self {
            runner,
            ledger,
            store,
            clock,
            recheck,
            launcher,
            handle,
            dir,
            ..
        } = self;
        drop((runner, ledger, store));
        let (store, ledger) = open_ledger(&dir.path().join("ledger.sqlite"));
        let changes = record_changes(&ledger);
        let runner = Runner::new(
            ledger.clone(),
            recheck.clone(),
            clock.clone(),
            launcher.clone(),
            facts(),
            options(),
        );
        let resumed = runner
            .attach(
                &host(),
                LaunchMode::Resume {
                    thread: handle.native_id.clone(),
                    locator: None,
                },
            )
            .unwrap();
        assert_eq!(resumed, handle);
        let events = runner
            .with_session(&handle, |state| Ok(state.events.subscribe()))
            .unwrap();
        Self {
            runner,
            ledger,
            changes,
            store,
            clock,
            recheck,
            launcher,
            handle,
            events,
            dir,
        }
    }
    /// Resume the thread on a new process, as the same runner.
    fn resume(&self) -> SessionHandle {
        self.runner
            .attach(
                &host(),
                LaunchMode::Resume {
                    thread: self.handle.native_id.clone(),
                    locator: None,
                },
            )
            .unwrap()
    }
    fn request(&self, id: &str, class: DeliveryClass, text: &str) -> DeliveryRequest {
        DeliveryRequest {
            delivery_id: DeliveryId(id.into()),
            session: self.handle.id.clone(),
            class,
            origin: DeliveryOrigin::Person,
            text: text.into(),
            caller: DeliveryCaller::Core,
            hold_limit: None,
        }
    }
    fn steer(&self, id: &str, text: &str) -> Receipt {
        self.runner
            .submit(&self.handle, self.request(id, DeliveryClass::Steer, text))
            .unwrap()
    }
    fn queue(&self, id: &str, text: &str) -> Receipt {
        self.runner
            .submit(&self.handle, self.request(id, DeliveryClass::Queue, text))
            .unwrap()
    }
    fn receipt(&self, id: &str) -> Receipt {
        lock(&self.ledger)
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
    }
    fn client(&self, id: &str) -> String {
        self.receipt(id).host_metadata.unwrap().message_id.0
    }
    /// Every outcome the ledger recorded for `id` (landed, not sent or unknown), with
    /// whether it settled an earlier unknown outcome.
    fn outcomes(&self, id: &str) -> Vec<(ReceiptState, bool)> {
        lock(&self.changes)
            .iter()
            .filter(|c| c.receipt.request.delivery_id.0 == id && c.receipt.state.reports_outcome())
            .map(|c| (c.receipt.state.clone(), c.resolves_unknown()))
            .collect()
    }
    fn pump(&self) {
        self.runner.pump(&self.handle).unwrap();
    }
    /// Writes of `method` carrying this client id.
    fn writes(&self, method: &str, client: &str) -> usize {
        self.launcher
            .wire(method)
            .iter()
            .filter(|p| p["clientUserMessageId"] == client)
            .count()
    }
    fn seen(&mut self) -> Vec<AdapterEvent> {
        let mut seen = Vec::new();
        while let Ok(event) = self.events.try_recv() {
            seen.push(event.unwrap());
        }
        seen
    }
}

fn landed(client: &str, via: LandedVia) -> ReceiptState {
    ReceiptState::Landed {
        via,
        evidence: LandedEvidence::HostHistory {
            message_id: MessageId(client.into()),
        },
    }
}
fn refused(refusal: DeliverError) -> ReceiptState {
    ReceiptState::NotSent {
        reason: NotSentReason::AdapterRefused { refusal },
    }
}

#[test]
fn idle_send_saves_client_id_before_writing_and_lands_on_its_user_item() {
    let mut f = Fixture::new();
    let seen_at_write = Arc::new(Mutex::new(Vec::new()));
    let (ledger, seen) = (f.ledger.clone(), seen_at_write.clone());
    f.launcher.control().on_write = Some(Box::new(move |request: &Value| {
        if request["method"] == "turn/start" {
            let receipt = lock(&ledger)
                .record(&DeliveryId("d1".into()))
                .unwrap()
                .unwrap();
            lock(&seen).push((
                request["params"]["clientUserMessageId"].clone(),
                receipt.state,
                receipt.host_metadata.map(|m| m.message_id.0),
            ));
        }
    }));
    let handed = f.steer("d1", "FIRST_SYNTHETIC_USER");
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    let client = f.client("d1");
    assert_eq!(
        *lock(&seen_at_write),
        vec![(
            json!(client),
            ReceiptState::HandedToHost,
            Some(client.clone())
        )],
        "the client id must be saved, and the receipt handed over, before the write"
    );
    f.pump();
    assert_eq!(f.receipt("d1").state, landed(&client, LandedVia::Native));
    let kinds: Vec<_> = f.seen().into_iter().map(|e| (e.kind, e.quality)).collect();
    assert_eq!(
        kinds,
        vec![
            (
                AdapterEventKind::TurnStarted {
                    turn_id: TurnId("U1".into())
                },
                Quality::Strong
            ),
            (
                AdapterEventKind::DeliveryLanded {
                    delivery_id: DeliveryId("d1".into())
                },
                Quality::Strong
            ),
            (
                AdapterEventKind::TurnEnded {
                    turn_id: TurnId("U1".into()),
                    outcome: TurnOutcome::Succeeded
                },
                Quality::Strong
            ),
            (AdapterEventKind::Idle, Quality::Strong),
        ]
    );
}

#[test]
fn stale_steer_is_not_sent_and_never_lands() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    // Codex ends the turn; the runner has not read that yet and still steers it.
    f.launcher.complete();
    let stale = f.steer("s", "MUST_NOT_LAND");
    let client = f.client("s");
    assert_eq!(
        stale.state,
        refused(DeliverError::SteerUnsupported),
        "stale steer was not refused as not_sent"
    );
    let steers = f.launcher.wire("turn/steer");
    assert_eq!(steers.len(), 1);
    assert_eq!(steers[0]["expectedTurnId"], "U1");
    f.pump();
    assert_eq!(
        f.receipt("s").state,
        refused(DeliverError::SteerUnsupported)
    );
    assert_eq!(
        f.writes("turn/start", &client),
        0,
        "a stale steer must never be resent as a fresh turn"
    );
    assert!(!f
        .launcher
        .history_texts()
        .contains(&"MUST_NOT_LAND".to_string()));
    assert!(matches!(f.receipt("a").state, ReceiptState::Landed { .. }));
}

#[test]
fn stale_steer_with_the_measured_error_bytes_is_not_sent() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    let measured = stale_steer_error();
    assert_eq!(measured["error"]["code"], -32600);
    f.launcher.control().steer_error = Some(measured);
    let stale = f.steer("s", "MUST_NOT_LAND");
    assert_eq!(stale.state, refused(DeliverError::SteerUnsupported));
    assert!(!f
        .launcher
        .history_texts()
        .contains(&"MUST_NOT_LAND".to_string()));
}

#[test]
fn busy_queue_send_is_held_by_the_module_until_the_turn_ends() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    let rechecks = f.recheck.calls.load(Ordering::SeqCst);
    let held = f.queue("q", "QUEUED_SYNTHETIC_USER");
    assert_eq!(held.state, ReceiptState::Accepted);
    assert!(held.host_metadata.is_none());
    assert_eq!(f.launcher.wire("turn/start").len(), 1);
    assert!(
        f.launcher.wire("turn/steer").is_empty(),
        "queue work must not become steering"
    );
    assert_eq!(f.recheck.calls.load(Ordering::SeqCst), rechecks);
    f.launcher.complete();
    f.pump();
    let client = f.client("q");
    assert_eq!(f.receipt("q").state, ReceiptState::HandedToHost);
    assert_eq!(f.writes("turn/start", &client), 1);
    assert_eq!(
        f.recheck.calls.load(Ordering::SeqCst),
        rechecks + 1,
        "currentness is rechecked at the handoff"
    );
    f.launcher.complete();
    f.pump();
    assert_eq!(f.receipt("q").state, landed(&client, LandedVia::Emulated));
}

#[test]
fn queued_delivery_no_longer_current_at_turn_end_is_never_written() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    f.queue("q", "QUEUED_SYNTHETIC_USER");
    f.recheck.mode.store(1, Ordering::SeqCst);
    f.launcher.complete();
    f.pump();
    assert_eq!(
        f.receipt("q").state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(f.launcher.wire("turn/start").len(), 1);
    assert!(!f
        .launcher
        .history_texts()
        .contains(&"QUEUED_SYNTHETIC_USER".to_string()));
}

#[test]
fn disconnect_after_a_write_codex_acted_on_settles_once_from_history() {
    let f = Fixture::new();
    f.launcher.control().disconnect_after = Some((Method::TurnStart, true));
    let unknown = f.steer("d", "FIRST_SYNTHETIC_USER");
    assert_eq!(unknown.state, ReceiptState::OutcomeUnknown);
    let client = f.client("d");
    assert!(matches!(
        f.runner
            .submit(&f.handle, f.request("e", DeliveryClass::Steer, "LATER")),
        Err(RunnerError::Gone)
    ));
    f.resume();
    assert_eq!(f.receipt("d").state, landed(&client, LandedVia::Native));
    assert_eq!(
        f.outcomes("d"),
        vec![
            (ReceiptState::OutcomeUnknown, false),
            (landed(&client, LandedVia::Native), true)
        ]
    );
    // Another process reading the same history does not land it a second time.
    f.runner.close(&f.handle).unwrap();
    f.resume();
    assert_eq!(f.outcomes("d").len(), 2);
    assert_eq!(f.writes("turn/start", &client), 1);
}

#[test]
fn disconnect_before_codex_acted_stays_outcome_unknown() {
    let f = Fixture::new();
    f.launcher.control().disconnect_after = Some((Method::TurnStart, false));
    f.steer("d", "FIRST_SYNTHETIC_USER");
    f.resume();
    assert_eq!(
        f.receipt("d").state,
        ReceiptState::OutcomeUnknown,
        "history lacking a possibly written delivery is not proof it was not sent"
    );
    assert_eq!(f.outcomes("d"), vec![(ReceiptState::OutcomeUnknown, false)]);
}

#[test]
fn retry_with_the_same_delivery_id_never_double_sends() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    let retried = f.steer("a", "FIRST_SYNTHETIC_USER");
    assert_eq!(retried.state, ReceiptState::HandedToHost);
    assert_eq!(f.writes("turn/start", &f.client("a")), 1);
    assert!(matches!(
        f.runner
            .submit(&f.handle, f.request("a", DeliveryClass::Steer, "OTHER")),
        Err(RunnerError::Ledger(LedgerError::Refused(
            LedgerRefusal::DeliveryIdTextMismatch
        )))
    ));
    f.launcher.complete();
    f.pump();

    // An uncertain handoff on an idle thread: a retry reads history and writes nothing.
    f.launcher.control().hold = false;
    f.launcher.control().disconnect_after = Some((Method::TurnStart, false));
    f.steer("d", "SECOND_SYNTHETIC_USER");
    let client = f.client("d");
    f.resume();
    let retried = f.steer("d", "SECOND_SYNTHETIC_USER");
    assert_eq!(retried.state, ReceiptState::OutcomeUnknown);
    assert_eq!(
        f.writes("turn/start", &client),
        1,
        "a retry wrote the delivery to Codex again"
    );
}

#[test]
fn interrupt_that_wins_withdraws_deliveries_held_by_the_module() {
    let mut f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    f.queue("q", "QUEUED_SYNTHETIC_USER");
    f.runner.interrupt_session(&f.handle).unwrap();
    assert_eq!(
        f.receipt("q").state,
        ReceiptState::NotSent {
            reason: NotSentReason::WithdrawnByInterrupt
        }
    );
    assert!(matches!(f.receipt("a").state, ReceiptState::Landed { .. }));
    assert_eq!(f.launcher.wire("turn/start").len(), 1);
    assert_eq!(f.launcher.wire("turn/interrupt")[0]["turnId"], "U1");
    assert!(f.seen().iter().any(|e| e.kind
        == AdapterEventKind::TurnEnded {
            turn_id: TurnId("U1".into()),
            outcome: TurnOutcome::Interrupted
        }));
}

#[test]
fn interrupt_that_loses_the_race_hands_held_work_over() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    f.queue("q", "QUEUED_SYNTHETIC_USER");
    // The turn finishes before the interrupt reaches Codex, which refuses it.
    f.launcher.complete();
    f.runner.interrupt_session(&f.handle).unwrap();
    assert_eq!(f.receipt("q").state, ReceiptState::HandedToHost);
    assert_eq!(f.writes("turn/start", &f.client("q")), 1);
}

#[test]
fn handed_steer_surviving_an_interrupt_lands_in_the_next_turn() {
    let f = Fixture::new();
    {
        let mut control = f.launcher.control();
        control.hold = true;
        control.preserve_pending_on_interrupt = true;
    }
    f.steer("a", "FIRST_SYNTHETIC_USER");
    let accepted = f.steer("s", "STEER_SYNTHETIC_USER");
    assert_eq!(accepted.state, ReceiptState::HandedToHost);
    let client = f.client("s");
    f.runner.interrupt_session(&f.handle).unwrap();
    assert_eq!(
        f.receipt("s").state,
        ReceiptState::OutcomeUnknown,
        "an accepted steer is not withdrawn by an interrupt"
    );
    f.launcher.control().hold = false;
    f.steer("c", "NEXT_SYNTHETIC_USER");
    f.pump();
    assert_eq!(f.receipt("s").state, landed(&client, LandedVia::Native));
    assert_eq!(
        f.outcomes("s"),
        vec![
            (ReceiptState::OutcomeUnknown, false),
            (landed(&client, LandedVia::Native), true)
        ]
    );
    assert!(matches!(f.receipt("c").state, ReceiptState::Landed { .. }));
}

#[test]
fn restart_reloads_the_ledger_and_writes_the_saved_client_id() {
    let mut f = Fixture::new();
    f.steer("a", "FIRST_SYNTHETIC_USER");
    f.pump();
    f.recheck.mode.store(2, Ordering::SeqCst);
    let waiting = f.steer("d", "SECOND_SYNTHETIC_USER");
    assert_eq!(waiting.state, ReceiptState::Accepted);
    let client = f.client("d");
    assert_eq!(f.launcher.wire("turn/start").len(), 1);
    let before = f.seen().last().map_or(0, |e| e.sequence);
    assert!(before > 0);
    f.recheck.mode.store(0, Ordering::SeqCst);
    let mut f = f.restart();
    assert_eq!(f.receipt("d").state, ReceiptState::HandedToHost);
    assert_eq!(f.client("d"), client);
    let starts = f.launcher.wire("turn/start");
    assert_eq!(starts.len(), 2);
    assert_eq!(
        starts[1]["clientUserMessageId"], client,
        "the restarted runner must write the client id saved before the restart"
    );
    f.pump();
    assert_eq!(f.receipt("d").state, landed(&client, LandedVia::Native));
    let after = f.seen();
    assert!(!after.is_empty());
    assert!(
        after.iter().all(|e| e.sequence > before),
        "event sequence restarted instead of continuing from the saved checkpoint"
    );
}

#[test]
fn system_notices_are_refused_without_writing() {
    let f = Fixture::new();
    let mut request = f.request("n", DeliveryClass::Steer, "NOTICE");
    request.origin = DeliveryOrigin::SystemNotice;
    let receipt = f.runner.submit(&f.handle, request).unwrap();
    assert_eq!(
        receipt.state,
        refused(DeliverError::SystemNoticeUnsupported)
    );
    assert!(f.launcher.wire("turn/start").is_empty());
}

#[test]
fn host_errors_map_to_whether_the_request_was_written() {
    use crate::host::HostError;
    use host_connection::call_error;
    let rejected = HostError::Rejected {
        code: -32600,
        message: "expected active turn id U but found V".into(),
    };
    assert_eq!(
        call_error(rejected),
        CallError::Rejected {
            code: -32600,
            message: "expected active turn id U but found V".into()
        }
    );
    assert!(matches!(
        call_error(HostError::Refused(
            "steer does not match the active turn".into()
        )),
        CallError::Refused(_)
    ));
    for unavailable in [HostError::Audit("drift".into()), HostError::Stopped] {
        assert!(matches!(call_error(unavailable), CallError::Unavailable(_)));
    }
    for uncertain in [
        HostError::Timeout,
        HostError::Transport("EOF".into()),
        HostError::Protocol("bad frame".into()),
        HostError::Policy("resumed elsewhere".into()),
    ] {
        assert!(matches!(call_error(uncertain), CallError::Uncertain(_)));
    }
    // A resume locator is a root name under the launcher's directory, never a path.
    let scratch = tempfile::tempdir().unwrap();
    let launcher = HostLauncher::new(
        "/nonexistent/codex".into(),
        "/nonexistent".into(),
        1,
        Duration::from_secs(1),
        Arc::new(FixedFront),
        crate::gateway::tests::RecordingRegistry::new(scratch.path().join("events.log")),
    );
    for locator in [
        None,
        Some("../codex-0".to_string()),
        Some("codex-xyz".into()),
    ] {
        assert_eq!(
            launcher
                .launch(
                    &host(),
                    &LaunchMode::Resume {
                        thread: NativeSessionId("T".into()),
                        locator
                    }
                )
                .err(),
            Some(LaunchError::SessionGone)
        );
    }
}

#[test]
fn refused_steer_leaves_the_process_usable_for_the_next_send() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    f.launcher.complete();
    let stale = f.steer("s", "MUST_NOT_LAND");
    assert_eq!(stale.state, refused(DeliverError::SteerUnsupported));
    f.pump();
    f.launcher.control().hold = false;
    let next = f.steer("n", "NEXT_SYNTHETIC_USER");
    assert_eq!(next.state, ReceiptState::HandedToHost);
    f.pump();
    assert_eq!(
        f.receipt("n").state,
        landed(&f.client("n"), LandedVia::Native),
        "the session was not usable after a refused steer"
    );
}

#[test]
fn event_deadline_lapses_the_session_without_ending_the_process() {
    use thalamus_harness::liveness::Liveness;
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    assert!(matches!(
        f.runner.pump(&f.handle),
        Err(RunnerError::Timeout)
    ));
    let liveness = f.runner.liveness(&f.handle).unwrap().unwrap();
    assert_eq!(liveness.state, Liveness::Lapsed);
    f.launcher.complete();
    f.pump();
    assert_eq!(
        f.runner.liveness(&f.handle).unwrap().unwrap().state,
        Liveness::Idle
    );
    assert!(matches!(f.receipt("a").state, ReceiptState::Landed { .. }));
}

#[test]
fn process_death_after_a_handed_steer_settles_it_from_history_on_resume() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    f.steer("s", "STEER_SYNTHETIC_USER");
    let client = f.client("s");
    // Codex consumes the steer and records it, then dies before the runner reads anything.
    f.launcher.complete();
    f.launcher.kill();
    let waiting = f.steer("r", "AFTER_RESUME_SYNTHETIC_USER");
    assert_eq!(waiting.state, ReceiptState::Accepted);
    assert_eq!(f.receipt("s").state, ReceiptState::OutcomeUnknown);
    f.launcher.control().hold = false;
    f.resume();
    assert_eq!(f.receipt("s").state, landed(&client, LandedVia::Native));
    assert_eq!(
        f.outcomes("s"),
        vec![
            (ReceiptState::OutcomeUnknown, false),
            (landed(&client, LandedVia::Native), true)
        ]
    );
    f.pump();
    assert!(matches!(f.receipt("r").state, ReceiptState::Landed { .. }));
    assert_eq!(f.writes("turn/start", &f.client("r")), 1);
}

/// Every ledger call and every piece of runner persistence goes through `receipts.rs`, and
/// that file reaches only the shared ledger.
#[test]
fn exactly_one_ledger_write_path() {
    let receipts = include_str!("receipts.rs");
    let others = [
        ("runner.rs", include_str!("../runner.rs")),
        ("adapter.rs", include_str!("adapter.rs")),
        ("delivery.rs", include_str!("delivery.rs")),
        ("turns.rs", include_str!("turns.rs")),
        ("host_connection.rs", include_str!("host_connection.rs")),
    ];
    let ledger_calls = [
        ".ledger()",
        "inner.ledger",
        ".accept(",
        ".bind_host_metadata(",
        "save_adapter_checkpoint",
        "adapter_checkpoint(",
        "session_receipts(",
        "restart_sweep",
        "expire_held",
        "record_emulated",
        "hand_over(",
        "acknowledge(",
        "Ledger::",
    ];
    let other_stores = [
        "std::fs",
        "fs::write",
        "File::",
        "OpenOptions",
        "rusqlite",
        "SqliteStore",
        "open_sqlite",
    ];
    for (name, source) in others {
        for call in ledger_calls.iter().chain(&other_stores) {
            assert!(
                !source.contains(call),
                "{name} reaches persistence outside receipts.rs: {call}"
            );
        }
    }
    for store in other_stores {
        assert!(!receipts.contains(store), "receipts.rs uses {store}");
    }
    // The scan reads the real sources: the single path itself is present.
    for call in [
        ".ledger()",
        ".accept(",
        ".bind_host_metadata(",
        "save_adapter_checkpoint",
    ] {
        assert!(receipts.contains(call));
    }
}

#[tokio::test]
async fn adapter_contract_reports_codex_capabilities_and_uncertain_deliveries() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, ledger) = open_ledger(&dir.path().join("ledger.sqlite"));
    let launcher = Arc::new(FakeLauncher::default());
    let runner = Runner::new(
        ledger,
        Arc::new(Recheck::default()),
        Arc::new(TestClock(AtomicU64::new(100))),
        launcher.clone(),
        facts(),
        options(),
    );
    let plan = |arguments: Vec<String>| LaunchPlan {
        arguments,
        permission_rules: vec![],
    };
    assert_eq!(
        runner
            .open_session(&host(), &plan(vec!["--yolo".into()]))
            .await,
        Err(OpenSessionError::InvalidLaunchPlan)
    );
    let session = runner.open_session(&host(), &plan(vec![])).await.unwrap();
    let facts = runner.host_facts(&session).await.unwrap().capabilities;
    assert_eq!(facts.steer.value(), &Some(LandedVia::Native));
    assert_eq!(facts.queue.value(), &Some(QueueMode::Emulated));
    assert_eq!(facts.turn_end_quality.value(), &Quality::Strong);
    assert!(*facts.start_turn_idle.value() && *facts.interrupt.value());
    assert!(!*facts.transcript_pages.value());
    let mut events = runner.events(&session).await.unwrap();
    let id = |s: &str| DeliveryId(s.into());
    launcher.control().hold = true;
    let person = DeliveryOrigin::Person;
    runner
        .deliver(&session, &id("a"), DeliveryClass::Steer, "FIRST", person)
        .await
        .unwrap();
    use tokio_stream::StreamExt;
    assert_eq!(
        events.next().await.unwrap().unwrap().kind,
        AdapterEventKind::TurnStarted {
            turn_id: TurnId("U1".into())
        }
    );
    launcher.control().disconnect_after = Some((Method::TurnSteer, false));
    assert_eq!(
        runner
            .deliver(&session, &id("s"), DeliveryClass::Steer, "STEER", person)
            .await,
        Err(DeliverError::OutcomeUnknown)
    );
    assert_eq!(
        runner.read_transcript(&session, None).await,
        Err(ReadTranscriptError::TranscriptPagesUnsupported)
    );
    assert_eq!(
        runner.compact(&session, "manual").await,
        Err(CompactError::CompactUnsupported)
    );
}

/// Approval and question requests are answered at once with a refusal, so the turn keeps
/// running to its end, and nothing is approved or granted.
#[test]
fn approval_and_question_requests_are_denied_without_stalling_the_turn() {
    let f = Fixture::new();
    f.launcher.control().hold = true;
    f.steer("a", "FIRST_SYNTHETIC_USER");
    let requests: Vec<Value> = include_str!("../../fixtures/reverse.jsonl")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|record| record["direction"] == "out")
        .map(|record| record["message"].clone())
        .collect();
    assert_eq!(requests.len(), 5);
    for request in &requests {
        f.launcher.server_request(request.clone());
    }
    f.launcher.complete();
    f.pump();
    assert!(matches!(f.receipt("a").state, ReceiptState::Landed { .. }));
    let answers = f.launcher.answers();
    assert_eq!(
        answers.len(),
        5,
        "every request must be answered: {answers:?}"
    );
    for (request, answer) in requests.iter().zip(&answers) {
        assert_eq!(answer["id"], request["id"]);
        let result = &answer["result"];
        match request["method"].as_str().unwrap() {
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                assert_eq!(result["decision"], "decline", "approved: {request}")
            }
            "mcpServer/elicitation/request" => assert_eq!(result["action"], "decline"),
            "item/permissions/requestApproval" => {
                assert_eq!(result, &json!({"permissions": {}, "scope": "turn"}))
            }
            "item/tool/requestUserInput" => assert_eq!(
                result["answers"]["q"]["answers"],
                json!([crate::approvals::REFUSAL_REASON])
            ),
            other => panic!("unexpected request {other}"),
        }
    }
}

#[test]
fn host_exit_reason_uses_process_status_or_identity_before_cleanup() {
    for (reason, expected) in [
        (ExitReason::TransportLost, ExitReason::TransportLost),
        (ExitReason::Killed, ExitReason::Killed),
        (ExitReason::Exited, ExitReason::Exited),
        (ExitReason::Unknown, ExitReason::Unknown),
    ] {
        let mut f = Fixture::new();
        if reason != ExitReason::TransportLost {
            f.launcher.exit_as(reason);
        }
        f.runner
            .with_session(&f.handle, |state| f.runner.host_gone(state))
            .unwrap();
        let event = f
            .seen()
            .into_iter()
            .find(|event| matches!(event.kind, AdapterEventKind::HostExited { .. }))
            .expect("host-gone publishes its typed cause");
        assert_eq!(
            event.kind,
            AdapterEventKind::HostExited { reason: expected }
        );
    }
}

#[test]
fn close_reports_the_module_stop_request_as_stopped() {
    let mut f = Fixture::new();
    f.runner.close(&f.handle).unwrap();
    assert!(f.seen().iter().any(|event| {
        event.kind
            == AdapterEventKind::HostExited {
                reason: ExitReason::Stopped,
            }
    }));
}
