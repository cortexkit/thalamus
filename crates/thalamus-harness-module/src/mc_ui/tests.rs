use super::*;
use crate::tests::scratch::scratch;
use cortexkit_store::SqliteStore;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};
use thalamus_harness::mc_ui::fake::FakeMc;
use tokio::sync::{mpsc, Notify};

pub(crate) struct FakeRoute {
    pub mc: FakeMc,
    pub requests: Mutex<Vec<Request>>,
    pub ambiguous: AtomicBool,
    pub unavailable: AtomicBool,
    pub hold: AtomicBool,
    pub entered: mpsc::UnboundedSender<()>,
    pub release: Semaphore,
    pub changed: Notify,
    pub opens: AtomicUsize,
}
#[async_trait]
impl mc_relay::Route for FakeRoute {
    async fn request(&self, bytes: Vec<u8>) -> Result<mc_relay::Reply, mc_relay::Failure> {
        if bytes == b"step" {
            return Ok(mc_relay::Reply::Answer(b"step-complete".to_vec()));
        }
        let request: Request = serde_json::from_slice(&bytes).unwrap();
        if self.unavailable.swap(false, Ordering::SeqCst) {
            return Err(mc_relay::Code::RelayUnavailable.into());
        }
        self.requests.lock().unwrap().push(request.clone());
        if self.hold.load(Ordering::SeqCst)
            && matches!(request.operation, Operation::ReadStatus | Operation::Embed)
        {
            self.entered.send(()).unwrap();
            self.release.acquire().await.unwrap().forget();
        }
        if request.params["module_error"] == true {
            let error = UiError {
                origin: ErrorOrigin::Module {
                    code: "MC/unchanged::42".into(),
                },
                retryable: true,
                request_id: Some(request.request_id.clone()),
                command_id: request.command_id.clone(),
                job_id: None,
                message: "precise domain refusal".into(),
            };
            return Ok(mc_relay::Reply::Module(serde_json::to_vec(&error).unwrap()));
        }
        loop {
            let notified = self.changed.notified();
            let response = self.mc.request(&request);
            if request.operation == Operation::UiEvents
                && request.params.get("ack_sequence").is_none()
                && matches!(&response, Response::Events(batch) if batch.events.is_empty())
            {
                notified.await;
                continue;
            }
            if mutation(request.operation) && self.ambiguous.swap(false, Ordering::SeqCst) {
                return Err(mc_relay::Code::Deadline.into());
            }
            return Ok(mc_relay::Reply::Answer(
                serde_json::to_vec(&ResponseEnvelope {
                    schema_version: Version::V1,
                    request_id: if request.params["wrong_correlation"] == true {
                        "other-request".into()
                    } else {
                        request.request_id.clone()
                    },
                    command_id: request.command_id.clone(),
                    response,
                })
                .unwrap(),
            ));
        }
    }
    fn close(&self) {}
}
struct Provider(Arc<FakeRoute>);
#[async_trait]
impl mc_relay::Provider for Provider {
    async fn open(
        &self,
        scope: &SessionScope,
        root: &std::path::Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn mc_relay::Route>, mc_relay::Failure> {
        assert_eq!(scope.epoch, 7);
        assert_eq!(root, std::path::Path::new("/admitted/project"));
        assert_eq!(harness, "opencode");
        assert_eq!(session, "session-1");
        self.0.opens.fetch_add(1, Ordering::SeqCst);
        Ok(self.0.clone())
    }
}
pub(crate) struct Fixture {
    pub session: Arc<Session>,
    pub step: Arc<mc_relay::Session>,
    pub fake: Arc<FakeRoute>,
    pub store: Arc<SqliteStore>,
    pub entered: mpsc::UnboundedReceiver<()>,
}
pub(crate) fn fixture() -> Fixture {
    let path = scratch("mc-ui").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let (entered, receiver) = mpsc::unbounded_channel();
    let fake = Arc::new(FakeRoute {
        mc: FakeMc::default(),
        requests: Mutex::new(vec![]),
        ambiguous: AtomicBool::new(false),
        unavailable: AtomicBool::new(false),
        hold: AtomicBool::new(false),
        entered,
        release: Semaphore::new(0),
        changed: Notify::new(),
        opens: AtomicUsize::new(0),
    });
    fake.mc.events(vec![]);
    let scope: SessionScope = serde_json::from_value(json!({"owner":{"kind":"reserved","module_id":"thalamus-harness"},"ref":"scope-1","epoch":7})).unwrap();
    let binding = Binding {
        scope: scope.clone(),
        root: "/admitted/project".into(),
        harness: "opencode".into(),
        target: Target {
            session: "session-1".into(),
            scope_epoch: 7,
            project_generation: 1,
            lineage_generation: 1,
        },
    };
    let relay = mc_relay::Relay::new(
        Some(Arc::new(Provider(fake.clone()))),
        mc_relay::GLOBAL_LIMIT,
    );
    let step = relay.session(Some(scope), binding.root.clone(), binding.harness.clone());
    let workers = Workers::new(Arc::new(Outbox::open(store.clone()).unwrap()));
    let session = Session::new(binding, step.clone(), workers);
    Fixture {
        session,
        step,
        fake,
        store,
        entered: receiver,
    }
}
pub(crate) fn call(session: &Session, operation: Operation, id: &str) -> Call {
    Call {
        harness: session.binding.harness.clone(),
        project_root: session.binding.root.clone(),
        request: Request {
            schema_version: Version::V1,
            request_id: format!("req-{id}"),
            command_id: mutation(operation).then(|| id.into()),
            target: session.binding.target.clone(),
            deadline_ms: 15000,
            operation,
            params: json!({"action":"start"}),
        },
    }
}
pub(crate) fn event(session: &Session, sequence: u64) -> Event {
    Event {
        schema_version: Version::V1,
        event_id: format!("event-{sequence}"),
        sequence,
        command_id: Some("command-1".into()),
        job_id: Some("job-1".into()),
        target: session.binding.target.clone(),
        kind: EventKind::Terminal,
        title: "Job complete".into(),
        text: "Result".into(),
        level: Level::Info,
        rpc_display: None,
        details: None,
        read_model_generation: 1,
        currentness: Currentness::CheckSender {
            notice_id: "notice-1".into(),
        },
    }
}
fn code(error: UiError, expected: RelayCode) {
    assert_eq!(error.origin, ErrorOrigin::Relay { code: expected });
}

#[tokio::test]
async fn wrong_scope_project_epoch_and_harness_never_reach_mc() {
    let f = fixture();
    for index in 0..6 {
        let mut call = call(&f.session, Operation::Embed, "command-1");
        match index {
            0 => call.request.target.scope_epoch += 1,
            1 => call.project_root = "/other".into(),
            2 => call.harness = "pi".into(),
            3 => call.request.target.project_generation += 1,
            4 => call.request.target.lineage_generation += 1,
            _ => call.request.target.session = "other".into(),
        }
        assert!(f.session.request(call, 10000).await.is_err());
    }
    assert!(
        f.fake.requests.lock().unwrap().is_empty(),
        "invalid target reached MC"
    );
    assert_eq!(f.fake.mc.job_count(), 0, "invalid target started a job");
    let mut value = serde_json::to_value(call(&f.session, Operation::Embed, "command-1")).unwrap();
    value["scope"] = json!({"ref":"attacker"});
    assert!(
        serde_json::from_value::<Call>(value).is_err(),
        "caller selected a scope"
    );
}

#[tokio::test]
async fn stale_epoch_completion_is_suppressed_never_displayed() {
    let f = fixture();
    let mut old = event(&f.session, 1);
    old.target.scope_epoch -= 1;
    f.session
        .workers
        .outbox
        .spool(&f.session.binding.key(), &[old], false)
        .unwrap();
    let pushes = f.session.replay().await.unwrap();
    assert!(
        !pushes.iter().any(|p| matches!(p, Push::Event(_))),
        "stale epoch event displayed"
    );
    assert!(matches!(
        &pushes[0],
        Push::Suppressed(Ack {
            disposition: Disposition::Suppressed,
            ..
        })
    ));
    assert!(f
        .session
        .workers
        .outbox
        .pending(&f.session.binding.key())
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn withdrawn_and_unknown_completions_are_never_displayed() {
    let f = fixture();
    for (sequence, notice) in [(1, "withdrawn"), (2, "superseded"), (3, "unknown")] {
        let mut event = event(&f.session, sequence);
        event.currentness = Currentness::CheckSender {
            notice_id: notice.into(),
        };
        f.session
            .workers
            .outbox
            .spool(&f.session.binding.key(), &[event], false)
            .unwrap();
    }
    assert!(
        f.session
            .replay()
            .await
            .unwrap()
            .iter()
            .all(|p| matches!(p, Push::Suppressed(_))),
        "withdrawn completion displayed"
    );
}

#[tokio::test]
async fn crash_before_and_after_native_ack_replays_only_pending_events() {
    let f = fixture();
    let event = event(&f.session, 1);
    f.session
        .ingest(EventBatch {
            after_sequence: 0,
            gap: false,
            events: vec![event.clone()],
        })
        .await
        .unwrap();
    assert_eq!(
        f.fake.mc.acknowledged(),
        1,
        "MC was not acknowledged after durable spool"
    );
    let reopened = Workers::new(Arc::new(Outbox::open(f.store.clone()).unwrap()));
    let session = Session::new(f.session.binding.clone(), f.step.clone(), reopened);
    assert_eq!(
        session.replay().await.unwrap(),
        vec![Push::Event(event.clone())],
        "unacknowledged event lost at crash"
    );
    let mut host = Presentation::new(session.binding.target.clone(), []);
    assert!(
        host.receive(&event) == Delivery::Present,
        "socket receipt acknowledged native presentation"
    );
    assert_eq!(
        host.receive(&event),
        Delivery::Pending,
        "in-flight event presented twice"
    );
    assert_eq!(
        session
            .workers
            .outbox
            .pending(&session.binding.key())
            .unwrap()
            .len(),
        1,
        "socket receipt retired pending event"
    );
    session
        .acknowledge(&host.presented(&event, Disposition::Persisted).unwrap())
        .unwrap();
    let again = Session::new(
        session.binding.clone(),
        f.step.clone(),
        Workers::new(Arc::new(Outbox::open(f.store.clone()).unwrap())),
    );
    assert!(
        again.replay().await.unwrap().is_empty(),
        "acknowledged event replayed after crash"
    );
    // A host crash after native persistence but before POST ack is deduplicated
    // by the event IDs stored atomically with the native result.
    let mut restored_host =
        Presentation::new(session.binding.target.clone(), [event.event_id.clone()]);
    assert!(
        matches!(
            restored_host.receive(&event),
            Delivery::Acknowledge(Ack {
                disposition: Disposition::Persisted,
                ..
            })
        ),
        "native result displayed twice"
    );
}

#[tokio::test]
async fn duplicate_command_starts_one_job() {
    let f = fixture();
    let request = call(&f.session, Operation::Embed, "command-1");
    assert!(matches!(
        f.session
            .request(request.clone(), 10000)
            .await
            .unwrap()
            .response,
        Response::Admission(Admission::Accepted { .. })
    ));
    assert!(matches!(
        f.session.request(request, 10000).await.unwrap().response,
        Response::Job(Some(_))
    ));
    assert_eq!(
        f.fake.mc.job_count(),
        1,
        "duplicate command started a second job"
    );
    assert_eq!(
        f.fake
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.operation == Operation::Embed)
            .count(),
        1,
        "duplicate command was resent"
    );
}

#[tokio::test]
async fn ambiguous_write_reconciles_by_original_command_id_without_resend() {
    let f = fixture();
    f.fake.ambiguous.store(true, Ordering::SeqCst);
    let response = f
        .session
        .request(call(&f.session, Operation::Embed, "command-1"), 10000)
        .await;
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(
        requests.iter().filter(|r| mutation(r.operation)).count(),
        1,
        "ambiguous write resent under a new command ID"
    );
    assert_eq!(requests.last().unwrap().operation, Operation::JobRead);
    assert_eq!(requests.last().unwrap().params["command_id"], "command-1");
    assert_eq!(
        f.fake.mc.job_count(),
        1,
        "ambiguous write started a second job"
    );
    assert!(
        matches!(response.unwrap().response,Response::Job(Some(Job {command_id,..})) if command_id=="command-1")
    );
}

#[tokio::test]
async fn saturated_disconnected_ui_never_blocks_actual_step_relay() {
    let mut f = fixture();
    f.fake.hold.store(true, Ordering::SeqCst);
    let mut calls = Vec::new();
    for i in 0..SESSION_CAPACITY {
        let session = f.session.clone();
        calls.push(tokio::spawn(async move {
            session
                .request(
                    call(&session, Operation::ReadStatus, &format!("read-{i}")),
                    10000,
                )
                .await
        }));
        f.entered.recv().await.unwrap();
    }
    code(
        f.session
            .request(call(&f.session, Operation::ReadStatus, "overflow"), 10000)
            .await
            .unwrap_err(),
        RelayCode::CapacityExceeded,
    );
    let result = f
        .step
        .request(
            "session-1",
            "step",
            b"step".to_vec(),
            Instant::now() + Duration::from_secs(1),
        )
        .await;
    assert_eq!(
        result,
        Ok(mc_relay::Reply::Answer(b"step-complete".to_vec())),
        "UI path took a step-relay permit"
    );
    assert_eq!(
        f.fake.opens.load(Ordering::SeqCst),
        1,
        "UI opened a second route"
    );
    assert_eq!(
        f.fake.mc.job_count(),
        0,
        "disconnect completed or cancelled a job"
    );
    f.fake.release.add_permits(SESSION_CAPACITY);
    for call in calls {
        call.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeat_and_stale_clock_never_manufacture_job_completion() {
    let f = fixture();
    f.session
        .request(call(&f.session, Operation::Embed, "command-1"), 10000)
        .await
        .unwrap();
    let mut health = StreamHealth::default();
    tokio::time::advance(push::HEARTBEAT).await;
    assert!(!health.stale());
    health.received();
    tokio::time::advance(push::STALE).await;
    assert!(health.stale());
    health.disconnect();
    assert!(health.stale());
    let request = f
        .session
        .internal(Operation::JobRead, json!({"command_id":"command-1"}), 5000);
    assert!(
        matches!(
            f.fake.mc.request(&request),
            Response::Job(Some(Job {
                state: JobState::Queued,
                ..
            }))
        ),
        "stale socket cancelled or completed job"
    );
}

#[tokio::test(start_paused = true)]
async fn deadline_before_send_never_admits_a_job_and_read_timeout_is_not_fresh() {
    let mut f = fixture();
    let mut expired = call(&f.session, Operation::Embed, "never");
    expired.request.deadline_ms = 10000;
    code(
        f.session.request(expired, 10000).await.unwrap_err(),
        RelayCode::DeadlineBeforeSend,
    );
    assert_eq!(f.fake.mc.job_count(), 0, "expired command started a job");
    assert!(f.fake.requests.lock().unwrap().is_empty());
    f.fake.hold.store(true, Ordering::SeqCst);
    let session = f.session.clone();
    let read = tokio::spawn(async move {
        session
            .request(call(&session, Operation::ReadStatus, "read"), 10000)
            .await
    });
    f.entered.recv().await.unwrap();
    tokio::time::advance(Duration::from_secs(5)).await;
    code(read.await.unwrap().unwrap_err(), RelayCode::OutcomeUnknown);
    assert_eq!(f.fake.mc.job_count(), 0);
}

#[tokio::test]
async fn full_outbox_never_acknowledges_mc_or_evicts_terminal_notices() {
    let f = fixture();
    let outbox = Arc::new(Outbox::open(f.store.clone()).unwrap().limits(1, MAX_BYTES));
    let session = Session::new(
        f.session.binding.clone(),
        f.step.clone(),
        Workers::new(outbox.clone()),
    );
    session
        .ingest(EventBatch {
            after_sequence: 0,
            gap: false,
            events: vec![event(&session, 1)],
        })
        .await
        .unwrap();
    code(
        session
            .ingest(EventBatch {
                after_sequence: 1,
                gap: false,
                events: vec![event(&session, 2)],
            })
            .await
            .unwrap_err(),
        RelayCode::OutboxFull,
    );
    assert_eq!(
        f.fake.mc.acknowledged(),
        1,
        "full outbox acknowledged an unspooled event"
    );
    assert_eq!(
        outbox.pending(&session.binding.key()).unwrap()[0].event_id,
        "event-1",
        "terminal event evicted"
    );
    outbox.retire(&session.binding.key()).unwrap();
    assert!(outbox.pending(&session.binding.key()).unwrap().is_empty());
}

#[tokio::test]
async fn unicode_outbox_budget_counts_utf8_bytes_before_acknowledging_mc() {
    let f = fixture();
    let mut first = event(&f.session, 1);
    first.text = "🙂".repeat(100);
    let mut second = first.clone();
    second.sequence = 2;
    second.event_id = "event-2".into();
    let budget =
        serde_json::to_vec(&first).unwrap().len() + serde_json::to_vec(&second).unwrap().len() - 1;
    let outbox = Arc::new(Outbox::open(f.store.clone()).unwrap().limits(10, budget));
    let session = Session::new(
        f.session.binding.clone(),
        f.step.clone(),
        Workers::new(outbox),
    );
    session
        .ingest(EventBatch {
            after_sequence: 0,
            gap: false,
            events: vec![first],
        })
        .await
        .unwrap();
    code(
        session
            .ingest(EventBatch {
                after_sequence: 1,
                gap: false,
                events: vec![second],
            })
            .await
            .unwrap_err(),
        RelayCode::OutboxFull,
    );
    assert_eq!(
        f.fake.mc.acknowledged(),
        1,
        "UTF-8 byte overflow acknowledged unspooled event"
    );
}

#[tokio::test]
async fn progress_coalesces_but_terminal_notices_do_not() {
    let f = fixture();
    let mut events = vec![
        event(&f.session, 1),
        event(&f.session, 2),
        event(&f.session, 3),
        event(&f.session, 4),
    ];
    events[0].kind = EventKind::Progress;
    events[1].kind = EventKind::Progress;
    f.session
        .workers
        .outbox
        .spool(&f.session.binding.key(), &events, false)
        .unwrap();
    let pending = f
        .session
        .workers
        .outbox
        .pending(&f.session.binding.key())
        .unwrap();
    assert_eq!(
        pending.iter().map(|e| e.sequence).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
}

#[tokio::test]
async fn cursor_gap_resyncs_and_announces_without_inventing_a_completion() {
    let f = fixture();
    let mut progress = event(&f.session, 2);
    progress.kind = EventKind::Progress;
    f.fake.mc.events(vec![progress]);
    let pushes = f.session.subscribe().await.unwrap();
    assert!(
        matches!(&pushes[0],Push::Resync {canonical,..} if canonical.iter().any(|r|matches!(r.response,Response::Job(None))))
    );
    assert!(
        !pushes
            .iter()
            .any(|p| matches!(p,Push::Event(e) if e.kind==EventKind::Terminal)),
        "gap invented completion"
    );
}

#[test]
fn newer_ui_schema_is_refused_by_name() {
    let path = scratch("mc-ui-schema").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    store
        .migrate(
            crate::ledger_ui::NAMESPACE,
            &[cortexkit_store::Migration {
                version: 2,
                statements: "CREATE TABLE future_ui(value TEXT);",
            }],
        )
        .unwrap();
    let error = Outbox::open(store).err().unwrap().to_string();
    assert_eq!(error, "harness_ui_schema_ahead", "newer UI schema accepted");
}

#[test]
fn ui_enabled_without_relay_is_named_startup_refusal_and_defaults_off() {
    let path = scratch("mc-ui-config").join("config.json");
    std::fs::write(&path, json!({"mc_ui":{"enabled":true}}).to_string()).unwrap();
    assert_eq!(
        crate::opencode::Config::from_path(path)
            .err()
            .unwrap()
            .to_string(),
        "mc_ui_requires_relay"
    );
    let config: crate::opencode::Config = serde_json::from_value(json!({})).unwrap();
    assert!(!config.mc_ui.enabled);
}

#[test]
fn normal_build_excludes_test_support_fake() {
    // Compile an independent consumer: this test binary intentionally enables the
    // fake, so inspecting its own feature set would prove the opposite boundary.
    let root = scratch("mc-ui-no-fake");
    std::fs::create_dir(root.join("src")).unwrap();
    let harness = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness")
        .canonicalize()
        .unwrap();
    std::fs::write(root.join("Cargo.toml"),format!("[package]\nname='ui-normal-build-probe'\nversion='0.0.0'\nedition='2021'\n[workspace]\n[dependencies]\nthalamus-harness={{path={:?}}}\n",harness)).unwrap();
    let check = || {
        std::process::Command::new(env!("CARGO"))
            .args(["check", "--offline", "--quiet", "--manifest-path"])
            .arg(root.join("Cargo.toml"))
            .env("CARGO_TARGET_DIR", root.join("build"))
            .env("RUSTC_WRAPPER", "")
            .env("CARGO_BUILD_RUSTC_WRAPPER", "")
            .output()
            .unwrap()
    };
    std::fs::write(
        root.join("src/lib.rs"),
        "pub use thalamus_harness::mc_ui::Version;",
    )
    .unwrap();
    let positive = check();
    assert!(
        positive.status.success(),
        "normal consumer control did not compile: {}",
        String::from_utf8_lossy(&positive.stderr)
    );
    std::fs::write(
        root.join("src/lib.rs"),
        "pub use thalamus_harness::mc_ui::fake::FakeMc;",
    )
    .unwrap();
    let output = check();
    assert!(
        !output.status.success(),
        "test-support fake compiled into a normal build"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("could not find `fake`"),
        "probe failed for a reason other than fake visibility: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn module_codes_pass_unchanged_but_uncorrelated_reads_never_return_data() {
    let f = fixture();
    let mut domain = call(&f.session, Operation::ReadStatus, "domain");
    domain.request.params = json!({"module_error":true});
    let error = f.session.request(domain, 10000).await.unwrap_err();
    assert_eq!(
        error.origin,
        ErrorOrigin::Module {
            code: "MC/unchanged::42".into()
        }
    );
    assert!(error.retryable);
    let mut mismatch = call(&f.session, Operation::ReadStatus, "mismatch");
    mismatch.request.params = json!({"wrong_correlation":true});
    code(
        f.session.request(mismatch, 10000).await.unwrap_err(),
        RelayCode::CorrelationMismatch,
    );
}

#[tokio::test]
async fn ui_only_route_loss_reopens_without_any_step_call() {
    let f = fixture();
    f.fake.unavailable.store(true, Ordering::SeqCst);
    code(
        f.session
            .request(call(&f.session, Operation::ReadStatus, "lost"), 10000)
            .await
            .unwrap_err(),
        RelayCode::OutcomeUnknown,
    );
    assert!(matches!(
        f.session
            .request(call(&f.session, Operation::ReadStatus, "reopen"), 10000)
            .await
            .unwrap()
            .response,
        Response::Read(_)
    ));
    assert_eq!(
        f.fake.opens.load(Ordering::SeqCst),
        2,
        "UI retained dead cached route until a step"
    );
    assert_eq!(f.fake.mc.job_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn command_id_is_persisted_before_handoff_and_cancel_budget_never_implies_completion() {
    let mut f = fixture();
    f.fake.hold.store(true, Ordering::SeqCst);
    let session = f.session.clone();
    let write = tokio::spawn(async move {
        session
            .request(call(&session, Operation::Embed, "persist-first"), 10000)
            .await
    });
    f.entered.recv().await.unwrap();
    assert_eq!(
        f.session
            .workers
            .outbox
            .commands(&f.session.binding.key())
            .unwrap(),
        vec!["persist-first"],
        "mutation sent without durable command ID"
    );
    assert_eq!(f.fake.mc.job_count(), 0);
    tokio::time::advance(Duration::from_secs(5)).await;
    code(write.await.unwrap().unwrap_err(), RelayCode::OutcomeUnknown);
    f.fake.hold.store(false, Ordering::SeqCst);
    code(
        f.session
            .request(call(&f.session, Operation::Embed, "persist-first"), 10000)
            .await
            .unwrap_err(),
        RelayCode::OutcomeUnknown,
    );
    assert_eq!(
        f.fake
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.operation == Operation::Embed)
            .count(),
        1,
        "timeout retried a mutation"
    );
    let mut cancel = call(&f.session, Operation::JobCancel, "cancel");
    cancel.request.params = json!({"job_id":"absent"});
    assert!(matches!(
        f.session.request(cancel, 10000).await.unwrap().response,
        Response::Cancel(CancelResult::NotFound)
    ));
    let requests = f.fake.requests.lock().unwrap();
    assert_eq!(
        requests.last().unwrap().deadline_ms,
        12000,
        "cancel exceeded 2s budget"
    );
    assert_eq!(
        f.fake.mc.job_count(),
        0,
        "cancel request fabricated a completed job"
    );
}
