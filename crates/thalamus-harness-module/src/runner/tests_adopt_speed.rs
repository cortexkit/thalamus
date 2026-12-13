//! `session.adopt` on a head whose host is still taking a long history in, as a head moved
//! in from elsewhere arrives. While that first intake runs, the calls core makes next
//! (head, reads, sends) answer from what is stored, a send's run starts only once the
//! whole history is in, and the session's compaction provider hears nothing until then;
//! adopt answers while a Pi journal is still being handed over. An ordinary session's
//! operations still wait for the host's report. The real OpenCode 2 tests cover adopt's
//! answer on a moved OpenCode 2 head.
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
use crate::management::OpenModel;
use crate::runner::stand_in::{owner, StandInHost};
use crate::runner::tests::fakes::{FakeProvider, ProviderHandle};
use crate::runner::tests::worker_plan;
use crate::runner::{host, Refusal, Runner, HOST_START_EXTENSION};
use crate::RunnerAssembly;
use serde_json::{json, value::RawValue, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;
use thalamus_harness::contract::{DeliverError, InterruptError, SessionId};
use thalamus_harness::ledger::{DeliveryRequest, Receipt};
use thalamus_harness::read_surface::{ReadError, Usage};

/// Messages the host hands the runner per batch.
const BATCH: usize = 100;
/// The moved head's history.
const HISTORY: usize = 500;
/// How long an operation is given to show that it waits for the intake.
const HELD_FOR: Duration = Duration::from_millis(500);
/// Longest a call core makes on a head whose first intake is still running may take: it
/// answers from what is stored, so well within core's 120 s.
const ANSWER_BOUND: Duration = Duration::from_secs(5);
/// Longest an adoption may take here. Core gives a head call 120 s.
const ADOPT_BOUND: Duration = Duration::from_secs(5);

fn model() -> Value {
    json!({"provider": "anthropic", "model": "claude-opus-5-5"})
}

fn adopt(send_id: &str) -> Value {
    json!({"send_id": send_id, "plan": worker_plan()})
}

/// `call`'s answer, which must come within [`ANSWER_BOUND`].
async fn within<T>(what: &str, call: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(ANSWER_BOUND, call)
        .await
        .unwrap_or_else(|_| panic!("{what} waited {ANSWER_BOUND:?} for the history intake"))
}

/// A host holding a Pi journal, for the compaction case: Pi's and OpenCode 2's are the
/// transcripts the runner maps for a compaction provider. Its report of its changes hands
/// the runner every row it doesn't hold, oldest first, in batches, and tells the session's
/// compaction provider after each one, as a host whose stored batches each start a notice
/// does. While the test keeps the gate closed, a report stops after its first batch.
struct JournalHost {
    rows: std::sync::Mutex<Vec<Value>>,
    runner: OnceLock<Weak<Runner>>,
    reference: OnceLock<String>,
    gate: tokio::sync::watch::Sender<bool>,
}

#[async_trait::async_trait]
impl host::Host for JournalHost {
    fn starts_sessions(&self) -> bool {
        false
    }
    async fn catch_up(&self, _key: &str, _session: &SessionId) -> Result<(), crate::Error> {
        let (Some(runner), Some(reference)) = (
            self.runner.get().and_then(Weak::upgrade),
            self.reference.get(),
        ) else {
            return Ok(());
        };
        let rows = self.rows.lock().unwrap().clone();
        let mut fresh = Vec::new();
        for row in rows {
            if !runner.message_stored(reference, row["id"].as_str().unwrap())? {
                fresh.push(row);
            }
        }
        let lineage = runner
            .session(reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("session_missing")?
            .lineage;
        let mut gate = self.gate.subscribe();
        for (index, rows) in fresh.chunks(BATCH).enumerate() {
            if index > 0 {
                gate.wait_for(|open| *open).await.map(drop)?;
            }
            let messages: Vec<Value> = rows
                .iter()
                .map(|row| {
                    json!({"mid": row["id"], "message": row, "parent_mid": row["parentId"],
                        "digest": "0".repeat(64), "tags": []})
                })
                .collect();
            let batch: Batch = serde_json::from_value(
                json!({"lineage": lineage, "messages": messages, "steps": [], "base": null}),
            )?;
            runner.batch(reference, batch).await?;
            runner.compaction_wrote(reference);
        }
        Ok(())
    }
    fn renders_compaction(&self) -> bool {
        true
    }
    async fn transcript_after(
        &self,
        _key: &str,
        _session: &SessionId,
        after: Option<&str>,
    ) -> Result<Option<Vec<crate::runner::store::harness_content::Row>>, ReadError> {
        Ok(
            crate::runner::store::harness_content::rows_after(&self.rows.lock().unwrap(), after)
                .map(|rows| rows.into_iter().map(Arc::new).collect()),
        )
    }
    async fn model_limits(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(Some((200_000, Some(32_000))))
    }
    async fn state(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<(host::HostState, Option<Usage>), ReadError> {
        Ok((host::HostState::Idle, None))
    }
    // It runs no turn: nothing below is asked of it here.
    async fn launch(
        &self,
        _key: &str,
        _launch: &host::Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<host::Launched, Value> {
        Err(json!({"error": "a journal host launches nothing"}))
    }
    async fn deliver(
        &self,
        _key: &str,
        _request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        Err(DeliverError::TransportUnavailable)
    }
    async fn prepare_ids(
        &self,
        _key: &str,
        _request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        Err(DeliverError::TransportUnavailable)
    }
    async fn interrupt(&self, _key: &str, _session: &SessionId) -> Result<(), InterruptError> {
        Ok(())
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        Ok(Vec::new())
    }
    async fn message(
        &self,
        _key: &str,
        _session: &SessionId,
        _mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        Ok(None)
    }
    async fn delete(&self, _key: &str, _session: &SessionId) -> bool {
        false
    }
    async fn stop(&self, _key: &str, _session: &SessionId) -> Result<(), crate::Error> {
        Ok(())
    }
}

/// The `n`th row of a moved Pi journal: prompts and finished replies, alternating.
fn journal_row(n: usize) -> Value {
    let role = if n.is_multiple_of(2) {
        "user"
    } else {
        "assistant"
    };
    let mut message =
        json!({"role": role, "content": [{"type": "text", "text": format!("message {n}")}]});
    if role == "assistant" {
        message["stopReason"] = json!("stop");
    }
    let parent = (n > 0).then(|| format!("m{:08}", n - 1));
    json!({"type": "message", "id": format!("m{n:08}"), "parentId": parent,
        "timestamp": "2026-11-06T00:00:00.000Z", "message": message})
}

/// A moved head whose plan names a compaction provider that already manages the session:
/// while its first history intake runs, the provider is called for nothing (no notice, no
/// Setup), though every stored batch tells the runner of a write. Magic Context gives each
/// of its calls back to the runner 30 s, which a read behind the intake outlasts. Once the
/// whole history is stored, one notice covers it all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_compaction_provider_hears_of_the_history_once_it_is_all_in() {
    // A head as `harness.host_start` records it, awaiting adoption with its plan applied,
    // moved to a Pi journal whose plan names Magic Context.
    let template = crate::runner::stand_in::fixture();
    template
        .call(
            &owner(),
            HOST_START_EXTENSION,
            json!({"send_id": "start", "plan": worker_plan(), "model": model()}),
        )
        .await
        .unwrap();
    let mut record = template
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert!(record.awaiting_adopt);
    drop(template);
    let mut binding = owner();
    binding.identity.harness = "pi".into();
    binding.identity.session = "pi-intake".into();
    let reference = binding.session_ref().unwrap();
    record.harness = "pi".into();
    record.session = "pi-intake".into();
    record.key = "pi-intake-head".into();
    record.lineage_generation = 1;
    record.lineage = crate::runner::lineage::lineage_id(&reference, 1);
    record.launch.session_ref = reference.clone();
    let handle = record.host.as_mut().unwrap();
    handle.id = SessionId("pi-intake".into());
    handle.host.harness = thalamus_harness::contract::HarnessIdentity::Pi;
    handle.native_id = thalamus_harness::contract::NativeSessionId("pi-intake".into());
    record.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("journal.db"));
    let (gate, _) = tokio::sync::watch::channel(false);
    let host = Arc::new(JournalHost {
        rows: Default::default(),
        runner: OnceLock::new(),
        reference: OnceLock::new(),
        gate,
    });
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("pi".into(), host.clone() as Arc<dyn host::Host>)]),
        None,
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    runner
        .store
        .write(&reference, |tx| tx.put_session(&record, runner.now()))
        .unwrap();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&runner, &store, &mc);
    host.runner.set(Arc::downgrade(&runner)).unwrap();
    host.reference.set(reference.clone()).unwrap();

    // A step makes the provider manage the session (its Setup), so a write's notice would
    // go to it.
    let step = runner
        .compaction_step(
            &reference,
            "surface",
            Some(("system", &serde_json::json!([]))),
            Some(1),
            None,
        )
        .await
        .unwrap()
        .expect("the plan names a compaction provider");
    assert!(step.managed);
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
    let before = mc.calls.lock().unwrap().len();

    *host.rows.lock().unwrap() = (0..HISTORY).map(journal_row).collect();
    let body = json!({"method": "session.adopt", "params": adopt("adopt")}).to_string();
    let adopted: Value = serde_json::from_str(
        &within(
            "adopt",
            Box::pin(runner.dispatch(&binding, body.as_bytes())),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    let held = || runner.stored_mids(&reference).unwrap().len();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while held() < BATCH {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no batch was stored"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(HELD_FOR).await;
    assert!(runner.intake_running(&reference));
    assert_eq!(held(), BATCH, "the intake went on before the gate opened");
    let during: Vec<Value> = mc.calls.lock().unwrap()[before..].to_vec();
    assert!(
        during.is_empty(),
        "the provider was called during the intake: {during:?}"
    );

    host.gate.send_replace(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while mc.calls_to("compaction.notice").is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no notice after the intake"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!runner.intake_running(&reference));
    assert_eq!(held(), HISTORY);
    tokio::time::sleep(HELD_FOR).await;
    let notices = mc.calls_to("compaction.notice");
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(
        notices[0]["params"]["newest"]["mid"],
        json!(format!("m{:08}", HISTORY - 1)),
        "{}",
        notices[0]
    );
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
}

/// A Pi head takes its journal in another way: Pi's extension hands it over in batches on
/// its own, and Pi's host has no report for an operation to wait for (its `catch_up` does
/// nothing), so adopt waits at most for the one batch being stored when it arrives. This
/// measures that on a journal of `THALAMUS_PI_ADOPT_ENTRIES` messages (117,000 by default,
/// the size of a long production head), handed over in batches of 500 as the extension's
/// queue sends them, with adopt called a tenth of the way in. It prints adopt's time, the
/// longest batch and the whole handover's time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: release mode, --nocapture"]
async fn pi_adopt_during_a_long_journal_handover() {
    const PI_BATCH: usize = 500;
    let entries: usize = std::env::var("THALAMUS_PI_ADOPT_ENTRIES")
        .ok()
        .and_then(|entries| entries.parse().ok())
        .unwrap_or(117_000);
    // A head as `harness.host_start` records it, awaiting adoption with its plan applied,
    // moved to a Pi head on a runner serving Pi heads: Pi's attach records the same.
    let template = crate::runner::stand_in::fixture();
    template
        .call(
            &owner(),
            HOST_START_EXTENSION,
            json!({"send_id": "start", "plan": worker_plan(), "model": model()}),
        )
        .await
        .unwrap();
    let mut record = template
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert!(record.awaiting_adopt);
    drop(template);
    let mut binding = owner();
    binding.identity.harness = "pi".into();
    binding.identity.session = "pi-adopt".into();
    let reference = binding.session_ref().unwrap();
    record.harness = "pi".into();
    record.session = "pi-adopt".into();
    record.key = "pi-adopt-head".into();
    record.launch.session_ref = reference.clone();
    let handle = record.host.as_mut().unwrap();
    handle.id = SessionId("pi-adopt".into());
    handle.host.harness = thalamus_harness::contract::HarnessIdentity::Pi;
    handle.native_id = thalamus_harness::contract::NativeSessionId("pi-adopt".into());
    record.head = true;
    record.compaction = None;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("pi.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("pi".into(), host.clone() as Arc<dyn host::Host>)]),
        None,
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    runner
        .store
        .write(&reference, |tx| tx.put_session(&record, runner.now()))
        .unwrap();
    host.attach(
        &record.key,
        &reference,
        SessionId("pi-adopt".into()),
        crate::pi_head::Model {
            model: OpenModel {
                provider: "probe".into(),
                id: "probe".into(),
            },
            context_window: 1_000_000,
            max_output_tokens: Some(4096),
        },
    )
    .unwrap();
    let held = || runner.stored_mids(&reference).unwrap().len();
    let handover_at = std::time::Instant::now();
    let handover = tokio::spawn({
        let (runner, reference, lineage) =
            (runner.clone(), reference.clone(), record.lineage.clone());
        async move {
            let mut longest = Duration::ZERO;
            for start in (0..entries).step_by(PI_BATCH) {
                let messages: Vec<Value> = (start..(start + PI_BATCH).min(entries))
                    .map(pi_entry)
                    .collect();
                let batch: Batch = serde_json::from_value(json!({"lineage": lineage,
                    "messages": messages, "steps": [], "base": null}))
                .unwrap();
                let at = std::time::Instant::now();
                runner.batch(&reference, batch).await.unwrap();
                longest = longest.max(at.elapsed());
            }
            longest
        }
    });
    while held() < entries / 10 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let adopt_at = std::time::Instant::now();
    let body = json!({"method": "session.adopt", "params": adopt("adopt")}).to_string();
    let adopted: Value =
        serde_json::from_str(&runner.dispatch(&binding, body.as_bytes()).await.unwrap()).unwrap();
    let adopt = adopt_at.elapsed();
    let held_at_adopt = held();
    let longest = handover.await.unwrap();
    let whole = handover_at.elapsed();
    eprintln!(
        "pi adopt: entries={entries} adopt_ms={} held_at_adopt={held_at_adopt} adopt_last_ordinal={} longest_batch_ms={} handover_ms={}",
        adopt.as_millis(),
        adopted.get("last_ordinal").unwrap_or(&Value::Null),
        longest.as_millis(),
        whole.as_millis()
    );
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    assert!(adopt < ADOPT_BOUND, "adopt took {adopt:?}");
    assert!(
        held_at_adopt < entries,
        "the handover ended before adopt answered"
    );
    assert_eq!(held(), entries);
}

/// The `n`th entry of a long Pi journal, as the extension hands it over: each message
/// follows the one before it.
fn pi_entry(n: usize) -> Value {
    let parent = (n > 0).then(|| format!("m{:08}", n - 1));
    let row = json!({"type": "message", "id": format!("m{n:08}"), "parentId": parent,
        "timestamp": "2026-11-06T00:00:00.000Z",
        "message": {"role": "user", "content": format!("entry {n}")}});
    json!({"mid": row["id"], "message": row, "parent_mid": parent, "digest": "0".repeat(64), "tags": []})
}

/// The in-memory host, whose report of its changes (`catch_up`) hands the runner every
/// finished message it holds that the runner doesn't, oldest first, in batches, one
/// report at a time per host, and then has the runner observe the session: what OpenCode
/// 2's driver does in a pass. While the test keeps the gate closed, a report stops after
/// its first batch, as a long history still being taken in does.
struct IntakeHost {
    inner: Arc<StandInHost>,
    runner: OnceLock<Weak<Runner>>,
    pass: tokio::sync::Mutex<()>,
    gate: tokio::sync::watch::Sender<bool>,
}

#[async_trait::async_trait]
impl host::Host for IntakeHost {
    fn starts_sessions(&self) -> bool {
        true
    }
    async fn catch_up(&self, _key: &str, session: &SessionId) -> Result<(), crate::Error> {
        let Some(runner) = self.runner.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        let reference = owner().session_ref().map_err(|refusal| refusal.message)?;
        let _pass = self.pass.lock().await;
        let rows: Vec<Value> = self
            .inner
            .sessions
            .lock()
            .unwrap()
            .get(&session.0)
            .map(|s| s.rows.clone())
            .unwrap_or_default();
        let mut fresh = Vec::new();
        for row in rows {
            if row["type"] == "assistant" && !row["time"]["completed"].is_number() {
                break;
            }
            let mid = row["id"].as_str().unwrap().to_owned();
            if runner.message_stored(&reference, &mid)? {
                continue;
            }
            fresh.push(Message {
                mid,
                live: false,
                point_read: false,
                tag_rendered: None,
                digest: crate::runner::store::transcript::digest(&row),
                edit: None,
                tags: Vec::new(),
                message: row,
            });
        }
        let lineage = runner
            .session(&reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("session_missing")?
            .lineage;
        let mut gate = self.gate.subscribe();
        let mut first = true;
        let wrote = !fresh.is_empty();
        while !fresh.is_empty() {
            if !first {
                gate.wait_for(|open| *open).await.map(drop)?;
            }
            first = false;
            let rest = fresh.split_off(fresh.len().min(BATCH));
            runner
                .batch(
                    &reference,
                    Batch {
                        historical: false,
                        lineage: lineage.clone(),
                        base: None,
                        messages: fresh,
                        steps: Vec::new(),
                        refusal: None,
                    },
                )
                .await?;
            fresh = rest;
        }
        if wrote {
            // On a task of its own, as OpenCode 2's driver runs its pass: an observation's
            // future nests many awaits, and running it inside the operation waiting for this
            // report, itself deeply nested, could overflow the test thread's stack.
            let reference = reference.clone();
            tokio::spawn(async move { runner.host_reported(&reference).await })
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
    // Everything else is the in-memory host's.
    async fn model_route(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<String>, host::ModelsUnknown> {
        self.inner.model_route(model, directory).await
    }
    fn run_limit_support(&self) -> host::RunLimitSupport {
        self.inner.run_limit_support()
    }
    async fn launch(
        &self,
        key: &str,
        launch: &host::Launch,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<host::Launched, Value> {
        self.inner.launch(key, launch, stamp).await
    }
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        self.inner.deliver(key, request).await
    }
    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.inner.prepare_ids(key, request).await
    }
    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        self.inner.interrupt(key, session).await
    }
    async fn withdraw_unstored(
        &self,
        key: &str,
        session: &SessionId,
        message: &str,
    ) -> Result<(), crate::Error> {
        self.inner.withdraw_unstored(key, session, message).await
    }
    async fn newest(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        self.inner.newest(key, session).await
    }
    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        self.inner.message(key, session, mid).await
    }
    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(host::HostState, Option<Usage>), ReadError> {
        self.inner.state(key, session).await
    }
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        self.inner.delete(key, session).await
    }
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.inner.stop(key, session).await
    }
    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        self.inner.model_limits(key, session, model).await
    }
}

/// One runner over the intake host, serving the owner's head.
struct Rig {
    _dir: tempfile::TempDir,
    runner: Arc<Runner>,
    host: Arc<IntakeHost>,
}

impl Rig {
    fn new() -> Arc<Self> {
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
        let inner = StandInHost::new(ledger.clone(), Some(provider.clone()));
        let (gate, _) = tokio::sync::watch::channel(false);
        let host = Arc::new(IntakeHost {
            inner,
            runner: OnceLock::new(),
            pass: tokio::sync::Mutex::new(()),
            gate,
        });
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            BTreeMap::from([(
                crate::runner::host::OPENCODE2.to_owned(),
                host.clone() as Arc<dyn host::Host>,
            )]),
            Some(Arc::new(ProviderHandle(provider))),
        )
        .unwrap();
        crate::runner::test_providers::attach_to_runner(
            &runner,
            &store,
            &Arc::new(crate::runner::test_providers::Mc::default()),
        );
        host.runner.set(Arc::downgrade(&runner)).unwrap();
        Arc::new(Self {
            _dir: dir,
            runner,
            host,
        })
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, Refusal> {
        let body = json!({"method": method, "params": params}).to_string();
        // Boxed so the dispatch's large, deeply nested future lives on the heap: a test's
        // own future sits on its thread's stack, which it could overflow.
        Box::pin(self.runner.dispatch(&owner(), body.as_bytes()))
            .await
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    /// Start the head with `harness.host_start`, then give its host `HISTORY` messages the
    /// runner doesn't hold: a head moved in with its history, before core adopts it.
    async fn moved_head(&self) -> Value {
        let started = self.start_head(worker_plan()).await;
        self.push_history(0..HISTORY);
        started
    }

    /// Start the head under `plan` with `harness.host_start`, its history not given yet.
    async fn start_head(&self, plan: Value) -> Value {
        let started = self
            .call(
                HOST_START_EXTENSION,
                json!({"send_id": "start", "plan": plan, "model": model()}),
            )
            .await
            .unwrap();
        assert_eq!(started["started"], true, "{started}");
        started
    }

    /// Give the head's host the history's messages `messages`, which the runner doesn't
    /// hold yet.
    fn push_history(&self, messages: std::ops::Range<usize>) {
        for n in messages {
            self.host.inner.push(history_row(n));
        }
    }

    /// How many messages the head's host holds.
    fn host_holds(&self) -> usize {
        self.host.inner.session(|s| s.rows.len())
    }

    fn intake_running(&self) -> bool {
        self.runner.intake_running(&owner().session_ref().unwrap())
    }

    /// Wait until the head's first history intake has ended.
    async fn intake_ends(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while self.intake_running() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the intake never ended"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The ids of the entries the runner holds, oldest first, read from its store: not
    /// through an operation, which would wait for the host's report first.
    fn held(&self) -> Vec<String> {
        self.runner
            .stored_mids(&owner().session_ref().unwrap())
            .unwrap()
    }

    /// Wait until the runner holds `count` entries.
    async fn holds(&self, count: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while self.held().len() < count {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the runner holds {} entries, not {count}",
                self.held().len()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// The history's `n`th message, as OpenCode 2 stores it: prompts and finished replies,
/// alternating.
fn history_row(n: usize) -> Value {
    let id = format!("msg_moved{n:06}");
    let text = format!("message {n}");
    let time = n as u64 + 1;
    if n.is_multiple_of(2) {
        json!({"id": id, "type": "user", "time": {"created": time}, "text": text})
    } else {
        json!({"id": id, "type": "assistant", "finish": "stop",
            "time": {"created": time, "completed": time},
            "content": [{"type": "text", "text": text}]})
    }
}

/// The message ids a page serves, in order.
fn mids(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("not a page: {page}"))
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_owned())
        .collect()
}

/// The head's `history_intake`, as the contract's `HeadMeta` decodes it.
fn intake_state(head: &Value) -> Option<String> {
    serde_json::from_value::<cortexkit_role_llm_runner::read::HeadMeta>(head.clone())
        .unwrap_or_else(|error| panic!("not a head ({error}): {head}"))
        .history_intake
}

/// The ids of the history's messages `messages`.
fn moved_ids(messages: std::ops::Range<usize>) -> Vec<String> {
    messages.map(|n| format!("msg_moved{n:06}")).collect()
}

/// While a moved head's first history intake runs, the calls core makes after adopting it
/// answer at once from what is stored: `session.head` says the intake is running and names
/// the newest stored entry, and reads serve the stored prefix under the same history
/// version. A send is accepted at once, but its prompt reaches the host only once the whole
/// history is stored, so it lands after it, and its run then completes. Once the intake has
/// ended, the head no longer says it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_and_sends_answer_while_the_history_is_still_being_taken_in() {
    let rig = Rig::new();
    rig.moved_head().await;
    // Adopt starts the intake, which holds after its first batch.
    let adopted = within("adopt", rig.call("session.adopt", adopt("adopt")))
        .await
        .unwrap();
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    rig.holds(BATCH).await;
    assert!(rig.intake_running());

    let head = within("session.head", rig.call("session.head", json!({})))
        .await
        .unwrap();
    assert_eq!(intake_state(&head).as_deref(), Some("running"), "{head}");
    assert_eq!(head["last_ordinal"], json!(BATCH), "{head}");
    let read = within(
        "session.read",
        rig.call("session.read", json!({"from_ordinal": 1, "limit": HISTORY})),
    )
    .await
    .unwrap();
    assert_eq!(mids(&read), moved_ids(0..BATCH));
    assert_eq!(read["history_version"], head["history_version"], "{read}");
    for form in ["raw", "display"] {
        let page = within(
            "session.history",
            rig.call("session.history", json!({"limit": HISTORY, "form": form})),
        )
        .await
        .unwrap();
        assert_eq!(
            page["messages"].as_array().map(Vec::len),
            Some(BATCH),
            "{form}: {page}"
        );
    }
    let sent = within(
        "session.send",
        rig.call(
            "session.send",
            json!({"send_id": "first", "prompt": "After the move.", "model": model()}),
        ),
    )
    .await
    .unwrap();
    // Acceptance names the stored run without starting it before intake ends.
    assert_eq!(sent["state"], "pending", "{sent}");
    assert!(sent["submission_id"].is_string(), "{sent}");
    assert!(sent["run_id"].is_string(), "{sent}");
    let status = within(
        "send.status",
        rig.call("send.status", json!({"send_id": "first"})),
    )
    .await
    .unwrap();
    assert_eq!(status["state"], "pending", "{status}");
    let session = within("run.status", rig.call("run.status", json!({})))
        .await
        .unwrap();
    assert_eq!(session["state"], "idle", "{session}");
    // Nothing reached the host, and the intake is still where it held.
    assert_eq!(
        rig.host_holds(),
        HISTORY,
        "the prompt went to the host during the intake"
    );
    assert_eq!(rig.held().len(), BATCH);
    assert!(rig.intake_running());

    rig.host.gate.send_replace(true);
    rig.intake_ends().await;
    // The prompt reaches the host after the whole history is stored, and the next report
    // takes it in, numbered after it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while rig.host_holds() == HISTORY {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the held send never went"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let head = rig.call("session.head", json!({})).await.unwrap();
    assert_eq!(intake_state(&head), None, "{head}");
    rig.holds(HISTORY + 1).await;
    assert_eq!(rig.held()[..HISTORY], moved_ids(0..HISTORY));
    let prompt = rig
        .call(
            "session.read",
            json!({"from_ordinal": HISTORY + 1, "limit": 1}),
        )
        .await
        .unwrap();
    assert_eq!(
        prompt["messages"][0]["ordinal"],
        json!(HISTORY + 1),
        "{prompt}"
    );
    assert!(
        prompt["messages"][0]["message"]
            .to_string()
            .contains("After the move."),
        "{prompt}"
    );
    // The run the send started completes.
    let status = rig
        .call("send.status", json!({"send_id": "first"}))
        .await
        .unwrap();
    let run_id = status["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{status}"))
        .to_owned();
    assert_eq!(status["state"], "active", "{status}");
    rig.host
        .inner
        .answer(&rig.host.inner.only(), "Welcome back.");
    let run = rig
        .call("run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(run["state"], "completed", "{run}");
    let status = rig
        .call("send.status", json!({"send_id": "first"}))
        .await
        .unwrap();
    assert_eq!(status["state"], "finished", "{status}");
    assert_eq!(status["run_id"], json!(run_id), "{status}");
}

/// An ordinary session's operations still wait for the host's report before they answer:
/// only a moved head's first intake lets them answer early. Here the history came in
/// whole within adopt's wait, and a later report bringing new messages holds after its
/// first batch: `session.head` and `session.read` wait for it, then answer with all of it,
/// and the head never says an intake runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordinary_sessions_reads_still_wait_for_the_hosts_report() {
    let rig = Rig::new();
    rig.host.gate.send_replace(true);
    rig.moved_head().await;
    let adopted = rig.call("session.adopt", adopt("adopt")).await.unwrap();
    assert_eq!(adopted["last_ordinal"], json!(HISTORY), "{adopted}");
    rig.intake_ends().await;
    let whole = HISTORY + 2 * BATCH;
    rig.host.gate.send_replace(false);
    rig.push_history(HISTORY..whole);
    let head = tokio::spawn({
        let rig = rig.clone();
        async move { rig.call("session.head", json!({})).await }
    });
    let read = tokio::spawn({
        let rig = rig.clone();
        async move {
            rig.call(
                "session.read",
                json!({"from_ordinal": HISTORY + 1, "limit": 2 * BATCH}),
            )
            .await
        }
    });
    tokio::time::sleep(HELD_FOR).await;
    // The report's first batch comes in on its own schedule, which a loaded machine
    // slows: wait for it, and check the reads are still waiting once it has.
    tokio::time::timeout(Duration::from_secs(30), async {
        while rig.held().len() < HISTORY + BATCH {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the report's first batch came in");
    assert_eq!(rig.held().len(), HISTORY + BATCH);
    assert!(
        !head.is_finished() && !read.is_finished(),
        "a read answered before the host's report"
    );
    rig.host.gate.send_replace(true);
    let head = tokio::time::timeout(Duration::from_secs(30), head)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(head["last_ordinal"], json!(whole), "{head}");
    assert_eq!(intake_state(&head), None, "{head}");
    let read = tokio::time::timeout(Duration::from_secs(30), read)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(mids(&read), moved_ids(HISTORY..whole));
}
