//! `session.adopt` on a Pi head whose host is still taking a long history in, as a head
//! moved in from elsewhere arrives: the session's compaction provider hears nothing until
//! the whole history is in, and adopt answers while the journal is still being handed
//! over. The real OpenCode 2 tests cover the same on a moved OpenCode 2 head.
use super::stand_in::owner;
use super::tests::worker_plan;
use super::{host, Refusal, Runner, HOST_START_EXTENSION};
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
use crate::management::OpenModel;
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
    let template = super::stand_in::fixture();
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
    let runner = Runner::with_mode_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("pi".into(), host.clone() as Arc<dyn host::Host>)]),
        None,
        Arc::new(|| 1_000_000),
        crate::config::ModuleMode::PiHeads,
    )
    .unwrap();
    runner
        .store
        .write(&reference, |tx| tx.put_session(&record, runner.now()))
        .unwrap();
    let mc = Arc::new(super::test_providers::Mc::default());
    super::test_providers::attach_to_runner(&runner, &store, &mc);
    host.runner.set(Arc::downgrade(&runner)).unwrap();
    host.reference.set(reference.clone()).unwrap();

    // A step makes the provider manage the session (its Setup), so a write's notice would
    // go to it.
    let step = runner
        .compaction_step(&reference, "surface", Some(("system", "[]")), Some(1))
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
    let template = super::stand_in::fixture();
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
    let runner = Runner::with_mode_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("pi".into(), host.clone() as Arc<dyn host::Host>)]),
        None,
        Arc::new(|| 1_000_000),
        crate::config::ModuleMode::PiHeads,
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
