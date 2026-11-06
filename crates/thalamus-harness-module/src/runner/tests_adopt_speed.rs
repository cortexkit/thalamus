//! `session.adopt` on a head whose host is still taking a long history in, as a head moved
//! in from elsewhere arrives: adopt answers within a few seconds instead of after the
//! whole intake, the intake still finishes whole and in order, and the operations that
//! waited for the host's report before (a read, a send) still do.
use super::tests::fakes::{FakeHost, FakeProvider, ProviderHandle};
use super::tests::{owner, worker_plan};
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
/// Longest an adoption may take here. Core gives a head call 120 s; an adoption that
/// waits for the whole intake takes as long as the intake, which here never ends until
/// the test lets it.
const ADOPT_BOUND: Duration = Duration::from_secs(5);
/// How long an operation is given to show that it waits for the intake.
const HELD_FOR: Duration = Duration::from_millis(500);

/// The in-memory host, whose report of its changes (`catch_up`) hands the runner every
/// finished message it holds that the runner doesn't, oldest first, in batches, one
/// report at a time per host: what OpenCode 2's driver does in a pass. While the test
/// keeps the gate closed, a report stops after its first batch, as a long history still
/// being taken in does.
struct IntakeHost {
    inner: Arc<FakeHost>,
    runner: OnceLock<Weak<Runner>>,
    pass: tokio::sync::Mutex<()>,
    gate: tokio::sync::watch::Sender<bool>,
}

#[async_trait::async_trait]
impl host::Host for IntakeHost {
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
            .map(|s| {
                s.rows
                    .iter()
                    .map(|raw| serde_json::from_str(raw).unwrap())
                    .collect()
            })
            .unwrap_or_default();
        let mut fresh = Vec::new();
        for row in rows {
            if row["info"]["role"] == "assistant" && !row["info"]["time"]["completed"].is_number() {
                break;
            }
            let mid = row["info"]["id"].as_str().unwrap().to_owned();
            if runner.message_stored(&reference, &mid)? {
                continue;
            }
            fresh.push(Message {
                mid,
                live: false,
                point_read: false,
                tag_rendered: None,
                digest: super::store::transcript::digest(&row),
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
                        lineage: lineage.clone(),
                        base: None,
                        messages: fresh,
                        steps: Vec::new(),
                        refusal: None,
                        resync: None,
                    },
                )
                .await?;
            fresh = rest;
        }
        Ok(())
    }

    // Everything else is the in-memory host's.
    async fn held_calls(&self, key: &str) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        self.inner.held_calls(key).await
    }
    async fn model_input(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        self.inner.model_input(key, session, model).await
    }
    fn run_limit_support(&self) -> host::RunLimitSupport {
        self.inner.run_limit_support()
    }
    async fn refused_prompt(&self, key: &str, session: &SessionId) -> Option<(String, Value)> {
        self.inner.refused_prompt(key, session).await
    }
    fn serves_provider(&self, provider: &str) -> bool {
        self.inner.serves_provider(provider)
    }
    async fn context_ceiling(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail> {
        self.inner.context_ceiling(key, session).await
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
    async fn newest(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        self.inner.newest(key, session).await
    }
    async fn history_message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        self.inner.history_message(key, session, mid).await
    }
    async fn history_page(
        &self,
        key: &str,
        session: &SessionId,
        before: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
        self.inner.history_page(key, session, before, limit).await
    }
    async fn withdraw_unstored(
        &self,
        key: &str,
        session: &SessionId,
        message: &str,
    ) -> Result<(), crate::Error> {
        self.inner.withdraw_unstored(key, session, message).await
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
    async fn write_marker(
        &self,
        key: &str,
        session: &SessionId,
        messages: &[Value],
    ) -> Result<(), crate::Error> {
        self.inner.write_marker(key, session, messages).await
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
        let inner = FakeHost::new(ledger.clone(), Some(provider.clone()));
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
            BTreeMap::from([("opencode".to_owned(), host.clone() as Arc<dyn host::Host>)]),
            Some(Arc::new(ProviderHandle(provider))),
        )
        .unwrap();
        super::test_providers::attach_to_runner(
            &runner,
            &store,
            &Arc::new(super::test_providers::Mc::default()),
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
        self.runner
            .dispatch(&owner(), body.as_bytes())
            .await
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    /// Start the head with `harness.host_start`, then give its host `HISTORY` messages the
    /// runner doesn't hold: a head moved in with its history, before core adopts it.
    async fn moved_head(&self) -> Value {
        let started = self
            .call(
                HOST_START_EXTENSION,
                json!({"send_id": "start", "plan": worker_plan(), "model": model()}),
            )
            .await
            .unwrap();
        assert_eq!(started["started"], true, "{started}");
        let native = self.host.inner.session(|s| s.native.clone());
        for n in 0..HISTORY {
            self.host.inner.push_raw(&history_row(&native, n));
        }
        started
    }

    /// Start the host's report on its own, as OpenCode 2's driver starts a pass when the
    /// server tells it a session changed, and wait until its first batch is stored.
    async fn start_intake(&self) -> tokio::task::JoinHandle<Result<(), String>> {
        let record = self
            .runner
            .session(&owner().session_ref().unwrap())
            .unwrap()
            .unwrap();
        let session = record.host.unwrap().id;
        let host = self.host.clone();
        let intake = tokio::spawn(async move {
            host::Host::catch_up(host.as_ref(), &record.key, &session)
                .await
                .map_err(|error| error.to_string())
        });
        self.holds(BATCH).await;
        intake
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

    /// Every stored entry as `session.read` serves it, page by page.
    async fn read_all(&self) -> Vec<Value> {
        let mut entries = Vec::new();
        loop {
            let page = self
                .call(
                    "session.read",
                    json!({"from_ordinal": entries.len() + 1, "limit": 100}),
                )
                .await
                .unwrap();
            let rows = page["messages"].as_array().unwrap();
            if rows.is_empty() {
                return entries;
            }
            entries.extend(rows.iter().cloned());
        }
    }
}

fn model() -> Value {
    json!({"provider": "anthropic", "model": "claude-opus-5-5"})
}

fn adopt(send_id: &str) -> Value {
    json!({"send_id": send_id, "plan": worker_plan()})
}

/// The history's `n`th message: prompts and finished replies, alternating.
fn history_row(native: &str, n: usize) -> String {
    let id = format!("msg_moved{n:06}");
    let text =
        json!([{"id": format!("prt_moved{n:06}"), "type": "text", "text": format!("message {n}")}]);
    let time = n as u64 + 1;
    let info = if n.is_multiple_of(2) {
        json!({"id": id, "sessionID": native, "role": "user", "time": {"created": time}})
    } else {
        json!({"id": id, "sessionID": native, "role": "assistant",
            "parentID": format!("msg_moved{:06}", n - 1), "finish": "stop",
            "path": {"cwd": "/project", "root": "/project"},
            "time": {"created": time, "completed": time}})
    };
    json!({"info": info, "parts": text}).to_string()
}

/// Adopt answers while the history is still coming in, naming the newest entry committed
/// then. The history then arrives whole, in the host's order, numbered from 1: the same
/// entries a runner stores when its adopt waited for the whole intake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_answers_while_the_history_is_still_being_taken_in() {
    let rig = Rig::new();
    let started = rig.moved_head().await;
    let intake = rig.start_intake().await;
    let adopted = tokio::time::timeout(ADOPT_BOUND, rig.call("session.adopt", adopt("adopt")))
        .await
        .unwrap_or_else(|_| panic!("adopt waited {ADOPT_BOUND:?} for the history intake"))
        .unwrap();
    assert_eq!(adopted["owner_bound"], true, "{adopted}");
    assert_eq!(
        adopted["applied_plan_digest"], started["applied_plan_digest"],
        "{adopted}"
    );
    assert_eq!(adopted["last_ordinal"], json!(BATCH), "{adopted}");
    assert_eq!(
        rig.held().len(),
        BATCH,
        "the intake went on before the gate opened"
    );
    rig.host.gate.send_replace(true);
    intake.await.unwrap().unwrap();
    rig.holds(HISTORY).await;
    let expected: Vec<String> = (0..HISTORY).map(|n| format!("msg_moved{n:06}")).collect();
    assert_eq!(rig.held(), expected);

    // A head whose intake is quick: adopt waits for it and names the whole history.
    let waited = Rig::new();
    waited.host.gate.send_replace(true);
    waited.moved_head().await;
    let whole = waited.call("session.adopt", adopt("adopt")).await.unwrap();
    assert_eq!(whole["last_ordinal"], json!(HISTORY), "{whole}");
    let (read, read_waited) = (rig.read_all().await, waited.read_all().await);
    assert_eq!(read.len(), HISTORY);
    assert_eq!(read, read_waited);

    // A repeat still answers what adopt answered first.
    let replay = rig.call("session.adopt", adopt("adopt")).await.unwrap();
    assert_eq!(replay, adopted);
}

/// A read and a send made while the history is still coming in wait for it, as they did
/// before adopt stopped waiting: the read answers the whole history, and the send's
/// prompt is stored after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_or_send_during_the_intake_still_waits_for_it() {
    let rig = Rig::new();
    rig.moved_head().await;
    let intake = rig.start_intake().await;
    tokio::time::timeout(ADOPT_BOUND, rig.call("session.adopt", adopt("adopt")))
        .await
        .unwrap_or_else(|_| panic!("adopt waited {ADOPT_BOUND:?} for the history intake"))
        .unwrap();
    let head = tokio::spawn({
        let rig = rig.clone();
        async move {
            let head = rig.call("session.head", json!({})).await;
            (head, rig.held().len())
        }
    });
    let send = tokio::spawn({
        let rig = rig.clone();
        async move {
            let sent = rig
                .call(
                    "session.send",
                    json!({"send_id": "first", "prompt": "After the move.", "model": model()}),
                )
                .await;
            (sent, rig.held().len())
        }
    });
    tokio::time::sleep(HELD_FOR).await;
    assert!(
        !head.is_finished() && !send.is_finished(),
        "an operation answered before the history was in"
    );
    assert_eq!(rig.held().len(), BATCH);
    rig.host.gate.send_replace(true);
    let (head, held_at_head) = tokio::time::timeout(Duration::from_secs(30), head)
        .await
        .unwrap()
        .unwrap();
    let head = head.unwrap();
    assert!(held_at_head >= HISTORY, "{held_at_head}");
    assert!(
        head["last_ordinal"].as_u64() >= Some(HISTORY as u64),
        "{head}"
    );
    let (sent, held_at_send) = tokio::time::timeout(Duration::from_secs(30), send)
        .await
        .unwrap()
        .unwrap();
    let sent = sent.unwrap();
    assert!(held_at_send >= HISTORY, "{held_at_send}: {sent}");
    intake.await.unwrap().unwrap();
    // The next report takes in the delivered prompt, numbered after the whole history.
    rig.call("session.head", json!({})).await.unwrap();
    rig.holds(HISTORY + 1).await;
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
    let template = super::tests::fixture();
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
