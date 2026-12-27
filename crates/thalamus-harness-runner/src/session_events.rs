//! Best-effort session notices and authorized retrieval of their canonical bodies.
pub mod live;
#[cfg(any(test, feature = "test-support"))]
mod step_durability;
pub mod store;

use crate::Error;
use async_trait::async_trait;
use cortexkit_bus_naming::AccountNames;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
pub(crate) use store::session_agent;
pub use store::Bodies;
use thalamus_harness::session_events::SessionEvent;

pub const EVENT_NAMES: [&str; 4] = ["turn_started", "turn_ended", "idle", "host_exited"];
/// What each of [`EVENT_NAMES`] means, for a person who approves an automation that waits for
/// it. The card puts "When" in front, so each is the end of such a sentence.
pub const EVENT_SUMMARIES: [&str; 4] = [
    "A chat on OpenCode, Pi, Claude Code or Antigravity starts to work",
    "A chat on OpenCode, Pi, Claude Code or Antigravity finishes its turn",
    "A chat on OpenCode, Pi, Claude Code or Antigravity has nothing left to do",
    "The program behind a chat, such as OpenCode, ends",
];
/// The events also sent as live hints (`ck.{acct}.live.{module}.{event}.v1`).
pub const TURN_EVENTS: [&str; 2] = ["turn_started", "turn_ended"];
pub const DIGEST_HEADER: &str = "Ck-Content-Digest";
/// The header that names a turn event's run, so that a reader can ask for that run's result.
/// Model Runner's run events use the same name.
pub const RUN_HEADER: &str = "run_id";
#[derive(Clone, Copy)]
pub struct Viewer<'a> {
    pub principal: Option<&'a subc_protocol::Principal>,
    pub stamp: Option<&'a subc_protocol::scope::ScopeStamp>,
}
const BUFFER_CAPACITY: usize = 256;
const BUS_TIMEOUT: Duration = Duration::from_secs(3);
pub const STEP_FINISHED: &str = "step.finished";
pub const ROUTE_FACT: &str = "route_fact";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    pub event_key: String,
    pub event_name: String,
    pub body: String,
    pub digest: String,
    pub session_ref: String,
    pub agent: Option<String>,
    pub scope: Option<crate::management::SessionScope>,
    /// The run whose start or end a turn event tells.
    pub run_id: Option<String>,
}
impl Notice {
    pub fn fact(event_name: &str, event_key: String, body: String) -> Self {
        debug_assert!(
            event_name == ROUTE_FACT || crate::runner::send_events::sender(event_name).is_some()
        );
        Self {
            event_key,
            event_name: event_name.into(),
            digest: digest(body.as_bytes()),
            body,
            session_ref: String::new(),
            agent: None,
            scope: None,
            run_id: None,
        }
    }

    pub(crate) fn is_fact(&self) -> bool {
        self.event_name == ROUTE_FACT
            || crate::runner::send_events::sender(&self.event_name).is_some()
    }

    pub(crate) fn step_position(&self) -> Option<cortexkit_role_llm_runner::step_events::StepRef> {
        (self.event_name == STEP_FINISHED)
            .then(|| {
                serde_json::from_str::<cortexkit_role_llm_runner::step_events::StepFinished>(
                    &self.body,
                )
                .ok()
                .map(|hint| hint.step_ref())
            })
            .flatten()
    }
    /// A content-free step hint (`step.finished.v1`, llm-runner contract §14.3), whose body
    /// is the hint itself, sent as is on the live subject ([`Self::subject_for`]).
    ///
    /// The body names the session by the runner's own reference, as every llm-runner
    /// reader does. `session_ref` is the reference this module's session events give the
    /// session, the one its `turn_started` and `turn_ended` carry, which is the same
    /// reference: the publisher matches a hint to its run's `turn_ended` by it, so the hint
    /// goes out ahead of its run's end (`runner::event_publish`). The key names the step's
    /// durable position, so one step queued twice is stored once.
    pub(crate) fn step_finished(
        hint: &cortexkit_role_llm_runner::step_events::StepFinished,
        session_ref: String,
        agent: Option<String>,
        scope: Option<crate::management::SessionScope>,
    ) -> Result<Self, Error> {
        hint.check()?;
        let body = serde_json::to_string(hint)?;
        Ok(Self {
            event_key: format!(
                "{}:{}:{}:{}",
                hint.session_ref, STEP_FINISHED, hint.log_incarnation, hint.seq
            ),
            event_name: STEP_FINISHED.into(),
            digest: digest(body.as_bytes()),
            body,
            session_ref,
            agent,
            scope,
            run_id: None,
        })
    }
    pub fn new(
        event: &SessionEvent,
        agent: Option<String>,
        scope: Option<crate::management::SessionScope>,
    ) -> Self {
        let body = String::from_utf8(event.to_bytes()).expect("canonical JSON is UTF-8");
        let value: Value = serde_json::from_str(&body).expect("canonical JSON");
        let session_ref = value["session_ref"]
            .as_str()
            .expect("session ref")
            .to_owned();
        let seq = value["seq"].as_u64().expect("event sequence");
        let event_name = event.kind().as_str().to_owned();
        // All three components are closed tokens; delimiters make the key unambiguous.
        let event_key = format!("{session_ref}:{event_name}:{seq}");
        let digest = digest(body.as_bytes());
        Self {
            event_key,
            event_name,
            body,
            digest,
            session_ref,
            agent,
            scope,
            run_id: None,
        }
    }
    /// The same notice, naming the run it tells of.
    pub(crate) fn of_run(self, run_id: &str) -> Self {
        Self {
            run_id: Some(run_id.to_owned()),
            ..self
        }
    }

    pub(crate) fn with_causes(mut self, causes: Option<Value>) -> Self {
        if let Some(causes) = causes {
            let mut body: Value = serde_json::from_str(&self.body).expect("event body is JSON");
            body["causes"] = causes;
            self.body = body.to_string();
            self.digest = digest(self.body.as_bytes());
        }
        self
    }
    pub fn subject(&self, account: &str) -> Result<String, Error> {
        self.subject_for(account, crate::MODULE_ID)
    }
    /// The live-hint subject `module` sends this notice on, beside its stored subject.
    pub fn live_subject_for(&self, account: &str, module: &str) -> Result<String, Error> {
        // The stored subject checks the account, module and event names; the live hint's
        // subject differs from it only in its root (`cortexkit-bus-naming`'s `live`).
        self.subject_for(account, module)?;
        Ok(format!("ck.{account}.live.{module}.{}.v1", self.event_name))
    }
    /// The subject `module` publishes this notice on: the module hosting the session.
    pub fn subject_for(&self, account: &str, module: &str) -> Result<String, Error> {
        if let Some(sender) = crate::runner::send_events::sender(&self.event_name) {
            let subject = AccountNames::derive(account)?.event_subject(module, "send_state", 1)?;
            return Ok(format!("{subject}.{sender}"));
        }
        if self.event_name == STEP_FINISHED {
            AccountNames::derive(account)?;
            return Ok(format!("ck.{account}.live.{module}.step.finished.v1"));
        }
        Ok(AccountNames::derive(account)?.event_subject(module, &self.event_name, 1)?)
    }
    pub fn headers(&self) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::from([
            ("Nats-Msg-Id".into(), self.event_key.clone()),
            (DIGEST_HEADER.into(), self.digest.clone()),
        ]);
        if !self.is_fact() {
            headers.insert("session_ref".into(), self.session_ref.clone());
        } else if crate::runner::send_events::sender(&self.event_name).is_some() {
            // The labels let subscribers filter without interpreting the JSON body.
            let body: Value = serde_json::from_str(&self.body).expect("stored send-state body");
            headers.insert("kind".into(), "send_state".into());
            for name in ["session_ref", "send_id"] {
                headers.insert(
                    name.into(),
                    body[name].as_str().expect("send-state id").into(),
                );
            }
            headers.insert(
                "seq".into(),
                body["seq"].as_u64().expect("send-state seq").to_string(),
            );
        }
        if let Some(agent) = &self.agent {
            headers.insert("agent".into(), agent.clone());
        }
        if let Some(run_id) = &self.run_id {
            headers.insert(RUN_HEADER.into(), run_id.clone());
        }
        headers
    }
}
fn digest(body: &[u8]) -> String {
    format!("{:x}", Sha256::digest(body))
}
#[async_trait]
pub trait Bus: Send + Sync {
    async fn maintain(&self) -> Result<(), &'static str> {
        Ok(())
    }
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str>;
}

/// Keep bodies and credentials out of the small set of values passed to logging.
trait FailureReporter: Send + Sync {
    fn report(&self, reason: &str);
}

struct TracingFailureReporter;

impl FailureReporter for TracingFailureReporter {
    fn report(&self, reason: &str) {
        tracing::warn!(target: "session_events", reason, "session event unavailable");
    }
}

#[derive(Default)]
pub struct Buffer {
    notices: VecDeque<Notice>,
    // Set while stored notices may wait that the memory queue doesn't hold: it was full
    // when they arrived, or the store couldn't be read when the module started. Until a
    // read of the store finds none left behind, every new notice waits in the store too,
    // so none overtakes an older one.
    refill_owed: bool,
    // How many notices went to the store alone, so a read of the store can tell whether
    // one arrived while it ran and may be missing from what it read.
    spills: u64,
    // Most recently published incarnations, oldest first; bounded like the queue.
    step_positions: VecDeque<cortexkit_role_llm_runner::step_events::StepRef>,
}

/// The figures [`Publisher::snapshot`] reports, kept outside `buffer`: a write holds
/// `buffer` from the end of its transaction until its notices are queued
/// ([`Publisher::stage`]), commit included, and a health report must not wait behind that
/// commit. Code that changes `buffer.notices` stores its new length in `queued`.
#[derive(Default)]
struct Snapshot {
    queued: AtomicUsize,
    dropped: AtomicU64,
    published: AtomicU64,
    reason: Mutex<Option<&'static str>>,
}

/// Where the module's health report learns of the session events publisher, so it can
/// report the publisher's queue. The module's `Health` implements it.
pub trait Registry: Send + Sync {
    /// Report `publisher`'s state from now on.
    fn session_events(&self, publisher: &Arc<Publisher>);
}

/// A [`Registry`] that reports nothing: for tests that open a [`Publisher`] without the
/// module's health report.
#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
pub struct Unreported;

#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
impl Registry for Unreported {
    fn session_events(&self, _publisher: &Arc<Publisher>) {}
}

pub struct Publisher {
    pub bodies: Arc<Bodies>,
    pub buffer: Mutex<Buffer>,
    snapshot: Snapshot,
    notify: tokio::sync::Notify,
    capacity: usize,
    failure_reporter: Arc<dyn FailureReporter>,
    #[cfg(any(test, feature = "test-support"))]
    step_durability_log: Option<std::path::PathBuf>,
}
impl Publisher {
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn pending_for_test(&self, count: usize) -> Vec<Notice> {
        loop {
            let notified = self.notify.notified();
            let notices = self
                .buffer
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .notices
                .iter()
                .cloned()
                .collect::<Vec<_>>();
            if notices.len() >= count {
                return notices;
            }
            notified.await;
        }
    }
    /// Open the publisher on `store` and register it with `health`, which reports its
    /// queue from then on.
    pub fn open(
        store: Arc<cortexkit_store::SqliteStore>,
        health: &dyn Registry,
    ) -> Result<Arc<Self>, Error> {
        Self::open_with_failure_reporter(store, health, Arc::new(TracingFailureReporter))
    }
    fn open_with_failure_reporter(
        store: Arc<cortexkit_store::SqliteStore>,
        health: &dyn Registry,
        failure_reporter: Arc<dyn FailureReporter>,
    ) -> Result<Arc<Self>, Error> {
        let bodies = Bodies::open(store)?;
        // Before the queue is filled: what is in it goes out, however old it is.
        let pruned = bodies.prune(crate::now().0);
        // Every queued notice's body is stored first, so bodies with no recorded publish
        // (the process stopped first, the memory queue had no room, or the publish mark
        // failed) are queued again, oldest first, ahead of new events. They keep their
        // original keys, so a consumer that deduplicates by key recognizes one the bus
        // did deliver. More than the queue holds wait in the store and are read back as
        // the queue drains. A read that fails says nothing about what waits there, so
        // the worker owes the store another one before any newer notice goes out.
        let mut reason = None;
        let (notices, refill_owed) = match pruned.and_then(|_| bodies.unpublished(BUFFER_CAPACITY))
        {
            Ok(notices) => {
                let full = notices.len() == BUFFER_CAPACITY;
                (VecDeque::from(notices), full)
            }
            Err(_) => {
                reason = Some("body_replay_failed");
                failure_reporter.report("body_replay_failed");
                (VecDeque::new(), true)
            }
        };
        let publisher = Arc::new(Self {
            bodies,
            snapshot: Snapshot {
                queued: AtomicUsize::new(notices.len()),
                reason: Mutex::new(reason),
                ..Snapshot::default()
            },
            buffer: Mutex::new(Buffer {
                refill_owed,
                notices,
                ..Buffer::default()
            }),
            notify: tokio::sync::Notify::new(),
            capacity: BUFFER_CAPACITY,
            failure_reporter,
            #[cfg(any(test, feature = "test-support"))]
            step_durability_log: std::env::var_os("THALAMUS_TEST_STEP_DURABILITY").map(Into::into),
        });
        health.session_events(&publisher);
        Ok(publisher)
    }
    /// Both session events and compaction use the same renewable module credential.
    pub fn start_with_bus(self: &Arc<Self>, bus: Arc<live::LiveBus>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut next_prune = tokio::time::Instant::now();
            loop {
                let Some(publisher) = weak.upgrade() else {
                    break;
                };
                if tokio::time::Instant::now() >= next_prune {
                    publisher.prune(crate::now().0).await;
                    next_prune = tokio::time::Instant::now() + Duration::from_secs(60);
                }
                let connection = tokio::time::timeout(BUS_TIMEOUT, bus.maintain())
                    .await
                    .unwrap_or(Err("connect_timeout"));
                if let Err(reason) = connection {
                    *publisher
                        .snapshot
                        .reason
                        .lock()
                        .unwrap_or_else(|p| p.into_inner()) = Some(reason);
                    publisher.failure_reporter.report(reason);
                } else {
                    let buffer = publisher.buffer.lock().unwrap_or_else(|p| p.into_inner());
                    if buffer.notices.is_empty() && !buffer.refill_owed {
                        *publisher
                            .snapshot
                            .reason
                            .lock()
                            .unwrap_or_else(|p| p.into_inner()) = None;
                    }
                }
                publisher.flush_one(bus.as_ref()).await;
                tokio::select! {
                    _ = publisher.notify.notified() => {},
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {},
                }
            }
        });
    }
    /// Store the notice's body in a transaction of its own, then queue it for the bus, as
    /// [`Self::stage`] and [`Staged::queue`] do for a runner write's notices. When the
    /// store refuses the transaction itself, the notice lives in memory alone.
    pub fn enqueue(&self, notice: Notice) {
        let staged = self
            .bodies
            .store()
            .with_conn_fenced(|tx| Ok(self.stage(tx, vec![notice.clone()])));
        match staged {
            Ok(staged) => staged.queue(),
            Err(_) => Staged {
                publisher: self,
                buffer: self.buffer.lock().unwrap_or_else(|p| p.into_inner()),
                notices: vec![(notice, false)],
            }
            .queue(),
        }
    }
    /// Store the bodies of `notices` on `conn`, in the store transaction that produced
    /// them, in the order given, and lock the memory queue for [`Staged::queue`] to fill
    /// once that transaction has committed.
    ///
    /// The stored body is the copy of record: a notice the memory queue has no room for
    /// waits in the store, and [`Self::flush_one`] reads it back once the notices ahead
    /// of it have gone out. So a burst longer than the queue loses nothing and keeps its
    /// order, and a notice still queued when the module stops goes out after the next
    /// start. Only a notice whose body the store refused lives in memory alone, where the
    /// queue's bound drops the oldest. A body is stored before its notice can go out: the
    /// notice joins the memory queue only after its transaction commits, and a
    /// transaction that doesn't commit drops its staged notices with their bodies.
    ///
    /// The memory queue stays locked from here through the commit until
    /// [`Staged::queue`], so the store's order of arrival and the memory queue's agree:
    /// writes commit one at a time, and one that commits later queues later. Holding the
    /// lock across the commit also keeps [`Self::refill`] from reading a just-committed
    /// body back while its writer is about to queue it, which would queue it twice. No
    /// holder of `buffer` ever takes the store, so the lock can't close a cycle with
    /// the store's writer.
    pub(crate) fn stage<'a>(
        &'a self,
        conn: &rusqlite::Connection,
        notices: Vec<Notice>,
    ) -> Staged<'a> {
        let now = crate::now().0;
        let notices = notices
            .into_iter()
            .map(|notice| {
                let stored = store::insert_body(conn, &notice, now).is_ok();
                (notice, stored)
            })
            .collect();
        Staged {
            publisher: self,
            buffer: self.buffer.lock().unwrap_or_else(|p| p.into_inner()),
            notices,
        }
    }
    /// Whether this publisher stores its bodies in `store`, as a runner write on `store`
    /// needs ([`Self::stage`]).
    pub(crate) fn stores_in(&self, store: &Arc<cortexkit_store::SqliteStore>) -> bool {
        self.bodies.stored_in(store)
    }
    /// Once the memory queue has drained, queue the stored notices it doesn't hold, in the
    /// order they were stored. False when the store could not be read.
    async fn refill(&self) -> bool {
        let seen = {
            let buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
            if !buffer.notices.is_empty() || !buffer.refill_owed {
                return true;
            }
            buffer.spills
        };
        let bodies = self.bodies.clone();
        let capacity = self.capacity;
        let Ok(Ok(stored)) =
            tokio::task::spawn_blocking(move || bodies.unpublished(capacity)).await
        else {
            *self
                .snapshot
                .reason
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some("body_replay_failed");
            self.failure_reporter.report("body_replay_failed");
            return false;
        };
        let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        // Notices stay in the store while more wait there than the queue holds, or when one
        // was stored while the read ran and may be missing from it: a later notice must
        // not go out ahead of it.
        buffer.refill_owed = stored.len() == capacity || buffer.spills != seen;
        buffer.notices.extend(stored);
        self.snapshot
            .queued
            .store(buffer.notices.len(), Ordering::Relaxed);
        true
    }
    /// Drop the events whose time is over, also from the queue: one that is published without
    /// its body would be stored again, as new. False when the store refused it.
    async fn prune(&self, now: u64) -> bool {
        let bodies = self.bodies.clone();
        let Ok(Ok(expired)) = tokio::task::spawn_blocking(move || bodies.prune(now)).await else {
            self.failure_reporter.report("body_prune_failed");
            return false;
        };
        if expired.is_empty() {
            return true;
        }
        let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        let notices = &mut buffer.notices;
        notices.retain(|notice| !expired.contains(&notice.event_key));
        self.snapshot.queued.store(notices.len(), Ordering::Relaxed);
        true
    }
    pub(crate) async fn flush_one(&self, bus: &dyn Bus) {
        if !self.refill().await {
            return;
        }
        let Some(notice) = self
            .buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .notices
            .front()
            .cloned()
        else {
            return;
        };
        let position = notice.step_position();
        let stale = position.as_ref().is_some_and(|position| {
            let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
            if !buffer.step_positions.iter().any(|last| {
                last.session_ref == position.session_ref
                    && last.log_incarnation == position.log_incarnation
                    && last.seq >= position.seq
            }) {
                return false;
            }
            if buffer
                .notices
                .front()
                .is_some_and(|front| front.event_key == notice.event_key)
            {
                buffer.notices.pop_front();
                self.snapshot.queued.store(buffer.notices.len(), Ordering::Relaxed);
            }
            tracing::debug!(target: "session_events", reason = "step_seq_not_increasing", "step hint dropped");
            if !buffer.notices.is_empty() || buffer.refill_owed {
                self.notify.notify_one();
            }
            true
        });
        if stale {
            let bodies = self.bodies.clone();
            let key = notice.event_key;
            if !tokio::task::spawn_blocking(move || bodies.forget(&key))
                .await
                .is_ok_and(|result| result.is_ok())
            {
                self.failure_reporter.report("body_store_failed");
            }
            return;
        }
        let result = async {
            let bodies = self.bodies.clone();
            let pending = notice.clone();
            let notice = tokio::task::spawn_blocking(move || bodies.save(&pending, crate::now().0))
                .await
                .map_err(|_| "body_store_failed")?
                .map_err(|_| "body_store_failed")?;
            let Some(notice) = notice else {
                return Ok(false);
            };
            self.publish_on_bus(bus, &notice).await?;
            if let Some(position) = &position {
                let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
                buffer.step_positions.retain(|last| {
                    last.session_ref != position.session_ref
                        || last.log_incarnation != position.log_incarnation
                });
                if buffer.step_positions.len() == self.capacity {
                    buffer.step_positions.pop_front();
                }
                buffer.step_positions.push_back(position.clone());
            }
            let bodies = self.bodies.clone();
            tokio::task::spawn_blocking(move || {
                bodies.published(&notice.event_key, crate::now().0)
            })
            .await
            .map_err(|_| "body_store_failed")?
            .map_err(|_| "body_store_failed")?;
            Ok(true)
        }
        .await;
        if result == Ok(false) {
            // It waited for more than a day since the last maintenance pass, which drops it.
            if self.prune(crate::now().0).await {
                self.notify.notify_one();
            }
            return;
        }
        let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        match result {
            Ok(_) => {
                if buffer
                    .notices
                    .front()
                    .is_some_and(|front| front.event_key == notice.event_key)
                {
                    buffer.notices.pop_front();
                }
                self.snapshot
                    .queued
                    .store(buffer.notices.len(), Ordering::Relaxed);
                self.snapshot.published.fetch_add(1, Ordering::Relaxed);
                *self
                    .snapshot
                    .reason
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()) = None;
                if !buffer.notices.is_empty() || buffer.refill_owed {
                    self.notify.notify_one();
                }
            }
            Err(reason) => {
                *self
                    .snapshot
                    .reason
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()) = Some(reason);
                // Keep bodies and credentials out of the logger's input.
                self.failure_reporter.report(reason);
            }
        }
    }
    async fn publish_on_bus(&self, bus: &dyn Bus, notice: &Notice) -> Result<(), &'static str> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(path) = self.step_durability_log.as_deref() {
            if notice.event_name == STEP_FINISHED {
                if let Err(error) = step_durability::record(self.bodies.store(), path, notice) {
                    tracing::warn!(target: "session_events", %error, "could not record step durability at publish");
                }
            }
        }
        tokio::time::timeout(BUS_TIMEOUT, bus.publish(notice))
            .await
            .unwrap_or(Err("publish_timeout"))
    }

    pub fn snapshot(&self) -> Value {
        let reason = *self
            .snapshot
            .reason
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        json!({"configured":true,"queued":self.snapshot.queued.load(Ordering::Relaxed),"dropped_oldest":self.snapshot.dropped.load(Ordering::Relaxed),"published":self.snapshot.published.load(Ordering::Relaxed),"reason":reason})
    }
    pub fn get(&self, request: &Get, caller: Viewer<'_>) -> Result<Value, Refusal> {
        self.bodies.get(request, caller, crate::now().0)
    }
}

/// Notices whose bodies a store transaction has written, with the memory queue locked
/// until that transaction commits ([`Publisher::stage`]).
pub(crate) struct Staged<'a> {
    publisher: &'a Publisher,
    buffer: std::sync::MutexGuard<'a, Buffer>,
    /// Each notice, and whether its body was stored.
    notices: Vec<(Notice, bool)>,
}

impl Staged<'_> {
    /// Queue the notices for the bus, in order, once their transaction has committed.
    /// This takes no lock but the memory queue's, which it already holds, and never
    /// touches the store; queueing never waits on the bus.
    pub(crate) fn queue(self) {
        let Staged {
            publisher,
            mut buffer,
            notices,
        } = self;
        let mut refused = 0;
        for (notice, stored) in notices {
            if stored && (buffer.refill_owed || buffer.notices.len() == publisher.capacity) {
                buffer.refill_owed = true;
                buffer.spills = buffer.spills.wrapping_add(1);
            } else {
                if buffer.notices.len() == publisher.capacity {
                    buffer.notices.pop_front();
                    publisher.snapshot.dropped.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(target: "session_events", reason = "buffer_drop_oldest", "session event unavailable");
                }
                buffer.notices.push_back(notice);
            }
            refused += usize::from(!stored);
        }
        publisher
            .snapshot
            .queued
            .store(buffer.notices.len(), Ordering::Relaxed);
        drop(buffer);
        for _ in 0..refused {
            publisher.failure_reporter.report("body_store_failed");
        }
        publisher.notify.notify_one();
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Get {
    pub event_key: String,
    pub event_name: String,
    pub version: Option<i64>,
}
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
    /// Local diagnosis only. A refusal must not tell callers whether a key exists but is hidden from them.
    #[serde(skip)]
    pub reason: &'static str,
}
pub fn not_visible(reason: &'static str) -> Refusal {
    Refusal {
        code: "event_not_visible",
        message: "event not visible".into(),
        reason,
    }
}

#[cfg(any(test, feature = "test-seams"))]
pub mod tests;
