//! Best-effort session notices and scope-gated retrieval of their canonical bodies.
pub mod live;
pub(crate) mod store;

use crate::{health::Health, Error};
use async_trait::async_trait;
use cortexkit_bus_naming::AccountNames;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
pub(crate) use store::session_agent;
pub use store::Bodies;
use thalamus_harness::{
    contract::AdapterEvent,
    session_events::{self as contract, Observation, SessionBinding, SessionEvent},
};

pub(crate) async fn subscribe(
    publisher: Arc<Publisher>,
    runner: &crate::lanes::Runner,
    session: &thalamus_harness::contract::SessionHandle,
    scope: Option<&crate::management::SessionScope>,
    stamp: Option<&subc_protocol::scope::ScopeStamp>,
    stored_agent: Option<&str>,
) -> Option<tokio::task::JoinHandle<()>> {
    use futures_util::StreamExt;
    use thalamus_harness::contract::Adapter;
    let mut events = runner.0.events(session).await.ok()?;
    let contract_scope = scope
        .map(|scope| {
            let subc_protocol::Principal::Reserved { module_id } = &scope.owner else {
                return Err("scope_owner");
            };
            contract::Scope::new(
                &format!("reserved:{module_id}"),
                &scope.scope_ref,
                scope.epoch,
            )
            .map_err(|_| "scope_shape")
        })
        .transpose();
    let contract_scope = match contract_scope {
        Ok(scope) => scope,
        Err(reason) => {
            tracing::warn!(target: "session_events", reason, "session event unavailable");
            return None;
        }
    };
    let runner = contract::Harness::for_identity(session.host.harness)
        .map_or(crate::MODULE_ID, |harness| {
            crate::runner_module(harness.as_str())
        });
    let binding = SessionBinding::new(
        runner,
        session.host.harness,
        &session.native_id.0,
        contract_scope,
    );
    let agent = store::event_agent(scope, stamp, stored_agent);
    let scope = scope.cloned();
    Some(tokio::spawn(async move {
        while let Some(event) = events.next().await {
            match event {
                Ok(event) => publisher.observe(
                    binding.as_ref(),
                    scope.clone(),
                    agent.clone(),
                    &event,
                    &host_observation(&event, crate::now().0),
                ),
                Err(_) => {
                    tracing::warn!(target: "session_events", reason = "adapter_stream_failed", "session event unavailable")
                }
            }
        }
    }))
}

/// What the module knows about an OpenCode host event beyond the event itself. The
/// OpenCode host driver reports every event as weak, and ends a turn only once it has
/// reconciled the turn's outcome from the host's state: its status, its stored messages
/// (an assistant row's finish or error) and any `session.error` it recorded, including
/// a turn it ends as interrupted because the host went idle with nothing stored for it.
/// So a turn end's outcome is the reconciled one a weak turn end needs before it can
/// publish; without it no `turn_ended` would ever publish for an OpenCode session.
pub(crate) fn host_observation(
    event: &thalamus_harness::contract::AdapterEvent,
    at_ms: u64,
) -> Observation {
    use thalamus_harness::contract::AdapterEventKind;
    Observation {
        at_ms,
        reconciled_outcome: match &event.kind {
            AdapterEventKind::TurnEnded { outcome, .. } => Some(*outcome),
            _ => None,
        },
        ..Observation::default()
    }
}

pub const EVENT_NAMES: [&str; 4] = ["turn_started", "turn_ended", "idle", "host_exited"];
/// The events also sent as live hints (`ck.{acct}.live.{module}.{event}.v1`).
pub(crate) const TURN_EVENTS: [&str; 2] = ["turn_started", "turn_ended"];
pub const DIGEST_HEADER: &str = "Ck-Content-Digest";
#[derive(Clone, Copy)]
pub struct Viewer<'a> {
    pub principal: Option<&'a subc_protocol::Principal>,
    pub stamp: Option<&'a subc_protocol::scope::ScopeStamp>,
}
const BUFFER_CAPACITY: usize = 256;
const BUS_TIMEOUT: Duration = Duration::from_secs(3);
pub(crate) const STEP_FINISHED: &str = "step.finished";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    pub event_key: String,
    pub event_name: String,
    pub body: String,
    pub digest: String,
    pub session_ref: String,
    pub agent: Option<String>,
    pub scope: Option<crate::management::SessionScope>,
}
impl Notice {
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
    pub(crate) fn step_finished(
        hint: &cortexkit_role_llm_runner::step_events::StepFinished,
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
            session_ref: hint.session_ref.clone(),
            agent,
            scope,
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
        }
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
    /// The subject `module` publishes this notice on: the harness module, or
    /// `thalamus-pi` for Pi heads.
    pub fn subject_for(&self, account: &str, module: &str) -> Result<String, Error> {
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
            ("session_ref".into(), self.session_ref.clone()),
        ]);
        if let Some(agent) = &self.agent {
            headers.insert("agent".into(), agent.clone());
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
struct Buffer {
    notices: VecDeque<Notice>,
    // Most recently published incarnations, oldest first; bounded like the queue.
    step_positions: VecDeque<cortexkit_role_llm_runner::step_events::StepRef>,
    dropped: u64,
    published: u64,
    reason: Option<&'static str>,
}

pub struct Publisher {
    bodies: Arc<Bodies>,
    buffer: Mutex<Buffer>,
    notify: tokio::sync::Notify,
    capacity: usize,
    failure_reporter: Arc<dyn FailureReporter>,
}
impl Publisher {
    #[cfg(test)]
    pub(crate) async fn pending_for_test(&self, count: usize) -> Vec<Notice> {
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
    #[cfg(test)]
    pub(crate) fn queued_for_test(&self) -> Vec<Notice> {
        self.buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .notices
            .iter()
            .cloned()
            .collect()
    }
    pub fn open(
        store: Arc<cortexkit_store::SqliteStore>,
        health: &Health,
    ) -> Result<Arc<Self>, Error> {
        Self::open_with_failure_reporter(store, health, Arc::new(TracingFailureReporter))
    }
    fn open_with_failure_reporter(
        store: Arc<cortexkit_store::SqliteStore>,
        health: &Health,
        failure_reporter: Arc<dyn FailureReporter>,
    ) -> Result<Arc<Self>, Error> {
        let bodies = Bodies::open(store)?;
        // The pending queue lives only in memory, so bodies saved with no recorded
        // publish (the process stopped first, or the publish mark failed) are queued
        // again, oldest first, ahead of new events. They keep their original keys, so a
        // consumer that deduplicates by key recognizes one the bus did deliver. The
        // queue's bound still applies: an overflow drops the oldest.
        let notices = match bodies
            .prune(crate::now().0)
            .and_then(|()| bodies.unpublished(BUFFER_CAPACITY))
        {
            Ok(notices) => notices.into(),
            Err(_) => {
                failure_reporter.report("body_replay_failed");
                VecDeque::new()
            }
        };
        let publisher = Arc::new(Self {
            bodies,
            buffer: Mutex::new(Buffer {
                notices,
                ..Buffer::default()
            }),
            notify: tokio::sync::Notify::new(),
            capacity: BUFFER_CAPACITY,
            failure_reporter,
        });
        health.session_events(&publisher);
        Ok(publisher)
    }
    pub fn start(self: &Arc<Self>, connection_file: std::path::PathBuf) {
        let bus = Arc::new(live::LiveBus::new(connection_file, crate::MODULE_ID));
        self.start_with_bus(bus);
    }
    /// Both session events and compaction use the same renewable module credential.
    pub fn start_with_bus(self: &Arc<Self>, bus: Arc<live::LiveBus>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Some(publisher) = weak.upgrade() else {
                    break;
                };
                let connection = tokio::time::timeout(BUS_TIMEOUT, bus.maintain())
                    .await
                    .unwrap_or(Err("connect_timeout"));
                if let Err(reason) = connection {
                    publisher
                        .buffer
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .reason = Some(reason);
                    publisher.failure_reporter.report(reason);
                } else {
                    let mut buffer = publisher.buffer.lock().unwrap_or_else(|p| p.into_inner());
                    if buffer.notices.is_empty() {
                        buffer.reason = None;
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
    /// Mapping and a bounded memory push only: neither SQLite nor the bus runs on a turn.
    /// A missing v1 binding publishes nothing.
    pub fn observe(
        &self,
        binding: Option<&SessionBinding>,
        scope: Option<crate::management::SessionScope>,
        agent: Option<String>,
        event: &AdapterEvent,
        observed: &Observation,
    ) {
        let Some(binding) = binding else {
            return;
        };
        if let Some(event) = contract::from_adapter_event(binding, event, observed) {
            self.enqueue(Notice::new(&event, agent, scope));
        }
    }
    pub(crate) fn enqueue(&self, notice: Notice) {
        let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        if buffer.notices.len() == self.capacity {
            buffer.notices.pop_front();
            buffer.dropped += 1;
            tracing::warn!(target: "session_events", reason = "buffer_drop_oldest", "session event unavailable");
        }
        buffer.notices.push_back(notice);
        drop(buffer);
        self.notify.notify_one();
    }
    pub(crate) async fn flush_one(&self, bus: &dyn Bus) {
        let bodies = self.bodies.clone();
        if !tokio::task::spawn_blocking(move || bodies.prune(crate::now().0))
            .await
            .is_ok_and(|result| result.is_ok())
        {
            self.failure_reporter.report("body_prune_failed");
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
        if let Some(position) = &position {
            let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
            if buffer.step_positions.iter().any(|last| {
                last.session_ref == position.session_ref
                    && last.log_incarnation == position.log_incarnation
                    && last.seq >= position.seq
            }) {
                if buffer
                    .notices
                    .front()
                    .is_some_and(|front| front.event_key == notice.event_key)
                {
                    buffer.notices.pop_front();
                }
                tracing::debug!(target: "session_events", reason = "step_seq_not_increasing", "step hint dropped");
                if !buffer.notices.is_empty() {
                    self.notify.notify_one();
                }
                return;
            }
        }
        let result = async {
            let bodies = self.bodies.clone();
            let pending = notice.clone();
            let notice = tokio::task::spawn_blocking(move || bodies.save(&pending, crate::now().0))
                .await
                .map_err(|_| "body_store_failed")?
                .map_err(|_| "body_store_failed")?;
            match tokio::time::timeout(BUS_TIMEOUT, bus.publish(&notice)).await {
                Ok(result) => result?,
                Err(_) => return Err("publish_timeout"),
            }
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
            Ok(())
        }
        .await;
        let mut buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        match result {
            Ok(()) => {
                if buffer
                    .notices
                    .front()
                    .is_some_and(|front| front.event_key == notice.event_key)
                {
                    buffer.notices.pop_front();
                }
                buffer.published += 1;
                buffer.reason = None;
                if !buffer.notices.is_empty() {
                    self.notify.notify_one();
                }
            }
            Err(reason) => {
                buffer.reason = Some(reason);
                // Keep bodies and credentials out of the logger's input.
                self.failure_reporter.report(reason);
            }
        }
    }
    pub fn snapshot(&self) -> Value {
        let buffer = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        json!({"configured":true,"queued":buffer.notices.len(),"dropped_oldest":buffer.dropped,"published":buffer.published,"reason":buffer.reason})
    }
    pub fn get(&self, request: &Get, caller: Viewer<'_>) -> Result<Value, Refusal> {
        self.bodies.get(request, caller, crate::now().0)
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
}
pub(crate) fn not_visible() -> Refusal {
    Refusal {
        code: "event_not_visible",
        message: "event not visible".into(),
    }
}

#[cfg(test)]
mod tests;
