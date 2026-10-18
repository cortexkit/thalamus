//! Runner for the separate OpenCode 2 host (2.0.26), whose session routes and history rules
//! differ from OpenCode 1. Its duplicate-ID response and durable `idle` history behavior are
//! recorded in `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md`. Every route lives under `/api/session/*`
//! and `/api/event`; none of the 1.x routes exist on this host.
//!
//! A delivery lands only when two independent reads agree with the ledger's frozen bytes:
//! the prompt or synthetic admission reply, and the typed history row read back by its
//! message ID. OpenCode 2 answers a repeated message ID with the ORIGINAL stored row and a
//! 200, even when the repeat carried different text, so the HTTP status alone can never
//! confirm landing; any disagreement is `outcome_unknown`.
//!
//! Each host execution is one turn. Turn starts come from `session.execution.started`;
//! turn ends come only from the `idle` rows OpenCode 2 stores in history, each consumed once,
//! so a dropped or repeated event stream can neither lose nor repeat a turn end.
//! The caller authenticates session admission, owns server shutdown and the leased database,
//! and supplies the clock used for delivery hold deadlines.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness::{contract::*, ledger::*};
use tokio::sync::{broadcast, Mutex as AsyncMutex};

// The module holds either runner behind the same inputs, so the shared traits and errors are
// the 1.x runner's own types rather than look-alike copies.
pub use crate::runner::{
    Admission, Clock, Currentness, CurrentnessError, EventStamp, RunnerError, ServerEndpoint,
    SessionStatus,
};

mod adapter;
mod events;
mod http;
mod ids;
#[cfg(test)]
mod live_tests;
mod read_surface;
#[cfg(test)]
mod tests;

/// OpenCode 2's `Model.Ref`. OpenCode 2 has no per-prompt model; the session keeps the model
/// it was created with, so the runner applies this once, at session create.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRef {
    pub id: String,
    #[serde(rename = "providerID")]
    pub provider_id: String,
}
struct Unadmitted;
impl Admission for Unadmitted {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        false
    }
}
#[derive(Clone)]
pub struct RunnerOptions {
    /// A durable module reservation, allocated before starting the host.
    pub session_id: Option<SessionId>,
    /// Selects the project on session requests and the event stream, independently of
    /// the private directory in which the host process runs.
    pub project_root: Option<String>,
    pub admission: Arc<dyn Admission>,
    pub open_timeout: Duration,
    pub http_timeout: Duration,
    pub currentness_timeout: Duration,
    pub stream_timeout: Duration,
    pub maintenance_interval: Option<Duration>,
    pub model: Option<ModelRef>,
}
impl Default for RunnerOptions {
    fn default() -> Self {
        Self {
            session_id: None,
            project_root: None,
            admission: Arc::new(Unadmitted),
            open_timeout: Duration::from_secs(30),
            http_timeout: Duration::from_secs(5),
            currentness_timeout: Duration::from_secs(1),
            stream_timeout: Duration::from_secs(30),
            maintenance_interval: Some(Duration::from_millis(250)),
            model: None,
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Checkpoint {
    handle: SessionHandle,
    /// Adapter event sequence handed to subscribers.
    sequence: u64,
    generation: u64,
    ingress: u64,
    epoch: u64,
    /// A turn is open: an execution is running, or one is due for input already handed over.
    active: bool,
    /// The open turn's TurnStarted was emitted. A reserved but unannounced turn can still be
    /// renumbered, because no subscriber has seen its id.
    announced: bool,
    status: SessionStatus,
    reconciled: bool,
    /// Highest durable per-session event sequence applied from the event stream.
    durable_seq: u64,
    /// ID of the newest history `idle` row already turned into a turn end.
    idle_baseline: Option<String>,
    /// Message ID of the latest input handed over in the open turn. An `idle` row ends the
    /// turn only when it follows this row in history; an earlier one ended an execution that
    /// did not consume the input, and the host runs another execution for it.
    anchor: Option<String>,
}
struct Session {
    checkpoint: Checkpoint,
    events: broadcast::Sender<Result<AdapterEvent, EventsError>>,
    pumping: bool,
}
struct Inner {
    http: http::Http,
    ledger: Arc<Mutex<Ledger>>,
    currentness: Arc<dyn Currentness>,
    clock: Arc<dyn Clock>,
    options: RunnerOptions,
    facts: HostFacts,
    sessions: Mutex<BTreeMap<SessionId, Arc<AsyncMutex<Session>>>>,
    admission_lock: AsyncMutex<()>,
}
#[derive(Clone)]
pub struct Runner {
    inner: Arc<Inner>,
}
const CHECKPOINT_KEY: &str = "opencode-v2";
const ENCODING: &str = ids::ENCODING;

/// What the host holds under a delivery's message ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lookup {
    /// History shows the typed row with the ledger's exact bytes.
    Landed,
    /// History or the inbox holds a different input under this ID: an ID collision.
    Mismatch,
    /// The inbox holds exactly this input; a later step or execution will deliver it.
    Pending,
    /// Neither history nor the inbox holds it.
    Absent,
}
impl Runner {
    /// The caller supplies verified bridge, tool and scope facts after admitting a managed session.
    /// A healthy HTTP server alone does not prove that context transforms and tool gates are loaded.
    pub fn new(
        endpoint: ServerEndpoint,
        ledger: Arc<Mutex<Ledger>>,
        currentness: Arc<dyn Currentness>,
        clock: Arc<dyn Clock>,
        facts: HostFacts,
        options: RunnerOptions,
    ) -> Result<Self, RunnerError> {
        Ok(Self {
            inner: Arc::new(Inner {
                http: http::Http::new(endpoint, options.project_root.clone())?,
                ledger,
                currentness,
                clock,
                options,
                facts,
                sessions: Mutex::new(BTreeMap::new()),
                admission_lock: AsyncMutex::new(()),
            }),
        })
    }
    /// Recover only the shared registry/ledger mutexes so another session's panic is contained.
    /// Durable receipts remain transactional in SQLite; per-session async locks do not poison.
    fn session(&self, handle: &SessionHandle) -> Result<Arc<AsyncMutex<Session>>, RunnerError> {
        if handle.host.harness != HarnessIdentity::Opencode {
            return Err(RunnerError::NotAdmitted);
        }
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&handle.id)
            .cloned()
            .ok_or(RunnerError::NotAdmitted)
    }
    fn ledger(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    fn save(&self, state: &Session) -> Result<(), RunnerError> {
        self.ledger().save_adapter_checkpoint(
            CHECKPOINT_KEY,
            &state.checkpoint.handle.id,
            &state.checkpoint,
        )?;
        Ok(())
    }
    fn transition(&self, id: &DeliveryId, to: ReceiptState) -> Result<Receipt, RunnerError> {
        Ok(self.ledger().transition(id, to, self.inner.clock.now())?)
    }
    fn record(&self, id: &DeliveryId) -> Result<Receipt, RunnerError> {
        self.ledger()
            .record(id)?
            .ok_or(RunnerError::InvalidResponse)
    }
    fn emit(
        &self,
        state: &mut Session,
        kind: AdapterEventKind,
        source: FactSource,
    ) -> Result<(), RunnerError> {
        state.checkpoint.sequence += 1;
        self.save(state)?;
        let _ = state.events.send(Ok(AdapterEvent {
            session: state.checkpoint.handle.id.clone(),
            sequence: state.checkpoint.sequence,
            quality: Quality::Strong,
            source,
            kind,
        }));
        Ok(())
    }
    /// OpenCode 2 stores a person's input as type `user` and a notice as its own type
    /// `synthetic`, so the stored type also proves the origin was kept.
    fn stored_type(receipt: &Receipt) -> &'static str {
        if receipt.request.origin == DeliveryOrigin::SystemNotice {
            "synthetic"
        } else {
            "user"
        }
    }
    /// The one byte comparison every landing decision uses, for the admission reply and the
    /// history row alike.
    fn same_bytes(receipt: &Receipt, text: &Value) -> bool {
        text.as_str().map(str::as_bytes) == Some(receipt.request.text.as_bytes())
    }
    /// An admission reply or inbox item: `{id, sessionID, type, payload: {text}, delivery}`.
    fn admitted_matches(receipt: &Receipt, handle: &SessionHandle, item: &Value) -> bool {
        let Some(ids) = &receipt.host_metadata else {
            return false;
        };
        item["id"] == ids.message_id.0
            && item["sessionID"] == handle.native_id.0
            && item["type"] == Self::stored_type(receipt)
            && Self::same_bytes(receipt, &item["payload"]["text"])
    }
    /// A history row: `{id, time, type, text}`. Rows carry no session ID; the route is
    /// scoped to the session, and a row naming another session is refused.
    fn row_matches(receipt: &Receipt, handle: &SessionHandle, row: &Value) -> bool {
        let Some(ids) = &receipt.host_metadata else {
            return false;
        };
        row["id"] == ids.message_id.0
            && row["type"] == Self::stored_type(receipt)
            && Self::same_bytes(receipt, &row["text"])
            && row
                .get("sessionID")
                .is_none_or(|session| *session == handle.native_id.0)
    }
    async fn message(
        &self,
        handle: &SessionHandle,
        id: &MessageId,
    ) -> Result<Option<Value>, RunnerError> {
        let value = self
            .inner
            .http
            .json(
                "GET",
                &format!(
                    "/api/session/{}/message/{}",
                    http::segment(&handle.native_id.0),
                    http::segment(&id.0)
                ),
                None,
                self.inner.options.http_timeout,
            )
            .await?;
        value.map(http::data).transpose()
    }
    async fn inbox(&self, handle: &SessionHandle) -> Result<Vec<Value>, RunnerError> {
        let value = self
            .inner
            .http
            .json(
                "GET",
                &format!("/api/session/{}/inbox", http::segment(&handle.native_id.0)),
                None,
                self.inner.options.http_timeout,
            )
            .await?
            .ok_or(RunnerError::Gone)?;
        http::data(value)?
            .as_array()
            .cloned()
            .ok_or(RunnerError::InvalidResponse)
    }
    /// History first, then the inbox, then history again: an input can move from the inbox
    /// into history between two reads, and the last read catches that move in either order.
    async fn lookup(
        &self,
        handle: &SessionHandle,
        receipt: &Receipt,
    ) -> Result<Lookup, RunnerError> {
        let ids = receipt
            .host_metadata
            .as_ref()
            .ok_or(RunnerError::InvalidResponse)?;
        let judge = |row: Value| {
            if Self::row_matches(receipt, handle, &row) {
                Lookup::Landed
            } else {
                Lookup::Mismatch
            }
        };
        if let Some(row) = self.message(handle, &ids.message_id).await? {
            return Ok(judge(row));
        }
        let inbox = self.inbox(handle).await?;
        if let Some(item) = inbox.iter().find(|item| item["id"] == ids.message_id.0) {
            return Ok(if Self::admitted_matches(receipt, handle, item) {
                Lookup::Pending
            } else {
                Lookup::Mismatch
            });
        }
        Ok(match self.message(handle, &ids.message_id).await? {
            Some(row) => judge(row),
            None => Lookup::Absent,
        })
    }
    fn land(&self, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        if receipt.state == ReceiptState::Accepted {
            self.transition(&receipt.request.delivery_id, ReceiptState::HandedToHost)?;
        }
        self.transition(
            &receipt.request.delivery_id,
            ReceiptState::Landed {
                // Person input (the `prompt` route) and notices (stored as the host's own
                // `synthetic` message type) both use native host primitives, so `Native`.
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: receipt
                        .host_metadata
                        .as_ref()
                        .ok_or(RunnerError::InvalidResponse)?
                        .message_id
                        .clone(),
                },
            },
        )
    }
    fn unknown(&self, receipt: &Receipt) -> Result<Receipt, RunnerError> {
        let current = self.record(&receipt.request.delivery_id)?;
        if current.state == ReceiptState::Accepted {
            self.transition(&receipt.request.delivery_id, ReceiptState::HandedToHost)?;
        }
        if current.state != ReceiptState::OutcomeUnknown {
            return self.transition(&receipt.request.delivery_id, ReceiptState::OutcomeUnknown);
        }
        Ok(current)
    }
    /// Record what a lookup proved. The returned bool is true when the delivery is unresolved:
    /// the host holds nothing under its ID, or could not be read, so a write may still commit
    /// later and the queue must not move past it.
    fn settle(
        &self,
        state: &mut Session,
        receipt: &Receipt,
        lookup: Result<Lookup, RunnerError>,
    ) -> Result<(Receipt, bool), RunnerError> {
        match lookup {
            Ok(Lookup::Landed) => {
                let landed = self.land(receipt)?;
                self.emit(
                    state,
                    AdapterEventKind::DeliveryLanded {
                        delivery_id: receipt.request.delivery_id.clone(),
                    },
                    FactSource::Protocol,
                )?;
                Ok((landed, false))
            }
            // A collision is settled: the host keeps another input under this ID and will
            // never store these bytes there, so it does not fence the queue.
            Ok(Lookup::Mismatch) => Ok((self.unknown(receipt)?, false)),
            Ok(Lookup::Pending) => Ok((self.record(&receipt.request.delivery_id)?, false)),
            // A 404 says only that this read found nothing. The original timed-out POST can
            // still commit later, so absence alone never authorizes a NotSent claim.
            Ok(Lookup::Absent) | Err(_) => {
                state.checkpoint.reconciled = false;
                self.save(state)?;
                Ok((self.unknown(receipt)?, true))
            }
        }
    }
    async fn resolve(
        &self,
        state: &mut Session,
        receipt: &Receipt,
    ) -> Result<(Receipt, bool), RunnerError> {
        let lookup = self.lookup(&state.checkpoint.handle, receipt).await;
        self.settle(state, receipt, lookup)
    }
    /// Validate session, class, origin, caller and hold policy even on retries. Already landed
    /// or not-sent receipts return unchanged without contacting the host.
    pub async fn submit(
        &self,
        handle: &SessionHandle,
        request: DeliveryRequest,
    ) -> Result<Receipt, RunnerError> {
        let session = self.session(handle)?;
        let mut state = session.lock().await;
        if state.checkpoint.handle != *handle
            || state.checkpoint.status == SessionStatus::Closed
            || request.session != handle.id
        {
            return Err(RunnerError::NotAdmitted);
        }
        let admission = self.ledger().accept(request, self.inner.clock.now())?;
        if matches!(
            admission.receipt.state,
            ReceiptState::Landed { .. } | ReceiptState::NotSent { .. }
        ) {
            return Ok(admission.receipt);
        }
        self.drive(&mut state, admission.receipt).await
    }
}
impl Runner {
    async fn drive(&self, state: &mut Session, receipt: Receipt) -> Result<Receipt, RunnerError> {
        if matches!(
            receipt.state,
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
        ) {
            let lookup = self.lookup(&state.checkpoint.handle, &receipt).await;
            if !matches!(lookup, Ok(Lookup::Absent)) {
                return Ok(self.settle(state, &receipt, lookup)?.0);
            }
            // OpenCode 2 admits by message ID: offering an ID it already holds returns the
            // stored row and adds nothing. So a delivery whose reply was lost, and that neither
            // history nor the inbox holds, may be offered again under the same ID, but only
            // while it is still current and inside its hold deadline, and a queued one only
            // once the turn has ended.
            if self.inner.clock.now().0 > receipt.hold_deadline.0
                || (receipt.request.class == DeliveryClass::Queue && state.checkpoint.active)
                || !self.still_current(&receipt).await
            {
                return Ok(self.settle(state, &receipt, lookup)?.0);
            }
            return self.hand_over(state, receipt, false).await;
        }
        if receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        if self.inner.clock.now().0 > receipt.hold_deadline.0 {
            return self.transition(
                &receipt.request.delivery_id,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable,
                },
            );
        }
        // The queue stays module-held: the host's native queue admits an item into its inbox
        // at once, and how an inbox item may be withdrawn is not yet decided, so a queued item
        // that later stops being current could not be taken back. It waits here until the
        // turn has ended and the session is reconciled, then passes the currentness check
        // at handoff.
        if receipt.request.class == DeliveryClass::Queue
            && (state.checkpoint.active || !state.checkpoint.reconciled)
        {
            return Ok(receipt);
        }
        if !state.checkpoint.reconciled {
            return Ok(receipt);
        }
        if let Some(held) = self.check_currentness(&receipt).await? {
            return Ok(held);
        }
        let receipt = if receipt.host_metadata.is_none() {
            let metadata = ids::allocate(self.inner.clock.now())?;
            self.ledger()
                .bind_host_metadata(&receipt.request.delivery_id, metadata)?
        } else {
            receipt
        };
        let ids = receipt
            .host_metadata
            .clone()
            .ok_or(RunnerError::InvalidResponse)?;
        if ids.encoding != ENCODING {
            return self.unknown(&receipt);
        }
        // A row already stored under this ID is either this delivery or a collision; neither
        // may be written over, and reading first avoids the empty execution OpenCode 2 starts
        // when an idle session is offered an ID it already holds.
        match self
            .message(&state.checkpoint.handle, &ids.message_id)
            .await
        {
            Ok(Some(row)) => {
                let lookup = if Self::row_matches(&receipt, &state.checkpoint.handle, &row) {
                    Lookup::Landed
                } else {
                    Lookup::Mismatch
                };
                return Ok(self.settle(state, &receipt, Ok(lookup))?.0);
            }
            Ok(None) => {}
            Err(_) => return Ok(receipt),
        }
        // The history request can take seconds. Recheck policy and the hold deadline at
        // the actual handoff, rather than using permission obtained before that request.
        if let Some(held) = self.check_currentness(&receipt).await? {
            return Ok(held);
        }
        self.hand_over(state, receipt, true).await
    }
    /// POST one delivery and read back what the host stored. `fresh` is false when the
    /// delivery was handed over before and is being offered again under the same ID.
    async fn hand_over(
        &self,
        state: &mut Session,
        receipt: Receipt,
        fresh: bool,
    ) -> Result<Receipt, RunnerError> {
        let ids = receipt
            .host_metadata
            .clone()
            .ok_or(RunnerError::InvalidResponse)?;
        if ids.encoding != ENCODING {
            return self.unknown(&receipt);
        }
        let notice = receipt.request.origin == DeliveryOrigin::SystemNotice;
        // Every input wakes the session (`resume: true`). A busy session takes it at its next
        // step; an idle one starts a turn for it. With `resume: false` an input waits in the
        // host inbox, where nothing can withdraw it and nothing guarantees it ever runs.
        let body = json!({
            "id": ids.message_id.0,
            "text": receipt.request.text,
            "delivery": "steer",
            "resume": true,
        });
        let route = if notice { "synthetic" } else { "prompt" };
        if !self
            .inner
            .options
            .admission
            .admitted(&state.checkpoint.handle.native_id)
        {
            return Err(RunnerError::NotAdmitted);
        }
        // Mark HandedToHost before POST: recovery cannot know whether a crash happened
        // before transmission or after persistence, and must read the host instead.
        if fresh {
            self.transition(&receipt.request.delivery_id, ReceiptState::HandedToHost)?;
        }
        let reserved = !state.checkpoint.active;
        if reserved {
            self.reserve_epoch(state);
        }
        let previous_anchor = state.checkpoint.anchor.replace(ids.message_id.0.clone());
        self.save(state)?;
        let reply = self
            .inner
            .http
            .json(
                "POST",
                &format!(
                    "/api/session/{}/{route}",
                    http::segment(&state.checkpoint.handle.native_id.0)
                ),
                Some(body),
                self.inner.options.http_timeout,
            )
            .await;
        let in_flight = self.record(&receipt.request.delivery_id)?;
        match reply.map(|value| value.map(http::data)) {
            Ok(Some(Ok(item)))
                if Self::admitted_matches(&in_flight, &state.checkpoint.handle, &item) => {}
            Ok(Some(Ok(_))) => {
                // The host answered with another input stored under this ID. Nothing of ours
                // was admitted, so the input this turn waits for is still the previous one.
                self.undo_handoff(state, reserved, previous_anchor)?;
                return self.unknown(&in_flight);
            }
            Ok(None) => {
                // 404: the session is gone and admitted nothing.
                self.undo_handoff(state, reserved, previous_anchor)?;
                return self.unknown(&in_flight);
            }
            // A lost reply, a timeout or a body that is not the JSON envelope (an HTML page)
            // cannot confirm admission either way; read the host instead.
            Ok(Some(Err(_))) | Err(_) => {
                state.checkpoint.reconciled = false;
                self.save(state)?;
                return Ok(self.resolve(state, &in_flight).await?.0);
            }
        }
        let lookup = self.lookup(&state.checkpoint.handle, &in_flight).await;
        let lookup = match lookup {
            // The reply already showed these bytes admitted; a failed read leaves the
            // delivery for reconciliation rather than calling it unknown.
            Err(_) => {
                state.checkpoint.reconciled = false;
                self.save(state)?;
                return Ok(in_flight);
            }
            other => other,
        };
        Ok(self.settle(state, &in_flight, lookup)?.0)
    }
    fn undo_handoff(
        &self,
        state: &mut Session,
        reserved: bool,
        previous_anchor: Option<String>,
    ) -> Result<(), RunnerError> {
        if reserved && !state.checkpoint.announced {
            state.checkpoint.active = false;
            state.checkpoint.epoch -= 1;
            state.checkpoint.status = SessionStatus::Idle;
        }
        state.checkpoint.anchor = previous_anchor;
        self.save(state)
    }
    async fn still_current(&self, receipt: &Receipt) -> bool {
        matches!(
            tokio::time::timeout(
                self.inner.options.currentness_timeout,
                self.inner.currentness.still_current(
                    &receipt.request.delivery_id,
                    &receipt.request.session,
                    receipt.request.class,
                ),
            )
            .await,
            Ok(Ok(true))
        )
    }
    async fn check_currentness(&self, receipt: &Receipt) -> Result<Option<Receipt>, RunnerError> {
        let expired = |runner: &Self| runner.inner.clock.now().0 > receipt.hold_deadline.0;
        let not_sent = |reason| {
            self.transition(
                &receipt.request.delivery_id,
                ReceiptState::NotSent { reason },
            )
        };
        if expired(self) {
            return Ok(Some(not_sent(NotSentReason::RecheckUnavailable)?));
        }
        let current = tokio::time::timeout(
            self.inner.options.currentness_timeout,
            self.inner.currentness.still_current(
                &receipt.request.delivery_id,
                &receipt.request.session,
                receipt.request.class,
            ),
        )
        .await;
        match current {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => return Ok(Some(not_sent(NotSentReason::NoLongerCurrent)?)),
            _ => {
                if expired(self) {
                    return Ok(Some(not_sent(NotSentReason::RecheckUnavailable)?));
                }
                return Ok(Some(receipt.clone()));
            }
        }
        if expired(self) {
            return Ok(Some(not_sent(NotSentReason::RecheckUnavailable)?));
        }
        Ok(None)
    }
    /// Open a turn whose id no subscriber has seen yet. The caller saves the checkpoint.
    fn reserve_epoch(&self, state: &mut Session) {
        state.checkpoint.active = true;
        state.checkpoint.announced = false;
        state.checkpoint.epoch += 1;
        state.checkpoint.status = SessionStatus::Busy;
        state.checkpoint.anchor = None;
    }
    fn start_epoch(&self, state: &mut Session) -> Result<(), RunnerError> {
        if !state.checkpoint.active {
            self.reserve_epoch(state);
        }
        if state.checkpoint.announced {
            return self.save(state);
        }
        state.checkpoint.announced = true;
        self.emit(
            state,
            AdapterEventKind::TurnStarted {
                turn_id: self.turn_id(state),
            },
            FactSource::Protocol,
        )
    }
    fn end_epoch(&self, state: &mut Session, outcome: TurnOutcome) -> Result<(), RunnerError> {
        self.start_epoch(state)?;
        state.checkpoint.active = false;
        state.checkpoint.announced = false;
        state.checkpoint.anchor = None;
        self.emit(
            state,
            AdapterEventKind::TurnEnded {
                turn_id: self.turn_id(state),
                outcome,
            },
            FactSource::Protocol,
        )
    }
    fn turn_id(&self, state: &Session) -> TurnId {
        TurnId(format!(
            "{}:{}",
            state.checkpoint.handle.id.0, state.checkpoint.epoch
        ))
    }
}
