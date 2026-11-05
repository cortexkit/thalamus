//! Host control for a person-started Pi. Pi remains the only session-file writer;
//! deliveries share the runner's durable protocol-4 watch snapshot.
use crate::{
    bridge::shim_v4::WatchState,
    management::{OpenModel, SharedLedger},
    runner::{
        host::{Host, HostState, Launch, Launched},
        store::{Store, Tx},
    },
};
use async_trait::async_trait;
use cortexkit_role_llm_runner::errors::ContextCeilingDetail;
use cortexkit_store::SqliteStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use thalamus_harness::{
    contract::{
        DeliverError, DeliveryId, HarnessIdentity, HostHandle, HostId, InterruptError, MessageId,
        NativeSessionId, SessionHandle, SessionId,
    },
    ledger::{
        DeliveryRequest, HostDeliveryMetadata, LedgerError, LedgerRefusal, Receipt, ReceiptState,
    },
    read_surface::{ReadError, Usage},
};

/// The encoding recorded with a Pi landing: the receipt's message id is the id of
/// the Pi session entry that stored the delivery, and there is no part id.
pub const PI_ENTRY_ENCODING: &str = "pi-entry-v1";
/// The member of a Pi compaction entry's `details` that names the marker the runner
/// asked for, so the runner recognises the entry as that marker.
pub const MARKER_DETAIL: &str = "thalamus_marker";

/// Who won a push: the extension's claim, or a withdrawal that removed it first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    Handed,
    Withdrawn,
}
impl Claim {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Handed => "handed",
            Self::Withdrawn => "withdrawn",
        }
    }
}

/// The model and limits reported by the extension when it attaches.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Model {
    #[serde(flatten)]
    pub model: OpenModel,
    pub context_window: u64,
    pub max_output_tokens: Option<u64>,
}

/// Attachment never opens the session file: the runner records it as where the
/// session's entries live and reads them from there when it needs them. Persona
/// selection belongs to the installation's plan source.
#[derive(Clone, Debug, Deserialize)]
pub struct OpenRequest {
    pub session_id: String,
    pub session_file: String,
    pub cwd: String,
    pub pi_version: String,
    pub model: Model,
    /// Whether Pi's loop is idle or running when the extension attaches. Pi has no
    /// status API the module can read, and the extension otherwise reports only when
    /// its loop starts or settles, so without this the state stays unknown until the
    /// first turn, and a send waiting for an idle head never goes out.
    #[serde(default)]
    pub loop_state: Option<LoopState>,
}

/// Pi's loop state as the extension reports it.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LoopState {
    Idle,
    Busy,
}

impl OpenRequest {
    /// The session's model as the owner records it at attach and repeats on every
    /// send, and as the runner freezes it: a send naming any other model is refused.
    pub fn recorded_model(&self) -> Value {
        json!({"provider": self.model.model.provider, "model": self.model.model.id})
    }
}

pub mod core_plan;
pub mod open;

/// Pending controls in the flat watch reply's `pushes` array. Delivery ids are
/// the ledger's ids; interrupt ids are stable, generated control identities.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Push {
    Deliver {
        id: DeliveryId,
        request: Box<DeliveryRequest>,
    },
    Interrupt {
        id: String,
    },
}
impl Push {
    pub fn id(&self) -> &str {
        match self {
            Self::Deliver { id, .. } => &id.0,
            Self::Interrupt { id } => id,
        }
    }
}

struct Attached {
    reference: String,
    session: SessionId,
    model: Model,
    state: HostState,
    usage: Option<Usage>,
    context_tokens: Option<u64>,
}

#[cfg(test)]
type OfferObserver = Arc<dyn Fn(&str) + Send + Sync>;

pub struct PiHeadHost {
    db: Arc<SqliteStore>,
    store: Store,
    ledger: SharedLedger,
    attached: Mutex<BTreeMap<String, Attached>>,
    signals: Mutex<BTreeMap<String, tokio::sync::watch::Sender<u64>>>,
    liveness: std::sync::RwLock<Option<Arc<dyn open::Liveness>>>,
    #[cfg(test)]
    offer_observer: Mutex<Option<OfferObserver>>,
}

fn sql_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn pending(state: &Value) -> rusqlite::Result<Vec<Push>> {
    state.get("pushes").map_or(Ok(Vec::new()), |value| {
        serde_json::from_value(value.clone()).map_err(sql_error)
    })
}

/// A receipt read inside the caller's transaction, so a claim decides on the same
/// snapshot it writes.
fn receipt_state(
    tx: &rusqlite::Transaction<'_>,
    id: &DeliveryId,
) -> rusqlite::Result<Option<ReceiptState>> {
    use rusqlite::OptionalExtension;
    let raw: Option<String> = tx
        .query_row(
            "SELECT receipt FROM harness_delivery WHERE id = ?1",
            [&id.0],
            |row| row.get(0),
        )
        .optional()?;
    raw.map(|raw| serde_json::from_str::<Receipt>(&raw).map(|receipt| receipt.state))
        .transpose()
        .map_err(sql_error)
}

/// A receipt that moved past acceptance was handed to Pi by an earlier claim; any
/// other outcome means the message must not reach Pi.
fn claim_of(state: Option<&ReceiptState>) -> Claim {
    match state {
        Some(ReceiptState::HandedToHost | ReceiptState::Landed { .. }) => Claim::Handed,
        _ => Claim::Withdrawn,
    }
}

fn delivery_error(error: LedgerError) -> DeliverError {
    match error {
        LedgerError::Refused(
            LedgerRefusal::DeliveryIdTextMismatch
            | LedgerRefusal::DeliveryIdMetadataMismatch
            | LedgerRefusal::CallerIdReuse,
        ) => DeliverError::DeliveryIdReuse,
        _ => DeliverError::TransportUnavailable,
    }
}

impl PiHeadHost {
    /// The ledger this host's deliveries are recorded in, shared with the plan tools
    /// that deliver provider notices to the session.
    pub fn ledger(&self) -> SharedLedger {
        self.ledger.clone()
    }

    pub fn new(ledger: SharedLedger) -> Result<Self, crate::Error> {
        let db = ledger.lock().unwrap().agent_data_store().clone();
        Ok(Self {
            store: Store::open(db.clone())?,
            db,
            ledger,
            attached: Mutex::new(BTreeMap::new()),
            signals: Mutex::new(BTreeMap::new()),
            liveness: std::sync::RwLock::new(None),
            #[cfg(test)]
            offer_observer: Mutex::new(None),
        })
    }

    pub fn set_liveness(&self, liveness: Arc<dyn open::Liveness>) {
        *self.liveness.write().unwrap() = Some(liveness);
    }

    /// Replace an attached session's model after the person picks another in Pi,
    /// keeping its state, usage and history.
    pub fn set_model(&self, key: &str, model: Model) -> Result<(), crate::Error> {
        let mut attached = self.attached.lock().unwrap();
        let current = attached.get_mut(key).ok_or("pi_head_detached")?;
        current.model = model;
        Ok(())
    }

    /// Register an already-running Pi. `reference` is the runner session reference,
    /// distinct from its host key. Reattaching keeps every push Pi hasn't confirmed yet
    /// (a delivered message or an interrupt), so the new connection offers it again.
    pub fn attach(
        &self,
        key: &str,
        reference: &str,
        session: SessionId,
        model: Model,
    ) -> Result<(), crate::Error> {
        let mut attached = self.attached.lock().unwrap();
        let record = self.store.snapshot(reference, |tx| tx.session::<Value>())?;
        if record.is_some_and(|record| record["harness"] != "pi") {
            return Err("pi_head_requires_pi_session".into());
        }
        if attached
            .get(key)
            .is_some_and(|current| current.session != session || current.reference != reference)
        {
            return Err("pi_head_session_mismatch".into());
        }
        attached.insert(
            key.into(),
            Attached {
                reference: reference.into(),
                session,
                model,
                state: HostState::Unknown,
                usage: None,
                context_tokens: None,
            },
        );
        Ok(())
    }

    /// Feed extension observations without adding an event route. Context size is
    /// a measured input size, not a token count invented from the model's capacity.
    pub fn report_state(
        &self,
        key: &str,
        session: &SessionId,
        state: HostState,
        usage: Option<Usage>,
        context_tokens: Option<u64>,
    ) -> Result<(), ReadError> {
        let mut attached = self.attached.lock().unwrap();
        let current = attached
            .get_mut(key)
            .filter(|current| &current.session == session)
            .ok_or(ReadError::SessionGone)?;
        current.state = state;
        current.usage = usage;
        current.context_tokens = context_tokens;
        Ok(())
    }

    fn offer(&self, key: &str) {
        #[cfg(test)]
        if let Some(observer) = self.offer_observer.lock().unwrap().as_ref() {
            observer(key);
        }
        if let Some(signal) = self.signals.lock().unwrap().get(key) {
            signal.send_modify(|value| *value = value.wrapping_add(1));
        }
    }

    fn enqueue(&self, key: &str, push: Push) -> Result<(), crate::Error> {
        self.store.write(key, |tx| {
            let (_, mut state) = tx.transport()?;
            let mut pushes = pending(&state)?;
            if !pushes.iter().any(|current| current.id() == push.id()) {
                pushes.push(push);
            }
            state["pushes"] = serde_json::to_value(pushes).map_err(sql_error)?;
            tx.put_transport(&state)?;
            Ok(())
        })?;
        self.offer(key);
        Ok(())
    }

    /// Read the existing watch row. A cursor is not a confirmation: every snapshot
    /// retains every unconfirmed control, once each, even after reconnect.
    pub fn watch_snapshot(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<WatchState, crate::Error> {
        let attached = self.attached.lock().unwrap();
        if !attached
            .get(key)
            .is_some_and(|current| &current.session == session)
        {
            return Err("pi_head_detached".into());
        }
        let reference = &attached.get(key).unwrap().reference;
        self.store.snapshot(reference, |tx| {
            let (seq, state) = tx.transport()?;
            Ok(WatchState {
                seq,
                fields: state
                    .as_object()
                    .cloned()
                    .ok_or(rusqlite::Error::InvalidQuery)?,
            })
        })
    }

    /// Subscribe before reading a snapshot, then combine these commit hints with
    /// the runner's view/tag notifications when serving the shared watch route.
    pub fn watch_changes(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<tokio::sync::watch::Receiver<u64>, crate::Error> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)
            .ok_or("pi_head_detached")?;
        Ok(self
            .signals
            .lock()
            .unwrap()
            .entry(current.reference.clone())
            .or_insert_with(|| tokio::sync::watch::channel(0).0)
            .subscribe())
    }

    /// Remove a confirmed push and hand its delivery receipt to the host in one
    /// transaction. Repeated confirmations are no-ops. Interrupts have no receipt.
    ///
    /// This is the extension's claim before it gives Pi the message, so the answer
    /// says who won: [`Claim::Handed`] when this or an earlier claim took the push,
    /// [`Claim::Withdrawn`] when the push left the row first, for example because
    /// its send was retracted or superseded. Pi must not see a withdrawn message.
    pub fn confirm_push(
        &self,
        key: &str,
        session: &SessionId,
        id: &str,
    ) -> Result<Claim, crate::Error> {
        let attached = self.attached.lock().unwrap();
        if !attached
            .get(key)
            .is_some_and(|current| &current.session == session)
        {
            return Err("pi_head_detached".into());
        }
        let ledger = self.ledger.lock().unwrap();
        let reference = attached.get(key).unwrap().reference.clone();
        // `None`: the push had already left the row before this claim.
        let mut found: Option<Claim> = None;
        let notification = self.db.with_conn_fenced(|tx| {
            let transport = Tx::detached(tx, &reference);
            let (_, mut state) = transport.transport()?;
            let mut pushes = pending(&state)?;
            let Some(index) = pushes.iter().position(|push| push.id() == id) else {
                return Ok(None);
            };
            let notification = match pushes.remove(index) {
                Push::Deliver { id, .. } => {
                    // A push still in the row can outlive its receipt's acceptance, for
                    // example when its hold expired. Only an accepted receipt is handed.
                    match receipt_state(tx, &id)? {
                        Some(ReceiptState::Accepted) => {
                            found = Some(Claim::Handed);
                            Some(
                                ledger
                                    .transition_in_transaction(
                                        tx,
                                        &id,
                                        ReceiptState::HandedToHost,
                                        crate::now(),
                                    )
                                    .map_err(sql_error)?,
                            )
                        }
                        Some(state) => {
                            found = Some(claim_of(Some(&state)));
                            None
                        }
                        None => {
                            found = Some(Claim::Withdrawn);
                            None
                        }
                    }
                }
                Push::Interrupt { .. } => {
                    found = Some(Claim::Handed);
                    None
                }
            };
            state["pushes"] = serde_json::to_value(pushes).map_err(sql_error)?;
            transport.put_transport(&state)?;
            Ok(notification)
        })?;
        // A push already gone repeats a claim that won only if its receipt moved past
        // acceptance. An interrupt has no receipt and nothing to lose.
        let claim = match found {
            Some(claim) => claim,
            None => match ledger.record(&DeliveryId(id.into()))? {
                Some(receipt) => claim_of(Some(&receipt.state)),
                None => Claim::Handed,
            },
        };
        drop(ledger);
        drop(attached);
        if let Some(notification) = notification {
            notification.publish();
        }
        self.offer(&reference);
        Ok(claim)
    }

    /// Record that Pi stored a claimed delivery as entry `entry_id`. The id is bound
    /// and the receipt lands in one transaction, so the runner's reconciliation finds
    /// the stored entry the way it finds a host message it named before writing.
    pub fn land_push(
        &self,
        key: &str,
        session: &SessionId,
        id: &str,
        entry_id: &str,
    ) -> Result<(), crate::Error> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)
            .ok_or("pi_head_detached")?;
        let receipt = self
            .ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))?
            .ok_or("pi_push_unknown")?;
        if receipt.request.session != *session {
            return Err("pi_push_unknown".into());
        }
        self.ledger.lock().unwrap().land_named(
            &DeliveryId(id.into()),
            HostDeliveryMetadata {
                encoding: PI_ENTRY_ENCODING.into(),
                message_id: MessageId(entry_id.into()),
                part_id: String::new(),
            },
            crate::now(),
        )?;
        let reference = current.reference.clone();
        drop(attached);
        self.offer(&reference);
        Ok(())
    }

    fn detach(&self, key: &str, session: &SessionId) {
        let mut attached = self.attached.lock().unwrap();
        if attached
            .get(key)
            .is_some_and(|current| &current.session == session)
        {
            attached.remove(key);
            if let Some(liveness) = self.liveness.read().unwrap().as_ref() {
                liveness.detached(&session.0);
            }
        }
    }
}

#[async_trait]
impl Host for PiHeadHost {
    /// The extension renders each model request from the view's render plan.
    fn renders_compaction(&self) -> bool {
        true
    }

    /// The extension has Pi write the marker as its own compaction entry, which names
    /// the marker in `details.thalamus_marker`.
    fn written_markers(&self, rows: &[Value]) -> Vec<String> {
        rows.iter()
            .filter(|row| row["type"] == "compaction")
            .filter_map(|row| row["details"][MARKER_DETAIL].as_str().map(str::to_owned))
            .collect()
    }

    /// Pi writes only at a turn boundary, so the request waits in the watch state the
    /// extension reads; the extension asks for the marker's text when it writes it.
    async fn place_marker(&self, key: &str, session: &SessionId, id: &str) -> Result<(), String> {
        let reference = {
            let attached = self.attached.lock().unwrap();
            attached
                .get(key)
                .filter(|current| &current.session == session && current.state != HostState::Ended)
                .map(|current| current.reference.clone())
                .ok_or("the session isn't attached")?
        };
        self.store
            .write(&reference, |tx| {
                let (_, mut state) = tx.transport()?;
                state["marker"] = json!(id);
                tx.put_transport(&state)?;
                Ok(())
            })
            .map_err(|error| error.to_string())?;
        self.offer(&reference);
        Ok(())
    }

    /// A Pi head runs as its own Pi process and attaches; the module never starts one.
    /// So a relaunch (after a module restart, or to resume a parked session) succeeds
    /// only while the session's Pi is attached, and resumes that attachment. Without
    /// one it is refused for good (`resume_unsupported`): restart recovery then parks
    /// the session and ends the runs the restart cut off, instead of retrying a launch
    /// that can never happen while every operation on the session waits for it. The
    /// session carries on when its Pi attaches again.
    async fn launch(
        &self,
        key: &str,
        _launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        let attached = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .map(|attached| (attached.session.clone(), attached.model.model.clone()));
        match attached {
            Some((session, model)) => Ok(Launched {
                session: SessionHandle {
                    native_id: NativeSessionId(session.0.clone()),
                    id: session,
                    host: HostHandle {
                        id: HostId("pi-head".into()),
                        harness: HarnessIdentity::Pi,
                    },
                },
                registrations: vec![],
                model: Some(model),
                content: None,
            }),
            None => Err(
                json!({"ok":false,"error":"resume_unsupported","message":"the Pi head is not attached; it resumes when its Pi attaches"}),
            ),
        }
    }

    /// Pi assigns an entry's id only when it appends it, so a steer can't have its ids
    /// reserved: it goes to the extension as a push, like any delivery.
    fn steer_handoff(&self) -> crate::runner::host::SteerHandoff {
        crate::runner::host::SteerHandoff::Delivered
    }

    /// The extension reports a landing once the model step that carried the entry is
    /// under way (`step.included_through_mid`), never on the write alone.
    fn landing_proves_step(&self) -> bool {
        true
    }

    /// Pi is the person's own process and can't be restarted, but the extension can
    /// register tools, choose the offered set and replace the system text at any point.
    fn reinstalls_in_place(&self) -> bool {
        true
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        let attached = self.attached.lock().unwrap();
        if !attached.get(key).is_some_and(|current| {
            current.session == request.session && current.state != HostState::Ended
        }) {
            return Err(DeliverError::SessionGone);
        }
        self.ledger
            .lock()
            .unwrap()
            .accept(request, crate::now())
            .map(|admission| admission.receipt)
            .map_err(delivery_error)
    }

    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        let attached = self.attached.lock().unwrap();
        if !attached.get(key).is_some_and(|current| {
            current.session == request.session && current.state != HostState::Ended
        }) {
            return Err(DeliverError::SessionGone);
        }
        let receipt = self
            .ledger
            .lock()
            .unwrap()
            .accept(request.clone(), crate::now())
            .map_err(delivery_error)?
            .receipt;
        if receipt.state == ReceiptState::Accepted {
            self.enqueue(
                &attached.get(key).unwrap().reference,
                Push::Deliver {
                    id: request.delivery_id.clone(),
                    request: Box::new(request),
                },
            )
            .map_err(|_| DeliverError::TransportUnavailable)?;
        }
        Ok(receipt)
    }

    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let attached = self.attached.lock().unwrap();
        if !attached
            .get(key)
            .is_some_and(|current| &current.session == session && current.state != HostState::Ended)
        {
            return Err(InterruptError::SessionGone);
        }
        self.enqueue(
            &attached.get(key).unwrap().reference,
            Push::Interrupt {
                id: format!("pi-interrupt:{}", uuid::Uuid::new_v4()),
            },
        )
        .map_err(|_| InterruptError::TransportUnavailable)
    }

    async fn message(
        &self,
        _key: &str,
        _session: &SessionId,
        _mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)
            .ok_or(ReadError::SessionGone)?;
        Ok((current.state, current.usage.clone()))
    }

    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        let attached = self.attached.lock().unwrap();
        Ok(attached
            .get(key)
            .filter(|current| &current.session == session && &current.model.model == model)
            .map(|current| {
                (
                    current.model.context_window,
                    current.model.max_output_tokens,
                )
            }))
    }

    async fn context_ceiling(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Option<ContextCeilingDetail> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)?;
        let size = current.context_tokens?;
        (size >= current.model.context_window)
            .then(|| ContextCeilingDetail::new(current.model.context_window, size, "over_window"))
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.detach(key, session);
        Ok(())
    }
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        self.detach(key, session);
        true
    }
}

#[cfg(test)]
mod tests;
