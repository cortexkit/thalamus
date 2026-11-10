//! Host control for a Pi head the module started (`pi_hosted`). Pi remains the only
//! session-file writer. The Pi process is driven over Pi's RPC mode ([`PiRpc`]): whether
//! it runs a turn, stopping a turn, and the model a run uses. Everything about messages
//! goes through the Thalamus extension inside Pi: deliveries share the runner's durable
//! protocol-4 watch snapshot, which the extension reads.
use crate::{
    bridge::shim_v4::WatchState,
    management::{OpenModel, SharedLedger},
    pi_hosted::rpc::{Level, PiRpc, RpcError, THINKING_LEVELS},
    runner::{
        export::ExportFile,
        host::{
            ExportCount, ExportError, Host, HostExport, HostState, Launch, Launched, ModelsUnknown,
        },
        store::{harness_content::ContentLocator, Store, Tx},
    },
};
use async_trait::async_trait;
use cortexkit_store::SqliteStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use thalamus_harness::{
    contract::{
        DeliverError, DeliveryClass, DeliveryId, HarnessIdentity, HostHandle, HostId,
        InterruptError, MessageId, NativeSessionId, SessionHandle, SessionId,
    },
    ledger::{
        DeliveryRequest, HostDeliveryMetadata, LedgerError, LedgerRefusal, NotSentReason, Receipt,
        ReceiptState, RunModel,
    },
    read_surface::{ReadError, Usage},
};

/// The harness name of Pi heads: the host's key in the runner and the harness a Pi head's
/// routes bind with.
pub const HARNESS: &str = "pi";

/// The encoding recorded with a Pi landing: the receipt's message id is the id of
/// the Pi session entry that stored the delivery, and there is no part id.
pub const PI_ENTRY_ENCODING: &str = "pi-entry-v1";
/// The encoding recorded with a delivery Pi never got because Pi refused the model its
/// run names: the message id names that refusal ([`Host::refused_delivery`]), not an
/// entry, and there is no part id.
pub const PI_REFUSED_ENCODING: &str = "pi-model-refused-v1";
/// The member of a Pi compaction entry's `details` that names the marker the runner
/// asked for, so the runner recognises the entry as that marker.
pub const MARKER_DETAIL: &str = "thalamus_marker";

/// The member of a Pi session's watch row naming the deliveries a stop cleared from Pi's
/// queue, newest last, so the extension stops waiting for Pi to store them.
pub const CLEARED: &str = "cleared";
/// How many cleared deliveries the watch row keeps naming.
const CLEARED_KEPT: usize = 32;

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
    /// The token the module gave the Pi it started (`pi_hosted::LAUNCH_ENV`), which ties
    /// this attach to that Pi's RPC pipe. An attach without one, or with one the module
    /// didn't give, is refused: a Pi the module can't control never runs as a head.
    #[serde(default)]
    pub launch: Option<String>,
}

impl OpenRequest {
    /// The model the attach reports Pi running, as the session records it.
    pub fn recorded_model(&self) -> Value {
        json!({"provider": self.model.model.provider, "model": self.model.model.id})
    }
}

pub mod core_plan;
mod export;
pub mod open;

/// Pending deliveries in the flat watch reply's `pushes` array. Delivery ids are the
/// ledger's ids.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Push {
    Deliver {
        id: DeliveryId,
        request: Box<DeliveryRequest>,
    },
    /// A stop the extension applied, written by builds that stopped Pi's turns through
    /// the extension. Pi's turns are now stopped over RPC, so one still in a stored row
    /// is read only to be dropped ([`pending`]).
    Interrupt { id: String },
}
impl Push {
    pub fn id(&self) -> &str {
        match self {
            Self::Deliver { id, .. } => &id.0,
            Self::Interrupt { id } => id,
        }
    }
}

/// How far the extension inside a Pi the module started has got with attaching it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachState {
    Waiting,
    Attached,
    /// The module refused the attach, for this reason.
    Refused(String),
}

/// A Pi the module started, known by the launch token it was given.
struct HostedPi {
    /// The Pi's RPC pipe; none while the module hasn't adopted the Pi's holder yet (the
    /// module just started, or the holder doesn't answer), when an attach is answered
    /// `503 recovering`.
    rpc: Option<Arc<PiRpc>>,
    /// The session file the module started Pi on.
    session_file: PathBuf,
    attach: tokio::sync::watch::Sender<AttachState>,
}

/// The answer to an attach of a held Pi the module hasn't adopted yet: the extension waits
/// and tries again.
pub(crate) const RECOVERING: &str = "recovering";

/// The hash a launch token is known by: lowercase hex SHA-256 of its text. A held Pi's
/// holder record keeps only this, so a module instance that adopts the Pi can check its
/// attach without the token itself ever being written down.
pub fn launch_hash(token: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(token.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

struct Attached {
    reference: String,
    session: SessionId,
    model: Model,
    /// The session's folder, which a model choice is checked in ([`Host::model_route`]).
    cwd: String,
    /// The RPC pipe of the Pi this session runs in, and its launch token, once bound.
    rpc: Option<(String, Arc<PiRpc>)>,
    /// Each delivery handed to the bound Pi and not yet landed.
    handed: BTreeMap<String, Handed>,
    /// Taken by whatever clears the bound Pi's queue after an aborted turn (a stop the
    /// module made, or [`PiHeadHost::after_abort`]), holding how many of that Pi's aborted
    /// turns ([`PiRpc::aborts`]) were dealt with, so each is dealt with once.
    stops: Arc<tokio::sync::Mutex<u64>>,
    /// Run-starting deliveries waiting for Pi to take their run's model, oldest first:
    /// each waits until those before it went out, so runs start in the order sent.
    switching: Vec<String>,
    /// Pi's error for each delivery whose model Pi refused, by the message id recorded on
    /// its receipt ([`PI_REFUSED_ENCODING`]).
    refused: BTreeMap<String, Value>,
}

/// A delivery handed to Pi and not yet landed.
#[derive(Clone, Debug)]
struct Handed {
    /// [`PiRpc::stored`] when it was handed. A stop that leaves that count where it was
    /// means Pi never stored the delivery: it was still in Pi's queue, which the stop
    /// cleared. The extension hands Pi no delivery while another waits to be stored, so
    /// at most one is ever in Pi's hands unstored.
    at: u64,
    /// [`PiRpc::aborts`] when it was handed: one handed once an aborted turn was seen went
    /// to an idle Pi, never into the queue that turn left behind.
    aborts: u64,
    /// For a steer, which alone can wait in Pi's queue, how Pi's queue holds it.
    steer: Option<Queued>,
}

/// How a steer waits in Pi's queue.
#[derive(Clone, Debug)]
enum Queued {
    /// As this user text, which Pi lists when a clear removes it.
    Text(String),
    /// As Pi's own extension message (a template send), which Pi never lists.
    Template,
}

impl Attached {
    fn rpc(&self) -> Option<Arc<PiRpc>> {
        self.rpc.as_ref().map(|(_, rpc)| rpc.clone())
    }

    /// Pi's run state, from its RPC pipe; unknown until a Pi is bound and has said.
    fn state(&self) -> HostState {
        match self.rpc.as_ref().and_then(|(_, rpc)| rpc.busy()) {
            Some(true) => HostState::Busy,
            Some(false) => HostState::Idle,
            None => HostState::Unknown,
        }
    }
}

/// Where a run-starting delivery stands with its run's model.
enum ModelStep {
    /// Pi runs the model: the delivery goes out.
    Ready,
    /// Pi can't switch now: the delivery waits in the ledger, and the runner offers it
    /// again once Pi is idle.
    Wait,
    /// Pi refused the model: its run ends with Pi's error, and nothing goes out.
    Refused(Box<Receipt>),
}

type StateListener = Arc<dyn Fn(&str) + Send + Sync>;

#[cfg(test)]
type OfferObserver = Arc<dyn Fn(&str) + Send + Sync>;

pub struct PiHeadHost {
    db: Arc<SqliteStore>,
    store: Store,
    ledger: SharedLedger,
    attached: Mutex<BTreeMap<String, Attached>>,
    /// The Pis the module started, by launch token, until each is stopped or gone.
    hosted: Mutex<BTreeMap<String, HostedPi>>,
    signals: Mutex<BTreeMap<String, tokio::sync::watch::Sender<u64>>>,
    liveness: std::sync::RwLock<Option<Arc<dyn open::Liveness>>>,
    /// Told the runner session reference whose Pi changed state, so the runner looks
    /// again: a run starts, ends or is cancelled from what it sees.
    listener: std::sync::RwLock<Option<StateListener>>,
    /// The models the Pi of a head in each folder last listed, by folder: a send's model
    /// is checked against them while that Pi is starting again.
    models: Arc<Mutex<BTreeMap<String, Vec<Value>>>>,
    #[cfg(test)]
    offer_observer: Mutex<Option<OfferObserver>>,
    /// While set, the extension's claims of pushed deliveries wait at the module until
    /// this gate is closed ([`Self::hold_claims_for_test`]).
    #[cfg(test)]
    claim_hold: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

fn sql_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn pending(state: &Value) -> rusqlite::Result<Vec<Push>> {
    let pushes: Vec<Push> = state.get("pushes").map_or(Ok(Vec::new()), |value| {
        serde_json::from_value(value.clone()).map_err(sql_error)
    })?;
    // A stop an older build left for the extension: the Pi it was for has stopped since.
    Ok(pushes
        .into_iter()
        .filter(|push| matches!(push, Push::Deliver { .. }))
        .collect())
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
            hosted: Mutex::new(BTreeMap::new()),
            signals: Mutex::new(BTreeMap::new()),
            liveness: std::sync::RwLock::new(None),
            listener: std::sync::RwLock::new(None),
            models: Arc::new(Mutex::new(BTreeMap::new())),
            #[cfg(test)]
            offer_observer: Mutex::new(None),
            #[cfg(test)]
            claim_hold: Mutex::new(None),
        })
    }

    /// Hold every claim of a pushed delivery that arrives from now on at the module,
    /// unanswered and unrecorded, until the returned gate is closed: the extension then
    /// can't hand the delivery to Pi meanwhile.
    #[cfg(test)]
    pub(crate) fn hold_claims_for_test(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *self.claim_hold.lock().unwrap() = Some(gate.clone());
        gate
    }

    /// Wait while a test holds claims ([`Self::hold_claims_for_test`]).
    #[cfg(test)]
    pub(crate) async fn claim_held_for_test(&self) {
        let gate = self.claim_hold.lock().unwrap().clone();
        if let Some(gate) = gate {
            // A closed gate lets every claim through.
            let _ = gate.acquire().await;
        }
    }

    pub fn set_liveness(&self, liveness: Arc<dyn open::Liveness>) {
        *self.liveness.write().unwrap() = Some(liveness);
    }

    /// Who hears that a session's Pi changed state: given the runner session reference.
    pub fn set_state_listener(&self, listener: StateListener) {
        *self.listener.write().unwrap() = Some(listener);
    }

    fn state_changed(&self, reference: &str) {
        let listener = self.listener.read().unwrap().clone();
        if let Some(listener) = listener {
            listener(reference);
        }
    }

    /// Register an attached Pi's session. `reference` is the runner session reference,
    /// distinct from its host key. Reattaching keeps every push Pi hasn't confirmed yet,
    /// so the new connection offers it again, and keeps the session's Pi and what was
    /// handed to it.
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
        if let Some(current) = attached.get_mut(key) {
            if current.session != session || current.reference != reference {
                return Err("pi_head_session_mismatch".into());
            }
            current.model = model;
            return Ok(());
        }
        attached.insert(
            key.into(),
            Attached {
                reference: reference.into(),
                session,
                model,
                cwd: String::new(),
                rpc: None,
                handed: BTreeMap::new(),
                stops: Arc::default(),
                switching: Vec::new(),
                refused: BTreeMap::new(),
            },
        );
        Ok(())
    }

    /// A Pi the module started on `session_file`, given launch token `token`: its
    /// extension's attach is tied to `rpc` by the token. The answer follows the attach.
    pub fn host_pi(
        &self,
        token: &str,
        session_file: PathBuf,
        rpc: Arc<PiRpc>,
    ) -> tokio::sync::watch::Receiver<AttachState> {
        self.host_pi_hashed(&launch_hash(token), session_file, rpc)
    }

    /// As [`Self::host_pi`], for the Pi whose launch token hashes to `hash`
    /// ([`launch_hash`]): a held Pi a module instance adopted, which knows only the hash
    /// its holder's record keeps.
    pub fn host_pi_hashed(
        &self,
        hash: &str,
        session_file: PathBuf,
        rpc: Arc<PiRpc>,
    ) -> tokio::sync::watch::Receiver<AttachState> {
        let (attach, state) = tokio::sync::watch::channel(AttachState::Waiting);
        self.hosted.lock().unwrap().insert(
            hash.to_owned(),
            HostedPi {
                rpc: Some(rpc),
                session_file,
                attach,
            },
        );
        state
    }

    /// The RPC pipe of every Pi this host drives, attached or not: a test reaches a Pi
    /// whose attach was refused through it.
    #[cfg(test)]
    pub(crate) fn hosted_pipes_for_test(&self) -> Vec<Arc<PiRpc>> {
        self.hosted
            .lock()
            .unwrap()
            .values()
            .filter_map(|pi| pi.rpc.clone())
            .collect()
    }

    /// A held Pi this module instance hasn't adopted yet, on `session_file`, whose launch
    /// token hashes to `hash`: its attach is answered `503 recovering`, which its extension
    /// waits through, until [`Self::host_pi_hashed`] adopts it or [`Self::release_pi_hashed`]
    /// lets it go.
    pub fn recovering_pi(&self, hash: &str, session_file: PathBuf) {
        let (attach, _) = tokio::sync::watch::channel(AttachState::Waiting);
        self.hosted.lock().unwrap().insert(
            hash.to_owned(),
            HostedPi {
                rpc: None,
                session_file,
                attach,
            },
        );
    }

    /// Where each hosted Pi's attach stands, for a test.
    #[cfg(test)]
    pub(crate) fn attach_states(&self) -> Vec<AttachState> {
        self.hosted
            .lock()
            .unwrap()
            .values()
            .map(|pi| pi.attach.borrow().clone())
            .collect()
    }

    /// Whether Pi session `session` is attached and bound to the Pi whose launch token
    /// hashes to `hash`.
    pub(crate) fn bound_to(&self, session: &str, hash: &str) -> bool {
        self.attached.lock().unwrap().values().any(|current| {
            current.session.0 == session
                && current.rpc.as_ref().is_some_and(|(bound, _)| bound == hash)
        })
    }

    /// Whether Pi session `session` is the one in the session file of the Pi, adopted by
    /// this instance, whose launch token hashes to `hash`: what that Pi may speak for before
    /// its session is attached again.
    pub(crate) fn holds_session(&self, hash: &str, session: &str) -> bool {
        let file = {
            let hosted = self.hosted.lock().unwrap();
            match hosted.get(hash) {
                Some(pi) if pi.rpc.is_some() => pi.session_file.clone(),
                _ => return false,
            }
        };
        thalamus_harness_pi::session_file::read_header(&file)
            .is_some_and(|header| header["id"].as_str() == Some(session))
    }

    /// Whether the Pi whose launch token hashes to `hash` is a held Pi this module instance
    /// knows from its holder's record but hasn't adopted yet ([`Self::recovering_pi`]).
    pub(crate) fn held_unadopted(&self, hash: &str) -> bool {
        self.hosted
            .lock()
            .unwrap()
            .get(hash)
            .is_some_and(|pi| pi.rpc.is_none())
    }

    /// The Pi started with `token` is stopping or gone: its session's state is unknown
    /// until a Pi attaches it again, and what was handed to it and never landed has an
    /// unknown outcome ([`Self::abandon_handed`]).
    pub fn release_pi(&self, token: &str) {
        self.release_pi_hashed(&launch_hash(token));
    }

    /// As [`Self::release_pi`], for the Pi whose launch token hashes to `hash`.
    pub fn release_pi_hashed(&self, token: &str) {
        self.unbind_pi_hashed(token, true);
    }

    /// This module instance lets go of the Pi whose launch token hashes to `token`, which
    /// runs on under its holder for the next instance to adopt: its session is unbound as
    /// [`Self::release_pi_hashed`] unbinds it, but what was handed to it stays handed. That
    /// Pi may still store it, and its extension reports the landing to the next instance.
    pub fn let_go_pi_hashed(&self, token: &str) {
        self.unbind_pi_hashed(token, false);
    }

    /// Unbind the Pi whose launch token hashes to `token`; with `abandon`, what was handed
    /// to it and never landed gets an unknown outcome.
    fn unbind_pi_hashed(&self, token: &str, abandon: bool) {
        self.hosted.lock().unwrap().remove(token);
        let released: Vec<(String, BTreeMap<String, Handed>)> = {
            let mut attached = self.attached.lock().unwrap();
            attached
                .values_mut()
                .filter(|current| {
                    current
                        .rpc
                        .as_ref()
                        .is_some_and(|(bound, _)| bound == token)
                })
                .map(|current| {
                    current.rpc = None;
                    current.stops = Arc::default();
                    (
                        current.reference.clone(),
                        std::mem::take(&mut current.handed),
                    )
                })
                .collect()
        };
        for (reference, handed) in released {
            if abandon {
                self.abandon_handed(&reference, handed);
            }
            self.state_changed(&reference);
        }
    }

    /// Deliveries handed to a Pi that is gone or replaced, and never landed: the Pi next
    /// bound never heard of them, so no landing for one can come, and whether the old
    /// one stored it before it went can't be told. Each is recorded with an unknown
    /// outcome, so the runner settles its run and no longer waits for its message.
    fn abandon_handed(&self, reference: &str, handed: BTreeMap<String, Handed>) {
        if handed.is_empty() {
            return;
        }
        let mut ledger = self.ledger.lock().unwrap();
        for id in handed.keys() {
            match ledger.transition(
                &DeliveryId(id.clone()),
                ReceiptState::OutcomeUnknown,
                crate::now(),
            ) {
                Ok(_) => {
                    tracing::info!(target: "pi_head", session = %reference, delivery = %id, "a delivery handed to a Pi that is gone never landed; its outcome is unknown")
                }
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, delivery = %id, %error, "a delivery handed to a Pi that is gone could not be recorded with an unknown outcome")
                }
            }
        }
    }

    /// Whether `token` names a Pi the module started on `session_file`, compared by the
    /// token's hash. A refusal reason otherwise, or [`RECOVERING`] for a held Pi the module
    /// hasn't adopted yet.
    pub(crate) fn check_launch(&self, token: &str, session_file: &str) -> Result<(), &'static str> {
        let hosted = self.hosted.lock().unwrap();
        let pi = hosted
            .get(&launch_hash(token))
            .ok_or("pi_head_not_hosted")?;
        if pi.rpc.is_none() {
            return Err(RECOVERING);
        }
        // Tests that let Pi make a new session file can't name it before Pi starts.
        #[cfg(test)]
        if pi.session_file.as_os_str().is_empty() {
            return Ok(());
        }
        let named = Path::new(session_file);
        if pi.session_file == named
            || std::fs::canonicalize(named).is_ok_and(|named| named == pi.session_file)
        {
            Ok(())
        } else {
            Err("pi_head_session_mismatch")
        }
    }

    /// The module refused the attach of the Pi started with `token`: its supervisor
    /// stops it.
    pub(crate) fn refuse_launch(&self, token: &str, reason: &str) {
        if let Some(pi) = self.hosted.lock().unwrap().get(&launch_hash(token)) {
            pi.attach
                .send_replace(AttachState::Refused(reason.to_owned()));
        }
    }

    /// An attach that names no launch token, from an extension that doesn't know about
    /// them: every Pi the module started on `session_file` is refused, so it stops at
    /// once rather than when its attach deadline passes.
    pub(crate) fn refuse_unnamed_launch(&self, session_file: &str, reason: &str) {
        let named = Path::new(session_file);
        let canonical = std::fs::canonicalize(named).ok();
        for pi in self.hosted.lock().unwrap().values() {
            if pi.session_file == named || canonical.as_ref() == Some(&pi.session_file) {
                pi.attach
                    .send_replace(AttachState::Refused(reason.to_owned()));
            }
        }
    }

    /// Tie the attached session `key` to the Pi started with `token`: its run state now
    /// comes from that Pi's RPC pipe, starting with `get_state`, and its supervisor
    /// learns it attached. Each turn that Pi ends aborted has its queue looked at
    /// ([`Self::after_abort`]).
    pub(crate) fn bind_launch(
        self: &Arc<Self>,
        token: &str,
        key: &str,
        session: &SessionId,
        cwd: &str,
    ) -> Result<(), crate::Error> {
        let token = launch_hash(token);
        let token = token.as_str();
        let (rpc, attach) = {
            let hosted = self.hosted.lock().unwrap();
            let pi = hosted.get(token).ok_or("pi_head_not_hosted")?;
            (pi.rpc.clone().ok_or(RECOVERING)?, pi.attach.clone())
        };
        let (reference, abandoned) = {
            let mut attached = self.attached.lock().unwrap();
            let current = attached
                .get_mut(key)
                .filter(|current| &current.session == session)
                .ok_or("pi_head_detached")?;
            let same = current
                .rpc
                .as_ref()
                .is_some_and(|(bound, _)| bound == token);
            let mut abandoned = BTreeMap::new();
            if !same {
                // What was handed to another Pi can't be judged by this one's counts.
                abandoned = std::mem::take(&mut current.handed);
                current.stops = Arc::default();
            }
            current.rpc = Some((token.to_owned(), rpc.clone()));
            current.cwd = cwd.to_owned();
            (current.reference.clone(), abandoned)
        };
        self.abandon_handed(&reference, abandoned);
        let listener = self.listener.read().unwrap().clone();
        let changed = reference.clone();
        let (host, pipe, bound) = (Arc::downgrade(self), Arc::downgrade(&rpc), key.to_owned());
        let seen = std::sync::atomic::AtomicU64::new(rpc.aborts());
        rpc.on_change(Arc::new(move || {
            if let Some(listener) = &listener {
                listener(&changed);
            }
            // Runs on the task reading Pi's stdout, so what an aborted turn needs, which
            // waits on Pi, runs on its own task.
            let Some(pipe) = pipe.upgrade() else {
                return;
            };
            let aborts = pipe.aborts();
            if seen.swap(aborts, std::sync::atomic::Ordering::SeqCst) == aborts {
                return;
            }
            if let Some(host) = host.upgrade() {
                let key = bound.clone();
                tokio::spawn(async move { host.after_abort(&key, &pipe).await });
            }
        }));
        attach.send_replace(AttachState::Attached);
        // Pi reads its stdin only once its extensions have started, and the attach is
        // part of that start, so the answers are awaited apart from the attach. The
        // state comes in order with Pi's events and sets the run state the runner reads;
        // the models are what a send's model is checked against.
        let (models, folder) = (self.models.clone(), cwd.to_owned());
        tokio::spawn(async move {
            if let Err(error) = rpc.get_state().await {
                tracing::warn!(target: "pi_head", session = %reference, %error, "the attached Pi head's state could not be read");
            }
            match rpc.available_models().await {
                Ok(listed) => {
                    models.lock().unwrap().insert(folder, listed);
                }
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, %error, "the attached Pi head's models could not be read");
                }
            }
        });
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

    /// Put `push` in the session `key`'s watch row, where the extension finds it. A
    /// delivery goes in only while its receipt is still accepted, read in the transaction
    /// that writes the row. A claim takes its push out of the row and moves the receipt
    /// past accepted in one transaction ([`Self::confirm_push`]), while [`Host::deliver`]
    /// reads the receipt when it accepts the delivery and pushes later, after Pi's model
    /// switch when one is needed. Two offers of one delivery (a send's own, and the
    /// runner's once Pi is idle) can both read it as accepted. Without the check here,
    /// the later push, written after the extension claimed the first, would put the
    /// claimed delivery back in the row, and an extension that starts again (after a
    /// restart or a move) would hand Pi that message a second time.
    fn enqueue(&self, key: &str, push: Push) -> Result<(), crate::Error> {
        self.db.with_conn_fenced(|tx| {
            let transport = Tx::detached(tx, key);
            let (_, mut state) = transport.transport()?;
            let mut pushes = pending(&state)?;
            let offered = match &push {
                Push::Deliver { id, .. } => receipt_state(tx, id)? == Some(ReceiptState::Accepted),
                Push::Interrupt { .. } => true,
            };
            if offered && !pushes.iter().any(|current| current.id() == push.id()) {
                pushes.push(push);
            }
            state["pushes"] = serde_json::to_value(pushes).map_err(sql_error)?;
            transport.put_transport(&state)?;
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
    /// transaction. Repeated confirmations are no-ops.
    ///
    /// This is the extension's claim before it gives Pi the message, so the answer
    /// says who won: [`Claim::Handed`] when this or an earlier claim took the push,
    /// [`Claim::Withdrawn`] when the push left the row first, for example because
    /// its send was retracted or superseded, or when its delivery already landed (a
    /// stale push, which leaves the row). Pi must not see a withdrawn message.
    pub fn confirm_push(
        &self,
        key: &str,
        session: &SessionId,
        id: &str,
    ) -> Result<Claim, crate::Error> {
        let mut attached = self.attached.lock().unwrap();
        let Some(current) = attached
            .get_mut(key)
            .filter(|current| &current.session == session)
        else {
            return Err("pi_head_detached".into());
        };
        // How many messages Pi had stored before it got this one: a stop that leaves
        // the count here means this one never left Pi's queue.
        let stored = current
            .rpc
            .as_ref()
            .map(|(_, rpc)| (rpc.stored(), rpc.aborts()));
        let ledger = self.ledger.lock().unwrap();
        let reference = current.reference.clone();
        // `None`: the push had already left the row before this claim.
        let mut found: Option<Claim> = None;
        // How a steer handed now would wait in Pi's queue.
        let mut queued: Option<Queued> = None;
        // Whether the push was stale: its delivery had already landed.
        let mut stale = false;
        let notification = self.db.with_conn_fenced(|tx| {
            let transport = Tx::detached(tx, &reference);
            let (_, mut state) = transport.transport()?;
            let mut pushes = pending(&state)?;
            let Some(index) = pushes.iter().position(|push| push.id() == id) else {
                return Ok(None);
            };
            let notification = match pushes.remove(index) {
                Push::Deliver { id, request } => {
                    queued =
                        (request.class == DeliveryClass::Steer).then(|| match request.template {
                            Some(_) => Queued::Template,
                            None => Queued::Text(request.text.clone()),
                        });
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
                        // A landed receipt says Pi stored the message, so a push for it
                        // still in the row is stale: it was put back after its claim, or
                        // left by an older build. The receipt is the authority: the push
                        // leaves the row and Pi never gets the message again.
                        Some(ReceiptState::Landed { .. }) => {
                            stale = true;
                            found = Some(Claim::Withdrawn);
                            None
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
                // `pending` reads deliveries only.
                Push::Interrupt { .. } => None,
            };
            state["pushes"] = serde_json::to_value(pushes).map_err(sql_error)?;
            transport.put_transport(&state)?;
            Ok(notification)
        })?;
        // A push already gone repeats a claim that won only if its receipt moved past
        // acceptance; one with no receipt at all was never a delivery Pi may see.
        let claim = match found {
            Some(claim) => claim,
            None => match ledger.record(&DeliveryId(id.into()))? {
                Some(receipt) => claim_of(Some(&receipt.state)),
                None => Claim::Withdrawn,
            },
        };
        drop(ledger);
        if stale {
            tracing::info!(target: "pi_head", session = %reference, delivery = %id,
                "a push for a delivery that already landed was still offered; it is withdrawn, not handed to Pi again");
        }
        if let (Some((at, aborts)), Some(_)) = (stored, &notification) {
            current.handed.insert(
                id.to_owned(),
                Handed {
                    at,
                    aborts,
                    steer: queued,
                },
            );
        }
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
        let mut attached = self.attached.lock().unwrap();
        let current = attached
            .get_mut(key)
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
        current.handed.remove(id);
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

    /// The attached session `key`'s runner reference and Pi, when it is `session`.
    fn bound(&self, key: &str, session: &SessionId) -> Option<(String, Option<Arc<PiRpc>>)> {
        let attached = self.attached.lock().unwrap();
        attached
            .get(key)
            .filter(|current| &current.session == session)
            .map(|current| (current.reference.clone(), current.rpc()))
    }

    /// The deliveries of attached session `key` handed to Pi and not yet landed.
    fn handed_now(&self, key: &str) -> std::collections::BTreeSet<String> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .map(|current| current.handed.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// After a stop: each delivery handed to Pi that Pi never stored was still in its
    /// queue, which the stop cleared, so it is recorded as not delivered. One Pi stored
    /// stays handed: it lands with the next model step that carries it. `before` holds
    /// the deliveries handed when Pi answered the clear, the only ones the queue it
    /// cleared can have held; one handed later, for example to a Pi that had settled
    /// while the answer to `abort` was still on its way, is one Pi runs.
    fn record_cleared(&self, key: &str, rpc: &PiRpc, before: &std::collections::BTreeSet<String>) {
        let stored = rpc.stored();
        let (cleared, reference) = {
            let mut attached = self.attached.lock().unwrap();
            let Some(current) = attached.get_mut(key) else {
                return;
            };
            let cleared: Vec<String> = current
                .handed
                .iter()
                .filter(|(id, handed)| before.contains(*id) && handed.at == stored)
                .map(|(id, _)| id.clone())
                .collect();
            for id in &cleared {
                current.handed.remove(id);
            }
            (cleared, current.reference.clone())
        };
        self.withdraw_cleared(&reference, &cleared);
    }

    /// Records each of `cleared`, deliveries handed to Pi that a clear removed from Pi's
    /// queue, as not delivered, and names them to the extension.
    fn withdraw_cleared(&self, reference: &str, cleared: &[String]) {
        if cleared.is_empty() {
            return;
        }
        let mut ledger = self.ledger.lock().unwrap();
        for id in cleared {
            let withdrawn = ledger.transition(
                &DeliveryId(id.clone()),
                ReceiptState::NotSent {
                    reason: NotSentReason::WithdrawnByInterrupt,
                },
                crate::now(),
            );
            match withdrawn {
                Ok(_) => {
                    tracing::info!(target: "pi_head", session = %reference, delivery = %id, "a stop cleared a delivery from Pi's queue; it is recorded as not delivered")
                }
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, delivery = %id, %error, "a delivery the stop cleared could not be recorded as not delivered")
                }
            }
        }
        drop(ledger);
        // The extension still holds each one as handed and not yet stored, and hands Pi
        // nothing more until it is stored, so the watch row names the cleared ones.
        let named = self.store.write(reference, |tx| {
            let (_, mut state) = tx.transport()?;
            let mut named: Vec<Value> = state[CLEARED].as_array().cloned().unwrap_or_default();
            named.extend(cleared.iter().map(|id| json!(id)));
            let excess = named.len().saturating_sub(CLEARED_KEPT);
            named.drain(..excess);
            state[CLEARED] = Value::Array(named);
            tx.put_transport(&state)?;
            Ok(())
        });
        if let Err(error) = named {
            tracing::warn!(target: "pi_head", session = %reference, %error, "the deliveries a stop cleared could not be named to the extension");
        }
        self.offer(reference);
        self.state_changed(reference);
    }

    /// The lock taken by whatever clears the queue of `rpc`, the Pi session `key` is
    /// bound to, after an aborted turn; `None` once the session is bound to no Pi or
    /// another.
    fn stops_of(&self, key: &str, rpc: &Arc<PiRpc>) -> Option<Arc<tokio::sync::Mutex<u64>>> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .filter(|current| current.rpc().is_some_and(|bound| Arc::ptr_eq(&bound, rpc)))
            .map(|current| current.stops.clone())
    }

    /// Pi ended a turn aborted, an abort the module may not have made: the extension
    /// aborts a turn whose model step it refuses. Pi keeps its queue through an abort, so
    /// a steer handed for that turn and still queued would run only with some later run,
    /// and the extension hands Pi nothing more while it waits for that steer to be stored.
    /// So the queue is looked at ([`Self::clear_after_abort`]), once for each aborted
    /// turn: a stop the module made does it itself.
    async fn after_abort(&self, key: &str, rpc: &Arc<PiRpc>) {
        let Some(stops) = self.stops_of(key, rpc) else {
            return;
        };
        let mut handled = stops.lock().await;
        let aborts = rpc.aborts();
        if aborts <= *handled {
            return;
        }
        *handled = aborts;
        self.clear_after_abort(key, rpc, aborts).await;
    }

    /// After Pi's `aborts`th aborted turn: clears Pi's queue when a steer handed for that
    /// turn may still wait in it, and records each one the clear removed as not
    /// delivered, naming it to the extension.
    ///
    /// Only a steer Pi never stored can wait in Pi's queue, and only one handed before
    /// that aborted turn was seen: one handed later went to an idle Pi, which runs or
    /// stores it at once. A user steer must be among the texts Pi lists as removed: one
    /// Pi doesn't list hadn't reached the queue yet (its input hooks were still running),
    /// and it starts a run of its own. A template steer Pi queues as its own message,
    /// which it never lists; one it gets while idle it stores at once, so one Pi never
    /// stored was in the queue.
    async fn clear_after_abort(&self, key: &str, rpc: &Arc<PiRpc>, aborts: u64) {
        let waiting = |handed: &Handed, stored: u64| {
            handed.steer.is_some() && handed.at == stored && handed.aborts < aborts
        };
        let candidates = self.stops_of(key, rpc).is_some()
            && self
                .attached
                .lock()
                .unwrap()
                .get(key)
                .is_some_and(|current| {
                    let stored = rpc.stored();
                    current
                        .handed
                        .values()
                        .any(|handed| waiting(handed, stored))
                });
        if !candidates {
            return;
        }
        let mut listed = match rpc.clear_queue().await {
            Ok(listed) => listed,
            Err(error) => {
                tracing::warn!(target: "pi_head", %error, "Pi's queue could not be cleared after an aborted turn");
                return;
            }
        };
        let stored = rpc.stored();
        let (cleared, reference) = {
            let mut attached = self.attached.lock().unwrap();
            let Some(current) = attached
                .get_mut(key)
                .filter(|current| current.rpc().is_some_and(|bound| Arc::ptr_eq(&bound, rpc)))
            else {
                return;
            };
            let cleared: Vec<String> = current
                .handed
                .iter()
                .filter(|(_, handed)| waiting(handed, stored))
                .filter(|(_, handed)| match (&handed.steer, &mut listed) {
                    (Some(Queued::Template), _) => true,
                    // Pi's answer was too long to read: it listed a long message, and
                    // the steer waiting is the one the extension handed.
                    (Some(Queued::Text(_)), None) => true,
                    (Some(Queued::Text(text)), Some(listed)) => {
                        match listed.iter().position(|removed| removed == text) {
                            Some(index) => {
                                listed.remove(index);
                                true
                            }
                            None => false,
                        }
                    }
                    (None, _) => false,
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in &cleared {
                current.handed.remove(id);
            }
            (cleared, current.reference.clone())
        };
        if !cleared.is_empty() {
            tracing::info!(target: "pi_head", session = %reference, cleared = cleared.len(), "Pi's queue was cleared after an aborted turn");
        }
        self.withdraw_cleared(&reference, &cleared);
    }

    /// Whether Pi can take another model now: idle, with no delivery waiting for the
    /// extension and none handed to Pi and not stored yet. Pi switches the model of a
    /// turn already running, so a switch at any other time would change a turn that
    /// isn't this delivery's.
    fn quiet(&self, key: &str, reference: &str, rpc: &PiRpc) -> Result<bool, DeliverError> {
        if rpc.busy() != Some(false) {
            return Ok(false);
        }
        let stored = rpc.stored();
        if self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|current| current.handed.values().any(|handed| handed.at == stored))
        {
            return Ok(false);
        }
        let waiting = self
            .store
            .snapshot(reference, |tx| {
                let (_, state) = tx.transport()?;
                pending(&state)
            })
            .map_err(|_| DeliverError::TransportUnavailable)?;
        Ok(waiting.is_empty())
    }

    /// Before a run-starting delivery goes out, have Pi run the model its run was
    /// started under, at its variant's thinking level, or for a run with no variant at
    /// the level a fresh session would start the model at ([`PiRpc::reset_level`]): Pi
    /// starts at whatever level its session last ran, and a model switch keeps the
    /// level, so the module sets the level whenever Pi isn't known to run it. A variant Pi
    /// would run at another level, because the model doesn't support it, refuses the run
    /// before its delivery reaches Pi. Deliveries switch in the order they arrive.
    async fn run_model(
        &self,
        key: &str,
        reference: &str,
        request: &DeliveryRequest,
        model: &RunModel,
    ) -> Result<ModelStep, DeliverError> {
        let id = request.delivery_id.0.clone();
        let rpc = {
            let mut attached = self.attached.lock().unwrap();
            let current = attached.get_mut(key).ok_or(DeliverError::SessionGone)?;
            let ledger = self.ledger.lock().unwrap();
            // A waiting delivery the runner withdrew meanwhile holds nothing up.
            current.switching.retain(|waiting| {
                *waiting == id
                    || ledger
                        .record(&DeliveryId(waiting.clone()))
                        .ok()
                        .flatten()
                        .is_some_and(|receipt| receipt.state == ReceiptState::Accepted)
            });
            if !current.switching.contains(&id) {
                current.switching.push(id.clone());
            }
            if current.switching[0] != id {
                return Ok(ModelStep::Wait);
            }
            current.rpc().ok_or(DeliverError::TransportUnavailable)?
        };
        // Right after an attach, Pi may not have answered `get_state` yet; its model is
        // read first, so a run whose model Pi already runs needs no switch.
        if rpc.model().is_none() {
            rpc.get_state()
                .await
                .map_err(|_| DeliverError::TransportUnavailable)?;
        }
        let level = model.variant.as_deref();
        let switch = rpc.model() != Some((model.provider.clone(), model.model.clone()));
        let ready = !switch
            && match (level, rpc.level()) {
                (None, Level::Default) => true,
                (Some(wanted), Level::Set(running)) => running == wanted,
                _ => false,
            };
        if !ready {
            if let Some(level) = level.filter(|level| !THINKING_LEVELS.contains(level)) {
                let error = format!(
                    "{level} isn't one of Pi's thinking levels ({})",
                    THINKING_LEVELS.join(", ")
                );
                return self.refuse_model(key, reference, request, error);
            }
            if !self.quiet(key, reference, &rpc)? {
                return Ok(ModelStep::Wait);
            }
            let applied = match level {
                None => rpc.reset_level(&model.provider, &model.model, switch).await,
                Some(level) => {
                    let mut applied = Ok(());
                    if switch {
                        applied = rpc.set_model(&model.provider, &model.model).await;
                    }
                    match applied {
                        Ok(()) => match rpc.set_thinking_level(level).await {
                            Ok(Some(running)) if running != level => {
                                let error = format!(
                                    "Pi runs {}/{} at thinking level {running}, not {level}: the model doesn't support {level}",
                                    model.provider, model.model
                                );
                                return self.refuse_model(key, reference, request, error);
                            }
                            Ok(_) => Ok(()),
                            Err(error) => Err(error),
                        },
                        Err(error) => Err(error),
                    }
                }
            };
            match applied {
                Ok(()) => {
                    tracing::info!(target: "pi_head", session = %reference, provider = %model.provider, model = %model.model, variant = ?model.variant, "Pi runs the model of the run its next delivery starts")
                }
                Err(RpcError::Refused(error)) => {
                    return self.refuse_model(key, reference, request, error)
                }
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, %error, "Pi could not be asked to run a delivery's model; the runner offers it again");
                    return Err(DeliverError::TransportUnavailable);
                }
            }
        }
        self.done_switching(key, &id);
        Ok(ModelStep::Ready)
    }

    fn done_switching(&self, key: &str, id: &str) {
        if let Some(current) = self.attached.lock().unwrap().get_mut(key) {
            current.switching.retain(|waiting| waiting != id);
        }
    }

    /// Pi refused the model a delivery's run names: the delivery never reaches Pi, and
    /// its run ends with Pi's error ([`Host::refused_delivery`]) before any model call.
    /// The receipt is handed over under a message id naming the refusal, which is how
    /// the runner asks for it.
    fn refuse_model(
        &self,
        key: &str,
        reference: &str,
        request: &DeliveryRequest,
        error: String,
    ) -> Result<ModelStep, DeliverError> {
        tracing::warn!(target: "pi_head", session = %reference, delivery = %request.delivery_id.0, %error, "Pi refused the model of a run; the run ends with Pi's error");
        self.done_switching(key, &request.delivery_id.0);
        let message = format!("pi-model-refused:{}", uuid::Uuid::new_v4());
        let receipt = {
            let mut ledger = self.ledger.lock().unwrap();
            ledger
                .bind_host_metadata(
                    &request.delivery_id,
                    HostDeliveryMetadata {
                        encoding: PI_REFUSED_ENCODING.into(),
                        message_id: MessageId(message.clone()),
                        part_id: String::new(),
                    },
                )
                .map_err(delivery_error)?;
            ledger
                .transition(
                    &request.delivery_id,
                    ReceiptState::HandedToHost,
                    crate::now(),
                )
                .map_err(delivery_error)?
        };
        if let Some(current) = self.attached.lock().unwrap().get_mut(key) {
            current.refused.insert(
                message,
                json!({"name": "set_model_failed", "data": {"message": error}}),
            );
        }
        self.state_changed(reference);
        Ok(ModelStep::Refused(Box::new(receipt)))
    }
}

#[async_trait]
impl Host for PiHeadHost {
    /// A session whose entries live in the session file of a Pi this module hosts, adopted
    /// or still recovering: that Pi runs under its holder. A Pi the person runs is not.
    fn holder_managed(
        &self,
        content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> bool {
        let Some(crate::runner::store::harness_content::ContentLocator::Pi { file, .. }) = content
        else {
            return false;
        };
        let canonical = std::fs::canonicalize(file).ok();
        self.hosted
            .lock()
            .unwrap()
            .values()
            .any(|pi| &pi.session_file == file || canonical.as_ref() == Some(&pi.session_file))
    }

    /// A session kept in a Pi session file: its Pi may be one this module hosts under a
    /// holder, which the start registers only after the store opened.
    fn may_be_held(
        &self,
        content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> bool {
        matches!(
            content,
            Some(crate::runner::store::harness_content::ContentLocator::Pi { .. })
        )
    }

    /// The entries of the session file's active branch the runner numbers as its entries
    /// (messages, custom messages and branch summaries), newest first, in one page: the
    /// file is local and read whole anyway.
    async fn history_ids(
        &self,
        _native: &str,
        content: Option<&crate::runner::store::harness_content::ContentLocator>,
        _cursor: Option<String>,
    ) -> Result<crate::runner::restored::HistoryPage, String> {
        let Some(crate::runner::store::harness_content::ContentLocator::Pi { file, session }) =
            content
        else {
            return Err("the session has no Pi session file".into());
        };
        let (file, session) = (file.clone(), session.clone());
        let rows = tokio::task::spawn_blocking(move || {
            crate::runner::store::harness_content::pi_journal(&file, &session).transcript()
        })
        .await
        .map_err(|error| error.to_string())??;
        let ids = rows
            .iter()
            .rev()
            .filter(|row| {
                matches!(
                    row["type"].as_str(),
                    Some("message" | "custom_message" | "branch_summary")
                )
            })
            .map(|row| {
                row["id"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| "an entry without an id".to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok((ids, None))
    }

    /// The extension renders each model request from the view's render plan.
    fn renders_compaction(&self) -> bool {
        true
    }

    /// The extension has Pi write the marker as its own compaction entry, which names
    /// the marker in `details.thalamus_marker`.
    fn written_markers(&self, rows: &[crate::runner::store::harness_content::Row]) -> Vec<String> {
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
                .filter(|current| &current.session == session)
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

    /// A Pi head's Pi is started by the hosted-heads supervisor from the list of heads,
    /// never by a runner launch, and its extension attaches the session. So a relaunch
    /// (after a module restart, or to resume a parked session) succeeds only while the
    /// session's Pi is attached, and resumes that attachment. Without one it is refused
    /// for good (`resume_unsupported`): restart recovery then parks the session and ends
    /// the runs the restart cut off, instead of retrying a launch that can never happen
    /// while every operation on the session waits for it. The session carries on when
    /// its Pi attaches again.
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
                // Pi made the session itself before it attached; this only resumes that
                // attachment.
                created: false,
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

    /// Pi isn't restarted for a plan change: the extension can register tools, choose
    /// the offered set and replace the system text at any point.
    fn reinstalls_in_place(&self) -> bool {
        true
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        if self.bound(key, &request.session).is_none() {
            return Err(DeliverError::SessionGone);
        }
        self.ledger
            .lock()
            .unwrap()
            .accept(request, crate::now())
            .map(|admission| admission.receipt)
            .map_err(delivery_error)
    }

    /// A delivery that starts a run names the model the run was started under, and Pi
    /// is switched to it first ([`Self::run_model`]); a steer joins the running turn
    /// on its model. Only then does the delivery go to the extension, which hands it to
    /// Pi.
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        let (reference, _) = self
            .bound(key, &request.session)
            .ok_or(DeliverError::SessionGone)?;
        let receipt = self
            .ledger
            .lock()
            .unwrap()
            .accept(request.clone(), crate::now())
            .map_err(delivery_error)?
            .receipt;
        if receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        if let Some(model) = &request.model {
            match self.run_model(key, &reference, &request, model).await? {
                ModelStep::Ready => {}
                ModelStep::Wait => return Ok(receipt),
                ModelStep::Refused(receipt) => return Ok(*receipt),
            }
        }
        self.enqueue(
            &reference,
            Push::Deliver {
                id: request.delivery_id.clone(),
                request: Box::new(request),
            },
        )
        .map_err(|_| DeliverError::TransportUnavailable)?;
        Ok(receipt)
    }

    /// Stop Pi's turn over RPC: `clear_queue`, so Pi doesn't run what was queued once
    /// the turn stops, then `abort`, whose answer comes once Pi is idle. Deliveries the
    /// clear removed are recorded as not delivered.
    ///
    /// Only a delivery handed to Pi by the time Pi answered the clear can have been in
    /// the queue it cleared, so those are noted then. The answer to `abort` can come well
    /// after Pi settled, and a delivery handed to the idle Pi in between is one Pi runs:
    /// it is left handed, so its run ends from what Pi stores. A steer handed after the
    /// clear while the turn was still stopping waits in Pi's queue through the abort, so
    /// the queue is looked at again once Pi settled ([`Self::clear_after_abort`]).
    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let (reference, rpc) = self
            .bound(key, session)
            .ok_or(InterruptError::SessionGone)?;
        let rpc = rpc.ok_or(InterruptError::TransportUnavailable)?;
        // The turn this aborts is dealt with here, not again by `after_abort`.
        let stops = self
            .stops_of(key, &rpc)
            .ok_or(InterruptError::TransportUnavailable)?;
        let mut handled = stops.lock().await;
        let before = match rpc.stop_turn(|| self.handed_now(key)).await {
            Ok(before) => before,
            Err(error) => {
                tracing::warn!(target: "pi_head", session = %reference, %error, "Pi's turn could not be stopped");
                return Err(InterruptError::TransportUnavailable);
            }
        };
        self.record_cleared(key, &rpc, &before);
        *handled = rpc.aborts();
        self.clear_after_abort(key, &rpc, *handled).await;
        Ok(())
    }

    async fn refused_delivery(
        &self,
        key: &str,
        session: &SessionId,
        message: &str,
        _since_ms: u64,
    ) -> Option<Value> {
        let attached = self.attached.lock().unwrap();
        attached
            .get(key)
            .filter(|current| &current.session == session)?
            .refused
            .get(message)
            .cloned()
    }

    /// Pi can select `model` for a session in `directory` when the Pi of a head attached
    /// there lists it among its available models; while that Pi is starting again, its
    /// last list answers, so a send isn't refused for the moments no Pi is attached. A
    /// module that has had no Pi attached there since it started has no list at all, and
    /// says so ([`ModelsUnknown`]) rather than calling every model unsupported: core's
    /// plan refresh right after a restart would otherwise be refused for good. Each head
    /// has its own models list, and this check names only a folder; should two heads in
    /// one folder differ, a model only one of them has is refused at its run's start
    /// instead, with Pi's error.
    async fn model_route(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<String>, ModelsUnknown> {
        let pis: Vec<Arc<PiRpc>> = self
            .attached
            .lock()
            .unwrap()
            .values()
            .filter(|current| current.cwd == directory)
            .filter_map(Attached::rpc)
            .collect();
        let named = |models: &[Value]| {
            models
                .iter()
                .find(|found| found["provider"] == model.provider && found["id"] == model.id)
                .map(|found| found["api"].as_str().unwrap_or("pi").to_owned())
        };
        let mut read = false;
        for rpc in pis {
            let models = match rpc.available_models().await {
                Ok(models) => models,
                Err(error) => {
                    tracing::warn!(target: "pi_head", %error, "Pi's available models could not be read");
                    continue;
                }
            };
            read = true;
            let route = named(&models);
            self.models
                .lock()
                .unwrap()
                .insert(directory.to_owned(), models);
            if route.is_some() {
                return Ok(route);
            }
        }
        if read {
            return Ok(None);
        }
        // No Pi there answered: the last list read answers, if there is one.
        match self.models.lock().unwrap().get(directory) {
            Some(models) => Ok(named(models)),
            None => Err(ModelsUnknown),
        }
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
        Ok((current.state(), None))
    }

    /// The attach's model's limits, as the extension reported them; another model's
    /// as its Pi lists them.
    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        let rpc = {
            let attached = self.attached.lock().unwrap();
            let Some(current) = attached
                .get(key)
                .filter(|current| &current.session == session)
            else {
                return Ok(None);
            };
            if &current.model.model == model {
                return Ok(Some((
                    current.model.context_window,
                    current.model.max_output_tokens,
                )));
            }
            current.rpc()
        };
        let Some(rpc) = rpc else {
            return Ok(None);
        };
        let models = rpc.available_models().await?;
        Ok(models
            .iter()
            .find(|found| found["provider"] == model.provider && found["id"] == model.id)
            .and_then(|found| {
                let window = found["contextWindow"]
                    .as_u64()
                    .filter(|window| *window > 0)?;
                Some((window, found["maxTokens"].as_u64().filter(|cap| *cap > 0)))
            }))
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.detach(key, session);
        Ok(())
    }
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        self.detach(key, session);
        true
    }

    /// A copy of the session's journal, up to its last complete line
    /// ([`export::copy_journal`]). The runner recorded where the journal is when Pi
    /// attached; Pi itself isn't asked, so the live file is only read.
    async fn export(
        &self,
        _key: &str,
        _session: &SessionId,
        content: Option<&ContentLocator>,
        newest: Option<&str>,
        mut file: ExportFile,
    ) -> Result<(ExportFile, HostExport), ExportError> {
        let Some(ContentLocator::Pi {
            file: journal,
            session,
        }) = content
        else {
            return Err(ExportError::Gone);
        };
        let (journal, session) = (journal.clone(), session.clone());
        let newest = newest.map(str::to_owned);
        let file = tokio::task::spawn_blocking(move || {
            export::copy_journal(&journal, &session, newest.as_deref(), &mut file).map(|()| file)
        })
        .await
        .map_err(|error| ExportError::Unavailable(error.to_string()))??;
        Ok((
            file,
            HostExport {
                extension: "jsonl",
                count: ExportCount::Bytes,
            },
        ))
    }
}

#[cfg(test)]
mod tests;
