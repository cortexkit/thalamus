//! Host control for a Pi head the module started (`pi_hosted`). Pi remains the only
//! session-file writer. The Pi process is driven over Pi's RPC mode ([`PiRpc`]): whether
//! it runs a turn, stopping a turn, the model a run uses, and the messages sent to it,
//! which the module gives Pi itself (`prompt`, `steer`), as it posts a prompt to an
//! OpenCode 2 server. A delivery lands when Pi's journal holds the user message it became
//! ([`PiHeadHost::land_stored`]). The Thalamus extension inside Pi hands over Pi's stored
//! entries and renders each model request; it never carries a delivery.
#[cfg(test)]
use crate::bridge::shim_v4::WatchState;
use crate::StoreAssembly;
use crate::{
    management::{OpenModel, SharedLedger},
    pi_hosted::rpc::{thinking_level, Level, ModelRoster, PiRpc, RpcError, THINKING_LEVELS},
    runner::{
        export::ExportFile,
        host::{
            ChatPlace, ExportCount, ExportError, Host, HostExport, HostState, Launch, Launched,
            ModelUnavailable, ModelsUnknown, TurnEnding,
        },
        store::{harness_content::ContentLocator, Store},
        SessionRecord,
    },
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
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
pub use crate::runner::host::PI as HARNESS;

/// Pi's directly supported inline image types. Other formats depend on a conversion
/// that can omit the image, which would silently lose an accepted attachment.
const IMAGE_MIME_TYPES: &[&str] = &[
    "image/png",
    "image/jpeg",
    "image/jpg",
    "image/gif",
    "image/webp",
];

/// The encoding recorded with a Pi landing: the receipt's message id is the id of
/// the Pi session entry that stored the delivery, and there is no part id.
pub const PI_ENTRY_ENCODING: &str = "pi-entry-v1";

// Crate split compatibility: use the runner's evidence types when the Pi host is a crate.
pub(crate) use crate::runner::promote::{PromotionEvidence, SteerReply};

const PROMOTION_LOOK_ROWS: usize = 200;
const PROMOTION_LOOK_BYTES: u64 = 4 << 20;

#[cfg(test)]
pub(crate) static LOST_PROMOTION_ACK: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

fn aborted_without_answer(message: &Value) -> bool {
    message["stopReason"] == "aborted"
        && message["content"].as_array().is_some_and(|parts| {
            parts.iter().all(|part| {
                part["type"] == "thinking"
                    || (part["type"] == "text" && part["text"].as_str() == Some(""))
            })
        })
}

/// A stored steer alone cannot prove that Pi sent a request carrying it. Read the raw
/// entries so text or a tool call still rules out starting it again if a view hides it.
/// Pi can write an aborted row without answering; neither empty content nor thinking
/// alone was shown to the person or ran a tool. An unreadable tail proves nothing.
pub(crate) async fn promoted_steer_reply(
    content: Option<&crate::runner::store::harness_content::ContentLocator>,
    mid: &str,
) -> Option<SteerReply> {
    let mut reply = SteerReply::NoAnswer;
    let mut newer_user = false;
    for row in promotion_tail(content, mid).await? {
        let message = &row["message"];
        let parts = message["content"].as_array();
        tracing::debug!(target: "pi_head", after = %mid, entry = ?row["id"].as_str(),
            kind = ?row["type"].as_str(), role = ?message["role"].as_str(),
            stop_reason = ?message["stopReason"].as_str(), blocks = ?parts.map(Vec::len),
            has_text = parts.is_some_and(|parts| parts.iter().any(|part| part["type"] == "text" && part["text"].as_str().is_some_and(|text| !text.is_empty()))),
            has_tool_call = parts.is_some_and(|parts| parts.iter().any(|part| part["type"] == "toolCall")),
            "read an entry after a promoted Pi message");
        if row["type"] != "message" {
            continue;
        }
        match message["role"].as_str()? {
            "assistant" => {}
            "user" => {
                newer_user = true;
                continue;
            }
            _ => continue,
        }
        if parts.is_some_and(|parts| {
            parts.iter().any(|part| {
                part["type"] == "text" && part["text"].as_str().is_some_and(|text| !text.is_empty())
            })
        }) {
            return Some(SteerReply::WithText);
        }
        if aborted_without_answer(message) {
            continue;
        }
        reply = SteerReply::WithoutText;
    }
    if newer_user && matches!(reply, SteerReply::NoAnswer) {
        return None;
    }
    Some(reply)
}

pub(crate) fn promotion_trigger(entry: &Value) -> Option<&str> {
    if entry["type"] != "custom_message" || entry["customType"] != "thalamus_resume" {
        return None;
    }
    entry["details"]["trigger"]
        .as_str()
        .filter(|trigger| trigger.starts_with("promoted-"))
}

pub(crate) async fn promotion_evidence(
    content: Option<&crate::runner::store::harness_content::ContentLocator>,
    mid: &str,
    trigger: &str,
) -> PromotionEvidence {
    use PromotionEvidence::*;
    let Some(rows) = promotion_tail(content, mid).await else {
        return Unproved;
    };
    let mut triggered = false;
    for row in &rows {
        if let Some(found) = promotion_trigger(row) {
            if found != trigger {
                return Unproved;
            }
            triggered = true;
        }
        if row["type"] != "message" {
            continue;
        }
        let message = &row["message"];
        match message["role"].as_str() {
            Some("user") | None => return Unproved,
            Some("assistant") => {
                if triggered
                    && matches!(
                        message["stopReason"].as_str(),
                        Some("stop" | "length" | "toolUse")
                    )
                {
                    return Answered;
                }
                if !triggered && !aborted_without_answer(message) {
                    return Unproved;
                }
            }
            _ => {}
        }
    }
    if triggered {
        Triggered
    } else {
        Ready
    }
}

async fn promotion_tail(
    content: Option<&crate::runner::store::harness_content::ContentLocator>,
    mid: &str,
) -> Option<Vec<Value>> {
    use crate::runner::store::harness_content::ContentLocator;
    let Some(ContentLocator::Pi { file, session }) = content else {
        tracing::debug!(target: "pi_head", after = %mid, reason = "no_pi_locator", "Pi promotion journal tail unavailable");
        return None;
    };
    let (file, session, mid) = (file.clone(), session.clone(), mid.to_owned());
    tokio::task::spawn_blocking(move || {
        let mut journal = thalamus_harness_pi::content::Journal::new(&file, &session);
        let proof = journal.bounded_tail_after(&mid, PROMOTION_LOOK_ROWS, PROMOTION_LOOK_BYTES);
        #[cfg(all(test, debug_assertions))]
        {
            let (bytes, indexed) = journal.read_cost();
            let rows = proof.as_ref().ok().and_then(Option::as_ref).map_or(0, Vec::len);
            promotion_cost::record(&file, bytes, indexed + rows, false);
        }
        match proof {
            Ok(Some(rows)) => Some(rows),
            Ok(None) => {
                tracing::debug!(target: "pi_head", native_session = %session, after = %mid, reason = "entry_not_proved_within_budget", "Pi promotion journal tail unavailable");
                None
            }
            Err(_) => {
                tracing::debug!(target: "pi_head", native_session = %session, after = %mid, reason = "journal_read_failed", "Pi promotion journal tail unavailable");
                None
            }
        }
    })
    .await
    .ok()?
}

#[cfg(all(test, debug_assertions))]
pub(crate) mod promotion_cost {
    use std::{
        collections::BTreeMap,
        path::{Path, PathBuf},
        sync::Mutex,
    };

    #[derive(Debug, Default)]
    pub(crate) struct Cost {
        pub bytes: u64,
        pub peak_rows: usize,
        pub visits: usize,
    }

    static MEASUREMENTS: Mutex<BTreeMap<PathBuf, (Cost, Cost)>> = Mutex::new(BTreeMap::new());

    pub(crate) fn start(file: &Path) {
        MEASUREMENTS
            .lock()
            .unwrap()
            .insert(file.to_owned(), Default::default());
    }

    pub(crate) fn record(file: &Path, bytes: u64, rows: usize, intake: bool) {
        if let Some((observed, ingested)) = MEASUREMENTS.lock().unwrap().get_mut(file) {
            let cost = if intake { ingested } else { observed };
            cost.bytes += bytes;
            cost.peak_rows = cost.peak_rows.max(rows);
            cost.visits += 1;
        }
    }

    pub(crate) fn finish(file: &Path) -> (Cost, Cost) {
        MEASUREMENTS.lock().unwrap().remove(file).unwrap()
    }
}

/// The encoding recorded with a delivery Pi never got because Pi refused the model its
/// run names: the message id names that refusal ([`Host::refused_delivery`]), not an
/// entry, and there is no part id.
pub const PI_REFUSED_ENCODING: &str = "pi-model-refused-v1";
/// The member of a Pi compaction entry's `details` that names the marker the runner
/// asked for, so the runner recognises the entry as that marker.
pub const MARKER_DETAIL: &str = crate::runner::harness_move::pi::MARKER_DETAIL;

// Crate split compatibility: import these from the runner once the Pi host is a crate.
pub use crate::runner::pi_attach::{Model, OpenRequest};

impl crate::runner::pi_attach::PiAttachment for PiHeadHost {
    fn check_bind(&self, token: &str, key: &str) -> Result<(), &'static str> {
        Self::check_bind(self, token, key)
    }

    fn associate_session_file(&self, key: &str, file: PathBuf) {
        Self::associate_session_file(self, key, file);
    }

    fn attach(
        &self,
        key: &str,
        reference: &str,
        session: SessionId,
        model: Model,
    ) -> Result<(), crate::Error> {
        Self::attach(self, key, reference, session, model)
    }

    fn adopting_again(&self, reference: &str) -> bool {
        self.releases.adopting(reference)
    }

    async fn recover_handed(
        &self,
        key: &str,
        session: &SessionId,
        file: PathBuf,
        after: Option<String>,
        shared: impl Fn(&[String]) -> Result<Option<String>, String> + Send,
        unchanged: impl FnOnce() -> Result<(), String> + Send,
    ) -> Result<(), String> {
        Self::recover_handed(self, key, session, file, after, shared, unchanged).await
    }
}

pub(crate) mod attachments;
pub mod core_plan;
mod export;
mod fork;
mod handing;
mod model_offers;
mod moved;
#[cfg(any(unix, windows))]
pub(crate) use moved::ModelNames;
#[cfg(any(unix, windows))]
mod on_demand;
pub mod open;
pub(crate) use open::intake::{counted, standing_row};
mod sign_ins;
pub(crate) mod structured;
pub(crate) mod turn_end;
#[cfg(any(unix, windows))]
mod unstarted;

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
    classification: crate::runner::host::HeldClassification,
    identity: Option<thalamus_harness::process_identity::ProcessIdentity>,
    /// The Pi's RPC pipe; none while the module hasn't adopted the Pi's holder yet (the
    /// module just started, or the holder doesn't answer), when an attach is answered
    /// `503 recovering`.
    rpc: Option<Arc<PiRpc>>,
    /// The session file the module started Pi on.
    session_file: PathBuf,
    attach: tokio::sync::watch::Sender<AttachState>,
    /// When this instance took the Pi's RPC pipe on, by launching the Pi or by adopting
    /// it from its holder; none while it hasn't yet, and once a session was first bound
    /// to the Pi since.
    taken_on_at: Option<std::time::Instant>,
}

/// The answer to an attach of a held Pi the module hasn't adopted yet: the extension waits
/// and tries again.
pub(crate) const RECOVERING: &str = "recovering";
const SESSION_BOUND: &str = "pi_head_session_already_bound";

/// How many of the newest entries on Pi's active path the first look for an entry the
/// line also holds goes through, when the path left the line's newest entry; each further
/// look goes four times as far.
const SHARED_LOOK: usize = 64;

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
    /// That folder's canonical path, because a choice can name it in another spelling.
    folder: Option<PathBuf>,
    /// The RPC pipe of the Pi this session runs in, and its launch token, once bound.
    rpc: Option<(String, Arc<PiRpc>)>,
    /// Each delivery handed to the bound Pi and not yet landed.
    handed: BTreeMap<String, Handed>,
    /// With no stored cursor yet, the first intake, not an unbounded journal scan,
    /// supplies the evidence for adopted handoffs.
    adopting_intake: bool,
    /// Only the next module instance may consume new prompts in this journal.
    released_to_holder: bool,
    /// The order of the next delivery handed to the bound Pi ([`Handed::order`]).
    next_order: u64,
    /// Held while a delivery is handed to Pi, so deliveries reach Pi one at a time, in the
    /// order they are handed, and each is stored in that order.
    handing: Arc<handing::Handing>,
    /// Taken by whatever clears the bound Pi's queue after an aborted turn (a stop the
    /// module made, or [`PiHeadHost::after_abort`]), holding how many of that Pi's aborted
    /// turns ([`PiRpc::aborts`]) were dealt with, so each is dealt with once.
    stops: Arc<tokio::sync::Mutex<u64>>,
    /// The last keyed abort the holder wrote to this attachment's stdin.
    abort_written: tokio::sync::watch::Sender<Option<String>>,
    /// Run-starting deliveries waiting for Pi to take their run's model, oldest first:
    /// each waits until those before it went out, so runs start in the order sent.
    switching: Vec<String>,
    /// Pi's error for each delivery whose model Pi refused, by the message id recorded on
    /// its receipt ([`PI_REFUSED_ENCODING`]).
    refused: BTreeMap<String, Value>,
    /// The extension of the attach answers a fork's question (`forks: 1` in its open), so
    /// Pi has the `/thalamus-fork` command. Without the command, the line would reach the
    /// model as a message, so it is written only to a Pi that has it.
    answers_forks: bool,
}

/// A delivery handed to Pi and not yet landed.
#[derive(Clone, Debug)]
struct Handed {
    /// [`PiRpc::stored`] when it was handed. A stop that leaves that count where it was
    /// means Pi never stored the delivery: it was still in Pi's queue, which the stop
    /// cleared. No delivery is handed while another waits to be stored, so at most one is
    /// ever in Pi's hands unstored, apart from steers Pi kept queued ([`Self::kept`]). An
    /// adopted handoff has no count from this RPC pipe;
    /// only its journal tail or an idle, empty Pi can settle it.
    at: Option<u64>,
    /// [`PiRpc::aborts`] when it was handed: one handed once an aborted turn was seen went
    /// to an idle Pi, never into the queue that turn left behind.
    aborts: u64,
    /// Its place among the deliveries handed to this Pi. Pi stores the messages it is
    /// given in the order it is given them, so the oldest delivery not landed yet is the
    /// one the next user message Pi stores is ([`PiHeadHost::land_stored`]).
    order: u64,
    /// The text Pi was given ([`to_pi`]): what it stores, and lists when a clear removes
    /// the message from its queue.
    text: String,
    /// Whether it is a steer, which alone can wait in Pi's queue.
    steer: bool,
    /// Whether Pi has answered the command that gave it the message: until then Pi may
    /// not hold it yet ([`Host::holds_handed`]).
    given: bool,
    /// A steer Pi's turn ended without taking, which Pi, by its own state, holds in its
    /// queue while idle ([`PiHeadHost::settle_unstored_steers`]). The runner assigns
    /// it a successor run before the host clears and replays it as that run's prompt.
    kept: bool,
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

pub struct PiHeadHost {
    store: Store,
    ledger: SharedLedger,
    /// Shared with the task that gives Pi a delivery ([`Self::hand`]).
    attached: Arc<Mutex<BTreeMap<String, Attached>>>,
    /// The Pis the module started, by launch token, until each is stopped or gone.
    hosted: Mutex<BTreeMap<String, HostedPi>>,
    /// The Pis that this instance has let go for the next one ([`Self::leave_to_next`]).
    left_to_next: Mutex<std::collections::BTreeSet<String>>,
    /// Where Pi comes from when `config.json` has no section for it.
    programs: std::sync::OnceLock<Arc<crate::harness_programs::Programs>>,
    #[cfg(any(unix, windows))]
    session_supervisor: Mutex<std::sync::Weak<crate::pi_hosted::on_demand::Supervisor>>,
    /// Token routing is independent of the supervisor's room lock.
    #[cfg(any(unix, windows))]
    session_generations:
        Mutex<BTreeMap<String, std::sync::Weak<crate::pi_hosted::on_demand::Generation>>>,
    /// The models offered to running turns ([`model_offers`]).
    offers: crate::told_models::ToldModels,
    /// Each held Pi's process identity, by its session file, kept until that process is
    /// proven gone: a lost link doesn't end the process, and an accepted Stop for it is
    /// recorded against this identity. A module start fills it again from the identities
    /// each Pi's holder recorded in its record file.
    held_identities: Mutex<BTreeMap<PathBuf, thalamus_harness::process_identity::ProcessIdentity>>,
    held_keys: Mutex<BTreeMap<String, thalamus_harness::process_identity::ProcessIdentity>>,
    pub(crate) catalog_trust: crate::catalog_trust::Gate,
    pub(crate) proxy: Arc<crate::proxy_change::Changes>,
    /// Runner key to journal file; adoption verdicts remain on the hosted Pi.
    session_files: Mutex<BTreeMap<String, PathBuf>>,
    intake: Arc<open::intake::Intake>,
    signals: Mutex<BTreeMap<String, tokio::sync::watch::Sender<u64>>>,
    liveness: std::sync::RwLock<Option<Arc<dyn open::Liveness>>>,
    /// The session files of listed heads that this instance hasn't started a Pi on yet.
    starting: Mutex<BTreeSet<PathBuf>>,
    /// Told the runner session reference whose Pi changed state, so the runner looks
    /// again: a run starts, ends or is cancelled from what it sees.
    listener: std::sync::RwLock<Option<StateListener>>,
    retry_runner: std::sync::RwLock<std::sync::Weak<crate::runner::Runner>>,
    /// The models the Pi of a head in each folder last listed, by folder: a send's model
    /// is checked against them while that Pi is starting again.
    models: Arc<Mutex<BTreeMap<String, ModelRoster>>>,
    catalog: moved::Catalog,
    sign_ins: sign_ins::SignIns,
    replays_closed: Arc<std::sync::atomic::AtomicBool>,
    /// The questions forks of this host's heads are asking now (`runner::fork::pi`).
    forks: Arc<crate::runner::fork::Forks>,
    /// Which listed heads' chats are being released or adopted again.
    pub(crate) releases: crate::pi_hosted::released::Releases,
    /// While set, each delivery's message waits before it goes to Pi until this gate is
    /// closed, its receipt already handed ([`Self::hold_handoffs_for_test`]).
    #[cfg(test)]
    handoff_hold: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    #[cfg(test)]
    replay_hold: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

/// The character in front of a message the module gives Pi that Pi would otherwise take
/// for one of its own: Pi 1.5.0 runs RPC `prompt` and `steer` text that starts with `/` as
/// an extension command, a skill or a prompt template, as it does typed text, and no RPC
/// option turns that off. It is the mark a Claude Code head's host uses for the same
/// reason (`claude_code::stream::prompt_text`). Pi stores the message with it, and every
/// reader of Pi's journal takes that one mark off a user message's first text again
/// ([`unmark_entry`]): the module's reads, and the extension's render of each model
/// request (`head/mark.ts`). A message that already starts with the mark gets one more,
/// so taking exactly one off always gives back the text sent.
// Crate split compatibility: use the runner's command mark when the Pi host is a crate.
pub(crate) use crate::runner::store::entry_codec::pi_delivery::MARK;

/// The text to give Pi for `text`: with one [`MARK`] in front when it starts with `/` or
/// with the mark itself, and as sent otherwise.
pub(crate) fn to_pi(text: &str) -> std::borrow::Cow<'_, str> {
    if text.starts_with('/') || text.starts_with(MARK) {
        std::borrow::Cow::Owned(format!("{MARK}{text}"))
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

/// Room in a command line to a held Pi for everything but the message's text and its
/// images: the command's own fields, its id and delivery subject, and the holder
/// mutation's envelope around it (op id, fingerprint, conflict key).
pub(crate) const COMMAND_ENVELOPE_BYTES: usize = 4 << 10;

/// How long the line that gives a held Pi the message `text` with images of `images`
/// (each image's type and size in bytes) is at most, holder envelope included. Each
/// image goes in that one line base64-encoded (`delivery_images`), and the text
/// JSON-escaped. The holder takes no control line longer than
/// [`thalamus_holder::protocol::MAX_LINE`], so a delivery whose line would be longer can
/// never reach Pi.
pub(crate) fn delivery_line_bytes<'a>(
    text: &str,
    images: impl IntoIterator<Item = (&'a str, u64)>,
) -> u64 {
    let escaped = |text: &str| serde_json::to_string(text).map_or(0, |quoted| quoted.len()) as u64;
    let images: u64 = images
        .into_iter()
        .map(|(mime, size)| {
            // `{"type":"image","data":"...","mimeType":"..."},` around the bytes.
            size.div_ceil(3) * 4 + escaped(mime) + 40
        })
        .sum();
    escaped(&to_pi(text)) + images + COMMAND_ENVELOPE_BYTES as u64
}

// Crate split compatibility: import from the runner when the Pi host is a crate.
use crate::runner::store::entry_codec::pi_delivery::stored_as;
pub(crate) use crate::runner::store::entry_codec::pi_delivery::unmark_entry;

/// The text of a Pi user message: its content when that is a string, else its text parts
/// joined. `None` for a message with no text.
fn user_text(message: &Value) -> Option<String> {
    match &message["content"] {
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => Some(
            parts
                .iter()
                .filter(|part| part["type"] == "text")
                .filter_map(|part| part["text"].as_str())
                .collect(),
        ),
        _ => None,
    }
}

/// Which of `handed` a user message Pi stores next, with text `stored`, is. Pi stores the
/// messages it is given in the order given, so it is the one handed longest ago, with one
/// exception: a steer Pi kept queued past its turn's end ([`Handed::kept`]) is taken in by
/// the next run Pi starts, after that run's own message (Pi 1.5.0 `runAgentLoop` stores
/// the prompt, then `runLoop` takes the queued steers in before the first model request).
/// So while one is the oldest, the run-starting delivery handed after it comes first. Pi
/// could also take the steer into a run it started itself before that delivery's; then
/// the steer is first, which `stored`, the message's text, tells.
fn next_stored<'a>(
    handed: &'a BTreeMap<String, Handed>,
    stored: Option<&str>,
) -> Option<(&'a String, &'a Handed)> {
    let oldest = handed.iter().min_by_key(|(_, handed)| handed.order)?;
    if !oldest.1.kept {
        return Some(oldest);
    }
    let Some(starting) = handed
        .iter()
        .filter(|(_, handed)| !handed.steer)
        .min_by_key(|(_, handed)| handed.order)
    else {
        return Some(oldest);
    };
    if stored.is_some_and(|stored| stored_as(stored, &oldest.1.text))
        && !stored.is_some_and(|stored| stored_as(stored, &starting.1.text))
    {
        return Some(oldest);
    }
    Some(starting)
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
            store: Store::open(db)?,
            ledger,
            attached: Arc::default(),
            hosted: Mutex::new(BTreeMap::new()),
            left_to_next: Mutex::default(),
            programs: Default::default(),
            #[cfg(any(unix, windows))]
            session_supervisor: Mutex::default(),
            #[cfg(any(unix, windows))]
            session_generations: Mutex::default(),
            offers: Default::default(),
            held_identities: Mutex::new(BTreeMap::new()),
            held_keys: Mutex::new(BTreeMap::new()),
            catalog_trust: Default::default(),
            proxy: Default::default(),
            session_files: Mutex::new(BTreeMap::new()),
            starting: Mutex::default(),
            intake: Arc::default(),
            signals: Mutex::new(BTreeMap::new()),
            liveness: std::sync::RwLock::new(None),
            listener: std::sync::RwLock::new(None),
            retry_runner: Default::default(),
            models: Arc::new(Mutex::new(BTreeMap::new())),
            catalog: Default::default(),
            sign_ins: Default::default(),
            replays_closed: Arc::default(),
            forks: Arc::default(),
            releases: Default::default(),
            #[cfg(test)]
            handoff_hold: Mutex::new(None),
            #[cfg(test)]
            replay_hold: Mutex::new(None),
        })
    }

    /// This host's Pi is the one the person installed.
    pub(crate) fn set_programs(&self, programs: Arc<crate::harness_programs::Programs>) {
        let _ = self.programs.set(programs);
    }

    #[cfg(any(unix, windows))]
    pub fn session_supervisor(&self) -> Option<Arc<crate::pi_hosted::on_demand::Supervisor>> {
        self.session_supervisor.lock().unwrap().upgrade()
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn set_session_supervisor(
        &self,
        supervisor: &Arc<crate::pi_hosted::on_demand::Supervisor>,
    ) {
        *self.session_supervisor.lock().unwrap() = Arc::downgrade(supervisor);
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn register_session_generation(
        &self,
        generation: &Arc<crate::pi_hosted::on_demand::Generation>,
    ) {
        self.session_generations
            .lock()
            .unwrap()
            .insert(generation.id().to_owned(), Arc::downgrade(generation));
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn forget_session_generation(&self, hash: &str) {
        self.session_generations.lock().unwrap().remove(hash);
    }

    /// Look up the hash of the token carried by the open, not its session key
    /// or file. The room lock is not part of token acceptance.
    #[cfg(any(unix, windows))]
    pub(crate) fn session_generation(
        &self,
        hash: &str,
    ) -> Option<Arc<crate::pi_hosted::on_demand::Generation>> {
        self.session_generations
            .lock()
            .unwrap()
            .get(hash)?
            .upgrade()
    }

    /// Hold every delivery's message from now on before it goes to Pi, until the returned
    /// gate is closed. Its receipt answers handed meanwhile, as when Pi is slow to take
    /// the message: the receipt has moved, and Pi doesn't hold the message yet.
    #[cfg(test)]
    pub(crate) fn hold_handoffs_for_test(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *self.handoff_hold.lock().unwrap() = Some(gate.clone());
        gate
    }

    pub fn set_liveness(&self, liveness: Arc<dyn open::Liveness>) {
        *self.liveness.write().unwrap() = Some(liveness);
    }

    /// Let Pi's context hook unwind once the holder has written the abort. Pi 1.6.0's
    /// `AgentSession.abort()` (core/agent-session.js) waits for idle, which the context
    /// hook cannot reach while its request is still held here.
    async fn wait_for_interrupt_abort(&self, reference: &str, op_id: &str) {
        let written = self
            .attached
            .lock()
            .unwrap()
            .values()
            .find(|current| current.reference == reference)
            .map(|current| current.abort_written.subscribe());
        if let Some(mut written) = written {
            // Leave time for the extension to receive the refusal before its 30 s step deadline.
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(25),
                written.wait_for(|key| key.as_deref() == Some(op_id)),
            )
            .await;
        }
    }

    /// Who hears that a session's Pi changed state: given the runner session reference.
    fn state_listener(&self) -> Option<StateListener> {
        self.listener.read().unwrap().clone()
    }

    pub fn set_state_listener(&self, listener: StateListener) {
        *self.listener.write().unwrap() = Some(listener);
    }

    fn state_changed(&self, reference: &str) {
        let listener = self.listener.read().unwrap().clone();
        if let Some(listener) = listener {
            listener(reference);
        }
    }

    fn settled_retry(&self, reference: &str) -> Option<(Arc<PiRpc>, u64)> {
        let rpc = self
            .attached
            .lock()
            .unwrap()
            .values()
            .find(|current| current.reference == reference)?
            .rpc()?;
        let generation = rpc.settled_retry()?;
        Some((rpc, generation))
    }

    /// Used by startup's session-row seed and by every new or rebound Pi session.
    /// Only this association is cached here; the hosted Pi owns its verdict.
    pub(crate) fn associate_session_file(&self, key: &str, file: PathBuf) {
        let file = std::fs::canonicalize(&file).unwrap_or(file);
        self.session_files.lock().unwrap().insert(key.into(), file);
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) fn pi_adoption_unknown(&self, hash: &str) {
        if let Some(pi) = self.hosted.lock().unwrap().get_mut(hash) {
            pi.classification = crate::runner::host::HeldClassification::Unknown;
        }
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) fn pi_file_adoption_unknown(&self, file: &std::path::Path) {
        let file = std::fs::canonicalize(file).unwrap_or_else(|_| file.into());
        for pi in self
            .hosted
            .lock()
            .unwrap()
            .values_mut()
            .filter(|pi| pi.session_file == file)
        {
            pi.classification = crate::runner::host::HeldClassification::Unknown;
        }
    }

    /// Register an attached Pi's session. `reference` is the runner session reference,
    /// distinct from its host key. Reattaching keeps the session's Pi and what was handed
    /// to it.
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
        let handed: BTreeMap<_, _> = self
            .ledger
            .lock()
            .unwrap()
            .handed_session_receipts(&session)?
            .into_iter()
            .enumerate()
            .map(|(order, receipt)| {
                (
                    receipt.request.delivery_id.0,
                    Handed {
                        at: None,
                        aborts: 0,
                        order: order as u64,
                        text: to_pi(&receipt.request.text).into_owned(),
                        steer: receipt.request.class == DeliveryClass::Steer,
                        given: true,
                        kept: false,
                    },
                )
            })
            .collect();
        let next_order = handed.len() as u64;
        attached.insert(
            key.into(),
            Attached {
                reference: reference.into(),
                session,
                model,
                cwd: String::new(),
                folder: None,
                rpc: None,
                handed,
                adopting_intake: false,
                released_to_holder: false,
                next_order,
                handing: Arc::default(),
                stops: Arc::default(),
                abort_written: tokio::sync::watch::channel(None).0,
                switching: Vec::new(),
                refused: BTreeMap::new(),
                answers_forks: false,
            },
        );
        Ok(())
    }

    /// The questions forks of this host's heads are asking now.
    pub(crate) fn fork_flights(&self) -> &Arc<crate::runner::fork::Forks> {
        &self.forks
    }

    /// Record whether the extension that attached session `key` answers forks.
    pub(crate) fn set_answers_forks(&self, key: &str, answers: bool) {
        if let Some(attached) = self.attached.lock().unwrap().get_mut(key) {
            attached.answers_forks = answers;
        }
    }

    /// The RPC pipe of the Pi session `key` runs in, when one is bound, and whether its
    /// extension answers forks.
    pub(crate) fn fork_link(&self, key: &str) -> Option<(Option<Arc<PiRpc>>, bool)> {
        let attached = self.attached.lock().unwrap();
        let attached = attached.get(key)?;
        Some((attached.rpc(), attached.answers_forks))
    }

    /// The model session `key` runs, as Pi's own state says, else as its attach reported
    /// it: `(provider, id)`, and the model's output limit when the attach reported it for
    /// that model.
    pub(crate) fn fork_model(&self, key: &str) -> Option<((String, String), Option<u64>)> {
        let attached = self.attached.lock().unwrap();
        let attached = attached.get(key)?;
        let reported = (
            attached.model.model.provider.clone(),
            attached.model.model.id.clone(),
        );
        let model = attached
            .rpc()
            .and_then(|rpc| rpc.model())
            .unwrap_or_else(|| reported.clone());
        let limit = attached
            .model
            .max_output_tokens
            .filter(|_| model == reported);
        Some((model, limit))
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
        self.host_pi_hashed_identity(hash, session_file, rpc, None)
    }

    pub(crate) fn host_pi_hashed_identity(
        &self,
        hash: &str,
        session_file: PathBuf,
        rpc: Arc<PiRpc>,
        identity: Option<thalamus_harness::process_identity::ProcessIdentity>,
    ) -> tokio::sync::watch::Receiver<AttachState> {
        let session_file = std::fs::canonicalize(&session_file).unwrap_or(session_file);
        if let Some(identity) = &identity {
            self.held_identities.lock().unwrap().insert(
                std::fs::canonicalize(&session_file).unwrap_or_else(|_| session_file.clone()),
                identity.clone(),
            );
        }
        let (attach, state) = tokio::sync::watch::channel(AttachState::Waiting);
        self.hosted.lock().unwrap().insert(
            hash.to_owned(),
            HostedPi {
                classification: crate::runner::host::HeldClassification::NotClassified,
                identity,
                rpc: Some(rpc),
                session_file: session_file.clone(),
                attach,
                taken_on_at: Some(std::time::Instant::now()),
            },
        );
        self.starting.lock().unwrap().remove(&session_file);
        state
    }

    /// The supervisor is about to start a Pi on each of `files`. The runner may ask about their
    /// sessions before it has, and must not take them for sessions without a Pi: that would end
    /// the runs that the restart cut, which go on once Pi attaches.
    pub(crate) fn will_start(&self, files: impl IntoIterator<Item = PathBuf>) {
        let files = files.into_iter();
        let files = files.map(|file| std::fs::canonicalize(&file).unwrap_or(file));
        self.starting.lock().unwrap().extend(files);
    }

    /// Of the files given to [`Self::will_start`], only those in `listed` still get a Pi.
    pub(crate) fn still_listed(&self, listed: impl IntoIterator<Item = PathBuf>) {
        let mut starting = self.starting.lock().unwrap();
        if !starting.is_empty() {
            let listed = listed.into_iter();
            let listed: BTreeSet<_> = listed
                .map(|file| std::fs::canonicalize(&file).unwrap_or(file))
                .collect();
            starting.retain(|file| listed.contains(file));
        }
    }

    /// The RPC pipe of every Pi this host drives, attached or not: a test reaches a Pi
    /// whose attach was refused through it.
    #[cfg(test)]
    #[cfg(any(unix, windows))]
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
        self.recovering_pi_identity(hash, session_file, None);
    }

    pub(crate) fn recovering_pi_identity(
        &self,
        hash: &str,
        session_file: PathBuf,
        identity: Option<thalamus_harness::process_identity::ProcessIdentity>,
    ) {
        let session_file = std::fs::canonicalize(&session_file).unwrap_or(session_file);
        if let Some(identity) = &identity {
            self.held_identities.lock().unwrap().insert(
                std::fs::canonicalize(&session_file).unwrap_or_else(|_| session_file.clone()),
                identity.clone(),
            );
        }
        let (attach, _) = tokio::sync::watch::channel(AttachState::Waiting);
        self.hosted.lock().unwrap().insert(
            hash.to_owned(),
            HostedPi {
                classification: crate::runner::host::HeldClassification::NotClassified,
                identity,
                rpc: None,
                session_file,
                attach,
                taken_on_at: None,
            },
        );
    }

    /// Where each hosted Pi's attach stands, for a test.
    #[cfg(test)]
    #[cfg(any(unix, windows))]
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

    #[cfg(any(unix, windows))]
    pub(crate) fn attached_pi_rpc(&self, hash: &str) -> Option<Arc<PiRpc>> {
        self.attached.lock().unwrap().values().find_map(|current| {
            let (bound, rpc) = current.rpc.as_ref()?;
            (bound == hash).then(|| rpc.clone())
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

    pub(crate) fn held_session(&self, hash: &str) -> Option<String> {
        if let Some(session) = self
            .attached
            .lock()
            .unwrap()
            .values()
            .find(|s| s.rpc.as_ref().is_some_and(|(bound, _)| bound == hash))
            .map(|s| s.session.0.clone())
        {
            return Some(session);
        }
        let file = self.hosted.lock().unwrap().get(hash)?.session_file.clone();
        thalamus_harness_pi::session_file::read_header(&file)?["id"]
            .as_str()
            .map(str::to_owned)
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

    #[cfg(test)]
    pub fn release_pi(&self, token: &str) {
        self.release_pi_hashed(&launch_hash(token));
    }

    /// The Pi identified by its launch-token hash is stopping or gone: its session's state is unknown
    /// until a Pi attaches it again, and what was handed to it and never landed has an
    /// unknown outcome ([`Self::abandon_handed`]).
    pub fn release_pi_hashed(&self, token: &str) {
        self.unbind_pi_hashed(token, true);
    }

    /// Called before this instance lets go of the Pi whose launch token hashes to `hash`: from
    /// then on that Pi's requests wait for the next instance. The link to its holder closes a
    /// little later than its session is unbound here, and a refusal in between would make the
    /// extension end the Pi's turn.
    pub(crate) fn leave_to_next(&self, hash: &str) {
        self.left_to_next.lock().unwrap().insert(hash.to_owned());
    }

    pub(crate) fn left_to_next(&self, hash: &str) -> bool {
        self.left_to_next.lock().unwrap().contains(hash)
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
        let unbound = self.hosted.lock().unwrap().remove(token);
        // A Pi that is gone no longer holds its session file: its identity goes with it.
        // One whose link only ended may still run, and keeps it.
        if let Some(HostedPi {
            identity: Some(identity),
            session_file,
            ..
        }) = unbound
        {
            if thalamus_harness::process_identity::proven_gone(&identity) {
                let mut held = self.held_identities.lock().unwrap();
                if held.get(&session_file) == Some(&identity) {
                    held.remove(&session_file);
                }
            }
        }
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
                    current.released_to_holder = !abandon;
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

    pub(crate) fn check_bind(&self, token: &str, key: &str) -> Result<(), &'static str> {
        let token = launch_hash(token);
        let attached = self.attached.lock().unwrap();
        if attached
            .get(key)
            .and_then(|current| current.rpc.as_ref())
            .is_some_and(|(bound, _)| bound != &token)
        {
            return Err(SESSION_BOUND);
        }
        Ok(())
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
    ) -> Result<(), &'static str> {
        let token = launch_hash(token);
        self.bind_launch_hash(&token, key, session, cwd)
    }

    fn bind_launch_hash(
        self: &Arc<Self>,
        token: &str,
        key: &str,
        session: &SessionId,
        cwd: &str,
    ) -> Result<(), &'static str> {
        let (rpc, attach, identity) = {
            let hosted = self.hosted.lock().unwrap();
            let pi = hosted.get(token).ok_or("pi_head_not_hosted")?;
            (
                pi.rpc.clone().ok_or(RECOVERING)?,
                pi.attach.clone(),
                pi.identity.clone(),
            )
        };
        let held = identity.is_some();
        let folder = crate::pi_hosted::place::real(Path::new(cwd));
        let reference = {
            let mut attached = self.attached.lock().unwrap();
            let current = attached
                .get_mut(key)
                .filter(|current| &current.session == session)
                .ok_or("pi_head_detached")?;
            if current
                .rpc
                .as_ref()
                .is_some_and(|(bound, _)| bound != token)
            {
                return Err(SESSION_BOUND);
            }
            current.rpc = Some((token.to_owned(), rpc.clone()));
            current.released_to_holder = false;
            current.cwd = cwd.to_owned();
            current.folder = folder;
            current.reference.clone()
        };
        if let Some(identity) = identity {
            self.held_keys.lock().unwrap().insert(key.into(), identity);
        }
        // A held Pi outlives module restarts, and nothing can be handed to it until its
        // extension opens the session in this instance. Said once each time this instance
        // takes a Pi on (a launch or an adoption), with how long the open took, so the log
        // shows how long sends to it waited.
        let taken_on_at = self
            .hosted
            .lock()
            .unwrap()
            .get_mut(token)
            .and_then(|pi| pi.taken_on_at.take());
        if let Some(taken_on_at) = taken_on_at.filter(|_| held) {
            tracing::info!(target: "pi_head", session = %reference, key,
                since_taken_on_ms = taken_on_at.elapsed().as_millis() as u64,
                "a held Pi's session is bound to it in this module instance");
        }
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
        let runner = self.retry_runner.read().unwrap().clone();
        let (host, pipe, bound, retry_reference) = (
            Arc::downgrade(self),
            Arc::downgrade(&rpc),
            key.to_owned(),
            reference.clone(),
        );
        rpc.on_retry(Arc::new(move |event| {
            let (Some(runner), Some(host), Some(pipe)) =
                (runner.upgrade(), host.upgrade(), pipe.upgrade())
            else {
                return;
            };
            let still_bound = host
                .attached
                .lock()
                .unwrap()
                .get(&bound)
                .and_then(|current| current.rpc.as_ref())
                .is_some_and(|(_, current)| Arc::ptr_eq(current, &pipe));
            if still_bound {
                runner.observe_retry(&retry_reference, event);
            }
        }));
        self.follow_models(&rpc, &reference, cwd);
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
            moved::read_models(&models, &rpc, &reference, folder).await;
        });
        Ok(())
    }

    /// Wake the extension's watch of session `key`'s row, which changed.
    fn offer(&self, key: &str) {
        if let Some(signal) = self.signals.lock().unwrap().get(key) {
            signal.send_modify(|value| *value = value.wrapping_add(1));
        }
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

    /// Read the existing watch row: the window state the extension resumes from, and the
    /// marker the runner asked for.
    #[cfg(test)]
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

    /// Give `request`'s message to the Pi session `key` runs in, over Pi's RPC pipe, as
    /// the module posts a prompt to an OpenCode 2 server: a steer with `steer`, which Pi
    /// takes into the turn it is running at its next step, and any other delivery with
    /// `prompt`, which starts a turn. Text Pi would take for one of its commands goes with
    /// [`MARK`] in front ([`to_pi`]).
    ///
    /// A steer for a Pi that runs no turn stays accepted: the run it was for ended, and
    /// the runner takes it back. A run-starting delivery stays accepted while Pi runs a
    /// turn or holds a message it hasn't stored yet, and any delivery while another is
    /// still being given to Pi: the runner offers it again when Pi's state changes. The
    /// receipt moves past acceptance before Pi is asked, so a delivery the runner withdrew
    /// meanwhile never reaches Pi, and deliveries are given one at a time, so Pi stores
    /// them in the order they were given ([`Self::land_stored`]).
    ///
    /// Pi answers `prompt` only once the run has started, after its extensions' start
    /// hooks, which ask this module for the run's surface. So the message goes to Pi on a
    /// task of its own, and the receipt answers at once, handed.
    async fn hand(
        &self,
        key: &str,
        reference: &str,
        request: &DeliveryRequest,
        receipt: Receipt,
    ) -> Result<Receipt, DeliverError> {
        let (rpc, handing) = {
            let attached = self.attached.lock().unwrap();
            let current = attached.get(key).ok_or(DeliverError::SessionGone)?;
            (
                current.rpc().ok_or(DeliverError::TransportUnavailable)?,
                current.handing.clone(),
            )
        };
        let Some(handing) = handing.for_a_message(self.state_listener(), reference) else {
            return Ok(receipt);
        };
        let steer = request.class == DeliveryClass::Steer;
        let ready = match steer {
            true => rpc.busy() == Some(true),
            false => self.quiet(key, &rpc),
        };
        if !ready {
            return Ok(receipt);
        }
        let images = self
            .delivery_images(&request.delivery_id.0)
            .map_err(|_| DeliverError::TransportUnavailable)?;
        let handed = {
            let mut ledger = self.ledger.lock().unwrap();
            match ledger.record(&request.delivery_id) {
                Ok(Some(current)) if current.state == ReceiptState::Accepted => {}
                Ok(Some(current)) => return Ok(current),
                _ => return Err(DeliverError::TransportUnavailable),
            }
            ledger
                .hand_to_host(&request.delivery_id, crate::now())
                .map_err(delivery_error)?
        };
        if handed.state == ReceiptState::Accepted {
            return Ok(handed);
        }
        let id = request.delivery_id.0.clone();
        // What Pi is given, stores and lists from its queue.
        let text = to_pi(&request.text).into_owned();
        if let Some(current) = self.attached.lock().unwrap().get_mut(key) {
            let order = current.next_order;
            current.next_order += 1;
            current.handed.insert(
                id.clone(),
                Handed {
                    at: Some(rpc.stored()),
                    aborts: rpc.aborts(),
                    order,
                    text: text.clone(),
                    steer,
                    given: false,
                    kept: false,
                },
            );
        }
        let (attached, ledger, listener) = (
            self.attached.clone(),
            self.ledger.clone(),
            self.listener.read().unwrap().clone(),
        );
        let (key, reference, delivery) = (
            key.to_owned(),
            reference.to_owned(),
            request.delivery_id.clone(),
        );
        #[cfg(test)]
        let held = self.handoff_hold.lock().unwrap().clone();
        #[cfg(any(unix, windows))]
        let billing = self
            .on_demand_for(&key, &request.session)
            .map(|generation| {
                (
                    self.session_supervisor(),
                    generation,
                    request.session.0.clone(),
                )
            });
        tokio::spawn(async move {
            let _handing = handing;
            #[cfg(test)]
            if let Some(gate) = held {
                // A closed gate lets every message through.
                let _ = gate.acquire().await;
            }
            #[cfg(any(unix, windows))]
            let marked = match &billing {
                Some((Some(supervisor), generation, session)) => {
                    supervisor.mark_prompt(generation, session)
                }
                Some((None, _, _)) => Err("Pi supervisor is no longer available".into()),
                None => Ok(false),
            };
            #[cfg(not(any(unix, windows)))]
            let marked = Ok::<bool, String>(false);
            let sent = match &marked {
                Ok(_) => rpc.deliver(&id, &text, &images, steer).await,
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, %error, "Pi's prompt handoff could not be recorded");
                    Err(RpcError::NotWritten)
                }
            };
            let given = |attached: &Mutex<BTreeMap<String, Attached>>| {
                if let Some(handed) = attached
                    .lock()
                    .unwrap()
                    .get_mut(&key)
                    .and_then(|current| current.handed.get_mut(&id))
                {
                    handed.given = true;
                }
            };
            match sent {
                Ok(()) => given(&attached),
                Err(RpcError::NotWritten) => {
                    #[cfg(any(unix, windows))]
                    if matches!(marked, Ok(true)) {
                        if let Some((Some(supervisor), generation, session)) = &billing {
                            if let Err(error) = supervisor.undo_prompt_mark(generation, session) {
                                tracing::warn!(target: "pi_head", session = %reference, %error, "Pi's unforwarded handoff mark could not be cleared");
                            }
                        }
                    }
                    let refused = ledger.lock().unwrap().refuse_not_forwarded(
                        &delivery,
                        DeliverError::TransportUnavailable,
                        thalamus_harness::ledger::NotForwarded {
                            cause: thalamus_harness::ledger::not_forwarded_causes::NOTHING_WRITTEN
                                .into(),
                            blocked_by: None,
                        },
                        crate::now(),
                    );
                    match refused {
                        Ok(_) => {
                            if let Some(current) = attached.lock().unwrap().get_mut(&key) {
                                current.handed.remove(&id);
                            }
                        }
                        Err(error) => {
                            tracing::warn!(target: "pi_head", session = %reference, delivery = %id, %error,
                                "a proven zero-byte prompt write could not be recorded");
                            given(&attached);
                        }
                    }
                }
                Err(error @ (RpcError::Refused { .. } | RpcError::InputHandled)) => {
                    // Pi didn't take the message, so it never lands.
                    tracing::warn!(target: "pi_head", session = %reference, delivery = %id, %error,
                        "Pi refused a message the runner sent; it is recorded as not delivered");
                    if let Some(current) = attached.lock().unwrap().get_mut(&key) {
                        current.handed.remove(&id);
                    }
                    let refused = Self::record_rpc_refusal(&ledger, &delivery, &error);
                    if let Err(error) = refused {
                        tracing::warn!(target: "pi_head", session = %reference, delivery = %id, %error,
                            "a message Pi refused could not be recorded as not delivered");
                    }
                }
                // Pi may hold the message: it lands if Pi stores it, and a Pi that is gone
                // has it recorded with an unknown outcome ([`PiHeadHost::release_pi`]).
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, delivery = %id, %error,
                        "a message the runner sent got no answer from Pi; it lands if Pi stored it");
                    given(&attached);
                }
            }
            drop(_handing);
            // A delivery that waited while this one was given goes out now.
            if let Some(listener) = listener {
                listener(&reference);
            }
        });
        Ok(handed)
    }

    fn record_rpc_refusal(
        ledger: &SharedLedger,
        delivery: &DeliveryId,
        error: &RpcError,
    ) -> Result<Receipt, LedgerError> {
        let mut ledger = ledger.lock().unwrap();
        if *error == RpcError::InputHandled {
            // Pi's reply proves the words were consumed without reaching the model.
            // An extension can display a warning at any time. Pi sends the warning
            // without an input command ID, so it may have nothing to do with the refusal.
            ledger.refuse_for_good(
                delivery,
                DeliverError::NotAdmitted,
                cortexkit_role_llm_runner::errors::causes::HOST_POLICY_REFUSED,
                Some(&error.to_string()),
                crate::now(),
            )
        } else {
            ledger.transition(
                delivery,
                ReceiptState::NotSent {
                    reason: NotSentReason::AdapterRefused {
                        refusal: DeliverError::NotAdmitted,
                    },
                },
                crate::now(),
            )
        }
    }

    fn delivery_images(&self, delivery: &str) -> Result<Vec<Value>, crate::Error> {
        self.store.delivery_uploads(delivery).map(|uploads| {
            uploads
                .into_iter()
                .map(|(mime, bytes)| json!({"type": "image", "data": STANDARD.encode(bytes), "mimeType": mime}))
                .collect()
        })
    }

    /// Pi stored `entries`, entries the module didn't hold before, in Pi's order. Each
    /// user message among them is the delivery handed to this Pi longest ago and not
    /// landed yet: only the module gives a hosted Pi messages, one at a time, and Pi
    /// stores them in the order given, but for a steer Pi kept queued past its turn's end,
    /// which it stores after the next run's own message ([`next_stored`]). Its receipt
    /// lands under the entry's id, which the runner then finds as the message it sent. A
    /// user message whose text isn't that delivery's lands nothing, and is logged.
    /// Answers whether any delivery landed, or why a landing couldn't be recorded.
    pub fn land_stored(
        &self,
        key: &str,
        session: &SessionId,
        entries: &[Value],
    ) -> Result<bool, String> {
        let mut landed = Vec::new();
        {
            let mut attached = self.attached.lock().unwrap();
            let Some(current) = attached
                .get_mut(key)
                .filter(|current| &current.session == session)
            else {
                return Ok(false);
            };
            // A delayed read can finish after the holder took over. Advancing the
            // journal cursor without the handoffs hides the prompt from adoption.
            if current.released_to_holder {
                return Err(RECOVERING.into());
            }
            for entry in entries {
                if entry["type"] != "message" || entry["message"]["role"] != "user" {
                    continue;
                }
                let Some(entry_id) = entry["id"].as_str() else {
                    continue;
                };
                let stored_text = user_text(&entry["message"]);
                let Some((id, handed)) = next_stored(&current.handed, stored_text.as_deref())
                else {
                    tracing::warn!(target: "pi_head", session = %current.reference, entry = %entry_id,
                        "Pi stored a user message no delivery was handed for");
                    continue;
                };
                // An adopted handoff is matched against the complete journal tail, not
                // a possibly partial batch that could skip an earlier user entry.
                if handed.at.is_none() && !current.adopting_intake {
                    break;
                }
                let adopted = handed.at.is_none();
                let (expected, text) = (id.clone(), handed.text.clone());
                let holds = |given: &str| {
                    stored_text
                        .as_deref()
                        .is_some_and(|stored| stored_as(stored, given))
                };
                let id = if holds(&text) {
                    expected
                } else {
                    // Not the delivery expected. When it is one handed after it, that one
                    // lands and the expected one stays unlanded (its outcome turns unknown
                    // when Pi's handoffs are next settled): one message that doesn't match
                    // must never keep every later delivery from landing.
                    let later = (!adopted)
                        .then(|| {
                            current
                                .handed
                                .iter()
                                .filter(|(_, other)| other.at.is_some() && holds(&other.text))
                                .min_by_key(|(_, other)| other.order)
                                .map(|(id, _)| id.clone())
                        })
                        .flatten();
                    tracing::warn!(target: "pi_head", session = %current.reference, entry = %entry_id, delivery = %expected,
                        later = ?later, "Pi stored a user message other than the delivery handed to it");
                    match later {
                        Some(later) => later,
                        None if adopted => break,
                        None => continue,
                    }
                };
                let handed = current.handed.remove(&id);
                landed.push((id, entry_id.to_owned(), current.reference.clone(), handed));
            }
        }
        // A landing whose receipt write fails is put back among the handoffs, and the
        // intake that read the entry is refused: the entry isn't stored, so the next read
        // finds it new again and lands it then. Writing the same landing again is
        // idempotent, so a write that did commit can't land twice.
        let mut any = false;
        let mut failed = Vec::new();
        let mut error = None;
        {
            let mut ledger = self.ledger.lock().unwrap();
            for (id, entry_id, reference, handed) in landed {
                let metadata = HostDeliveryMetadata {
                    encoding: PI_ENTRY_ENCODING.into(),
                    message_id: MessageId(entry_id),
                    part_id: String::new(),
                };
                match ledger.land_named(&DeliveryId(id.clone()), metadata, crate::now()) {
                    Ok(_) => any = true,
                    Err(refused) => {
                        tracing::warn!(target: "pi_head", session = %reference, delivery = %id, error = %refused,
                            "a delivery Pi stored could not be recorded as landed; it lands when the entry is read again");
                        error.get_or_insert_with(|| refused.to_string());
                        failed.extend(handed.map(|handed| (id, handed)));
                    }
                }
            }
        }
        if let Some(error) = error {
            let mut attached = self.attached.lock().unwrap();
            if let Some(current) = attached
                .get_mut(key)
                .filter(|current| &current.session == session)
            {
                current.handed.extend(failed);
            }
            return Err(error);
        }
        Ok(any)
    }

    /// Settle handoffs from the earlier module using Pi's own ordered journal tail.
    /// The state answer precedes the read: Pi writes an entry before answering RPC, so
    /// an idle, empty answer and no matching entry prove that Pi never took the message.
    /// An idle Pi that holds queued messages instead holds the steers left unmatched when
    /// it holds at least as many, and their outcome is unknown when it holds fewer; an
    /// unmatched run-starting message waits while Pi holds anything queued.
    /// `after` is the line's newest entry; when Pi's active path no longer holds it,
    /// `shared` names the newest of the path's ids (given newest first) the line holds,
    /// and the tail after that one is read instead.
    /// No session lock or store connection is held while either host read waits.
    pub(crate) async fn recover_handed(
        &self,
        key: &str,
        session: &SessionId,
        file: PathBuf,
        after: Option<String>,
        shared: impl Fn(&[String]) -> Result<Option<String>, String>,
        unchanged: impl FnOnce() -> Result<(), String>,
    ) -> Result<(), String> {
        let taken = self.attached.lock().unwrap().get(key).and_then(|current| {
            (current.session == *session && current.handed.values().any(|h| h.at.is_none()))
                .then(|| {
                    Some((
                        current.reference.clone(),
                        current.rpc()?,
                        current.handing.clone(),
                    ))
                })
                .flatten()
        });
        let Some((reference, rpc, handing)) = taken else {
            return Ok(());
        };
        let _handing = handing.turn(self.state_listener(), &reference).await;
        let pending = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|current| {
                current.rpc().is_some_and(|bound| Arc::ptr_eq(&bound, &rpc))
                    && current.handed.values().any(|handed| handed.at.is_none())
            });
        if !pending {
            return Ok(());
        }
        let Some(after) = after else {
            if let Some(current) = self.attached.lock().unwrap().get_mut(key) {
                current.adopting_intake = true;
                tracing::info!(target: "pi_head", session = %current.reference,
                    "the adopted Pi's handoffs await their first intake cursor; no journal scan or settlement is attempted");
            }
            return Ok(());
        };
        let state = rpc.get_state().await.map_err(|error| error.to_string())?;
        let idle = state["isStreaming"] == false;
        let queued = state["pendingMessageCount"].as_u64().unwrap_or(0);
        let native = session.0.clone();
        let mut journal = thalamus_harness_pi::content::Journal::new(&file, &native);
        let (back, read) = tokio::task::spawn_blocking(move || {
            let read = journal.path_after(Some(&after));
            (journal, read)
        })
        .await
        .map_err(|error| error.to_string())?;
        journal = back;
        let rows = match read.map_err(|error| error.to_string())? {
            Some(rows) => rows,
            // The stored entry is no longer on Pi's active path: the path moved to another
            // branch, which is no fault of the journal. A delivery Pi took since then is
            // after the newest entry both the path and the line hold. Pi's path holding
            // none of the line's entries is not this session's history, and is refused.
            None => {
                let mut look = SHARED_LOOK;
                loop {
                    let (back, newest) = tokio::task::spawn_blocking(move || {
                        let newest = journal.newest_ids(look);
                        (journal, newest)
                    })
                    .await
                    .map_err(|error| error.to_string())?;
                    journal = back;
                    let (ids, whole) = newest.map_err(|error| error.to_string())?;
                    if let Some(fork) = shared(&ids)? {
                        let (_, read) = tokio::task::spawn_blocking(move || {
                            let read = journal.path_after(Some(&fork));
                            (journal, read)
                        })
                        .await
                        .map_err(|error| error.to_string())?;
                        break read.map_err(|error| error.to_string())?.ok_or_else(|| {
                            "the Pi journal changed while its branch was read".to_owned()
                        })?;
                    }
                    if whole {
                        return Err(
                            "Pi's journal path holds none of the session's stored entries".into(),
                        );
                    }
                    look = look.saturating_mul(4);
                }
            }
        };
        unchanged()?;
        let (reference, pending) = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .map(|current| {
                let pending: Vec<String> = current
                    .handed
                    .iter()
                    .filter(|(_, handed)| handed.at.is_none())
                    .map(|(id, _)| id.clone())
                    .collect();
                (Some(current.reference.clone()), pending)
            })
            .unwrap_or_default();
        let replay_members = reference
            .as_deref()
            .map(|reference| self.replay_members(reference))
            .unwrap_or_default();
        // Only a user message in the tail can be a delivery's landing, so only receipts
        // naming one of those are read: none at all for a tail without one. They are read
        // on the store's read pool, holding neither the ledger nor any head's attachment.
        let candidates: Vec<String> = rows
            .iter()
            .filter(|row| row.entry["type"] == "message" && row.entry["message"]["role"] == "user")
            .filter_map(|row| row.entry["id"].as_str().map(str::to_owned))
            .collect();
        let receipts = self.ledger.lock().unwrap().receipts();
        let attributed = receipts
            .landed_messages(session, PI_ENTRY_ENCODING, &candidates)
            .map_err(|error| error.to_string())?;
        #[cfg(test)]
        tests::RECEIPTS_READ.with(|read| read.set(read.get() + attributed.len()));
        let mut attached = self.attached.lock().unwrap();
        let current = attached
            .get_mut(key)
            .filter(|current| {
                current.session == *session
                    && current.rpc().is_some_and(|bound| Arc::ptr_eq(&bound, &rpc))
            })
            .ok_or("the adopted Pi changed while its journal was read")?;
        // A handoff that landed (or ended otherwise) while the receipts were read may have
        // landed on an entry of this tail that `attributed` doesn't name yet: this look is
        // given up, and the next one reads them again.
        if pending.iter().any(|id| {
            !current
                .handed
                .get(id)
                .is_some_and(|handed| handed.at.is_none())
        }) {
            return Err("the adopted Pi's handoffs changed while their landings were read".into());
        }
        current.adopting_intake = false;
        let mut ledger = self.ledger.lock().unwrap();
        // An attributed entry may occur in a replayed tail. Earlier unattributed user
        // entries are not evidence for a delivery handed after that known entry.
        let first = rows
            .iter()
            .rposition(|row| {
                row.entry["id"]
                    .as_str()
                    .is_some_and(|id| attributed.contains(id))
            })
            .map_or(0, |at| at + 1);
        for row in &rows[first..] {
            let entry = &row.entry;
            if entry["type"] != "message" || entry["message"]["role"] != "user" {
                continue;
            }
            let Some((id, handed)) = current
                .handed
                .iter()
                .filter(|(_, handed)| handed.at.is_none())
                .min_by_key(|(_, handed)| handed.order)
            else {
                break;
            };
            let entry_id = entry["id"].as_str().ok_or("a Pi entry has no id")?;
            if !user_text(&entry["message"])
                .as_deref()
                .is_some_and(|stored| stored_as(stored, &handed.text))
            {
                break;
            }
            let id = id.clone();
            ledger
                .land_named(
                    &DeliveryId(id.clone()),
                    HostDeliveryMetadata {
                        encoding: PI_ENTRY_ENCODING.into(),
                        message_id: MessageId(entry_id.to_owned()),
                        part_id: String::new(),
                    },
                    crate::now(),
                )
                .map_err(|error| error.to_string())?;
            current.handed.remove(&id);
        }
        if idle {
            for id in &replay_members {
                if let Some(handed) = current.handed.get_mut(id) {
                    handed.at = Some(rpc.stored());
                    handed.given = false;
                    handed.steer = false;
                }
            }
            let unmatched: Vec<_> = current
                .handed
                .iter()
                .filter(|(_, handed)| handed.at.is_none())
                .map(|(id, _)| id.clone())
                .collect();
            let kept = current.handed.values().filter(|handed| handed.kept).count() as u64;
            // An idle Pi that holds at least as many queued messages as there are steers
            // left unmatched holds those steers: its turn ended without them
            // ([`Self::settle_unstored_steers`]). They go in with its next run, and from
            // now on count as handed through this pipe. One holding fewer can't be shown
            // to hold them, so their outcome is unknown. A run-starting message an idle Pi
            // may still hold queued waits, as it did before.
            let steers =
                !unmatched.is_empty() && unmatched.iter().all(|id| current.handed[id].steer);
            let held = steers && queued >= kept + unmatched.len() as u64;
            // With nothing queued, an idle Pi holds none of them, and they are recorded
            // unknown as before.
            let settles = queued == 0 || steers;
            for id in unmatched.into_iter().filter(|_| settles) {
                if held {
                    let handed = current.handed.get_mut(&id).expect("an unmatched handoff");
                    handed.at = Some(rpc.stored());
                    handed.aborts = rpc.aborts();
                    handed.kept = true;
                    tracing::info!(target: "pi_head", session = %current.reference, delivery = %id, queued,
                        "the adopted Pi holds a steer its turn ended without; it goes in with Pi's next run");
                    continue;
                }
                ledger
                    .transition(
                        &DeliveryId(id.clone()),
                        ReceiptState::OutcomeUnknown,
                        crate::now(),
                    )
                    .map_err(|error| error.to_string())?;
                current.handed.remove(&id);
            }
        }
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

    /// Records each of `cleared`, deliveries handed to Pi that a clear removed from Pi's
    /// queue, as not delivered.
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
    /// and no run starts while that steer waits to be stored. So the queue is looked at ([`Self::clear_after_abort`]), once for each aborted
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
    /// delivered.
    ///
    /// Only a steer Pi never stored can wait in Pi's queue, and only one handed before
    /// that aborted turn was seen: one handed later went to an idle Pi, which runs or
    /// stores it at once. A steer must be among the texts Pi lists as removed: one Pi
    /// doesn't list wasn't in the queue.
    async fn clear_after_abort(&self, key: &str, rpc: &Arc<PiRpc>, aborts: u64) {
        let waiting = |handed: &Handed, stored: u64| {
            handed.steer && handed.at == Some(stored) && handed.aborts < aborts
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
                .filter(|(_, handed)| match &mut listed {
                    // Pi's answer was too long to read: it listed a long message, and
                    // the steer waiting is the one the module handed.
                    None => true,
                    Some(listed) => match listed
                        .iter()
                        .position(|removed| stored_as(removed, &handed.text))
                    {
                        Some(index) => {
                            listed.remove(index);
                            true
                        }
                        None => false,
                    },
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

    /// Whether Pi can take another model now: idle, with no delivery handed to it and not
    /// stored yet ([`Self::unstored`]). Pi switches the model of a turn already running,
    /// so a switch at any other time would change a turn that isn't this delivery's.
    fn quiet(&self, key: &str, rpc: &PiRpc) -> bool {
        rpc.busy() == Some(false) && !self.unstored(key, rpc)
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn quiet_for_update(&self, rpc: &Arc<PiRpc>) -> bool {
        let key = self
            .attached
            .lock()
            .unwrap()
            .iter()
            .find_map(|(key, current)| {
                current
                    .rpc
                    .as_ref()
                    .is_some_and(|(_, bound)| Arc::ptr_eq(bound, rpc))
                    .then(|| key.clone())
            });
        match key {
            Some(key) => self.quiet(&key, rpc),
            None => rpc.busy() == Some(false),
        }
    }

    /// Whether Pi may still hold a message session `key` was given and hasn't stored yet:
    /// one handed since Pi last stored a message. A delivery whose receipt has left
    /// `handed_to_host` since (the runner took it back, or recorded it as not delivered)
    /// can no longer land, so it is forgotten here and holds nothing up. A kept steer
    /// reserves the next start until its own successor run is durably assigned.
    fn unstored(&self, key: &str, rpc: &PiRpc) -> bool {
        let stored = rpc.stored();
        let mut attached = self.attached.lock().unwrap();
        let Some(current) = attached.get_mut(key) else {
            return false;
        };
        let ledger = self.ledger.lock().unwrap();
        current.handed.retain(|id, _| {
            ledger
                .record(&DeliveryId(id.clone()))
                .ok()
                .flatten()
                .is_none_or(|receipt| receipt.state == ReceiptState::HandedToHost)
        });
        current
            .handed
            .values()
            .any(|handed| handed.kept || handed.at.is_none_or(|at| at == stored))
    }

    /// Settles each steer that Pi answered, hasn't stored and that holds the next run up
    /// while Pi is idle, from Pi's own state.
    ///
    /// A steer given to Pi as its turn ends can miss that turn: Pi 1.5.0 looks for queued
    /// steers for the last time just before it settles
    /// (`AgentSession._runBeforeSettleBoundary`), while `steer` queues a message whatever
    /// Pi is doing and starts no turn (`AgentSession._queueUserInput`). Pi then holds the
    /// steer queued, idle, until its next run takes it in. Waiting for Pi to store it
    /// would hold every later run forever, since that next run is what stores it.
    ///
    /// So Pi is asked for its state. Idle, with at least as many messages queued as the
    /// module has steers waiting there, Pi holds them: each is kept ([`Handed::kept`])
    /// for the runner to assign to a successor run. Idle with fewer queued, Pi
    /// can't be shown to hold them, so their receipts go to `outcome_unknown` and the
    /// deliveries behind them go out. A steer that may still be on its way into Pi (not
    /// answered yet), or that waited through an aborted turn ([`Self::after_abort`] clears
    /// those), is left alone, as is everything when Pi stored a message or began a turn
    /// while it was asked.
    async fn settle_unstored_steers(&self, key: &str) {
        let Some((reference, rpc, handing)) =
            self.attached.lock().unwrap().get(key).and_then(|current| {
                Some((
                    current.reference.clone(),
                    current.rpc()?,
                    current.handing.clone(),
                ))
            })
        else {
            return;
        };
        // Pi may still be preparing a prompt's input hooks and authentication while
        // a following steer is already queued. Until Pi answers that prompt, the
        // queue belongs to its starting turn, not a settled one.
        let Some(_handing) = handing.try_turn(self.state_listener(), &reference) else {
            return;
        };
        let Some(stops) = self.stops_of(key, &rpc) else {
            return;
        };
        let Ok(handled) = stops.try_lock() else {
            return;
        };
        let (stored, aborts) = (rpc.stored(), rpc.aborts());
        let waiting = |handed: &Handed| {
            handed.steer
                && handed.given
                && !handed.kept
                && handed.at == Some(stored)
                && (handed.aborts == aborts || *handled == aborts)
        };
        let any = rpc.busy() == Some(false)
            && self
                .attached
                .lock()
                .unwrap()
                .get(key)
                .is_some_and(|current| current.handed.values().any(waiting));
        if !any {
            return;
        }
        let Ok(state) = rpc.get_state().await else {
            return;
        };
        // Pi's answer comes in order with its events, so a message it stored or a turn
        // it began before answering has been counted by now.
        if state["isStreaming"] != false || rpc.stored() != stored || rpc.aborts() != aborts {
            return;
        }
        let queued = state["pendingMessageCount"].as_u64().unwrap_or(0);
        let (reference, unknown) = {
            let mut attached = self.attached.lock().unwrap();
            let Some(current) = attached
                .get_mut(key)
                .filter(|current| current.rpc().is_some_and(|bound| Arc::ptr_eq(&bound, &rpc)))
            else {
                return;
            };
            let kept = current.handed.values().filter(|handed| handed.kept).count() as u64;
            let ids: Vec<String> = current
                .handed
                .iter()
                .filter(|(_, handed)| waiting(handed))
                .map(|(id, _)| id.clone())
                .collect();
            if ids.is_empty() {
                return;
            }
            if queued >= kept + ids.len() as u64 {
                for id in &ids {
                    if let Some(handed) = current.handed.get_mut(id) {
                        handed.kept = true;
                    }
                    tracing::info!(target: "pi_head", session = %current.reference, delivery = %id, queued,
                        "Pi's turn ended without taking a steer it was given; its queued message needs a successor run");
                }
                return;
            }
            for id in &ids {
                current.handed.remove(id);
            }
            (current.reference.clone(), ids)
        };
        self.record_unknown(&reference, &unknown, queued);
    }

    /// Records each of `unknown`, deliveries handed to an idle Pi that neither stored them
    /// nor holds enough queued messages (`queued`) to account for them, as
    /// `outcome_unknown`: whether Pi took them can't be shown, and they hold nothing up.
    fn record_unknown(&self, reference: &str, unknown: &[String], queued: u64) {
        if unknown.is_empty() {
            return;
        }
        let mut ledger = self.ledger.lock().unwrap();
        for id in unknown {
            match ledger.transition(
                &DeliveryId(id.clone()),
                ReceiptState::OutcomeUnknown,
                crate::now(),
            ) {
                Ok(_) => {
                    tracing::warn!(target: "pi_head", session = %reference, delivery = %id, queued,
                        "an idle Pi neither stored nor holds enough queued messages for a delivery it was given; its outcome is unknown, and later deliveries go out")
                }
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, delivery = %id, %error,
                        "a delivery an idle Pi doesn't account for could not be recorded as unknown")
                }
            }
        }
        drop(ledger);
        self.state_changed(reference);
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
        let level = match model
            .variant
            .as_deref()
            .map(|name| (name, thinking_level(name)))
        {
            None => None,
            Some((_, Some(level))) => Some(level),
            Some((name, None)) => {
                let error = format!(
                    "{name} isn't one of Pi's thinking levels ({})",
                    THINKING_LEVELS.join(", ")
                );
                return self.refuse_model(key, reference, request, error);
            }
        };
        let provider = rpc.native_provider(&model.provider, &model.model).await;
        let switch = !rpc
            .model()
            .is_some_and(|(current, id)| current == provider && id == model.model);
        let ready = !switch
            && match (level, rpc.level()) {
                (None, Level::Default) => true,
                (Some(wanted), Level::Set(running)) => running == wanted,
                _ => false,
            };
        if !ready {
            if !self.quiet(key, &rpc) {
                return Ok(ModelStep::Wait);
            }
            let applied = match level {
                None => rpc.reset_level(provider, &model.model, switch).await,
                Some(level) => {
                    let mut applied = Ok(());
                    if switch {
                        applied = rpc.set_model(provider, &model.model).await;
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
                Err(RpcError::Refused { message, .. }) => {
                    return self.refuse_model(
                        key,
                        reference,
                        request,
                        message.unwrap_or_else(|| "no reason given".into()),
                    );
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
                .hand_to_host(&request.delivery_id, crate::now())
                .map_err(delivery_error)?
        };
        if receipt.state == ReceiptState::Accepted {
            return Ok(ModelStep::Wait);
        }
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

impl PiHeadHost {
    /// Refuse the request before waiting for the abort answer: Pi cannot end its turn
    /// while it is waiting for the module's answer to that request.
    fn stop_past_limit(self: &Arc<Self>, key: &str, session: &SessionId) {
        let Some((reference, Some(rpc))) = self.bound(key, session) else {
            return;
        };
        if rpc.busy() != Some(true) {
            return;
        }
        let turn = (rpc.stored(), rpc.aborts());
        let host = self.clone();
        let key = key.to_owned();
        tokio::spawn(async move {
            let _ = host.interrupt_bound(&key, reference, rpc, Some(turn)).await;
        });
    }

    /// Abort Pi's current turn without discarding its queued steers. Once idle,
    /// Pi's state identifies the messages that need successor runs.
    async fn interrupt_bound(
        &self,
        key: &str,
        reference: String,
        rpc: Arc<PiRpc>,
        limit_turn: Option<(u64, u64)>,
    ) -> Result<(), InterruptError> {
        let stops = self
            .stops_of(key, &rpc)
            .ok_or(InterruptError::TransportUnavailable)?;
        let mut handled = stops.lock().await;
        // A second refusal may have waited here behind the first abort. Do not stop
        // a later turn, or send another abort to one that is now idle.
        if limit_turn
            .is_some_and(|turn| rpc.busy() != Some(true) || (rpc.stored(), rpc.aborts()) != turn)
        {
            return Ok(());
        }
        match rpc
            .call(
                json!({"type": "abort"}),
                crate::pi_hosted::rpc::ABORT_DEADLINE,
            )
            .await
        {
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(target:"pi_head",session=%reference,%error,"Pi's turn could not be stopped");
                return Err(InterruptError::TransportUnavailable);
            }
        }
        *handled = rpc.aborts();
        drop(handled);
        self.state_changed(&reference);
        Ok(())
    }
}

/// The held Pi identity `held` keeps for session file `file`, unless `read` (the
/// identity read) proves that process gone: then the entry is dropped and none is
/// answered. Only that one entry is checked. A read that fails proves nothing, and keeps
/// the entry.
fn live_held_identity(
    held: &mut BTreeMap<PathBuf, thalamus_harness::process_identity::ProcessIdentity>,
    file: &Path,
    read: impl FnOnce(
        u32,
    ) -> Result<
        Option<thalamus_harness::process_identity::ProcessIdentity>,
        thalamus_harness::process_identity::IdentityError,
    >,
) -> Option<thalamus_harness::process_identity::ProcessIdentity> {
    let identity = held.get(file)?.clone();
    if thalamus_harness::process_identity::proven_gone_with(&identity, read) {
        held.remove(file);
        return None;
    }
    Some(identity)
}

impl PiHeadHost {
    pub(crate) const STARTS_SESSIONS: bool = cfg!(any(unix, windows));

    #[cfg(any(unix, windows))]
    fn is_on_demand_reference(&self, reference: &str, data: Option<&Path>) -> bool {
        !data.is_some_and(|data| on_demand::listed_reference(data, reference))
            && !self
                .attached
                .lock()
                .unwrap()
                .values()
                .any(|attached| attached.reference == reference)
    }
}

fn pi_model_route(models: &[Value], model: &OpenModel) -> Option<String> {
    use crate::runner::provider_names::{ANTHROPIC_PLATFORM, OPENAI_PLATFORM};

    let found = crate::runner::pi_model::available(models, &model.provider, &model.id)?;
    let wire = match (model.provider.as_str(), found["api"].as_str()) {
        (OPENAI_PLATFORM, Some("openai-responses")) => "openai.responses",
        (ANTHROPIC_PLATFORM, Some("anthropic-messages")) => "anthropic.messages",
        (_, Some("openai-codex-responses")) => "openai.chatgpt_responses",
        (_, Some(api)) => api,
        (_, None) => "pi",
    };
    Some(wire.to_owned())
}

#[async_trait]
impl Host for PiHeadHost {
    fn takes_run_model_offers(&self) -> bool {
        true
    }

    async fn offer_run_model(
        &self,
        reference: &str,
        offer: &crate::runner::host::RunModelOffer,
    ) -> Result<(), crate::runner::Refusal> {
        let switch = self.switch_model(reference, &offer.selection);
        self.offers
            .tell(reference, &offer.run_id, offer.generation, false, switch)
            .await
    }

    async fn take_back_run_model(
        &self,
        reference: &str,
        run_id: &str,
        generation: u64,
        selection: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<(), crate::runner::Refusal> {
        let switch = self.switch_model(reference, selection);
        self.offers
            .tell(reference, run_id, generation, true, switch)
            .await
    }

    #[cfg(any(unix, windows))]
    async fn installed_move_version(
        &self,
    ) -> Result<Option<String>, crate::runner::program_refusal::NoProgram> {
        if let Some(programs) = self.programs.get() {
            return programs.available(crate::pi_program::PI).await.map(Some);
        }
        match self.session_supervisor() {
            Some(supervisor) => supervisor.move_version().await.map(Some),
            None => Ok(None),
        }
    }

    fn plan_view_tool_order(
        &self,
        runner: &crate::runner::Runner,
        reference: &str,
        session: &crate::runner::SessionRecord,
    ) -> Result<Option<Vec<String>>, crate::runner::Refusal> {
        runner
            .installed_tool_order(reference, session.baseline.applied_generation)
            .map(Some)
    }

    async fn tool_position(
        &self,
        reference: &str,
        native: &str,
        key: &str,
        call: &str,
    ) -> Option<crate::runner::host::ToolPosition> {
        self.intake
            .tool_position(reference, native, key, call)
            .await
    }

    fn connection_failed(&self, _key: &str, content: Option<&ContentLocator>) {
        use crate::runner::held_ends::HeldHost;
        self.proxy.connection_failed(|_, file| {
            file.is_some_and(|file| HeldHost::PiHead(file.to_owned()).runs_on(HARNESS, content))
        });
    }

    fn declares_tool_versions(&self) -> bool {
        true
    }
    /// The extension installs the run's surface on its first model request.
    fn installs_discovered_tools(&self) -> bool {
        true
    }

    fn waits_for_limit_stop_record(&self) -> bool {
        true
    }

    fn is_limit_stop_entry(&self, entry: &Value) -> bool {
        structured::empty_abort(entry)
            || (entry["message"]["stopReason"] == "error"
                && entry["message"]["content"]
                    .as_array()
                    .is_some_and(Vec::is_empty))
    }

    #[cfg(any(unix, windows))]
    fn journal_ordered_submits(&self, reference: &str, launch: Option<&Launch>) -> bool {
        match launch {
            Some(launch) => launch.private_host_paths.is_some(),
            None => self.checks_launch_model(reference),
        }
    }

    #[allow(private_interfaces)]
    async fn journal_submit_attempts(
        &self,
        content: Option<&crate::runner::store::harness_content::ContentLocator>,
        start: &str,
    ) -> Result<Vec<crate::runner::structured::JournalSubmit>, crate::Error> {
        structured::attempts(content, start).await
    }

    fn supervises_idle_parking(&self) -> bool {
        true
    }

    #[cfg(any(unix, windows))]
    fn session_run_limit_support(
        &self,
        reference: &str,
        launch: Option<&Launch>,
    ) -> crate::runner::host::RunLimitSupport {
        crate::runner::host::RunLimitSupport {
            temperature: true,
            no_tools: match launch {
                Some(launch) => launch.private_host_paths.is_some(),
                // The shape of a first send doesn't change when the supervisor is
                // disabled. A valid tool-free send still gets the launch refusal.
                None => self.is_on_demand_reference(
                    reference,
                    self.session_supervisor()
                        .as_ref()
                        .map(|supervisor| supervisor.data()),
                ),
            },
            max_steps: true,
            max_output_tokens: true,
        }
    }

    #[cfg(any(unix, windows))]
    fn checks_launch_model(&self, reference: &str) -> bool {
        self.session_supervisor().is_some_and(|supervisor| {
            self.is_on_demand_reference(reference, Some(supervisor.data()))
        })
    }

    #[allow(private_interfaces)]
    fn fork_host(&self) -> Option<&dyn crate::runner::fork::ForkHost> {
        Some(self)
    }
    /// Pi queues a steer only once the module has handed it and Pi answered the command
    /// that gave it, so a call handed back sooner can end before the steer is in.
    fn steer_reaches_model_once_claimed(&self) -> bool {
        true
    }
    /// Pi's native steer only joins a running turn; a steer that starts a run is sent as
    /// a prompt.
    fn steer_joins_only_a_running_turn(&self) -> bool {
        true
    }
    /// Only what would refuse any Pi. One that runs with catalog data from another trust
    /// period is drained by its supervisor, which holds its sends as for any other update.
    fn catalog_turn(
        &self,
        _key: &str,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> Option<crate::catalog_trust::TrustRefusal> {
        self.catalog_trust.turn()
    }

    fn catalog_stale(&self) -> bool {
        self.catalog_trust.stale()
    }

    async fn prepare_catalog(&self) -> Result<(), crate::catalog_trust::TrustRefusal> {
        self.catalog_trust.prepare().await
    }

    fn catalog_now(&self) -> Option<crate::catalog_trust::Held> {
        self.catalog_trust.period()
    }

    async fn check_catalog(
        &self,
        held: &crate::catalog_trust::Held,
    ) -> Result<(), crate::catalog_trust::TrustRefusal> {
        self.catalog_trust.check(held).await
    }

    fn held_identity(
        &self,
        content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> Option<thalamus_harness::process_identity::ProcessIdentity> {
        let Some(crate::runner::store::harness_content::ContentLocator::Pi { file, .. }) = content
        else {
            return None;
        };
        let file = std::fs::canonicalize(file).unwrap_or_else(|_| file.clone());
        live_held_identity(
            &mut self.held_identities.lock().unwrap(),
            &file,
            thalamus_harness::process_identity::read_identity,
        )
    }

    fn held_classification(&self, key: &str) -> crate::runner::host::HeldClassification {
        use crate::runner::host::HeldClassification;
        if let Some(rpc) = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .and_then(|attached| attached.rpc.as_ref().map(|(_, rpc)| rpc.clone()))
        {
            return rpc.held_classification();
        }
        let file = self.session_files.lock().unwrap().get(key).cloned();
        let hosted = self.hosted.lock().unwrap();
        let pi = file
            .as_ref()
            .and_then(|file| hosted.values().find(|pi| &pi.session_file == file));
        match pi {
            Some(pi) => pi
                .rpc
                .as_ref()
                .map_or(pi.classification, |rpc| rpc.held_classification()),
            None => HeldClassification::NotClassified,
        }
    }

    fn restart_survives(
        &self,
        content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> bool {
        self.holder_managed(content) && self.held_identity(content).is_some()
    }

    fn fences_interrupted_turn(&self) -> bool {
        true
    }

    async fn interrupt_held(
        &self,
        key: &str,
        session: &SessionId,
        op_id: &str,
        expected: &thalamus_harness::process_identity::ProcessIdentity,
    ) -> Result<(), InterruptError> {
        let (token, rpc, reference, abort_written) = {
            let attached = self.attached.lock().unwrap();
            let current = attached
                .get(key)
                .filter(|current| &current.session == session)
                .ok_or(InterruptError::SessionGone)?;
            let (token, rpc) = current
                .rpc
                .as_ref()
                .ok_or(InterruptError::TransportUnavailable)?;
            (
                token.clone(),
                rpc.clone(),
                current.reference.clone(),
                current.abort_written.clone(),
            )
        };
        {
            let hosted = self.hosted.lock().unwrap();
            let pi = hosted
                .get(&token)
                .ok_or(InterruptError::TransportUnavailable)?;
            if pi.identity.as_ref() != Some(expected)
                || pi
                    .rpc
                    .as_ref()
                    .is_none_or(|current| !Arc::ptr_eq(current, &rpc))
            {
                return Err(InterruptError::TransportUnavailable);
            }
        }
        if thalamus_harness::process_identity::read_identity(expected.pid)
            .ok()
            .flatten()
            .as_ref()
            != Some(expected)
        {
            return Err(InterruptError::TransportUnavailable);
        }
        let stops = self
            .stops_of(key, &rpc)
            .ok_or(InterruptError::TransportUnavailable)?;
        let mut handled = stops.lock().await;
        rpc.stop_turn_keyed(op_id, &session.0, || {
            abort_written.send_replace(Some(op_id.to_owned()));
        })
        .await
        .map_err(|_| InterruptError::TransportUnavailable)?;
        *handled = rpc.aborts();
        drop(handled);
        self.state_changed(&reference);
        Ok(())
    }
    /// A session whose entries live in the session file of a Pi this module hosts, adopted,
    /// still recovering or about to be started: that Pi runs under its holder. A Pi the person
    /// runs is not.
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
            || self
                .starting
                .lock()
                .unwrap()
                .contains(canonical.as_ref().unwrap_or(file))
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
            crate::runner::store::harness_content::pi_journal(
                crate::runner_assembly::adapters(),
                &file,
                &session,
            )
            .transcript()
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

    fn starts_sessions(&self) -> bool {
        #[cfg(any(unix, windows))]
        {
            // A person's Pi that nothing has used here isn't started for work that another
            // harness can do.
            self.session_supervisor().is_some()
                && self
                    .programs
                    .get()
                    .is_none_or(|programs| programs.pi.is_set_up())
        }
        #[cfg(not(any(unix, windows)))]
        {
            false
        }
    }

    fn program_refusal<'a>(
        &'a self,
        key: Option<&'a str>,
    ) -> Option<crate::runner::program_refusal::ProgramCheck<'a>> {
        let programs = self.programs.get()?;
        if key.is_some_and(|key| self.attached.lock().unwrap().contains_key(key)) {
            return None;
        }
        Some(Box::pin(async move {
            programs.available(crate::pi_program::PI).await.err()
        }))
    }

    fn program_needed(&self) {
        let Some(programs) = self.programs.get() else {
            return;
        };
        if let Err(error) = programs.pi.need() {
            tracing::warn!(target: "pi_head", %error, "could not record that Pi is needed");
        }
    }

    fn prefers_off_host_summarizers(&self) -> bool {
        true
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

    #[cfg(any(unix, windows))]
    async fn move_unstarted(
        &self,
        reference: &str,
        _native: &NativeSessionId,
        folder: &str,
    ) -> Result<(), Value> {
        self.put_journal_in_folder(reference, folder).await
    }

    /// A Pi head's Pi is started by the hosted-heads supervisor from the list of heads,
    /// never by a runner launch, and its extension attaches the session. So a relaunch
    /// (after a module restart, or to resume a parked session) succeeds only while the
    /// session's Pi is attached, and resumes that attachment. Without one it is refused
    /// for good (`resume_unsupported`) rather than retried, since every operation on the
    /// session would wait for a launch that can never happen. What follows depends on the
    /// Pi. A session whose Pi no holder keeps is parked by restart recovery, which ends the
    /// runs the restart cut off. A session whose Pi a holder keeps (one this instance
    /// adopted) is left as it is, its runs open and ending only from the Pi's own evidence
    /// ([`Self::awaiting_reattach`]): its extension opens the session here again, and a send
    /// accepted meanwhile waits for that.
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        #[cfg(any(unix, windows))]
        if let Some(launched) = self.launch_on_demand(key, launch).await? {
            return Ok(launched);
        }
        #[cfg(not(any(unix, windows)))]
        let _ = launch;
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
                model: Some(crate::runner::pi_model::fleet_model(model)),
                content: None,
                // Pi made the session itself before it attached; this only resumes that
                // attachment.
                created: false,
                private_host_paths: None,
                commit: Default::default(),
            }),
            #[cfg(not(any(unix, windows)))]
            None => Err(json!({
                "ok": false,
                "error": "host_platform_unsupported",
                "message": crate::pi_hosted::UNSUPPORTED,
            })),
            #[cfg(any(unix, windows))]
            None if launch.native_id.is_none() && !self.starts_sessions() => Err(json!({
                "ok": false,
                "error": "pi_sessions_not_configured",
                "message": "starting a Pi session requires pi.hosted_heads in the deployment configuration"
            })),
            #[cfg(any(unix, windows))]
            None => Err(
                json!({"ok":false,"error":"resume_unsupported","message":"the Pi head is not attached; it resumes when its Pi attaches"}),
            ),
        }
    }

    /// Pi refuses a resume (`resume_unsupported`) only because the session isn't attached:
    /// on a held Pi, its extension is answered `not_admitted` on its next request (its
    /// watch polls all the time) and opens the session again.
    fn awaiting_reattach(&self, refusal: &str) -> Option<&'static str> {
        (refusal == "resume_unsupported").then_some(
            "the held Pi's session isn't attached in this module instance yet; its extension opens it again on its next request, and sends wait for that",
        )
    }

    /// Pi assigns an entry's id only when it appends it, so a steer can't have its ids
    /// reserved: it goes to Pi like any delivery, and lands once Pi stored it.
    fn steer_handoff(&self) -> crate::runner::host::SteerHandoff {
        crate::runner::host::SteerHandoff::Delivered
    }

    /// For an ordinary steer, the receipt follows the user entry Pi writes as it takes
    /// the steer into its turn. The runner checks for a reply separately for promotions.
    fn landing_proves_step(&self) -> bool {
        true
    }

    /// A steer Pi's turn ended without stays in Pi's queue, and its next run takes it in
    /// ([`PiHeadHost::settle_unstored_steers`]).
    fn runs_late_steers_with_its_next_run(&self) -> bool {
        true
    }

    /// Pi 1.6.0's RPC `abort` ends the turn without clearing its pending steer queue
    /// (`modes/rpc/rpc-mode.js`, `core/agent-session.js`). The runner replays those
    /// steers before the interrupting message, as OpenCode does, but Pi takes them
    /// in a new turn: their receipts must name that run, not the cancelled one.
    fn untaken_steers(
        &self,
        key: &str,
        session: &SessionId,
        steers: &[DeliveryId],
    ) -> Vec<crate::runner::host::UntakenSteers> {
        self.held_steer_group(key, session, steers)
    }

    fn needs_steer_replay(&self) -> bool {
        true
    }

    async fn resume_untaken_steers(&self, key: &str, session: &SessionId) {
        self.resume_held_steers(key, session).await;
    }

    fn close_steer_replays(&self) {
        self.replays_closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Pi holds a delivery it hasn't stored while it keeps a steer queued after its turn
    /// ended without taking it ([`Handed::kept`]), and once this module has recorded a
    /// verified clear of Pi's queue to give that steer back as a run's prompt (a cleared
    /// `Replay`): either way the prompt still runs.
    async fn holds_unstored(
        &self,
        key: &str,
        _session: &SessionId,
        delivery: &str,
        _message: &str,
    ) -> Result<bool, crate::Error> {
        let reference = {
            let attached = self.attached.lock().unwrap();
            let current = attached.get(key).ok_or("session_not_attached")?;
            if current
                .handed
                .get(delivery)
                .is_some_and(|handed| handed.kept)
            {
                return Ok(true);
            }
            current.reference.clone()
        };
        let sends: Vec<crate::runner::SendRecord> = self
            .store
            .read(&reference, |tx| tx.live_sends())
            .map_err(|error| error.to_string())?;
        Ok(sends
            .into_iter()
            .filter_map(|send| send.pi_replay)
            .filter(|replay| replay.cleared)
            .any(|replay| replay.members.iter().any(|member| member == delivery)))
    }

    /// A delivery is given to Pi on a task of its own after its receipt moved past
    /// acceptance; Pi holds it once it answered that command.
    fn holds_handed(&self, key: &str, delivery: &str) -> bool {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .and_then(|current| current.handed.get(delivery))
            .is_none_or(|handed| handed.given)
    }

    /// Pi isn't restarted for a plan change: the extension can register tools, choose
    /// the offered set and replace the system text at any point.
    fn reinstalls_in_place(&self) -> bool {
        true
    }

    fn records_billing_owner(&self) -> bool {
        true
    }

    /// Every chat gets a folder of the module's own, also one that ran on a session file of
    /// the person's: that file was on the other computer.
    #[cfg(any(unix, windows))]
    async fn place_here(
        &self,
        reference: &str,
        session: &SessionRecord,
        project: &Path,
    ) -> Result<ChatPlace, (String, String)> {
        use crate::agent_data::receive::{journal, named, JournalHost, Kind};
        let Some(ContentLocator::Pi {
            file,
            session: native,
        }) = &session.content
        else {
            return Err((
                "agent_stream_no_session_record".into(),
                "the record names no Pi session file".into(),
            ));
        };
        let supervisor = self.session_supervisor().ok_or_else(|| {
            (
                "agent_stream_host_unavailable".to_owned(),
                "Pi can't be started on this computer".to_owned(),
            )
        })?;
        let place = journal::returned(
            supervisor.as_ref(),
            Kind::Pi,
            (reference, native),
            file,
            (&session.project_root, project),
        )
        .map_err(named)?;
        let private_host_paths = if place == *file {
            session.launch.private_host_paths.clone()
        } else {
            Some(JournalHost::pi_paths(supervisor.as_ref(), reference).map_err(named)?)
        };
        Ok(ChatPlace {
            content: ContentLocator::Pi {
                file: place,
                session: native.clone(),
            },
            private_host_paths,
        })
    }

    /// Keep the native journal path and rewrite its working directory before Pi opens it again.
    #[cfg(any(unix, windows))]
    async fn move_workdir(
        &self,
        reference: &str,
        session: &SessionRecord,
        folder: &Path,
    ) -> Result<crate::runner::host::FolderPlacement, crate::Error> {
        let Some(ContentLocator::Pi {
            file,
            session: native,
        }) = session.content.clone()
        else {
            return Err("the record names no Pi session file".into());
        };
        let supervisor = self
            .session_supervisor()
            .ok_or("Pi's session supervisor isn't running")?;
        let folder = folder
            .to_str()
            .ok_or("the working folder isn't UTF-8")?
            .to_owned();
        let reference = reference.to_owned();
        tokio::task::spawn_blocking(move || {
            supervisor.rewrite_journal_workdir(&file, &reference, &native, &folder)
        })
        .await?
    }

    /// Pi works in the folder that the first line of its session file names.
    fn fit_to_folder(&self, data: &mut Vec<u8>, folder: &str) {
        let Some(end) = data.iter().position(|byte| *byte == b'\n') else {
            return;
        };
        let mut header = data[..=end].to_vec();
        match crate::agent_data::receive::journal::pi_header(&header, folder) {
            Ok(edit) => {
                edit.apply(&mut header);
                data.splice(..=end, header);
            }
            Err(error) => {
                tracing::warn!(target: "pi_head", why = %error.message, "a Pi session file's folder stays as it is");
            }
        }
    }

    #[cfg(any(unix, windows))]
    fn before_restored_file_replacement(
        &self,
        path: &std::path::Path,
        reference: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        self.session_supervisor()
            .ok_or_else(|| "the session's supervisor is not running".to_owned())?
            .advance_return_billing_cut(path, reference, native, bytes)
    }

    /// The endpoint reads the journal that the record names, whether a Pi is attached or not.
    #[cfg(any(unix, windows))]
    async fn take_in_stored(
        &self,
        _runner: &crate::runner::Runner,
        reference: &str,
        _session: &SessionRecord,
    ) -> Result<(), crate::Error> {
        let endpoint = self
            .session_supervisor()
            .and_then(|supervisor| supervisor.endpoint()?.upgrade())
            .ok_or("the Pi attach endpoint doesn't run")?;
        Ok(endpoint.take_in(reference, false).await?)
    }

    #[cfg(any(unix, windows))]
    async fn declare_returned(
        &self,
        _runner: &crate::runner::Runner,
        _reference: &str,
        session: &SessionRecord,
    ) -> Result<(), crate::Error> {
        let supervisor = self
            .session_supervisor()
            .ok_or("no Pi supervisor runs to declare the chat's session folder")?;
        Ok(supervisor.declare_returned(&session.launch)?)
    }

    #[cfg(any(unix, windows))]
    fn names_nothing_here(&self, session: &SessionRecord) -> bool {
        session
            .launch
            .private_host_paths
            .as_ref()
            .zip(self.session_supervisor())
            .is_some_and(|(paths, supervisor)| !supervisor.keeps(&paths.session_dir))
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

    fn restart_waits_for_step(&self) -> bool {
        true
    }

    /// Ask the extension to resume the cut turn on the attached Pi. The extension
    /// checks the trigger with the runner before starting the turn.
    async fn restart_turn(
        &self,
        key: &str,
        session: &SessionId,
        trigger: &str,
        _original_delivery: Option<&str>,
    ) -> Result<bool, &'static str> {
        let Some((_reference, Some(rpc))) = self.bound(key, session) else {
            return Ok(false);
        };
        let answer = rpc.command(&format!("/thalamus-resume {trigger}")).await;
        #[cfg(test)]
        if answer.is_ok()
            && trigger.starts_with("promoted-")
            && LOST_PROMOTION_ACK.lock().unwrap().remove(&_reference)
        {
            return Ok(false);
        }
        match answer {
            Ok(()) => Ok(true),
            Err(crate::pi_hosted::rpc::RpcError::Refused { .. })
                if trigger.starts_with("promoted-") =>
            {
                Err("promotion_refused")
            }
            // A lost response doesn't say whether the command started a turn.
            Err(_) => Ok(false),
        }
    }

    /// Select the run's model before handing a new prompt to Pi ([`Self::run_model`],
    /// [`Self::hand`]). A steer uses the model of the running turn it joins.
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        #[cfg(test)]
        crate::runner::host::pause_admission(&request.delivery_id.0).await;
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
        #[cfg(any(unix, windows))]
        if self
            .on_demand_for(key, &request.session)
            .is_some_and(|generation| !generation.is_active())
        {
            // Keep the prompt queued until the tools Pi reported at open have been
            // recorded for the committed session and its run-start routes can answer.
            return Ok(receipt);
        }
        if request.class != DeliveryClass::Steer {
            // A steer Pi's last turn ended without must not hold this run up.
            self.settle_unstored_steers(key).await;
        }
        if let Some(model) = &request.model {
            match self.run_model(key, &reference, &request, model).await? {
                ModelStep::Ready => {}
                ModelStep::Wait => return Ok(receipt),
                ModelStep::Refused(receipt) => return Ok(*receipt),
            }
        }
        self.hand(key, &reference, &request, receipt).await
    }

    /// Stop the session on its current RPC pipe and clear only that pipe's queue.
    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let (reference, rpc) = self
            .bound(key, session)
            .ok_or(InterruptError::SessionGone)?;
        self.interrupt_bound(
            key,
            reference,
            rpc.ok_or(InterruptError::TransportUnavailable)?,
            None,
        )
        .await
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

    async fn model_unavailable(&self, model: &OpenModel) -> Option<ModelUnavailable> {
        self.sign_in(model).await.problem()
    }

    async fn model_login(&self, model: &OpenModel) -> crate::runner::host::ModelLogin {
        self.sign_in(model).await
    }

    /// A variant is Pi's thinking level.
    fn selects_variant(&self, _model: &OpenModel, variant: &str) -> bool {
        thinking_level(variant).is_some()
    }

    /// Each Pi learns models of its own, and the published list is one Pi's.
    fn offers_model(&self, model: &OpenModel) -> bool {
        self.has_learned(model)
    }

    /// Pi can select `model` for a session in `directory` when the Pi of a head attached
    /// there lists it among its available models; while that Pi is starting again, its
    /// last list answers if Pi did not invalidate it, so a send isn't refused for the
    /// moments no Pi is attached. If an attached Pi can't give a valid list, the module
    /// reports [`ModelsUnknown`] rather than reviving a detached Pi's list or permanently
    /// refusing a model it can't check yet. Where no Pi has listed its models since the module
    /// started, a model in the list that the module publishes for Pi can be selected, so that a
    /// chat whose Pi has stopped can change its model. Each head has its own list, and this check
    /// names only a folder. If two heads in one folder differ, Pi can still refuse a
    /// model the other head listed when the run starts.
    async fn model_route(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<String>, ModelsUnknown> {
        let folder = crate::pi_hosted::place::real(Path::new(directory));
        let runs_there = |current: &&Attached| {
            current.cwd == directory || (folder.is_some() && current.folder == folder)
        };
        let pis: Vec<Arc<PiRpc>> = self
            .attached
            .lock()
            .unwrap()
            .values()
            .filter(runs_there)
            .filter_map(Attached::rpc)
            .collect();
        let named = |models: &[Value]| pi_model_route(models, model);
        let mut read = false;
        for rpc in pis {
            let roster = match rpc.model_roster().await {
                Ok(models) => models,
                Err(error) => {
                    tracing::warn!(target: "pi_head", %error, "Pi's available models could not be read");
                    continue;
                }
            };
            let mut rosters = self.models.lock().unwrap();
            let Some(route) = roster.while_current(named) else {
                continue;
            };
            rosters.insert(directory.to_owned(), roster);
            read = true;
            if route.is_some() {
                return Ok(route);
            }
        }
        if read {
            return Ok(None);
        }
        // An attached Pi that failed to answer cannot be replaced by a detached Pi's
        // roster. Check again after awaiting replies, since the attachments can change.
        let attached = self.attached.lock().unwrap();
        let mut sources = attached
            .values()
            .filter(runs_there)
            .filter_map(Attached::rpc)
            .peekable();
        let rosters = self.models.lock().unwrap();
        let Some(roster) = rosters.get(directory) else {
            let published = sources.peek().is_none().then(|| self.catalog_route(model));
            return published
                .flatten()
                .map(Some)
                .ok_or(ModelsUnknown::Unavailable);
        };
        (sources.peek().is_none() || sources.any(|rpc| roster.belongs_to(&rpc)))
            .then(|| roster.while_current(named))
            .flatten()
            .ok_or(ModelsUnknown::Unavailable)
    }

    async fn launched_model_route(
        &self,
        key: &str,
        launched: &Launched,
        model: &OpenModel,
        _directory: &str,
    ) -> Result<Option<String>, ModelsUnknown> {
        let rpc = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .filter(|current| current.session == launched.session.id)
            .and_then(Attached::rpc)
            .ok_or(ModelsUnknown::Unavailable)?;
        rpc.model_roster()
            .await
            .map_err(|_| ModelsUnknown::Unavailable)?
            .while_current(|models| pi_model_route(models, model))
            .ok_or(ModelsUnknown::Unavailable)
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

    #[cfg(any(unix, windows))]
    async fn stored_message_tail(
        &self,
        _reference: &str,
        record: &SessionRecord,
    ) -> Result<Option<crate::runner::host::StoredMessageIdentity>, ReadError> {
        let record = record.clone();
        tokio::task::spawn_blocking(move || {
            let Some(ContentLocator::Pi { file, session }) = &record.content else {
                return Err(ReadError::Unsupported);
            };
            open::intake::restored_tail(&record, file, session)
        })
        .await
        .map_err(|_| ReadError::TransportUnavailable)?
    }

    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        self.settle_unstored_steers(key).await;
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)
            .ok_or(ReadError::SessionGone)?;
        Ok((current.state(), None))
    }

    fn reports_turn_endings(&self) -> bool {
        true
    }

    fn turn_endings_local(&self) -> bool {
        true
    }

    fn local_turn_ending(
        &self,
        key: &str,
        session: &SessionId,
        _deliveries: &[DeliveryId],
        latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|bound| &bound.session == session)?;
        let (generation, rpc) = current.rpc.as_ref()?;
        let latest_user = latest_user?;
        (rpc.retry_aborted()
            || (rpc.busy().is_some()
                && self
                    .intake
                    .aborted(&current.reference, &session.0, generation, latest_user)))
        .then_some(TurnEnding::Interrupted)
    }

    fn accepts_upload(&self, mime: &str) -> bool {
        IMAGE_MIME_TYPES.contains(&mime)
    }

    /// A hosted Pi takes the message and all its images in one command line, which its
    /// holder refuses past its line limit ([`thalamus_holder::protocol::MAX_LINE`]). Such a
    /// send could never reach Pi.
    fn delivery_too_large(&self, prompt: &str, images: &[(&str, u64)]) -> Option<(u64, u64)> {
        let bytes = delivery_line_bytes(prompt, images.iter().copied());
        let limit = thalamus_holder::protocol::MAX_LINE as u64;
        (bytes > limit).then_some((bytes, limit))
    }

    fn inline_media(&self, message: &Value) -> Option<Value> {
        attachments::inline(message)
    }

    async fn model_input(
        &self,
        key: &str,
        session: &SessionId,
        model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        let Some((_, Some(rpc))) = self.bound(key, session) else {
            return Ok(cortexkit_role_llm_runner::read::HeadInput::new("unknown"));
        };
        let Some(modalities) = rpc.model_input(&model.provider, &model.id).await? else {
            return Ok(cortexkit_role_llm_runner::read::HeadInput::new("unknown"));
        };
        let images = modalities.iter().any(|kind| kind == "image");
        Ok(serde_json::from_value(json!({
            "attachments": if images { "yes" } else { "no" },
            "modalities": modalities,
            "mime_types": if images { IMAGE_MIME_TYPES } else { &[] },
        }))?)
    }

    /// The extension reports the attach model's limits; Pi reports other models' limits.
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
        Ok(rpc.model_limits(&model.provider, &model.id).await?)
    }

    #[cfg(any(unix, windows))]
    fn serves_generation(&self, key: &str, session: &SessionId, id: &str) -> bool {
        self.session_generation(id)
            .is_some_and(|generation| generation.serves(key, &session.0))
    }

    #[cfg(any(unix, windows))]
    fn may_park_generation(&self, key: &str, session: &SessionId, id: &str) -> bool {
        // Pi's held calls and deliveries are in the runner record. There is
        // no separate host call queue that requires an unlocked probe.
        self.serves_generation(key, session, id)
    }

    #[cfg(any(unix, windows))]
    async fn stop_generation(
        &self,
        key: &str,
        session: &SessionId,
        id: &str,
    ) -> Result<bool, crate::Error> {
        let Some(generation) = self
            .session_generation(id)
            .filter(|generation| generation.serves(key, &session.0))
        else {
            return Ok(false);
        };
        generation.stop().await
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        #[cfg(any(unix, windows))]
        if let Some(generation) = self.on_demand_for(key, session) {
            return generation.stop_owned().await;
        }
        self.detach(key, session);
        Ok(())
    }
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        self.stop(key, session).await.is_ok()
    }

    async fn abandon(&self, key: &str, launched: &Launched) {
        if !launched.created {
            return;
        }
        #[cfg(any(unix, windows))]
        if let Some(generation) = self.session_generation(&launched.session.host.id.0) {
            if let Err(error) = generation.abandon().await {
                tracing::warn!(target: "pi_head", %error, "the refused Pi launch could not be stopped");
            }
            return;
        }
        let _ = self.delete(key, &launched.session.id).await;
    }

    fn parks_before_retirement(&self, launch: &Launch) -> bool {
        launch.private_host_paths.is_some()
    }

    /// A chat the module started waits for Astrocyte to read the journal in its private
    /// folder. A listed head's journal stays where the person keeps it, so only its Pi has
    /// to be gone, which would otherwise go on writing to a chat nobody serves any more.
    #[cfg(any(unix, windows))]
    async fn retirement_reader_ready(
        &self,
        runner: &crate::runner::Runner,
        reference: &str,
        key: &str,
        _session: &SessionId,
    ) -> Result<bool, crate::Error> {
        let Some(record) = runner.session(reference).map_err(|why| why.message)? else {
            return Ok(true);
        };
        if record.launch.private_host_paths.is_some() {
            let supervisor = self
                .session_supervisor()
                .ok_or("no Pi supervisor runs to stop the session's Pi")?;
            return Ok(supervisor
                .retirement_reader_ready(key, &record.launch, runner.now(), runner.tracker_absent())
                .await?);
        }
        match &record.content {
            Some(ContentLocator::Pi { file, .. }) => Ok(self.stop_listed(reference, file).await),
            _ => Ok(true),
        }
    }

    fn adopts_retired(&self, reference: &str) -> bool {
        #[cfg(any(unix, windows))]
        if self
            .session_supervisor()
            .is_some_and(|supervisor| on_demand::listed_reference(supervisor.data(), reference))
        {
            self.releases.adopt(reference);
            return true;
        }
        let _ = reference;
        false
    }

    async fn delete_recorded(&self, key: &str, session: &SessionId, launch: &Launch) -> bool {
        #[cfg(any(unix, windows))]
        if launch.private_host_paths.is_some() {
            return match self.session_supervisor() {
                Some(supervisor) => supervisor.delete_recorded(key, launch).await,
                None => false,
            };
        }
        let _ = launch;
        self.delete(key, session).await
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
