//! The host of Claude Code sessions: one headless `claude` process per session, started
//! on the session's first delivery and again after it exits (with `--resume`), driven
//! over stream-json, with the session's history read from Claude Code's own session file.
//!
//! What the runner needs from a host maps onto Claude Code like this:
//!
//! - a delivery is a stdin `user` line whose `uuid` the host derives from the delivery's
//!   id, so the conversation row Claude Code writes for it can be found again, also after
//!   a module restart; a steer is the same line sent while a turn runs, which Claude Code
//!   folds into that turn;
//! - a delivery lands in the entry of the first model request that carried it, read from
//!   the request journal ([`super::journal`]), so a landing always means a model step took
//!   the prompt;
//! - run state comes from the stdout events: `system`/`init` opens a turn, `result` closes
//!   it and says how it ended, and `command_lifecycle` says which turn took which prompt;
//! - the session's entries are the messages of Claude Code's newest model request, handed
//!   to the runner as the journal records them, with no body kept by the runner.
//!
//! The process's model requests go to the module's gateway, and its tools come from the
//! module's MCP server; both are wired in by the module ([`ClaudeCodeHost::set_gateway`],
//! [`ClaudeCodeHost::set_tools`]), and the host answers the gateway which launch each
//! session's requests come from ([`super::gateway::GatewaySessions`]).
use super::gateway::{KnownMessage, WrittenMarker};
use super::journal::{Journal, JournalError};
use super::process::{self, Spec};
use super::stream::{self, Event, Progress};
use crate::management::SharedLedger;
use crate::runner::host::{
    Host, HostState, Launch, Launched, SteerHandoff, TurnEnding, UntakenSteers,
};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::Runner;
use async_trait::async_trait;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};
use thalamus_harness::{
    contract::{
        DeliverError, DeliveryClass, DeliveryId, HarnessIdentity, HostHandle, HostId,
        InterruptError, MessageId, NativeSessionId, SessionHandle, SessionId,
    },
    ledger::{
        not_forwarded_causes, DeliveryRequest, HostDeliveryMetadata, NotForwarded, Receipt,
        ReceiptState, ATTACHMENT_UNREADABLE,
    },
    read_surface::{ReadError, Usage},
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// The encoding recorded with a Claude Code landing: the receipt's message id is the id of
/// the entry (a message of a model request) that carried the delivery, and there is no
/// part id.
pub const ENTRY_ENCODING: &str = "claude-code-entry-v1";

/// How long a model request may go without its journal entry before the session's history
/// counts as unreadable. Claude Code writes the entry 0 to 133 ms after sending the request
/// (median 29 ms, over 196 measured requests), so this leaves room for a slow disk without
/// letting a missing journal pass unnoticed.
const JOURNAL_WAIT: Duration = Duration::from_secs(3);

/// How often a session's file is read while a turn runs, and for a while after one ends,
/// so the journal lines Claude Code writes after its last event are taken in promptly.
const BUSY_POLL: Duration = Duration::from_millis(200);
/// How often an idle session's file is looked at.
const IDLE_POLL: Duration = Duration::from_secs(2);
/// How long after a turn ends its session is still read at the busy rate.
const SETTLE: Duration = Duration::from_secs(4);

/// The reason a session's running turn ends with when its history can't be read from the
/// journal: the reason the runner gives a transcript it can't read.
const UNREADABLE: &str = "transcript_unreadable";

/// The provider every model request of a Claude Code session goes to.
const PROVIDER: &str = "anthropic";

/// How many of a session's newest responses keep the reasoning count the gateway saw them
/// report ([`Session::reasoning`]): far more than a session's file can hold unread.
const REASONING_KEPT: usize = 1024;

#[derive(Clone)]
struct ObservedStep {
    message: Option<String>,
    model: String,
    timing: crate::bridge::shim_v4::StepTiming,
}

/// The accounting facts beside an answer: Claude Code's counts and request timing,
/// enriched with gateway observations. Claude Code always writes thinking_tokens (even when
/// unreported), so only the gateway can distinguish reported reasoning from unknown.
fn step_facts(
    mid: &str,
    response: &super::journal::Response,
    reasoning: &Mutex<std::collections::VecDeque<(String, Option<u64>)>>,
    observed: &Mutex<std::collections::VecDeque<ObservedStep>>,
) -> crate::bridge::shim_v4::StepFacts {
    let mut facts = response.step_facts(mid);
    let reported = reasoning
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .rev()
        .find(|(message, _)| message == mid)
        .and_then(|(_, count)| *count);
    let counted = facts.input_tokens.is_some() || facts.output_tokens.is_some();
    facts.reasoning_tokens = reported.filter(|_| counted);
    let mut observed = observed.lock().unwrap_or_else(|p| p.into_inner());
    let index = observed
        .iter()
        .rposition(|step| step.message.as_deref() == Some(mid))
        .or_else(|| {
            (facts.row_kind == Some(crate::bridge::shim_v4::RowKind::ApiError))
                .then(|| observed.iter().rposition(|step| step.message.is_none()))
                .flatten()
        });
    if let Some(step) = index.and_then(|index| observed.get_mut(index)) {
        step.message = Some(mid.to_owned());
        if facts.model == "<synthetic>" || facts.model.is_empty() {
            facts.model.clone_from(&step.model);
        }
        if facts.step_timing.is_none() {
            facts.step_timing = Some(step.timing.clone());
        }
    }
    facts
}

/// The module's MCP server for the sessions' plan tools, and the tool lane their calls
/// run in. The server serves each session the tool definitions the runner froze for it
/// (the session's surface), which the host also allows Claude Code to call.
#[derive(Clone)]
pub struct Tools {
    pub server: Arc<super::mcp::Server>,
    /// The server's address (its [`super::mcp::Listener`]'s).
    pub url: String,
    pub lane: Arc<super::mcp::ModuleLane>,
}

/// The stdin `uuid` of a delivery: derived from the delivery's id, so the conversation row
/// Claude Code writes for it is found again whoever asks, a restarted module included.
pub fn delivery_uuid(id: &DeliveryId) -> String {
    let digest = Sha256::digest(format!("claude-code delivery {}", id.0).as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// The stdin `uuid` of the `/compact` line writing compaction marker `id`: derived from the
/// marker's id, as a delivery's is from the delivery's ([`delivery_uuid`]), so the command's
/// row Claude Code writes under it names the marker it wrote.
pub fn marker_uuid(id: &str) -> String {
    let digest = Sha256::digest(format!("claude-code marker {id}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// The Claude Code session id of a session the runner names `native`: Claude Code names
/// its sessions by UUID, so a native id that is one is kept as it is (it is also what a
/// relaunch names, the id this host answered at the first launch), and any other, such
/// as a head's id its owner chose for `harness.host_start`, names the UUID derived from
/// it, so a retried start finds the same session folder.
pub fn session_uuid(native: &str) -> uuid::Uuid {
    native.parse().unwrap_or_else(|_| {
        let digest = Sha256::digest(format!("claude-code session {native}").as_bytes());
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest[..16]);
        uuid::Builder::from_random_bytes(bytes).into_uuid()
    })
}

/// One prompt handed to a session's process, as far as its stdout told.
struct Prompt {
    progress: Progress,
    /// The stdin attempt has not returned yet. A process exit cannot settle the
    /// prompt before that return records any checked no-write proof in the ledger.
    writing: bool,
    /// The process the prompt was written to, by start count.
    generation: u64,
    /// How the turn that took the prompt ended, and that turn's number.
    ending: Option<(u64, TurnEnding)>,
    /// When it got its ending: an ended prompt is kept a while for the runner to ask
    /// about, then forgotten ([`ENDED_PROMPT_KEPT`]).
    ended_at: Option<Instant>,
    /// Written as a steer into the session's open run ([`State::steer_open`]).
    steer: bool,
    /// A steer that Claude Code still held queued when the run's turn was stopped: it no
    /// longer belongs to that run, and Claude Code starts a turn of its own for it, which
    /// the runner records as a run of its own ([`State::release_untaken_steers`]).
    released: bool,
    /// The turn whose stop found this prompt still queued, steer or not.
    queued_at_stop: Option<u64>,
    /// Its place among the prompts written to the session, oldest first.
    seq: u64,
    /// Every prompt Claude Code took into one turn together with this one, this one
    /// included, when it took more than one ([`State::opening`]). Claude Code 2.1.318
    /// writes such prompts as one user row, under the uuid of one of them.
    taken_with: Option<Arc<[String]>>,
}

impl Prompt {
    fn queued(generation: u64) -> Self {
        Self {
            progress: Progress::Queued,
            writing: false,
            generation,
            ending: None,
            ended_at: None,
            steer: false,
            released: false,
            queued_at_stop: None,
            seq: 0,
            taken_with: None,
        }
    }

    fn end(&mut self, turn: u64, ending: TurnEnding) {
        self.ending = Some((turn, ending));
        self.ended_at = Some(Instant::now());
    }
}

/// Where prompts Claude Code took into one turn together landed
/// ([`ClaudeCodeHost::group_landing`]).
enum GroupLanding {
    /// On this entry, all of them.
    At(String),
    /// Not yet known: the turn's row or request isn't read yet.
    Wait,
    /// Not to be told from Claude Code's records: every member's hand-over is unknown.
    Unknown,
}

/// How long a prompt that ended is remembered. The runner asks how a run's prompts ended
/// while it observes the run, and ends a run whose host goes quiet within five minutes
/// at the latest (its idle backstop), so a prompt that ended longer ago than this is no
/// longer asked about.
const ENDED_PROMPT_KEPT: Duration = Duration::from_secs(15 * 60);

/// How long a write to a process's input may take, waiting for an earlier write included.
/// Claude Code reads its input as it arrives, also while a turn runs, so a pipe that stays
/// full this long belongs to a process that stopped reading.
const WRITE_GRACE: Duration = Duration::from_secs(30);

/// How long the end of a process's stderr is waited for once it exited.
const STDERR_GRACE: Duration = Duration::from_secs(1);

/// How long a session's next launch waits for the Claude Code launched before it to be
/// proven gone before the send is held with health Degraded naming the wait. It covers every
/// step of the module's own stop (closing stdin, SIGTERM, SIGKILL, each followed by
/// [`process::STOP_GRACE`]) and the margin for the killed process to be reaped; the
/// supervisor's shorter ladder, which stops Claude Code when the module dies, fits in it too.
/// It starts when a send first asks for the launch.
pub const CLAUDE_CODE_BARRIER: Duration = Duration::from_millis(
    3 * process::STOP_GRACE.as_millis() as u64
        + thalamus_harness::process_identity::REAP_MARGIN.as_millis() as u64,
);

/// How often a held launch reads the earlier process's identity again.
const BARRIER_POLL: Duration = Duration::from_millis(50);

/// How long one delivery waits for the earlier process before it is held and offered again
/// at the runner's next pass, so a held session never holds up the pass for the others.
const BARRIER_INLINE_WAIT: Duration = Duration::from_secs(1);

/// Why a session's process didn't start for a delivery.
#[derive(Debug)]
enum StartError {
    /// The Claude Code launched before for the session isn't proven gone yet; nothing was
    /// started, and the delivery is held until it is.
    Held,
    Failed(String),
    Permanent(LaunchPrerequisite, String),
}

/// Admission and a later process start check the same prerequisites. Keep their
/// refusal codes together so a relaunch cannot turn a permanent failure into an outage.
#[derive(Debug, Clone, Copy)]
enum LaunchPrerequisite {
    Configuration,
    Version,
}

impl LaunchPrerequisite {
    fn code(self) -> &'static str {
        match self {
            Self::Configuration => "host_configuration_invalid",
            Self::Version => "host_version_unsupported",
        }
    }

    fn start_error(self, why: String) -> StartError {
        StartError::Permanent(self, why)
    }

    fn refusal(self, why: impl std::fmt::Display) -> Value {
        refusal(self.code(), why)
    }
}

impl From<String> for StartError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl From<&str> for StartError {
    fn from(error: &str) -> Self {
        Self::Failed(error.to_owned())
    }
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held => f.write_str("the session's earlier Claude Code isn't proven gone yet"),
            Self::Failed(error) => f.write_str(error),
            Self::Permanent(_, error) => f.write_str(error),
        }
    }
}

#[path = "host/managed_settings.rs"]
mod managed_settings;

#[derive(Default)]
struct State {
    busy: bool,
    alive: bool,
    start_unavailable: bool,
    /// How many times a process was started for the session.
    generation: u64,
    /// How many turns ended.
    turns: u64,
    prompts: HashMap<String, Prompt>,
    /// Something happened that may have changed the session file.
    dirty: bool,
    /// Read the file at the busy rate until then.
    settle_until: Option<Instant>,
    /// The journal couldn't be read; the session's running turn was told so.
    stuck: bool,
    /// The provider's last refusal of one of the session's model requests, as the gateway
    /// saw it: its status and the wait it asked for. Claude Code's `result` names the
    /// status of the error that ended a turn but not that wait, so a turn ending on that
    /// same status takes the wait from here. A later answer replaces it, and a turn's end
    /// clears it.
    refusal: Option<(u16, Option<f64>)>,
    /// The provider's own text of its last refusal of one of the session's requests as too
    /// long, as the gateway read it. Claude Code ends such a turn with only "Prompt is too
    /// long", so a turn ending on a provider's context overflow takes the provider's words
    /// (and the size they state) from here. A turn's end clears it.
    too_long: Option<String>,
    /// Whether this run has sent a main-thread model request through our gateway,
    /// excluding Claude Code's side requests (such as token counting).
    gateway_seen: bool,
    /// A policy refusal must also end an unsent prompt as failed, not interrupted.
    policy_refusal: Option<String>,
    /// The newest turn whose rows the runner holds: a whole pass over the file, begun once
    /// that turn had ended, handed the runner every row the file held ([`State::stored`]).
    /// A turn's ending is told only from then on ([`ClaudeCodeHost::turn_ending`]), so a
    /// run never ends ahead of its last messages.
    stored_through: u64,
    /// The newest whole pass, while nothing changed since: the turn count it began at, and
    /// what it said of the newest answer ([`Pass`]). A later pass that finds nothing new
    /// stands on it.
    last_pass: Option<(u64, Pass)>,
    /// How the newest turn ended, which says what its rows wait for.
    last_end: Option<TurnEnd>,
    /// The prompts Claude Code reported `started` (`command_lifecycle`) since its last
    /// turn ended, in order: the ones the next turn (`system/init`) takes in together.
    opening: Vec<String>,
    /// How many prompts were written to the session.
    written: u64,
}

/// What a whole pass over a session's file took in of its newest answer.
#[derive(Clone, Copy, Debug)]
struct Pass {
    /// A turn ran as the pass began, so the newest request's answer, which may still be
    /// being written, was left out.
    busy: bool,
    /// The runner now holds the newest answer the file holds: with the session idle, the
    /// newest request's answer, once written; while a turn runs, every answer, once the
    /// running turn's own request (which carries every earlier answer) is the newest, or
    /// once all the rows of that request's answer are written.
    /// (One case reads wrong: a turn started at once after a turn whose answer Claude Code
    /// had not yet written. Its answer is then stored with the next request, after the
    /// turn's end, and its message publishes nothing.)
    taken: bool,
}

/// How a session's newest turn ended ([`State::last_end`]).
#[derive(Clone, Copy)]
struct TurnEnd {
    turn: u64,
    at: Instant,
    /// The turn completed: its answer is the last row it writes, and Claude Code can write
    /// it a moment after reporting the turn's `result`.
    completed: bool,
    /// The process exited: its rows are taken once its settle window has passed.
    exited: bool,
}

/// The running process: its input, and the authority to signal it. The input has a lock
/// of its own, so a write blocked on a process that stopped reading never holds up the
/// signals that stop it.
struct Live {
    /// `None` once closed: by a stop, or after a write that didn't finish.
    stdin: tokio::sync::Mutex<Option<tokio::process::ChildStdin>>,
    owned: thalamus_harness::process_identity::OwnedProcess,
    exited: tokio::sync::watch::Receiver<bool>,
    /// The process's start count.
    generation: u64,
}

impl Live {
    fn running(&self) -> bool {
        !*self.exited.borrow()
    }
}

/// What this host handed the runner of a session's history, as the journal named it:
/// how many entries, how many of those were settled history then (which the journal
/// never renames nor moves), each later entry's id fingerprint, and the newest id. A pass
/// whose journal still begins with these, while the runner's newest entry is still the
/// last of them, takes in only what follows, without reading the runner's whole entry
/// index. Only the entries since the settled ones are fingerprinted and compared, so a
/// pass costs time in proportion to the history since the newest compaction boundary,
/// never the whole history.
struct Handed {
    len: usize,
    settled: usize,
    prints: Vec<u64>,
    newest: Option<String>,
}

fn fingerprint(mid: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    mid.hash(&mut hasher);
    hasher.finish()
}

/// An identity of the tool definitions `tools`, which the module's tool lane keeps a
/// session's lane under ([`super::mcp::ModuleLane::session`]).
fn plan_id(tools: &Value) -> String {
    Sha256::digest(tools.to_string().as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The tools a session's process starts on: those of the plan change the host puts on
/// it (`installing`), else those of the plan in effect, which `surface` holds.
fn start_tools(installing: Option<&Installing>, surface: &Value) -> Value {
    installing.map_or_else(|| surface["tools"].clone(), |change| change.tools.clone())
}

/// A tool's description and schema, as a model request carries it.
type Definition = (Value, Value);

/// The plan tools a main-thread request offers, as Claude Code `sent` it: by the names the
/// model sees, each with its description and schema. Claude Code's own placeholder is left
/// out; a tool from elsewhere keeps its name.
fn offered_tools(sent: &Value) -> std::collections::BTreeMap<String, Definition> {
    sent["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| {
            let name = tool["name"].as_str()?;
            if name == super::gateway::PLACEHOLDER_TOOL {
                return None;
            }
            let name = super::tool_names::model_name(name).unwrap_or(name);
            Some((
                name.to_owned(),
                (tool["description"].clone(), tool["input_schema"].clone()),
            ))
        })
        .collect()
}

/// The plan tool definitions `tools`, as the MCP server lists them and so as Claude Code
/// offers them to the model.
fn plan_tools(tools: &Value) -> std::collections::BTreeMap<String, Definition> {
    tools
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(super::mcp::listed)
        .filter_map(|tool| {
            Some((
                tool["name"].as_str()?.to_owned(),
                (tool["description"].clone(), tool["inputSchema"].clone()),
            ))
        })
        .collect()
}

/// Whether a request offering `offered` shows its process took the change to `tools` from
/// `previous`: it offers every one of the change's names, and nothing but those and the
/// ones the change replaces. Claude Code 2.1.318 keeps removed tools and retained tools'
/// saved definitions in later requests, so the gateway renders definitions from the
/// applied plan; only membership is verified here.
fn took(
    offered: &std::collections::BTreeMap<String, Definition>,
    tools: &Value,
    previous: &Value,
) -> bool {
    let tools = plan_tools(tools);
    let previous = plan_tools(previous);
    tools.keys().all(|name| offered.contains_key(name))
        && offered
            .keys()
            .all(|name| tools.contains_key(name) || previous.contains_key(name))
}

impl Handed {
    /// What handing the runner every entry of `history` hands it, each entry named as
    /// `named` says.
    fn of(history: &super::journal::HistoryView, named: Named) -> Self {
        let len = history.len();
        let settled = history.settled_len().min(len);
        Self {
            len,
            settled,
            prints: (settled..len)
                .map(|at| entry_print(history, named, at))
                .collect(),
            newest: len
                .checked_sub(1)
                .map(|last| named.mid(history, last).to_owned()),
        }
    }

    /// Whether the journal's `history` begins with what was handed. The entries that were
    /// settled when handed still are, unchanged; only the later ones are compared.
    fn begins(&self, history: &super::journal::HistoryView, named: Named) -> bool {
        history.len() >= self.len
            && (self.settled..self.len)
                .zip(&self.prints)
                .all(|(at, print)| entry_print(history, named, at) == *print)
    }
}

/// Which id a pass hands an entry under: its id, or its hash id for tests that follow a
/// session as the module named entries before it used provider message ids
/// ([`HASH_IDS`]).
#[derive(Clone, Copy)]
struct Named {
    hash_ids: bool,
}

impl Named {
    fn mid<'a>(self, history: &'a super::journal::HistoryView, at: usize) -> &'a str {
        if self.hash_ids {
            history.hash_mid(at)
        } else {
            history.mid(at)
        }
    }

    fn entry(self, history: &super::journal::HistoryView, at: usize) -> super::journal::EntryRef {
        let entry = history.entry(at);
        if self.hash_ids {
            super::journal::EntryRef {
                mid: entry.hash_mid.clone(),
                ..entry
            }
        } else {
            entry
        }
    }
}

/// How many of the runner's stored entries `stored` (oldest first) the session file's
/// entries still agree with, counted from the first: the entry at each position has the id
/// `mids` names there, and the message `bodies` holds under that id is the one the runner
/// stored under the entry's digest.
///
/// The runner stores each message under the digest of its served form, not of the bytes
/// Claude Code wrote ([`served_if_unchanged`]). Under `cleans_replies` a model reply is
/// served without the tag number the model echoed at the start of its text, so a reply
/// that echoed one is stored under a digest its raw bytes never have. The file's message
/// is therefore brought to its served form before the digests are compared; comparing
/// the raw message's digest judged every such reply changed, so each read of an unchanged
/// file cut the history back to just before the first one and stored the rest again.
///
/// [`served_if_unchanged`]: crate::runner::store::harness_content::served_if_unchanged
pub(crate) fn agreed_prefix<'a>(
    stored: &[crate::runner::store::entries::Entry],
    mids: impl IntoIterator<Item = &'a str>,
    bodies: &HashMap<String, Value>,
    cleans_replies: bool,
) -> usize {
    stored
        .iter()
        .zip(mids)
        .take_while(|(held, mid)| {
            held.mid == *mid
                && bodies.get(*mid).is_some_and(|body| {
                    crate::runner::store::harness_content::served_if_unchanged(
                        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                        cleans_replies,
                        body,
                        &held.entry_digest,
                    )
                    .is_ok_and(|served| served.is_some())
                })
        })
        .count()
}

/// The fingerprint of the entry at `at` of `history`, by its id and its message's hash.
fn entry_print(history: &super::journal::HistoryView, named: Named, at: usize) -> u64 {
    fingerprint(&format!(
        "{}/{}",
        named.mid(history, at),
        history.body_hash(at)
    ))
}

struct Session {
    reference: String,
    id: uuid::Uuid,
    project: PathBuf,
    model: String,
    folder: PathBuf,
    file: PathBuf,
    /// The secret the running process was launched with, which its model requests carry.
    launch_secret: Mutex<Option<super::gateway::LaunchSecret>>,
    state: Mutex<State>,
    /// The running process, if any. Held only for a moment, never across I/O.
    process: Mutex<Option<Arc<Live>>>,
    /// One start of a process at a time.
    starting: tokio::sync::Mutex<()>,
    journal: tokio::sync::Mutex<Journal>,
    /// What this host handed the runner, when it knows.
    handed: Mutex<Option<Handed>>,
    /// One pass over the session file at a time.
    syncing: tokio::sync::Mutex<()>,
    wake: tokio::sync::Notify,
    closed: AtomicBool,
    /// When a delivery first found the session's earlier Claude Code not yet proven gone;
    /// cleared once it is.
    barrier_since: Mutex<Option<Instant>>,
    /// The provider message ids of the main-thread responses the gateway saw make each
    /// tool call, by the call's `tool_use` id: what keys a call when Claude Code asks for
    /// its tool ([`SessionKeys`]). Kept in memory only; the session file holds the same
    /// once Claude Code wrote the response.
    tool_uses: Mutex<HashMap<String, std::collections::BTreeSet<String>>>,
    /// The reasoning tokens each of the newest main-thread responses reported, by provider
    /// message id, as the gateway saw the response come whole: `None` for one that reported
    /// none. The newest [`REASONING_KEPT`] are kept, in memory only.
    reasoning: Mutex<std::collections::VecDeque<(String, Option<u64>)>>,
    /// Recent gateway timings, joined to answers or API-error rows during intake.
    observed_steps: Mutex<std::collections::VecDeque<ObservedStep>>,
    /// Where the gateway's live frames of the session's responses go: the task passing
    /// them on to the runner ([`forward_live`]), started with the first frame.
    live: Mutex<Option<tokio::sync::mpsc::UnboundedSender<super::gateway::LiveFrame>>>,
    /// The plan the running process was launched with, once one was.
    launched: Mutex<Option<LaunchedPlan>>,
    /// The plan change whose tools the host puts on the session's process, until the
    /// next run's first model request shows whether the process took them
    /// ([`ClaudeCodeHost::install_tools`]).
    installing: Mutex<Option<Installing>>,
    /// The model and effort of the session's newest run, once a prompt went out since the
    /// host took the session ([`ClaudeCodeHost::select`]).
    selection: Mutex<Option<RunSelection>>,
    /// The model steps of the session's newest run, as the gateway saw its responses
    /// ([`RunSteps`]).
    steps: Mutex<RunSteps>,
    /// The rule taking Claude Code's image notes out of the session's model requests, when
    /// the session was recorded with host-text rules that say so. The session's journal
    /// takes them out of every message it reads by the same rule.
    image_notes: Option<super::journal::image_note::Notes>,
    /// Whether the continuations a run's output cap held are taken out of the session's
    /// model requests, as its recorded host-text rules say. The session's journal takes
    /// them out of every message it reads by the same rule.
    continuations_out: bool,
}

/// The model steps of a session's newest run, numbered as the gateway sees the run's
/// main-thread responses: what the per-call gate and the gateway hold the run's step limit
/// (`stop_when.max_steps`) by. Claude Code stores a step only once its calls ran and the
/// next request went out, so the stored count comes too late to stop a call of the run's
/// last step. A response cut before its end, refused or retried is no step, and neither is
/// one Claude Code writes itself (its `<synthetic>` rows never reach the gateway). Kept in
/// memory only, from the prompt that starts the run on: a module restart ends the run.
#[derive(Debug, Default)]
struct RunSteps {
    /// The provider message ids of the run's responses that came whole, in order.
    completed: Vec<String>,
    /// How many content blocks each response that came whole holds, by provider message
    /// id: an answer is whole in the session file once its rows hold that many
    /// ([`RunSteps::whole`]).
    blocks: HashMap<String, usize>,
    /// When each of the run's responses ended, whole or not, by provider message id.
    ended: HashMap<String, Instant>,
    /// The answers whose rows the host is waiting for Claude Code to write, so it can store
    /// them at once ([`store_when_written`]): one waiter each.
    awaited: std::collections::HashSet<String>,
    /// The step each of the run's responses that made a tool call is, by provider message
    /// id: numbered when its first call was seen, before any call of it can reach the gate.
    numbered: HashMap<String, u64>,
    /// The calls of the run that the gate refused unrun because the run's last allowed step
    /// made them, by call key, as it refused each: what finishes such a call when the run
    /// ends with its result never stored ([`Host::step_limit_refusals`]).
    refused: HashMap<String, crate::runner::host::StepLimitRefusal>,
    /// Whether the log already says the session's output cap lowered a thinking budget of
    /// this run's requests: it says so once per run.
    budget_lowered_logged: bool,
}

impl RunSteps {
    /// Response `message` came whole, holding `blocks` content blocks: it is a step of the
    /// run.
    fn complete(&mut self, message: &str, blocks: usize) {
        if !self.completed.iter().any(|done| done == message) {
            self.completed.push(message.to_owned());
        }
        self.blocks.insert(message.to_owned(), blocks);
        self.ended
            .entry(message.to_owned())
            .or_insert_with(Instant::now);
    }

    /// Whether the rows of answer `message` that the session file holds, `rows` content
    /// blocks of it, are the whole response the gateway saw come. Claude Code writes an
    /// answer's rows, one per content block, only once its response has ended, so the
    /// file can hold some of them and not yet the rest.
    fn whole(&self, message: &str, rows: usize) -> bool {
        self.blocks
            .get(message)
            .is_some_and(|blocks| *blocks == rows)
    }

    /// Response `message` made a tool call: the step it is, numbered once. A response still
    /// streaming is the step after the run's completed ones.
    fn number(&mut self, message: &str) -> u64 {
        let step = match self.completed.iter().position(|done| done == message) {
            Some(at) => at as u64 + 1,
            None => self.completed.len() as u64 + 1,
        };
        *self.numbered.entry(message.to_owned()).or_insert(step)
    }
}

/// Claude Code 2.1.318's named effort levels: its `turn.step` hook refuses any other, a
/// number included.
const EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

/// The wire API every model of a Claude Code session is driven with.
const ROUTE: &str = "anthropic.messages";

/// The context window and output limit, in tokens, of each Claude 5 or later model Claude
/// Code 2.1.318 runs, as that release itself gives them: the window is what its
/// `get_context_usage` control request reports as `maxTokens` for the model, and the output
/// limit is the `max_tokens` it puts on the model's requests (its request journal records
/// it). The models are the Claude 5 and later ids the 2.1.318 binary names. The real test
/// `real_claude_code_reports_the_model_limits_the_host_lists` holds the table to the
/// pinned release, so moving the pin fails it until the table is read again. A model the
/// table doesn't list has no limits ([`Host::model_limits`]): its session's compaction is
/// refused, never sized by a guess.
pub const MODEL_LIMITS: &[(&str, u64, u64)] = &[
    ("claude-fable-5", 1_000_000, 64_000),
    ("claude-fable-5-1", 1_000_000, 64_000),
    ("claude-haiku-5-5", 1_000_000, 128_000),
    ("claude-mythos-5", 1_000_000, 64_000),
    ("claude-mythos-5-1", 1_000_000, 64_000),
    ("claude-opus-5", 1_000_000, 64_000),
    ("claude-opus-5-5", 1_000_000, 128_000),
    ("claude-sonnet-5", 1_000_000, 64_000),
    ("claude-sonnet-5-5", 1_000_000, 128_000),
];

/// `model`'s window and output limit ([`MODEL_LIMITS`]), when the table lists it.
fn model_limits(model: &crate::management::OpenModel) -> Option<(u64, u64)> {
    if model.provider != PROVIDER {
        return None;
    }
    MODEL_LIMITS
        .iter()
        .find(|(id, _, _)| *id == model.id)
        .map(|(_, window, output)| (*window, *output))
}

/// Whether `id` names an Anthropic model by its full id (`claude-opus-4-5`), not by one
/// of Claude Code's aliases (`sonnet`, `opus[1m]`, `best`): Claude Code resolves an alias
/// to an id of its own choosing, which the gateway couldn't check a request against.
fn full_model_id(id: &str) -> bool {
    id.strip_prefix("claude-").is_some_and(|rest| {
        !rest.is_empty()
            && rest
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '.')
    })
}

/// The model and effort a session's newest run runs under, and the prompts that may start
/// its turns: the prompt that started the run and the steers that joined it, by the uuid
/// each went to stdin under. The host writes it to the session's run selection file
/// before each of those prompts goes out ([`process::write_run_selection`]). The mod's
/// `turn.step` hook sets that model, and that effort when the run names one, on every
/// model request of a turn one of those prompts started, and leaves any other turn's
/// requests alone. The gateway holds a main-thread request that doesn't carry them
/// ([`selection_mismatch`]).
#[derive(Clone, Debug, PartialEq, Eq)]
struct RunSelection {
    prompts: Vec<String>,
    /// The full model id: the one the run asked for, else the one the session's process
    /// was launched with (`--model`).
    model: String,
    /// The effort level the run named, one of [`EFFORTS`]. `None` leaves each request at
    /// the effort Claude Code renders, which is then not checked.
    effort: Option<String>,
}

impl RunSelection {
    /// The run selection file's content, as the mod reads it.
    fn file(&self) -> Value {
        let mut file = json!({"prompts": self.prompts, "model": self.model});
        if let Some(effort) = &self.effort {
            file["effort"] = json!(effort);
        }
        file
    }
}

/// Why a main-thread request to `model`, as Claude Code `sent` it, doesn't carry what its
/// run selected: the reason code it is held with, and what differs. The model is compared
/// as the full id, and the effort (`output_config.effort`) only when the run names one.
fn selection_mismatch(
    selection: &RunSelection,
    model: &str,
    sent: &Value,
) -> Option<(&'static str, String)> {
    if model != selection.model {
        return Some((
            super::gateway::MODEL_MISMATCH,
            format!(
                "the request goes to the model {model}, and its run to {}",
                selection.model
            ),
        ));
    }
    let effort = selection.effort.as_deref()?;
    let sent = sent["output_config"]["effort"].as_str();
    (sent != Some(effort)).then(|| {
        (
            super::gateway::EFFORT_MISMATCH,
            format!(
                "the request's effort is {}, and its run's {effort}",
                sent.unwrap_or("absent")
            ),
        )
    })
}

/// A plan change's tools, put on a session's process between runs.
#[derive(Clone, Debug)]
struct Installing {
    /// The change's generation, as the runner offered it.
    generation: u64,
    /// Whether the change is `required`: nothing may run on the tools it replaces.
    required: bool,
    /// The change's tool definitions, which the MCP server lists meanwhile.
    tools: Value,
    /// The tool definitions of the plan in effect, which the server lists again if the
    /// change is put back.
    previous: Value,
    /// The session's process didn't take the tools, so the next start of a process for
    /// the session starts on them, also when one runs ([`ClaudeCodeHost::ensure_running`]).
    relaunch: bool,
    /// For tests: the MCP server lists [`Self::previous`] to the running process, as if
    /// it hadn't taken the change ([`STALE_LISTS`]).
    #[cfg(test)]
    stale: bool,
}

/// What one launch of a session's process was given of its plan.
#[derive(Clone, Debug)]
struct LaunchedPlan {
    /// What the launch wrote to `--system-prompt-file`. Each of the process's main-thread
    /// requests carries it as one `system` block, the block the gateway renders the plan's
    /// system text into.
    system: String,
    /// The tool definitions the launch was made for: the MCP server lists them while the
    /// plan they belong to is in effect, and Claude Code lists them only when it starts.
    tools: Value,
}

impl Session {
    fn handle(&self) -> SessionId {
        SessionId(self.id.to_string())
    }

    fn mark(&self, change: impl FnOnce(&mut State)) {
        {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            change(&mut state);
            state.dirty = true;
        }
        self.wake.notify_one();
    }

    /// Have the follower's next timed pass read the file again, without waking it now.
    /// A pass that couldn't finish uses this: waking the follower from within its own
    /// pass would start the next pass at once, so a store that stays busy, or a request
    /// not yet whole in the file, would be retried in a tight loop instead of at the
    /// follower's pace.
    fn retry_later(&self) {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).dirty = true;
    }

    /// The process that runs now, if one does.
    fn running(&self) -> Option<Arc<Live>> {
        self.process
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .filter(|live| live.running())
    }
}

fn policy_ending(why: &str) -> TurnEnding {
    let code = super::gateway::HOST_POLICY_REFUSED;
    TurnEnding::Failed(Box::new(
        cortexkit_role_llm_runner::run::RunError::new("runner", why, code).with_reason(code),
    ))
}

impl State {
    fn process_ending(&self) -> TurnEnding {
        match &self.policy_refusal {
            Some(why) => policy_ending(why),
            None => TurnEnding::Interrupted,
        }
    }
    /// Register a prompt written, or about to be written, to the process started
    /// `generation`-th. A prompt for a process that already exited can never be taken,
    /// so it ends at once, as the exit ended the prompts that process held. Prompts that
    /// ended long ago are forgotten here.
    fn register(&mut self, uuid: String, generation: u64) {
        self.forget_ended(Instant::now());
        let mut prompt = Prompt::queued(generation);
        self.written += 1;
        prompt.seq = self.written;
        if generation != self.generation || !self.alive {
            let ending = if generation == self.generation {
                self.process_ending()
            } else {
                TurnEnding::Interrupted
            };
            prompt.end(self.turns, ending);
        }
        self.prompts.insert(uuid, prompt);
    }

    /// [`Self::register`] for a steer written into the session's open run.
    fn register_steer(&mut self, uuid: String, generation: u64) {
        self.register(uuid.clone(), generation);
        if let Some(prompt) = self.prompts.get_mut(&uuid) {
            prompt.steer = true;
        }
    }

    /// A steer handed to the running process that no turn has ended yet. Claude Code takes
    /// a stdin message written while a turn runs at that turn's next model request; when
    /// the turn's last request was already on its way, it ends the turn with its `result`
    /// and then runs one more turn for the message (`command_lifecycle` reports it
    /// `queued` until that turn takes it). That turn is part of the run the steer joined,
    /// so until it ends the session counts as busy and the run stays open.
    fn steer_open(&self) -> bool {
        self.alive
            && self.prompts.values().any(|prompt| {
                prompt.steer && prompt.generation == self.generation && prompt.ending.is_none()
            })
    }

    /// A turn of the process started `generation`-th was stopped (Claude Code's interrupt).
    /// Claude Code then starts a turn of its own for every stdin message it still holds
    /// queued, rather than dropping it. A steer it had already taken in, which its
    /// `command_lifecycle` reported `started` before the stopped turn's `result`, was part
    /// of the stopped turn and ends with it. One still `queued` was never part of that turn:
    /// it is released from the stopped run, so the run ends at once, and the turn Claude
    /// Code runs for it is told as the turn of an ordinary prompt. Every prompt still
    /// queued at the stop, steer or not, is noted with the stopped turn: Claude Code takes
    /// all of them into its next turn together ([`State::opening`]).
    fn release_untaken_steers(&mut self, generation: u64) {
        let turn = self.turns;
        for prompt in self.prompts.values_mut() {
            if prompt.generation == generation
                && prompt.progress == Progress::Queued
                && prompt.ending.is_none()
            {
                prompt.queued_at_stop = Some(turn);
                if prompt.steer {
                    prompt.steer = false;
                    prompt.released = true;
                }
            }
        }
    }

    /// Claude Code took the prompt `uuid` in (`command_lifecycle` `started`). One taken
    /// while no turn runs opens the next turn with the others taken since the last turn
    /// ended; one taken while a turn runs joins that turn at its next request.
    fn took_in(&mut self, uuid: String) {
        if !self.busy {
            self.opening.push(uuid);
        }
    }

    /// A turn opened (`system/init`): it took in the prompts reported `started` since the
    /// last turn ended. Claude Code 2.1.318 merges several such prompts into one user row,
    /// under the uuid of one of them, so each learns who it was taken in with.
    fn opened(&mut self) {
        let opening = std::mem::take(&mut self.opening);
        if opening.len() > 1 {
            let group: Arc<[String]> = opening.into();
            for uuid in group.iter() {
                if let Some(prompt) = self.prompts.get_mut(uuid) {
                    prompt.taken_with = Some(group.clone());
                }
            }
        }
        self.busy = true;
    }

    /// Forget the prompts that ended [`ENDED_PROMPT_KEPT`] or longer before `now`.
    fn forget_ended(&mut self, now: Instant) {
        self.prompts.retain(|_, prompt| {
            prompt
                .ended_at
                .is_none_or(|at| now.saturating_duration_since(at) < ENDED_PROMPT_KEPT)
        });
    }

    /// The process started `generation`-th exited: the turn it ran ended without its
    /// answer, and every prompt it was handed and hadn't finished ends with it, the ones
    /// still waiting their turn included. Claude Code never wrote those, so none is sent
    /// again; the runner ends their run, and its owner decides what to send next. Answers
    /// the steers the process never took in ([`ClaudeCodeHost::exited`] settles them).
    fn exited(&mut self, generation: u64) -> Vec<String> {
        if self.generation != generation {
            return Vec::new();
        }
        self.alive = false;
        self.busy = false;
        self.opening.clear();
        self.turns += 1;
        let turn = self.turns;
        let ending = self.process_ending();
        let mut untaken = Vec::new();
        for (uuid, prompt) in self.prompts.iter_mut() {
            if prompt.generation == generation
                && matches!(prompt.progress, Progress::Queued | Progress::Started)
                && prompt.ending.is_none()
            {
                if prompt.progress == Progress::Queued && (prompt.steer || prompt.released) {
                    untaken.push(uuid.clone());
                }
                prompt.end(turn, ending.clone());
            }
        }
        self.last_end = Some(TurnEnd {
            turn,
            at: Instant::now(),
            completed: false,
            exited: true,
        });
        self.settle_until = Some(Instant::now() + SETTLE);
        untaken
    }

    /// A whole pass, begun after `turns` turns had ended, handed the runner every row the
    /// file held, the newest answer among them as `pass` tells. The rows of those turns
    /// now count as stored, unless the newest one's rows may still be coming: the answer
    /// of a turn that completed, which Claude Code can write a moment after its `result`,
    /// or, when the next turn already runs, any answer its request doesn't carry yet;
    /// or the rows of a process that exited less than [`SETTLE`] ago. None waits longer
    /// than [`SETTLE`]. True when the stored turns grew.
    fn stored(&mut self, turns: u64, pass: Pass, now: Instant) -> bool {
        if turns <= self.stored_through {
            return false;
        }
        if let Some(end) = self.last_end.filter(|end| end.turn == turns) {
            let settled = now.saturating_duration_since(end.at) >= SETTLE;
            let answer_due = (end.completed || pass.busy) && !pass.taken;
            if !settled && (answer_due || end.exited) {
                return false;
            }
        }
        self.stored_through = turns;
        true
    }
}

/// The health caller Claude Code billing reports under ([`crate::health::Health::host_for`]).
const BILLING_HEALTH: &str = "claude_code_billing";

/// How often the billing's health is looked at again, so a session whose acknowledgement
/// became overdue is named within this long of the moment it did.
const BILLING_CHECK: Duration = Duration::from_secs(60);

/// The runner session a host key names: the runner keys a session's host
/// `runner:<session_ref>:<lineage number>`.
fn reference_of(key: &str) -> Option<&str> {
    key.strip_prefix("runner:")?
        .rsplit_once(':')
        .map(|(reference, _)| reference)
}

pub struct ClaudeCodeHost {
    #[cfg(test)]
    managed_settings_path: Mutex<Option<PathBuf>>,
    #[cfg(all(test, feature = "test-support"))]
    direct_model_standin: AtomicBool,
    config: super::Config,
    folder: PathBuf,
    /// The sessions declared to Astrocyte, in `roots.json` in [`Self::folder`].
    billing: super::billing::Billing,
    /// The module's health, which names a session Astrocyte is overdue to acknowledge.
    health: OnceLock<Arc<crate::health::Health>>,
    /// The time a test sets in the clock's place.
    #[cfg(test)]
    clock: Mutex<Option<u64>>,
    ledger: SharedLedger,
    gateway: RwLock<Option<String>>,
    tools: RwLock<Option<Tools>>,
    runner: OnceLock<Weak<Runner>>,
    version_checked: tokio::sync::Mutex<bool>,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    /// [`CLAUDE_CODE_BARRIER`], which tests shorten.
    barrier_bound: Mutex<Duration>,
    /// The questions this host's forks are asking now (`runner::fork::claude_code`).
    forks: Arc<crate::runner::fork::Forks>,
    /// The gateway's requests kept for forks and its way to the provider, once the
    /// gateway runs.
    fork_lane: RwLock<Option<Arc<super::gateway::ForkLane>>>,
    /// Per fork asking a question now: what stops its request when the fork ends.
    fork_stops: Mutex<HashMap<String, Arc<tokio::sync::Notify>>>,
    me: Weak<Self>,
}

impl ClaudeCodeHost {
    /// A host keeping its sessions' private folders under `<root>/claude-code`.
    pub fn new(ledger: SharedLedger, config: super::Config, root: &std::path::Path) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            #[cfg(test)]
            managed_settings_path: Mutex::new(None),
            #[cfg(all(test, feature = "test-support"))]
            direct_model_standin: AtomicBool::new(false),
            config,
            folder: root.join("claude-code"),
            billing: super::billing::Billing::new(&root.join("claude-code")),
            health: OnceLock::new(),
            #[cfg(test)]
            clock: Mutex::new(None),
            ledger,
            gateway: RwLock::new(None),
            tools: RwLock::new(None),
            runner: OnceLock::new(),
            version_checked: tokio::sync::Mutex::new(false),
            sessions: Mutex::new(HashMap::new()),
            barrier_bound: Mutex::new(CLAUDE_CODE_BARRIER),
            forks: Arc::default(),
            fork_lane: RwLock::new(None),
            fork_stops: Mutex::new(HashMap::new()),
            me: me.clone(),
        })
    }

    /// Tests only: hold a launch with health Degraded after `bound` rather than
    /// [`CLAUDE_CODE_BARRIER`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_barrier_bound(&self, bound: Duration) {
        *self.barrier_bound.lock().unwrap_or_else(|p| p.into_inner()) = bound;
    }

    /// Whether the Claude Code last launched for `session` is proven gone, so a new one may
    /// start: no launch was ever recorded, or an identity read finds no process with the
    /// recorded pid and start time. A failed read, or a record that can't be read, is not
    /// proof. Until proof comes this waits at most [`BARRIER_INLINE_WAIT`] and answers false;
    /// once the session has waited [`CLAUDE_CODE_BARRIER`] from its first ask, health is
    /// Degraded naming it, until a later ask finds the proof. Nothing here signals the
    /// earlier process: it is the module's or its supervisor's to stop.
    async fn earlier_launch_gone(&self, session: &Session) -> bool {
        let health_key = format!("claude_code_barrier:{}", session.reference);
        let since = *session
            .barrier_since
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_or_insert_with(Instant::now);
        let bound = *self.barrier_bound.lock().unwrap_or_else(|p| p.into_inner());
        let inline_until = Instant::now() + BARRIER_INLINE_WAIT;
        loop {
            let waiting = match process::earlier_launch(&session.folder) {
                Ok(None) => None,
                Ok(Some(earlier)) if thalamus_harness::process_identity::proven_gone(&earlier) => {
                    None
                }
                Ok(Some(earlier)) => Some(format!(
                    "Claude Code session {} waits for its earlier process {} (started {}) to be proven gone before it starts again",
                    session.reference, earlier.pid, earlier.start
                )),
                Err(error) => Some(format!(
                    "Claude Code session {} can't read its launch record, so its earlier process isn't proven gone: {error}",
                    session.reference
                )),
            };
            let Some(waiting) = waiting else {
                *session
                    .barrier_since
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()) = None;
                if let Some(health) = self.health.get() {
                    health.host_for(&health_key, None);
                }
                return true;
            };
            if since.elapsed() >= bound {
                if let Some(health) = self.health.get() {
                    health.host_for(&health_key, Some(waiting));
                }
            }
            if Instant::now() >= inline_until {
                return false;
            }
            tokio::time::sleep(BARRIER_POLL).await;
        }
    }

    /// The runner this host reports to.
    pub fn attach_runner(&self, runner: &Arc<Runner>) {
        let _ = self.runner.set(Arc::downgrade(runner));
        if let Err(error) = self.billing.refresh_owner_sessions(|reference| {
            runner
                .session(reference)
                .map(|record| record.map(|record| record.session))
                .map_err(|error| error.message)
        }) {
            tracing::warn!(target: "claude_code", %error, "billing session names could not be refreshed");
        }
    }

    /// The module's health, which reports Degraded, naming the session, while a done
    /// session's read acknowledgement is overdue (or the roots file can't be read). It is
    /// looked at now and every [`BILLING_CHECK`] while the host lives.
    pub fn set_health(&self, health: Arc<crate::health::Health>) {
        let _ = self.health.set(health);
        self.report_billing();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let host = self.me.clone();
            runtime.spawn(async move {
                loop {
                    tokio::time::sleep(BILLING_CHECK).await;
                    let Some(host) = host.upgrade() else {
                        return;
                    };
                    host.report_billing();
                }
            });
        }
    }

    /// The roots file that declares this host's sessions to Astrocyte.
    pub fn billing(&self) -> &super::billing::Billing {
        &self.billing
    }

    /// Tell the module's health what Claude Code billing is waiting for, if anything.
    fn report_billing(&self) {
        if let Some(health) = self.health.get() {
            health.host_for(BILLING_HEALTH, self.billing.health_reason(self.now_ms()));
        }
    }

    /// Now, in Unix milliseconds: the runner's clock once one is attached.
    fn now_ms(&self) -> u64 {
        #[cfg(test)]
        if let Some(now) = *self.clock.lock().unwrap_or_else(|p| p.into_inner()) {
            return now;
        }
        match self.runner() {
            Some(runner) => runner.now(),
            None => std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_millis() as u64),
        }
    }

    /// Put `now` in the clock's place for this host's billing (`None` gives the clock back),
    /// so a test reaches the hour a done session's folder waits without waiting it out.
    #[cfg(test)]
    pub(crate) fn set_clock(&self, now: Option<u64>) {
        *self.clock.lock().unwrap_or_else(|p| p.into_inner()) = now;
    }

    /// Declare `session` to Astrocyte, owned by `owner`, then `start` its process. The
    /// entry is written and synced before Claude Code can write a call into the session's
    /// folder, so Astrocyte always knows whose calls it reads. A declaration that fails
    /// starts nothing.
    fn declare_then_start<T>(
        &self,
        session: &Session,
        owner: &str,
        owner_session: &str,
        start: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        self.billing
            .declare(session.id, &session.reference, owner, owner_session)
            .map_err(|error| format!("the session couldn't be declared to Astrocyte: {error}"))?;
        start()
    }

    /// Whether the runner records the session `key` names as a head, whose folder is never
    /// deleted.
    fn recorded_head(&self, key: &str) -> bool {
        let Some(reference) = reference_of(key) else {
            return false;
        };
        self.runner()
            .and_then(|runner| runner.session(reference).ok().flatten())
            .is_some_and(|record| record.head)
    }

    /// Retire Claude Code session `id` as done, if it isn't yet, then delete its folder if
    /// Astrocyte's acknowledgement and the wait after it allow ([`super::billing`]).
    /// True once the folder and its entry are gone. A session the roots file doesn't list
    /// (one that ran before sessions were declared) is declared done first, owned as the
    /// runner records it; without that record its folder is kept.
    fn retire_and_delete(&self, key: &str, id: uuid::Uuid, now: u64) -> bool {
        let result = (|| -> Result<super::billing::Deletion, String> {
            if self.billing.retire(id, now)?.is_none() {
                if self.billing.session_folder(id)?.is_none() {
                    return Ok(super::billing::Deletion::Deleted);
                }
                let reference = reference_of(key).ok_or("the host key names no session")?;
                let record = self
                    .runner()
                    .ok_or("the runner isn't attached")?
                    .session(reference)
                    .map_err(|refusal| refusal.message)?
                    .ok_or("the runner holds no record of the session")?;
                let owner = super::billing::owner_principal(&record.owner.principal)?;
                self.billing
                    .declare(id, reference, &owner, &record.session)?;
                self.billing.retire(id, now)?;
            }
            self.billing.delete_if_read(id, now)
        })();
        match result {
            Ok(super::billing::Deletion::Deleted) => true,
            Ok(super::billing::Deletion::Waiting) => {
                tracing::debug!(target: "claude_code", session = %id, "the session's folder waits for Astrocyte's acknowledgement");
                false
            }
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %id, %error, "the session's folder is kept");
                false
            }
        }
    }

    /// The loopback address of the module's gateway (`Gateway::base_url`), which every
    /// model request of every session goes to. No process starts before it is known.
    pub fn set_gateway(&self, url: impl Into<String>) {
        #[cfg(all(test, feature = "test-support"))]
        self.direct_model_standin.store(false, Ordering::SeqCst);
        *self.gateway.write().unwrap_or_else(|p| p.into_inner()) = Some(url.into());
    }

    /// The gateway's way for forks of this host's sessions to the requests it keeps and to
    /// the provider (`Gateway::forks`).
    pub(crate) fn set_fork_lane(&self, lane: Arc<super::gateway::ForkLane>) {
        *self.fork_lane.write().unwrap_or_else(|p| p.into_inner()) = Some(lane);
    }

    pub(crate) fn fork_lane(&self) -> Option<Arc<super::gateway::ForkLane>> {
        self.fork_lane
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The questions this host's forks are asking now.
    pub(crate) fn fork_flights(&self) -> &Arc<crate::runner::fork::Forks> {
        &self.forks
    }

    /// Per fork asking a question now, what stops its request.
    pub(crate) fn fork_stops(&self) -> &Mutex<HashMap<String, Arc<tokio::sync::Notify>>> {
        &self.fork_stops
    }

    /// The full model id session `session_ref`'s newest run selected, if it has run here.
    pub(crate) fn selected_model(&self, session_ref: &str) -> Option<String> {
        let session = self.by_reference(session_ref)?;
        let selection = session.selection.lock().unwrap_or_else(|p| p.into_inner());
        selection.as_ref().map(|selection| selection.model.clone())
    }

    /// Some real-CLI fixtures put the model recorder directly at the gateway address.
    /// Only those fixtures lack a gateway that can observe their requests.
    #[cfg(all(test, feature = "test-support"))]
    pub(crate) fn use_direct_model_standin(&self) {
        if !self.direct_model_standin.swap(true, Ordering::SeqCst) {
            tracing::warn!(target: "claude_code", "test fixture bypasses gateway observation with a direct model stand-in");
        }
    }

    /// Whether the host learns of model requests from its gateway.
    #[cfg(not(all(test, feature = "test-support")))]
    fn observes_gateway(&self) -> bool {
        true
    }

    /// [`Self::observes_gateway`] in a test build, where a fixture can send requests
    /// straight to a model stand-in ([`Self::use_direct_model_standin`]).
    #[cfg(all(test, feature = "test-support"))]
    fn observes_gateway(&self) -> bool {
        !self.direct_model_standin.load(Ordering::SeqCst)
    }

    /// The module's MCP server for the sessions' plan tools. No process starts before
    /// it is known.
    pub fn set_tools(&self, tools: Tools) {
        *self.tools.write().unwrap_or_else(|p| p.into_inner()) = Some(tools);
    }

    /// The runner session hosted as Claude Code session `session_id` (the id Claude Code
    /// sends in `x-claude-code-session-id`), if this host hosts it.
    pub fn hosted(&self, session_id: &str) -> Option<String> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.id.to_string() == session_id)
            .map(|session| session.reference.clone())
    }

    /// Stop every session's process and forget the sessions, as the module does when it
    /// stops: each session resumes from its file when the next module relaunches it.
    pub async fn shutdown(&self) {
        let sessions: Vec<Arc<Session>> = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain()
            .map(|(_, session)| session)
            .collect();
        for session in sessions {
            session.closed.store(true, Ordering::SeqCst);
            session.wake.notify_one();
            Self::stop_process(&session).await;
        }
    }

    fn runner(&self) -> Option<Arc<Runner>> {
        self.runner.get().and_then(Weak::upgrade)
    }

    /// Where the attached runner's hand-outs of plan tool calls stand, asked by a session's
    /// journal before each read ([`Journal::noting_reads`]).
    fn read_marks(&self) -> super::journal::ReadMarks {
        let me = self.me.clone();
        Arc::new(move || me.upgrade()?.runner().map(|runner| runner.dispatch_mark()))
    }

    /// `session` is no longer hosted here: the MCP server stops serving it and stops the
    /// calls it still runs, and its record of the plan its calls ran on goes, so a later
    /// registration of the same Claude Code session starts on a lane of its own plan.
    fn ended(&self, session: &Session) {
        if let Some(tools) = self
            .tools
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            tools.server.release(&session.id.to_string());
            tools
                .lane
                .ended(&session.reference, &session.id.to_string());
        }
    }

    /// Stop every tool call of `session` still out, as a cancel of its run or an
    /// interrupting send asks ([`super::mcp::ModuleLane::stop_calls`]).
    async fn stop_calls(&self, session: &Session) {
        let lane = self
            .tools
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|tools| tools.lane.clone());
        if let Some(lane) = lane {
            lane.stop_calls(&session.reference).await;
        }
    }

    fn session(&self, key: &str) -> Option<Arc<Session>> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(key)
            .cloned()
    }

    /// `key`'s session, when it is the one named `session`.
    fn matching(&self, key: &str, session: &SessionId) -> Option<Arc<Session>> {
        self.session(key).filter(|found| found.handle() == *session)
    }

    /// The rows of `session`'s history after message `after` (all of them when `None`), as
    /// its compaction reads them ([`Journal::transcript`]): only finished messages, so the
    /// answer of a turn still running counts once all its rows are written, as a pass
    /// hands it to the runner ([`Self::sync`]). `None` when `after` isn't in the history.
    async fn history_rows(
        &self,
        key: &str,
        session: &SessionId,
        after: Option<&str>,
    ) -> Result<Option<Vec<Value>>, ReadError> {
        let found = self.matching(key, session).ok_or(ReadError::SessionGone)?;
        let busy = found.state.lock().unwrap_or_else(|p| p.into_inner()).busy;
        let mut journal = found.journal.lock().await;
        let unreadable = |error: JournalError| {
            tracing::warn!(target: "claude_code", session = %found.reference, %error,
                "the session's history couldn't be read for its compaction");
            ReadError::TransportUnavailable
        };
        journal.refresh().map_err(unreadable)?;
        let reply_whole = busy
            && journal.latest_reply().is_some_and(|(mid, rows)| {
                found
                    .steps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .whole(mid, rows)
            });
        journal
            .transcript(!busy || reply_whole, after)
            .map_err(unreadable)
    }

    /// Whether `session_ref`'s model requests render from its compaction view: its plan
    /// names a compaction provider, and this host renders views ([`Host::renders_compaction`]).
    pub(crate) fn compacts(&self, session_ref: &str) -> bool {
        let Some(runner) = self.runner() else {
            return false;
        };
        runner.implements_compaction_for(super::HARNESS)
            && runner
                .session(session_ref)
                .ok()
                .flatten()
                .is_some_and(|session| session.compaction.is_some())
    }

    /// The entry each message of a model request of `session_ref` is, given `hashes`, each
    /// message's content hash as Claude Code sends it ([`super::journal::message_hash`]), in
    /// request order: its id, its ordinal in the session's history and the part id of each
    /// of its blocks (`None` for a `tool_result`, part of its call's tool part). `None` for
    /// a message the history doesn't hold yet: a request's journal entry, which names its
    /// newest messages, comes a moment after the request. Answered at once from what the
    /// session file holds now, never waiting: while the session's history is being read
    /// for another caller, every message is `None` this time, and the gateway asks again.
    pub(crate) async fn known_messages(
        &self,
        session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownMessage>>, String> {
        let session = self
            .by_reference(session_ref)
            .ok_or("the session is no longer hosted")?;
        let busy = session.state.lock().unwrap_or_else(|p| p.into_inner()).busy;
        let Ok(mut journal) = session.journal.try_lock() else {
            return Ok(vec![None; hashes.len()]);
        };
        journal.refresh().map_err(|error| error.to_string())?;
        let reply_whole = busy
            && journal.latest_reply().is_some_and(|(mid, rows)| {
                session
                    .steps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .whole(mid, rows)
            });
        Ok(journal
            .known(!busy || reply_whole, hashes)
            .map_err(|error| error.to_string())?
            .into_iter()
            .map(|known| {
                known.map(|known| KnownMessage {
                    mid: known.mid,
                    ordinal: known.ordinal,
                    parts: known.parts,
                })
            })
            .collect())
    }

    /// The estimated heap each structure of `session_ref`'s journal holds, largest first
    /// ([`Journal::heap_sizes`]): for the step-cost measurement's memory report.
    #[cfg(test)]
    pub(crate) async fn journal_heap_sizes(
        &self,
        session_ref: &str,
    ) -> Vec<(&'static str, usize, usize)> {
        let session = self
            .by_reference(session_ref)
            .expect("the session is hosted");
        let journal = session.journal.lock().await;
        journal.heap_sizes()
    }

    /// The messages of `session_ref`'s history from after its applied view's cut up to
    /// compaction marker `marker`, oldest first, each in the bytes Claude Code sends it in
    /// when it isn't a request's last message: what a request after the marker no longer
    /// carries. Refused for a marker the session file holds no compaction of: only the
    /// runner has Claude Code write one ([`Host::place_marker`]).
    pub(crate) async fn marker_messages(
        &self,
        session_ref: &str,
        marker: &WrittenMarker,
    ) -> Result<Vec<Vec<u8>>, String> {
        let session = self
            .by_reference(session_ref)
            .ok_or("the session is no longer hosted")?;
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let cut = runner
            .compaction_cut(session_ref)
            .map_err(|refusal| refusal.message)?;
        let text = super::journal::marker::text(&marker.id, marker.checkpoint);
        let mut journal = session.journal.lock().await;
        journal.refresh().map_err(|error| error.to_string())?;
        journal
            .marker_messages(&text, cut.as_deref())
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("the session holds no compaction marker {}", marker.id))
    }

    /// The render plan of `session_ref`'s next model request, rendered at `at_ms` by the
    /// host's clock: the runner's compaction step over the surface in effect
    /// ([`Runner::compaction_step`]). `None` for a session whose plan names no compaction
    /// provider; `Err` with the refusal's code when the step is refused, which the runner
    /// has then recorded against the session's run.
    pub(crate) async fn compaction_step(
        &self,
        session_ref: &str,
        at_ms: u64,
    ) -> Result<Option<(crate::neutral::plan::HostPlan, u32)>, String> {
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let surface = runner
            .surface_in_effect(session_ref)
            .await
            .map_err(|refusal| refusal.code)?;
        let digest = crate::runner::store::transcript::digest(
            &json!({"system": surface["system_text"], "tools": surface["tools"]}),
        );
        let system = surface["system_text"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        match runner
            .compaction_step(
                session_ref,
                &digest,
                Some((&system, &surface["tools"])),
                Some(at_ms),
                // A plan change goes in effect between runs on this host, never offered
                // at a run's first request.
                None,
            )
            .await
        {
            Ok(step) => Ok(step.map(|step| (step.plan, step.render_epoch))),
            Err(refusal) => {
                tracing::warn!(target: "claude_code", session = %session_ref, code = %refusal.code,
                    message = %refusal.message, "a model step was refused");
                Err(refusal.code)
            }
        }
    }

    /// A model request of `session_ref` was refused for its compaction (`code`, `why`):
    /// never sent, so its run ends `error`, `compaction_unavailable`, once its turn ends.
    pub(crate) fn compaction_refused(&self, session_ref: &str, code: &str, why: &str) {
        tracing::warn!(target: "claude_code", session = %session_ref, code, why,
            "a model request was refused for its session's compaction; its run ends compaction_unavailable");
        if let Some(runner) = self.runner() {
            runner.refuse_step(session_ref, crate::runner::steps::COMPACTION_UNAVAILABLE);
        }
    }

    async fn checked_version(&self) -> Result<(), String> {
        let mut checked = self.version_checked.lock().await;
        if !*checked {
            process::check_version(&self.config.executable, &self.folder.join("version-check"))
                .await?;
            *checked = true;
        }
        Ok(())
    }

    fn check_managed_settings(&self) -> Result<(), String> {
        #[cfg(test)]
        if let Some(path) = self
            .managed_settings_path
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return self.check_managed_settings_at(&path);
        }
        self.check_managed_settings_at(managed_settings::platform_path())
    }

    #[cfg(test)]
    pub(crate) fn set_managed_settings_path(&self, path: PathBuf) {
        *self
            .managed_settings_path
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(path);
    }

    fn check_managed_settings_at(&self, path: &std::path::Path) -> Result<(), String> {
        let result = managed_settings::check(path);
        if let Some(health) = self.health.get() {
            health.host_for("claude-code-managed-policy", result.clone().err());
        }
        result.map_err(|why| format!("host_policy_refused: {why}"))
    }

    /// Start `session`'s process unless one runs, answering the running process's start
    /// count. A process that exited is replaced, with `--resume` once Claude Code has
    /// written the session file, and only once the process launched before it is proven
    /// gone ([`Self::earlier_launch_gone`]); until then nothing starts and the answer is
    /// [`StartError::Held`].
    async fn ensure_running(&self, session: &Arc<Session>) -> Result<u64, StartError> {
        let _start = session.starting.lock().await;
        #[cfg(test)]
        if PLAYED_PROCESSES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&session.reference)
        {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            if !state.alive {
                state.generation += 1;
                state.alive = true;
            }
            return Ok(state.generation);
        }
        if let Some(live) = session.running() {
            if !self.needs_new_tools(session) {
                return Ok(live.generation);
            }
            // Claude Code takes changed tools by asking for its tools again, or when it
            // starts: a process that doesn't offer the tools it must (a change applied
            // between runs that it didn't ask for, or that its first request showed it
            // hadn't taken) stops and starts again with `--resume`, on those tools, before
            // the next prompt is written.
            tracing::info!(target: "claude_code", session = %session.reference,
                "the session's process doesn't offer the plan's tools; Claude Code is started again on them");
            Self::stop_process(session).await;
        }
        if !self.earlier_launch_gone(session).await {
            return Err(StartError::Held);
        }
        self.check_managed_settings()?;
        let gateway = self
            .gateway
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or("the gateway isn't running")?;
        let tools = self
            .tools
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or("the MCP server isn't running")?;
        if let Some(problem) = self.config.plugin_problem() {
            return Err(LaunchPrerequisite::Configuration.start_error(problem));
        }
        let host: Arc<dyn Host> = self.me.upgrade().ok_or("the host is shutting down")?;
        self.checked_version()
            .await
            .map_err(|why| LaunchPrerequisite::Version.start_error(why))?;
        process::prepare_folder(&session.folder)
            .map_err(|why| LaunchPrerequisite::Configuration.start_error(why.to_string()))?;
        let runner = self.runner().ok_or("the runner isn't attached")?;
        // The plan's system text and tools, as the runner froze them for the session.
        let surface = runner
            .surface_on_record(&session.reference)
            .map_err(|refusal| refusal.message)?;
        // The tools the process starts on: a plan change's being put on it, else the
        // plan in effect's.
        let installing = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let tools_offered = start_tools(installing.as_ref(), &surface);
        #[cfg(test)]
        if installing.is_some()
            && FAILED_RELAUNCHES
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&session.reference)
        {
            return Err("the test failed this start of Claude Code".into());
        }
        // The session's owner as the runner records it (the module that adopted a head,
        // once one did), which the roots file declares.
        let record = runner
            .session(&session.reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("the runner holds no record of the session")?;
        let owner = super::billing::owner_principal(&record.owner.principal)?;
        // The launch's MCP token and secret are registered before Claude Code starts, so its
        // first tool listing and model request find them. Its calls run in a lane of the
        // tools this process is started with. Requests carrying an earlier launch's secret
        // are refused from now on.
        let claude_session = session.id.to_string();
        let registration = register_launch(
            session,
            &tools.server,
            tools.lane.session(
                &session.reference,
                &claude_session,
                host,
                &plan_id(&tools_offered),
                Arc::new(SessionKeys {
                    session: Arc::downgrade(session),
                    host: self.me.clone(),
                }),
            ),
        );
        let spec = Spec {
            executable: self.config.executable.clone(),
            folder: session.folder.clone(),
            project: session.project.clone(),
            session: session.id,
            resume: session.file.exists(),
            model: session.model.clone(),
            system: surface["system_text"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            mcp_config: super::mcp::config_for(&tools.url, &registration.token),
            allowed_tools: vec![super::tool_names::SERVER_RULE.to_owned()],
            plugin: self.config.plugin.clone(),
            gateway,
            launch_secret: registration.secret.expose().to_owned(),
        };
        *session.launched.lock().unwrap_or_else(|p| p.into_inner()) = Some(LaunchedPlan {
            system: spec.system.clone(),
            tools: tools_offered.clone(),
        });
        let started = match self
            .declare_then_start(session, &owner, &record.session, || process::start(&spec))
        {
            Ok(started) => started,
            Err(error) => {
                tools.server.revoke(&claude_session, &registration.token);
                return Err(error.into());
            }
        };
        // A process started on a change's tools lists them from its start.
        if let Some(change) = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            change.relaunch = false;
            #[cfg(test)]
            {
                change.stale = false;
            }
        }
        let generation = install(
            session,
            started,
            tools.server.clone(),
            registration,
            self.me.clone(),
        );
        tracing::info!(target: "claude_code", session = %session.reference, id = %session.id, resume = spec.resume, generation, "started Claude Code");
        Ok(generation)
    }

    /// Whether `session`'s running process, with no turn running, doesn't offer the tools
    /// it must: those of a plan change the host puts on it, when the process didn't take
    /// them, else the plan in effect's ([`Host::applies_between_runs`]).
    fn needs_new_tools(&self, session: &Session) -> bool {
        if session.state.lock().unwrap_or_else(|p| p.into_inner()).busy {
            return false;
        }
        let Some(launched) = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return false;
        };
        if let Some(change) = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return change.relaunch || change.tools != launched.tools;
        }
        let Some(runner) = self.runner() else {
            return false;
        };
        runner
            .surface_on_record(&session.reference)
            .is_ok_and(|surface| surface["tools"] != launched.tools)
    }

    /// Stop `found`'s running turn with Claude Code's interrupt, and the turn's tool
    /// calls with it.
    async fn interrupt_session(&self, found: &Arc<Session>) -> Result<(), InterruptError> {
        let running = {
            let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
            state.alive && state.busy
        };
        let interrupted = if running {
            let request = format!("interrupt-{}", uuid::Uuid::new_v4());
            tracing::info!(target: "claude_code", session = %found.reference, %request, "interrupting the running turn");
            match self.write(found, &stream::interrupt_line(&request)).await {
                // A process that stopped reading its input is stopped instead, which ends
                // its turn as interrupted all the same.
                Ok(()) | Err(WriteError::Stuck) => Ok(()),
                Err(_) => Err(InterruptError::TransportUnavailable),
            }
        } else {
            tracing::info!(target: "claude_code", session = %found.reference, "no turn runs; nothing to interrupt");
            Ok(())
        };
        // The run's tool calls stop with it. Each runs in the module apart from the MCP
        // request that asked for it, so Claude Code dropping that request stops none.
        self.stop_calls(found).await;
        interrupted
    }

    /// The hosted session the runner names `session_ref`.
    fn by_reference(&self, session_ref: &str) -> Option<Arc<Session>> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.reference == session_ref)
            .cloned()
    }

    fn policy_refused(&self, session: &Session, why: &str) {
        session.mark(|state| {
            state.policy_refusal.get_or_insert_with(|| why.to_owned());
        });
        self.policy_diagnostic(session, why);
        if let Some(runner) = self.runner() {
            runner.refuse_step(&session.reference, super::gateway::HOST_POLICY_REFUSED);
        }
    }

    fn policy_diagnostic(&self, session: &Session, why: &str) {
        tracing::warn!(target: "claude_code", session = %session.reference, why,
            "host_policy_refused");
        if let Some(health) = self.health.get() {
            health.host_for(
                "claude-code-managed-policy",
                Some(format!("host_policy_refused: {why}")),
            );
        }
    }

    /// Managed policy can change between session registration and a later process
    /// launch. Fail the delivery without starting a process, rather than treating
    /// policy as a transport outage.
    fn refuse_delivery(
        &self,
        session: &Session,
        request: &DeliveryRequest,
        why: &str,
    ) -> Result<Receipt, DeliverError> {
        self.policy_diagnostic(session, why);
        self.refuse_before_write(
            request,
            DeliverError::NotAdmitted,
            super::gateway::HOST_POLICY_REFUSED,
            Some(why),
        )
    }

    /// Nothing reached the child. Keep both that receipt and the permanent cause in
    /// one ledger write, so a module restart cannot turn the error into a retry.
    /// `detail` is the refusal in the host's own words, which the run's error message
    /// carries.
    fn refuse_before_write(
        &self,
        request: &DeliveryRequest,
        refusal: DeliverError,
        code: &str,
        detail: Option<&str>,
    ) -> Result<Receipt, DeliverError> {
        let mut ledger = self
            .ledger
            .lock()
            .map_err(|_| DeliverError::TransportUnavailable)?;
        let receipt = ledger
            .accept(request.clone(), crate::now())
            .map_err(|_| DeliverError::TransportUnavailable)?
            .receipt;
        if receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        ledger
            .refuse_for_good(&request.delivery_id, refusal, code, detail, crate::now())
            .map_err(|_| DeliverError::TransportUnavailable)
    }

    /// A request ending with a turn's prompt, entry id `prompt`, may be its run's first:
    /// the point where a waiting plan change meets its reconcile point, or else is told to
    /// the model as a plan note (`runner::plan_notes`). The prompt is landed first, so the
    /// runner knows the run and the message it starts with. Then, on the run's first
    /// request only:
    /// - a change whose tools the host put on the process between runs
    ///   ([`ClaudeCodeHost::install_tools`]) goes in effect when the request offers them
    ///   ([`Self::installed_tools`]);
    /// - the request's route (and, on a model with no note form, a system-text change)
    ///   or its first message, changed since the session's previous request, can make a
    ///   waiting change due. A due change that leaves the tools alone applies here, so this
    ///   request already carries its system text; one that changes the tools can't, since
    ///   the process offers this request the tools it had, so the run goes ahead on the
    ///   plan in effect and the change applies before the next run's prompt
    ///   ([`Host::applies_between_runs`]);
    /// - a change that keeps waiting is told in a plan note after the run's starting
    ///   message.
    ///
    /// Answers why the request is held instead, when its tools say the process didn't
    /// take a change it had to.
    async fn run_start_plan(
        &self,
        runner: &Runner,
        session: &Arc<Session>,
        request: &super::gateway::MainRequest<'_>,
        launched: &LaunchedPlan,
        prompt: &str,
    ) -> Result<Option<String>, crate::runner::Refusal> {
        use crate::runner::plan_notes::{note_form, First, Protocol, RunStart};
        let reference = &session.reference;
        if !self.await_run_start(runner, session, prompt).await {
            tracing::warn!(target: "claude_code", session = %reference,
                "a run's prompt didn't land in time; its first request waits on no plan change");
            return Ok(None);
        }
        if !runner.run_first_request(reference)? {
            return Ok(None);
        }
        let route = format!("{PROVIDER}/{}", request.model);
        let form = note_form(Protocol::AnthropicMessages, request.model);
        runner
            // The runner's own run state decides (`RunStart::Runner`): the prompt has landed
            // and `run_first_request` checked this is the run's first request.
            .run_start_reconcile(reference, Some(&route), form, RunStart::Runner)
            .await?;
        let first = First::Transcript {
            mid: super::gateway::first_entry(request.sent),
        };
        let mut offered = runner.run_start_surface(reference).await?;
        if offered["install"] != true
            && runner
                .reconcile_on_first_change(reference, &first, RunStart::Runner)
                .await?
        {
            offered = runner.run_start_surface(reference).await?;
        }
        let generation = offered["generation"].as_u64().unwrap_or_default();
        let installing = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        match installing {
            Some(change) if offered["install"] == true && change.generation == generation => {
                if let Some(why) = self
                    .installed_tools(runner, session, request, change)
                    .await?
                {
                    return Ok(Some(why));
                }
            }
            // The change the host put on the process is no longer the one due: the
            // process lists the plan in effect's tools again, and the next run's start
            // puts the change now due on it.
            Some(change) => self.put_back(session, &change),
            None if offered["install"] != true => {}
            None if offered["tools"] == launched.tools => {
                runner
                    .confirm_surface(reference, generation, true, "")
                    .await?;
            }
            None => {
                tracing::info!(target: "claude_code", session = %reference, generation,
                    "a due plan change changes the tools; this run goes ahead on the plan in effect, and the change applies before the next run");
            }
        }
        if offered["install"] != true {
            runner
                .deliver_plan_note(reference, Some(&route), form)
                .await?;
        }
        runner.record_request_first(reference, first).await?;
        Ok(None)
    }

    /// The first request of a run that starts with `change`'s tools put on the process
    /// ([`ClaudeCodeHost::install_tools`]): what its tools say of them.
    /// - It offers them: the change goes in effect, and the request is rendered from it.
    /// - It offers the plan in effect's tools, for an `optional` change: the process
    ///   didn't take the change, so the run goes ahead on the plan in effect, the MCP
    ///   server and the tool lane go back to it, and the change stays pending.
    /// - Otherwise nothing may go out on these tools: the run ends `error` with
    ///   `host_relaunch_failed` before any request reaches the provider, the process is
    ///   started again (on the change's tools for a `required` change, on the plan in
    ///   effect's for an `optional` one) and the run's send goes to it again as a new run
    ///   (`Host::redelivers_aborted_start`). Answers why the request is held.
    async fn installed_tools(
        &self,
        runner: &Runner,
        session: &Arc<Session>,
        request: &super::gateway::MainRequest<'_>,
        change: Installing,
    ) -> Result<Option<String>, crate::runner::Refusal> {
        let reference = &session.reference;
        let offered = offered_tools(request.sent);
        if took(&offered, &change.tools, &change.previous) {
            runner
                .confirm_surface(reference, change.generation, true, "")
                .await?;
            *session.installing.lock().unwrap_or_else(|p| p.into_inner()) = None;
            // The lane is frozen again from the plan now in effect.
            if let Some(tools) = self.mcp() {
                tools.lane.plan_changed(&session.id.to_string());
            }
            tracing::info!(target: "claude_code", session = %reference, generation = change.generation,
                "the run's first request offers the plan change's tools; the change is in effect");
            return Ok(None);
        }
        let previous = offered.keys().eq(plan_tools(&change.previous).keys());
        if !change.required && previous {
            self.put_back(session, &change);
            runner
                .confirm_surface(
                    reference,
                    change.generation,
                    false,
                    "the run's first model request offered the tools in effect, not the change's",
                )
                .await?;
            tracing::info!(target: "claude_code", session = %reference, generation = change.generation,
                "Claude Code didn't take an optional plan change's tools; the run goes ahead on the plan in effect");
            return Ok(None);
        }
        let why = format!(
            "the run's first model request offers tools {:?}, not those of the plan being applied",
            offered.keys().collect::<Vec<_>>()
        );
        if change.required {
            // The process starts again on the change's tools before the send goes again.
            if let Some(installing) = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                installing.relaunch = true;
            }
            runner
                .confirm_surface(reference, change.generation, false, &why)
                .await?;
        } else {
            // The process starts again on the plan in effect's tools.
            self.put_back(session, &change);
            if let Some(launched) = session
                .launched
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                launched.tools = Value::Null;
            }
            runner.abort_run_start(reference, &why).await?;
            runner
                .confirm_surface(reference, change.generation, false, &why)
                .await?;
        }
        Ok(Some(why))
    }

    /// The module's MCP server and tool lane, once set.
    fn mcp(&self) -> Option<Tools> {
        self.tools.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Take `change`'s tools off `session`: the MCP server lists the plan in effect's
    /// tools again and the session's calls run in a lane of them, and Claude Code is told
    /// its tools changed, without waiting for it to ask for them.
    fn put_back(&self, session: &Session, change: &Installing) {
        *session.installing.lock().unwrap_or_else(|p| p.into_inner()) = None;
        let Some(tools) = self.mcp() else {
            return;
        };
        let claude_session = session.id.to_string();
        tools
            .lane
            .register_plan(&claude_session, &plan_id(&change.previous));
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move {
                tools
                    .server
                    .list_changed(&claude_session, super::mcp::RELIST_WAIT)
                    .await;
            });
        }
    }

    /// Bring the runner up to date with `session`'s file until its newest active run is
    /// the one whose prompt landed as entry `prompt`, for at most [`JOURNAL_WAIT`]:
    /// Claude Code journals a request just after sending it, and the pass that reads it
    /// lands the prompt the request carries. Answers whether that run is the newest active.
    async fn await_run_start(&self, runner: &Runner, session: &Arc<Session>, prompt: &str) -> bool {
        let deadline = Instant::now() + JOURNAL_WAIT;
        loop {
            if runner.active_run_start(&session.reference).as_deref() == Some(prompt) {
                return true;
            }
            if Instant::now() >= deadline || session.closed.load(Ordering::SeqCst) {
                return false;
            }
            self.sync(session).await;
            if runner.active_run_start(&session.reference).as_deref() == Some(prompt) {
                return true;
            }
            tokio::time::sleep(KEY_POLL).await;
        }
    }

    /// Land the sends waiting for the tool result `request` sends for the first time, when
    /// it sends one, and answer every send the session's history carries on a tool result,
    /// as the request renders them ([`super::gateway::ResultSend`]). A landing is recorded
    /// before this answers, so the request that first carries a send, and every later one,
    /// renders it from the same record, also after a module restart.
    ///
    /// Whether a send may go out as a turn note (a system message after its result)
    /// follows the request's model, as OpenCode 2 decides where a plan note may stand
    /// (`runner::plan_notes::note_form`), and is kept on the session for the runner's
    /// delivery choice. On a model that takes no such message, a send waiting for this
    /// request takes its list's next mode, and a note that already went out as a system
    /// message, before the session moved to such a model, is appended to its result.
    async fn request_sends(
        &self,
        runner: &Arc<Runner>,
        session: &Arc<Session>,
        request: &super::gateway::MainRequest<'_>,
    ) -> Result<Vec<super::gateway::ResultSend>, String> {
        use crate::runner::plan_notes::{note_form, Protocol};
        let reference = &session.reference;
        let takes_notes = note_form(Protocol::AnthropicMessages, request.model).is_some();
        runner
            .record_turn_note_support(reference, request.model, takes_notes)
            .await
            .map_err(|error| format!("the session's model couldn't be recorded: {error}"))?;
        let carrier = match super::gateway::fresh_result(request.sent) {
            Some(fresh) => Self::carrier(session, request.sent, fresh).await,
            None => None,
        };
        runner
            .land_request_rides_on(reference, Some(request.model), carrier.as_ref())
            .await
            .map_err(|error| {
                format!("the sends this request carries couldn't be recorded: {error}")
            })?;
        let landed = runner
            .request_rides(reference)
            .map_err(|error| format!("the sends this request carries couldn't be read: {error}"))?;
        Ok(landed
            .into_iter()
            .filter_map(|ride| {
                let tool_use = ride.call_key.strip_prefix(&format!("{}/", ride.mid))?;
                Some(super::gateway::ResultSend {
                    tool_use: tool_use.to_owned(),
                    mid: ride.mid,
                    text: ride.text,
                    note: ride.note && takes_notes,
                })
            })
            .collect())
    }

    /// [`Self::request_sends`] for the session the runner names `session_ref`, as a
    /// main-thread request to `model` whose body Claude Code sent as `sent` runs it.
    #[cfg(test)]
    pub(crate) async fn request_sends_for(
        &self,
        session_ref: &str,
        model: &str,
        sent: &Value,
    ) -> Result<Vec<super::gateway::ResultSend>, String> {
        let session = self
            .by_reference(session_ref)
            .ok_or("the session isn't hosted")?;
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let body = serde_json::to_vec(sent).map_err(|error| error.to_string())?;
        let request = super::gateway::MainRequest {
            model,
            body: &body,
            sent,
        };
        self.request_sends(&runner, &session, &request).await
    }

    /// What carries the sends a request's fresh result can carry
    /// ([`crate::runner::request_rides::RequestCarrier`]): the call `fresh` names, keyed by
    /// the one answer known to hold its `tool_use` id, as the module's MCP gate keys the
    /// call. `None`, so nothing lands on it, when no answer is known to hold it, or more
    /// than one and the request's copy of the answer doesn't tell which.
    async fn carrier(
        session: &Session,
        sent: &Value,
        fresh: super::gateway::FreshResult,
    ) -> Option<crate::runner::request_rides::RequestCarrier> {
        let holders = SessionKeys::holders(session, &fresh.tool_use).await;
        let mid = if holders.len() == 1 {
            holders.into_iter().next()?
        } else {
            let journal = session.journal.lock().await;
            let told: Vec<String> = journal
                .answer_ids_of(&sent["messages"][fresh.answer])
                .into_iter()
                .filter(|id| holders.contains(id))
                .collect();
            match told.as_slice() {
                [one] => one.clone(),
                _ => {
                    tracing::warn!(target: "claude_code", session = %session.reference,
                        tool_use = %fresh.tool_use, answers = holders.len(),
                        "no single answer is known to make a request's fresh tool call; no send rides its result");
                    return None;
                }
            }
        };
        Some(crate::runner::request_rides::RequestCarrier {
            call_key: format!("{mid}/{}", fresh.tool_use),
            mid,
            part: fresh.part,
            result: (fresh.result, fresh.result_part),
        })
    }

    /// The provider message id of each answer of `sent` that rendering `sends` needs told
    /// ([`super::gateway::answers_to_tell`]), by position, as the session file records the
    /// answers: one whose body isn't recorded as sent stays untold.
    async fn answers(
        session: &Session,
        sent: &Value,
        sends: &[super::gateway::ResultSend],
    ) -> Vec<Option<String>> {
        let positions = super::gateway::answers_to_tell(sent, sends);
        let Some(last) = positions.last() else {
            return Vec::new();
        };
        let mut answers = vec![None; last + 1];
        let mut journal = session.journal.lock().await;
        if journal.refresh().is_err() {
            return answers;
        }
        for at in positions {
            if let [one] = journal.answer_ids_of(&sent["messages"][at]).as_slice() {
                answers[at] = Some(one.clone());
            }
        }
        answers
    }

    /// Stop `session`'s process: close its input, which ends a headless Claude Code, then
    /// signal its own process politely and at last by force. A write blocked on a process that
    /// stopped reading holds the input, and gives it back only once the process is gone,
    /// so then the signals go out at once, without waiting for the writer.
    async fn stop_process(session: &Session) {
        Self::stop_generation(session, None).await;
    }

    /// [`Self::stop_process`], only while the running process is the one started
    /// `only`-th, when that is given.
    async fn stop_generation(session: &Session, only: Option<u64>) {
        let Some(live) = ({
            let mut process = session.process.lock().unwrap_or_else(|p| p.into_inner());
            if only.is_some_and(|generation| {
                process
                    .as_ref()
                    .is_none_or(|live| live.generation != generation)
            }) {
                None
            } else {
                process.take()
            }
        }) else {
            return;
        };
        let closed = match live.stdin.try_lock() {
            Ok(mut stdin) => {
                stdin.take();
                true
            }
            Err(_) => false,
        };
        let mut exited = live.exited.clone();
        let mut signals = vec![Some(libc::SIGTERM), Some(libc::SIGKILL)];
        if closed {
            signals.insert(0, None);
        }
        // Claude Code shares the module's process group, so it is signalled by its own pid
        // alone. Whatever it started is listed before each signal and left running: it ends
        // with the daemon's containment, never with a signal from here.
        let mut report = process::StopReport::new(&session.folder, live.owned.identity().pid);
        for signal in signals {
            if let Some(signal) = signal {
                let phase = if signal == libc::SIGTERM {
                    "before_sigterm"
                } else {
                    "before_sigkill"
                };
                let children = report.record(live.owned.identity(), phase);
                if !children.is_empty() {
                    tracing::warn!(target: "claude_code", session = %session.reference, pid = live.owned.identity().pid, ?children, "Claude Code started processes its stop leaves running; they are reported, never signalled");
                }
                process::signal(&live.owned, signal);
            }
            let gone = tokio::time::timeout(process::STOP_GRACE, exited.wait_for(|done| *done));
            if gone.await.is_ok() {
                return;
            }
        }
        tracing::warn!(target: "claude_code", session = %session.reference, "Claude Code didn't exit after SIGKILL");
    }

    fn detach(&self, key: &str, session: &SessionId) -> Option<Arc<Session>> {
        let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        if !sessions
            .get(key)
            .is_some_and(|found| found.handle() == *session)
        {
            return None;
        }
        let found = sessions.remove(key)?;
        drop(sessions);
        found.closed.store(true, Ordering::SeqCst);
        found.wake.notify_one();
        self.ended(&found);
        Some(found)
    }

    /// Bring the runner up to date with `session`'s file: land the deliveries a model
    /// request carried, and hand over the entries it doesn't hold yet. A journal that
    /// can't be read, or a request whose journal entry doesn't come, holds up the
    /// session's running turn as unreadable (the journal is never guessed around); a later
    /// pass that reads it again lifts that.
    async fn sync(&self, session: &Arc<Session>) {
        let Some(runner) = self.runner() else {
            return;
        };
        let _pass = session.syncing.lock().await;
        // A session that was shut down, detached or replaced by a newer launch hands nothing
        // over, even when this pass began before that and only now got the lock: the
        // session's new host compares the file with the runner's entries itself, and two
        // passes that each compared before either wrote would both cut the history back and
        // store the same rewritten messages, raising the history version twice for one
        // rewrite.
        if session.closed.load(Ordering::SeqCst) {
            return;
        }
        #[cfg(test)]
        if PAUSED_PASSES.lock().unwrap().contains(&session.reference) {
            session.retry_later();
            return;
        }
        let (busy, dirty, turns) = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            (state.busy, std::mem::take(&mut state.dirty), state.turns)
        };
        let mut journal = session.journal.lock().await;
        // A reply this pass hands over drops only the calls handed out before its rows were
        // read ([`crate::runner::DispatchMark`]): by this pass, or by another reader of the
        // session's journal first, which noted its mark as it read
        // ([`Journal::unhanded_since`]).
        let before_read = runner.dispatch_mark();
        let read = journal.refresh();
        let read_at = journal.unhanded_since().unwrap_or(before_read);
        let read_through = journal.read_through();
        // Lines another reader's refresh took in since the last pass are new to this pass.
        let grew = match read {
            Ok(_) => journal.take_grown(),
            Err(error) => return self.hold_up(&runner, session, &error.to_string()),
        };
        // Checked on every pass, file grown or not: a journal entry that never comes is
        // noticed by time alone.
        let late = journal.unjournalled(JOURNAL_WAIT);
        if !late.is_empty() {
            return self.hold_up(
                &runner,
                session,
                &format!("model requests {late:?} have no journal entry"),
            );
        }
        if !grew && !dirty {
            drop(journal);
            // Nothing changed since the last whole pass. If that pass began at this same
            // turn, it still says what the runner holds, and a turn whose rows waited (for
            // its answer, or for its exit to settle) may count as stored now that time has
            // passed.
            let advanced = {
                let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
                match state.last_pass {
                    Some((at, pass)) if at == turns => state.stored(turns, pass, Instant::now()),
                    _ => false,
                }
            };
            if advanced {
                runner.host_reported(&session.reference).await;
            }
            return;
        }
        session
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .last_pass = None;
        // While a turn runs, the newest request's answer is taken in once all of its rows are
        // written: the gateway saw its response come whole, and the rows hold every content
        // block of it. Claude Code runs an answer's calls before it writes the answer, and
        // sends the request that carries it only once they have returned; taken in now, the
        // answer and its calls' starts reach readers while the calls run. An answer whose
        // response the gateway didn't see (one of a run before a module restart) waits for
        // that request, as before.
        let reply_whole = busy
            && journal.latest_reply().is_some_and(|(mid, rows)| {
                session
                    .steps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .whole(mid, rows)
            });
        // The pass reads only the entries the runner doesn't hold yet, through a view of the
        // history that makes an entry only when it is read.
        let history = match journal.history(!busy || reply_whole) {
            Ok(history) => history,
            Err(JournalError::Unresolved(detail)) if busy => {
                // A request whose messages aren't all in the file yet: Claude Code writes
                // them around the request, so the next pass reads it.
                tracing::debug!(target: "claude_code", session = %session.reference, %detail, "a request isn't complete in the file yet");
                session.retry_later();
                return;
            }
            Err(error) => return self.hold_up(&runner, session, &error.to_string()),
        };
        // For tests: a session followed as builds before provider message ids followed it.
        #[cfg(test)]
        let named = Named {
            hash_ids: HASH_IDS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&session.reference),
        };
        #[cfg(not(test))]
        let named = Named { hash_ids: false };
        let len = history.len();
        if let Err(error) = self.land(&journal, session) {
            tracing::warn!(target: "claude_code", session = %session.reference, %error, "a landing couldn't be recorded; the next pass tries again");
            session.retry_later();
        }
        // How much of the journal's history the runner holds. While the journal still
        // begins with what this host handed over and the runner's newest entry is still
        // the last of that, the runner holds exactly that; otherwise (the first pass
        // after a module restart, or Claude Code rewrote a message) the runner's whole
        // entry index is read, which costs time in proportion to the history's length.
        let handed = session
            .handed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .filter(|handed| handed.begins(&history, named))
            .filter(|handed| {
                runner
                    .newest_stored_mid(&session.reference)
                    .is_ok_and(|newest| newest == handed.newest)
            });
        let (stored, common) = match handed {
            Some(handed) => (handed.len, handed.len),
            None => {
                #[cfg(test)]
                {
                    *INDEX_READS.lock().unwrap().entry(session.id).or_default() += 1;
                }
                let stored = match runner.stored_entry_index(&session.reference) {
                    Ok(stored) => stored,
                    Err(error) => {
                        tracing::warn!(target: "claude_code", session = %session.reference, %error, "the runner's entries couldn't be read");
                        return;
                    }
                };
                let compared: Vec<_> = (0..stored.len().min(len))
                    .map(|at| named.mid(&history, at))
                    .collect();
                let compared = match journal.bodies(&compared) {
                    Ok(bodies) => bodies,
                    Err(error) => return self.hold_up(&runner, session, &error.to_string()),
                };
                // Whether the session serves its model replies cleaned decides the form
                // each stored reply's digest was taken over.
                let cleans_replies = match runner.session(&session.reference) {
                    Ok(Some(record)) => record.cleans_replies(),
                    // A session with no record holds no entries to compare.
                    Ok(None) => false,
                    Err(refusal) => {
                        tracing::warn!(target: "claude_code", session = %session.reference, error = %refusal.message, "the session's record couldn't be read");
                        return;
                    }
                };
                let common = agreed_prefix(
                    &stored,
                    (0..len).map(|at| named.mid(&history, at)),
                    &compared,
                    cleans_replies,
                );
                (stored.len(), common)
            }
        };
        // Replace only when both histories continue after their `common` matching
        // entries. A handed fast-path match rewrites nothing; if the journal is only a
        // shorter prefix, leave the runner's extra entries for a later pass. Divergence
        // can be changed bytes under the same id, an interrupted prompt merged with its
        // marker, or a stored content-hash answer now named by its provider message id.
        let rewritten = common < stored && common < len;
        let held = if rewritten { common } else { stored };
        let fresh: Vec<super::journal::EntryRef> =
            (held..len).map(|at| named.entry(&history, at)).collect();
        let fresh: Vec<&super::journal::EntryRef> = fresh.iter().collect();
        // The runner then holds the journal's entries, unless it held more than the journal
        // names (then the next pass reads its index again).
        let handing = (held <= len).then(|| Handed::of(&history, named));
        drop(history);
        let (bodies, responses) = if fresh.is_empty() {
            (HashMap::new(), Vec::new())
        } else {
            let mids: Vec<&str> = fresh.iter().map(|entry| entry.mid.as_str()).collect();
            let bodies = match journal.bodies(&mids) {
                Ok(bodies) => bodies,
                Err(error) => return self.hold_up(&runner, session, &error.to_string()),
            };
            // What each new answer's response cost, which its body (a bare Messages API
            // message) can't say.
            let mut responses = Vec::new();
            for entry in fresh.iter().filter(|entry| entry.role == "assistant") {
                match journal.response(&entry.mid) {
                    Ok(Some(response)) => responses.push(step_facts(
                        &entry.mid,
                        &response,
                        &session.reasoning,
                        &session.observed_steps,
                    )),
                    Ok(None) => {}
                    Err(error) => return self.hold_up(&runner, session, &error.to_string()),
                }
            }
            for entry in fresh.iter().filter(|entry| entry.role != "assistant") {
                match journal.entry_facts(&entry.mid) {
                    Ok(facts) => responses.push(facts),
                    Err(error) => return self.hold_up(&runner, session, &error.to_string()),
                }
            }
            (bodies, responses)
        };
        // The calls whose results the new messages hold.
        let results: std::collections::BTreeSet<String> = fresh
            .iter()
            .filter(|entry| entry.role != "assistant")
            .filter_map(|entry| bodies.get(&entry.mid))
            .flat_map(|body| body["content"].as_array().cloned().unwrap_or_default())
            .filter(|block| block["type"] == "tool_result")
            .filter_map(|block| block["tool_use_id"].as_str().map(str::to_owned))
            .collect();
        // With the session idle, or with its running turn's newest answer whole, that answer
        // was taken in when written; while a turn runs, it was otherwise left out, so every
        // answer is held only once the running turn's own request, which carries them, is
        // the newest.
        let pass = Pass {
            busy,
            taken: journal.latest_answered() != (busy && !reply_whole),
        };
        drop(journal);
        if rewritten {
            tracing::info!(target: "claude_code", session = %session.reference, kept = common, held = stored, "Claude Code rewrote the newest messages; keeping the ones before");
        }
        if !fresh.is_empty() {
            // A rewrite's survivors and the messages after them are taken in by one write.
            let rewrite = rewritten.then_some(common);
            if let Err(error) = self
                .hand_over(
                    &runner, session, &fresh, bodies, responses, rewrite, read_at,
                )
                .await
            {
                tracing::warn!(target: "claude_code", session = %session.reference, %error, "new messages weren't taken in; the next pass tries again");
                session.retry_later();
                return;
            }
            self.results_stored(&runner, session, &results).await;
        }
        // Every row read so far is handed over, unless the running turn's newest answer was
        // left out until it is whole.
        if !busy || reply_whole {
            session.journal.lock().await.handed_through(read_through);
        }
        // What the runner holds now, which the next pass starts from.
        if let Some(handing) = handing {
            *session.handed.lock().unwrap_or_else(|p| p.into_inner()) = Some(handing);
        }
        // The pass took in every row the file held: the ended turns' endings may now be
        // told, once their last rows are in ([`State::stored`]).
        {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state.last_pass = Some((turns, pass));
            state.stored(turns, pass, Instant::now());
        }
        self.release(&runner, session);
        runner.host_reported(&session.reference).await;
        runner.settle_held_starts(&session.reference);
        // The session's compaction provider hears of what the file holds now, as on the
        // other hosts, and a marker due at its view's cut is asked for. A pass that read
        // Claude Code's marker rows has the runner count that marker written.
        runner.compaction_wrote(&session.reference);
    }

    /// The runner now holds the messages carrying the results of `session`'s calls among
    /// `results` (`tool_use` ids), so their records need keep only that the calls ran
    /// ([`Runner::tombstone_tool_calls`]). A call whose record's outcome differs from what
    /// its stored result tells keeps its outcome: say Claude Code stopped waiting for the
    /// call and stored an error, and the call then succeeded. The record says what the
    /// call did, and the stored result only what the model was told, so the record stays.
    /// So does the record of a call stopped while its provider held it: it keeps the
    /// provider's answer to the withdrawal, which may be the call's late result, while
    /// Claude Code's stored result only says it stopped waiting. And so does that of a call
    /// a stop cut off before its provider answered, which reads take the stop from.
    async fn results_stored(
        &self,
        runner: &Runner,
        session: &Session,
        results: &std::collections::BTreeSet<String>,
    ) {
        if results.is_empty() {
            return;
        }
        let stored: Vec<(String, super::journal::StoredResult)> = {
            let journal = session.journal.lock().await;
            journal
                .results_among(results)
                .into_iter()
                .filter_map(|(mid, id)| {
                    let stored = journal.stored_result(&mid, &id).ok().flatten()?;
                    Some((format!("{mid}/{id}"), stored))
                })
                .collect()
        };
        let keys: Vec<String> = stored
            .into_iter()
            .filter(|(key, stored)| {
                matches!(runner.tool_call_record(&session.reference, key),
                    Ok(Some(record)) if record.withdrawal.is_none()
                        && !record.stopped_unanswered()
                        && recorded_result(&record) == Some(*stored))
            })
            .map(|(key, _)| key)
            .collect();
        if let Err(error) = runner.tombstone_tool_calls(&session.reference, &keys) {
            tracing::warn!(target: "claude_code", session = %session.reference, %error,
                "stored calls' records were kept whole");
        }
    }

    /// A main-thread response of `session` began streaming: bring the runner up to date
    /// with the session file before any of the response's words go out, so a reader sees
    /// a run's start ahead of its words, and an earlier step's message and its calls ahead
    /// of the next step's words. Claude Code journals each request just after sending it
    /// (within [`JOURNAL_WAIT`]), and a pass that reads the request lands the prompt it
    /// carried, which starts its run, and stores the messages before it. So passes are
    /// made until no prompt the running process holds (its turn not ended) is still to
    /// land, and `previous`, the answer the session's last whole response wrote, is
    /// stored, for at most [`JOURNAL_WAIT`]: a steer still waiting for a request to carry
    /// it, or an answer Claude Code never stores, holds the words no longer than that.
    async fn before_response(&self, session: &Arc<Session>, previous: Option<&str>) {
        let deadline = Instant::now() + JOURNAL_WAIT;
        loop {
            self.sync(session).await;
            let handed: Vec<String> = self
                .ledger
                .lock()
                .ok()
                .and_then(|ledger| ledger.session_receipts(&session.handle()).ok())
                .into_iter()
                .flatten()
                .filter(|receipt| receipt.state == ReceiptState::HandedToHost)
                .map(|receipt| delivery_uuid(&receipt.request.delivery_id))
                .collect();
            let landing = {
                let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
                handed.iter().any(|uuid| {
                    state
                        .prompts
                        .get(uuid)
                        .is_some_and(|prompt| prompt.ending.is_none())
                })
            };
            let storing = previous.is_some_and(|mid| {
                self.runner().is_some_and(|runner| {
                    !runner
                        .holds_message(&session.reference, mid)
                        .unwrap_or(true)
                })
            });
            if !(landing || storing)
                || Instant::now() >= deadline
                || session.closed.load(Ordering::SeqCst)
            {
                return;
            }
            tokio::time::sleep(KEY_POLL).await;
        }
    }

    /// Record the landing of every delivery handed to `session` that a model request has
    /// carried since. Prompts Claude Code took into one turn together land as a group
    /// ([`Self::group_landing`]).
    fn land(&self, journal: &Journal, session: &Session) -> Result<(), crate::Error> {
        let receipts: Vec<Receipt> = self
            .ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .session_receipts(&session.handle())?
            .into_iter()
            .filter(|receipt| receipt.state == ReceiptState::HandedToHost)
            .collect();
        let by_uuid: HashMap<String, &Receipt> = receipts
            .iter()
            .map(|receipt| (delivery_uuid(&receipt.request.delivery_id), receipt))
            .collect();
        // Who each prompt was taken in with, and whether that turn's rows are all read.
        let groups: HashMap<String, (Arc<[String]>, bool)> = {
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            by_uuid
                .keys()
                .filter_map(|uuid| {
                    let prompt = state.prompts.get(uuid)?;
                    let group = prompt.taken_with.clone()?;
                    let read = prompt
                        .ending
                        .as_ref()
                        .is_some_and(|(turn, _)| *turn <= state.stored_through);
                    Some((uuid.clone(), (group, read)))
                })
                .collect()
        };
        let mut settled: std::collections::HashSet<String> = Default::default();
        for receipt in &receipts {
            let id = &receipt.request.delivery_id;
            let uuid = delivery_uuid(id);
            if settled.contains(&uuid) {
                continue;
            }
            let landed = match groups.get(&uuid) {
                Some((group, read)) => {
                    match self.group_landing(journal, session, group, *read, &by_uuid)? {
                        GroupLanding::Wait => continue,
                        GroupLanding::Unknown => {
                            let mut ledger =
                                self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
                            for member in group.iter() {
                                if let Some(receipt) = by_uuid.get(member) {
                                    ledger.transition(
                                        &receipt.request.delivery_id,
                                        ReceiptState::OutcomeUnknown,
                                        crate::now(),
                                    )?;
                                }
                                settled.insert(member.clone());
                            }
                            continue;
                        }
                        GroupLanding::At(mid) => {
                            settled.extend(group.iter().cloned());
                            group
                                .iter()
                                .filter_map(|member| by_uuid.get(member))
                                .map(|receipt| (receipt.request.delivery_id.clone(), mid.clone()))
                                .collect::<Vec<_>>()
                        }
                    }
                }
                None => {
                    let media = self.media_kinds(receipt)?;
                    let Some(mid) = journal.landing(&uuid, &receipt.request.text, &media)? else {
                        continue;
                    };
                    vec![(id.clone(), mid)]
                }
            };
            let mut ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
            for (id, mid) in landed {
                ledger.land_named(
                    &id,
                    HostDeliveryMetadata {
                        encoding: ENTRY_ENCODING.into(),
                        message_id: MessageId(mid),
                        part_id: String::new(),
                    },
                    crate::now(),
                )?;
            }
        }
        Ok(())
    }

    /// The block types (`image`, `document`) of the files a send of files alone carried,
    /// which find it in a request; empty for a send with text, which its text finds.
    fn media_kinds(&self, receipt: &Receipt) -> Result<Vec<&'static str>, crate::Error> {
        if !receipt.request.text.is_empty() {
            return Ok(Vec::new());
        }
        let runner = self.runner().ok_or("the runner isn't attached")?;
        Ok(runner
            .delivery_upload_types(&receipt.request.delivery_id.0)?
            .iter()
            .map(String::as_str)
            .filter_map(stream::media_kind)
            .collect())
    }

    /// Where the prompts `group`, which Claude Code took into one turn together, landed.
    /// The group itself is Claude Code's own record: the `command_lifecycle` `started`
    /// events, keyed by each prompt's uuid, that came between one turn's `result` and the
    /// next turn's `system/init` ([`State::opened`]). Claude Code 2.1.318 writes such
    /// prompts as one user row, their texts joined, under the uuid of one of them (the
    /// newest), right after one `queue-operation` `dequeue` row per prompt; those
    /// `queue-operation` rows name no uuid. So every member lands on the entry that row's
    /// own prompt landed on, found as any prompt is ([`Journal::landing`]); a member's text
    /// is never looked for. The dequeue rows only check the group: when their count before
    /// that row isn't the group's size, nobody is landed on doubt and every member's
    /// hand-over is unknown. So is it when the turn's rows are all read (`read`) and no row
    /// carries any member's uuid.
    fn group_landing(
        &self,
        journal: &Journal,
        session: &Session,
        group: &[String],
        read: bool,
        receipts: &HashMap<String, &Receipt>,
    ) -> Result<GroupLanding, crate::Error> {
        let Some((owner, dequeued)) = group
            .iter()
            .find_map(|uuid| Some((uuid, journal.dequeued_before(uuid)?)))
        else {
            if read {
                tracing::warn!(target: "claude_code", session = %session.reference, members = group.len(),
                    "no row holds the prompts Claude Code took into one turn; their hand-over is unknown");
                return Ok(GroupLanding::Unknown);
            }
            return Ok(GroupLanding::Wait);
        };
        if dequeued != group.len() {
            tracing::warn!(target: "claude_code", session = %session.reference, members = group.len(), dequeued,
                "the prompts Claude Code took into one turn don't match the dequeues before their row; their hand-over is unknown");
            return Ok(GroupLanding::Unknown);
        }
        let Some(receipt) = receipts.get(owner) else {
            // The row's own prompt was settled already: its landing names the entry.
            let landed = self
                .ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .session_receipts(&session.handle())?
                .into_iter()
                .find(|receipt| delivery_uuid(&receipt.request.delivery_id) == *owner)
                .and_then(|receipt| receipt.host_metadata)
                .map(|ids| ids.message_id.0);
            return Ok(landed.map_or(GroupLanding::Unknown, GroupLanding::At));
        };
        let media = self.media_kinds(receipt)?;
        Ok(
            match journal.landing(owner, &receipt.request.text, &media)? {
                Some(mid) => GroupLanding::At(mid),
                None => GroupLanding::Wait,
            },
        )
    }

    /// The image and document blocks of the files the send behind delivery `id` attached,
    /// in the send's order ([`stream::media_block`]), read from the runner's store. A file
    /// of a type Claude Code isn't sent is refused when its send is accepted
    /// ([`ClaudeCodeHost::model_input`]); one accepted before Claude Code sessions checked
    /// file types is left out, and the log names its type.
    fn media_blocks(&self, session: &Session, id: &DeliveryId) -> Result<Vec<Value>, DeliverError> {
        let Some(runner) = self.runner() else {
            return Ok(Vec::new());
        };
        let files = runner.delivery_uploads(&id.0).map_err(|error| {
            tracing::warn!(target: "claude_code", session = %session.reference, delivery = %id.0, %error, "a delivery's files couldn't be read; no prompt was written");
            DeliverError::TransportUnavailable
        })?;
        Ok(files
            .iter()
            .filter_map(|(mime, bytes)| {
                let block = stream::media_block(mime, bytes);
                if block.is_none() {
                    tracing::warn!(target: "claude_code", session = %session.reference, delivery = %id.0, %mime, "a file of a type Claude Code isn't sent is left out of its delivery");
                }
                block
            })
            .collect())
    }

    /// Hand `fresh`, the journal's entries the runner doesn't hold, to the runner. With
    /// `rewrite`, Claude Code rewrote the session's history after its first so many
    /// entries: the runner keeps those and stores `fresh` after them in one write.
    /// `read_at` is where the hand-outs of calls stood when the rows were read.
    #[allow(clippy::too_many_arguments)]
    async fn hand_over(
        &self,
        runner: &Arc<Runner>,
        session: &Session,
        fresh: &[&super::journal::EntryRef],
        mut bodies: HashMap<String, Value>,
        step_facts: Vec<crate::bridge::shim_v4::StepFacts>,
        rewrite: Option<usize>,
        read_at: crate::runner::DispatchMark,
    ) -> Result<(), crate::Error> {
        use crate::bridge::shim_v4::{Batch, Message, Step};
        let lineage = runner
            .session(&session.reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("the session isn't recorded")?
            .lineage;
        let mut messages = Vec::with_capacity(fresh.len());
        for entry in fresh {
            let body = bodies
                .remove(&entry.mid)
                .ok_or_else(|| format!("message {} isn't in the session file", entry.mid))?;
            messages.push(Message {
                mid: entry.mid.clone(),
                live: false,
                point_read: false,
                tag_rendered: None,
                digest: crate::runner::store::transcript::digest(&body),
                edit: None,
                tags: Vec::new(),
                message: body,
            });
        }
        let batch = Batch {
            historical: false,
            lineage,
            base: None,
            messages,
            steps: if step_facts.is_empty() {
                Vec::new()
            } else {
                vec![Step {
                    step_facts,
                    ..Default::default()
                }]
            },
            refusal: None,
        };
        match rewrite {
            Some(count) => {
                // An answer stored under its content hash before entries were keyed by
                // provider message id is the same message stored again.
                let earlier_ids = fresh
                    .iter()
                    .filter(|entry| entry.hash_mid != entry.mid)
                    .map(|entry| (entry.mid.clone(), entry.hash_mid.clone()))
                    .collect();
                runner
                    .replace_after_prefix(&session.reference, count, batch, earlier_ids, read_at)
                    .await?;
            }
            None => {
                runner
                    .batch_read_at(&session.reference, batch, read_at)
                    .await?;
            }
        }
        Ok(())
    }

    /// The session's history can't be read: its running turn ends as one whose transcript
    /// the runner can't read, once Claude Code stops.
    fn hold_up(&self, runner: &Runner, session: &Session, reason: &str) {
        let first = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            !std::mem::replace(&mut state.stuck, true)
        };
        if first {
            tracing::error!(target: "claude_code", session = %session.reference, file = %session.file.display(), reason, "the session file's request journal can't be read; failing the running turn");
        }
        if runner.step_refusal(&session.reference).is_none() {
            runner.refuse_step(&session.reference, UNREADABLE);
        }
        // Keep reading: a journal that comes back lifts this.
        session.mark(|_| {});
    }

    /// Lift [`Self::hold_up`] once the journal reads again.
    fn release(&self, runner: &Runner, session: &Session) {
        let was = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::replace(&mut state.stuck, false)
        };
        if was
            && runner
                .step_refusal(&session.reference)
                .is_some_and(|refusal| refusal.reason == UNREADABLE)
        {
            tracing::info!(target: "claude_code", session = %session.reference, "the session file's request journal reads again");
            runner.set_step_refusal(&session.reference, None);
        }
    }

    /// Record the model and effort of the turn the prompt `uuid`, delivered as `request`,
    /// may start, and write them to the session's run selection file before the prompt
    /// goes to stdin ([`RunSelection`]). A prompt that starts a run takes that run's model
    /// (the one the runner asked for, else the launch's) and the effort it named. A steer
    /// joins its run's selection: Claude Code folds it into the running turn, or, when
    /// that turn has already ended, starts a turn of the run with it. A file that can't be
    /// written leaves the hook without the run's values, so its requests go out on Claude
    /// Code's own, and the gateway holds any that differ from the selection recorded here.
    fn select(session: &Session, request: &DeliveryRequest, uuid: &str) {
        // A prompt that starts a run starts its step count; a steer's turn is the same run.
        if request.class != DeliveryClass::Steer {
            *session.steps.lock().unwrap_or_else(|p| p.into_inner()) = RunSteps::default();
            session.mark(|state| state.gateway_seen = false);
        }
        let selection = {
            let mut current = session.selection.lock().unwrap_or_else(|p| p.into_inner());
            if request.class == DeliveryClass::Steer {
                if let Some(selection) = current.as_mut() {
                    selection.prompts.push(uuid.to_owned());
                }
            } else {
                *current = Some(RunSelection {
                    prompts: vec![uuid.to_owned()],
                    model: request
                        .model
                        .as_ref()
                        .map_or_else(|| session.model.clone(), |model| model.model.clone()),
                    effort: request
                        .model
                        .as_ref()
                        .and_then(|model| model.variant.clone()),
                });
            }
            current.clone()
        };
        let Some(selection) = selection else {
            return;
        };
        #[cfg(test)]
        if UNWRITTEN_SELECTIONS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&session.reference)
        {
            return;
        }
        if let Err(error) = process::write_run_selection(&session.folder, &selection.file()) {
            tracing::warn!(target: "claude_code", session = %session.reference, %error,
                "the run's model and effort couldn't be written for the mod; requests that don't carry them are held");
        }
    }

    /// `session`'s process started `generation`-th exited ([`State::exited`]). A steer it
    /// never took in (still `queued` in its `command_lifecycle`) ends with it, and its
    /// hand-over is settled `outcome_unknown` at once, not left handed over until a module
    /// restart sweeps it. It is unknown rather than not sent: Claude Code had read it into
    /// its input queue, and its session file records the message's enqueue
    /// (`queue-operation`), so it can't be told from here that none of it reached Claude
    /// Code's own records. Nothing is sent again.
    fn exited(&self, session: &Session, generation: u64) {
        let mut untaken = Vec::new();
        session.mark(|state| untaken = state.exited(generation));
        if untaken.is_empty() {
            return;
        }
        let Ok(mut ledger) = self.ledger.lock() else {
            return;
        };
        let receipts = match ledger.session_receipts(&session.handle()) {
            Ok(receipts) => receipts,
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session.reference, %error,
                    "the receipts of steers an exited Claude Code never took in couldn't be read");
                return;
            }
        };
        for receipt in receipts.into_iter().filter(|receipt| {
            receipt.state == ReceiptState::HandedToHost
                && untaken.contains(&delivery_uuid(&receipt.request.delivery_id))
        }) {
            let id = &receipt.request.delivery_id;
            if let Err(error) = ledger.transition(id, ReceiptState::OutcomeUnknown, crate::now()) {
                tracing::warn!(target: "claude_code", session = %session.reference, delivery = %id.0, %error,
                    "a steer an exited Claude Code never took in couldn't be settled outcome_unknown");
            }
        }
    }

    /// Write `line` to `session`'s running process. A write that doesn't finish within
    /// [`WRITE_GRACE`], waiting for an earlier write included, belongs to a process that
    /// stopped reading its input: that process is stopped, since a half-written line
    /// would garble the next one, and its exit ends the turn it ran and every prompt it
    /// held.
    async fn write(&self, session: &Arc<Session>, line: &str) -> Result<(), WriteError> {
        #[cfg(test)]
        if PLAYED_PROCESSES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&session.reference)
        {
            // Played processes have no pipe: their test supplies the host's input and
            // output instead of running a child. Missing stdin is not their outcome.
            return Ok(());
        }
        let live = session.running().ok_or(WriteError::NotRunning)?;
        let written = tokio::time::timeout(WRITE_GRACE, async {
            let mut stdin = live.stdin.lock().await;
            let pipe = stdin.as_mut().ok_or(WriteError::NotRunning)?;
            write_line(pipe, line).await.map_err(|error| {
                // A pipe that failed once may have taken part of the line.
                stdin.take();
                WriteError::Failed(error)
            })
        })
        .await;
        match written {
            Ok(written) => written,
            Err(_) => {
                tracing::warn!(target: "claude_code", session = %session.reference, generation = live.generation,
                    "Claude Code stopped reading its input; stopping it");
                let session = session.clone();
                tokio::spawn(async move {
                    Self::stop_generation(&session, Some(live.generation)).await;
                });
                Err(WriteError::Stuck)
            }
        }
    }
}

/// Why a line didn't reach a session's process.
#[derive(Debug)]
enum WriteError {
    /// No process runs, or its input was closed.
    NotRunning,
    /// The pipe refused the line: the process is going away.
    Failed(String),
    /// The process stopped reading its input, and is being stopped.
    Stuck,
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotRunning => f.write_str("Claude Code isn't running"),
            Self::Failed(error) => f.write_str(error),
            Self::Stuck => f.write_str("Claude Code stopped reading its input"),
        }
    }
}

async fn write_line(stdin: &mut tokio::process::ChildStdin, line: &str) -> Result<(), String> {
    stdin
        .write_all(format!("{line}\n").as_bytes())
        .await
        .map_err(|error| format!("writing to Claude Code: {error}"))?;
    stdin
        .flush()
        .await
        .map_err(|error| format!("writing to Claude Code: {error}"))
}

/// What one launch of a session's process registered before the process started: the
/// secret its model requests carry to the gateway, and the token its MCP connection
/// carries. Exactly these are withdrawn when that process exits ([`wait_for_exit`]).
struct Registration {
    secret: super::gateway::LaunchSecret,
    token: String,
}

/// Register a launch of `session` before its process starts: admit it on the MCP `server`
/// with its plan `tools`, and set the secret the gateway takes its requests by. Both
/// replace what an earlier launch registered.
fn register_launch(
    session: &Session,
    server: &super::mcp::Server,
    tools: Arc<dyn super::mcp::PlanTools>,
) -> Registration {
    let token = server.admit(&session.id.to_string(), tools);
    let secret = super::gateway::LaunchSecret::generate();
    *session
        .launch_secret
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = Some(secret.clone());
    Registration { secret, token }
}

/// Take a started process on as `session`'s running one: follow its stdout, reap it when
/// it exits, and answer its start count. `registration` is what its launch registered.
fn install(
    session: &Arc<Session>,
    started: process::Started,
    tools: Arc<super::mcp::Server>,
    registration: Registration,
    host: Weak<ClaudeCodeHost>,
) -> u64 {
    let generation = {
        let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
        state.generation += 1;
        state.alive = true;
        state.busy = false;
        state.gateway_seen = false;
        state.policy_refusal = None;
        state.generation
    };
    let (exited_tx, exited) = tokio::sync::watch::channel(false);
    tokio::spawn(read_events(
        Arc::downgrade(session),
        started.stdout,
        generation,
        host.clone(),
    ));
    tokio::spawn(wait_for_exit(
        (Arc::downgrade(session), host),
        started.child,
        started.stderr,
        generation,
        exited_tx,
        tools,
        registration,
    ));
    *session.process.lock().unwrap_or_else(|p| p.into_inner()) = Some(Arc::new(Live {
        stdin: tokio::sync::Mutex::new(Some(started.stdin)),
        owned: started.process,
        exited,
        generation,
    }));
    generation
}

/// Follow a process's stdout: turns opening and closing, and each prompt's progress.
async fn read_events(
    session: Weak<Session>,
    stdout: tokio::process::ChildStdout,
    generation: u64,
    host: Weak<ClaudeCodeHost>,
) {
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Some(session) = session.upgrade() else {
            return;
        };
        let Some(event) = stream::event(&line) else {
            continue;
        };
        let bypassed = {
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state.generation == generation
                && !state.gateway_seen
                && (matches!(event, Event::Message)
                    && serde_json::from_str::<Value>(&line)
                        .is_ok_and(|value| value["type"] == "assistant")
                    || matches!(event, Event::TurnEnded(_))
                        && serde_json::from_str::<Value>(&line)
                            .is_ok_and(|value| value.get("local_command").is_none()))
        };
        if bypassed {
            if let Some(host) = host.upgrade().filter(|host| host.observes_gateway()) {
                host.policy_refused(
                    &session,
                    "Claude Code produced output without a gateway request",
                );
                ClaudeCodeHost::stop_process(&session).await;
            }
        }
        tracing::debug!(target: "claude_code", session = %session.reference, ?event, "Claude Code event");
        session.mark(|state| apply(state, generation, event));
    }
}

/// What one stdout event of the process started `generation`-th says about the session.
fn apply(state: &mut State, generation: u64, event: Event) {
    if state.generation != generation {
        return;
    }
    match event {
        Event::TurnStarted => state.opened(),
        Event::TurnEnded(mut ending) => {
            if let Some(why) = &state.policy_refusal {
                ending = policy_ending(why);
            }
            if let (TurnEnding::Failed(error), Some((status, Some(wait)))) =
                (&mut ending, state.refusal)
            {
                if error.status == Some(status) {
                    error.retry_after_secs = Some(wait);
                }
            }
            if let (TurnEnding::Failed(error), Some(message)) = (&mut ending, state.too_long.take())
            {
                if error.status == Some(400)
                    && error.provider_code
                        == cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW
                {
                    error.message = message;
                }
            }
            state.refusal = None;
            state.turns += 1;
            let turn = state.turns;
            state.last_end = Some(TurnEnd {
                turn,
                at: Instant::now(),
                completed: matches!(ending, TurnEnding::Completed),
                exited: false,
            });
            // Every prompt the turn took (folded in as a steer or not) ended with it.
            for prompt in state.prompts.values_mut() {
                if prompt.progress != Progress::Queued && prompt.ending.is_none() {
                    prompt.end(turn, ending.clone());
                }
            }
            if matches!(ending, TurnEnding::Interrupted) {
                state.release_untaken_steers(generation);
            }
            state.busy = false;
            state.opening.clear();
            state.settle_until = Some(Instant::now() + SETTLE);
        }
        Event::Prompt { uuid, progress } => {
            if progress == Progress::Started {
                state.took_in(uuid.clone());
            }
            if let Some(prompt) = state.prompts.get_mut(&uuid) {
                // Progress only moves forward; a late `started` never undoes an end.
                if !matches!(prompt.progress, Progress::Completed | Progress::Cancelled) {
                    prompt.progress = progress;
                }
            }
        }
        Event::Message | Event::Other => {}
    }
}

/// Wait for a process to exit and reap it, and log how it exited with the last of what it
/// wrote to stderr. The turn it ran, and every prompt it held, ended without an answer
/// ([`State::exited`]).
async fn wait_for_exit(
    (session, host): (Weak<Session>, Weak<ClaudeCodeHost>),
    mut child: thalamus_harness::process_identity::OwnedAsyncChild,
    stderr: process::StderrTail,
    generation: u64,
    exited: tokio::sync::watch::Sender<bool>,
    tools: Arc<super::mcp::Server>,
    registration: Registration,
) {
    let status = child.wait().await;
    let _ = exited.send(true);
    let (stderr, first_stderr) = stderr.finish_with_first(STDERR_GRACE).await;
    let Some(session) = session.upgrade() else {
        return;
    };
    #[cfg(test)]
    held_teardown(session.id).await;
    // The process's MCP token and its secret go with it, unless a newer launch already
    // registered its own in their place. Only these exact ones are withdrawn: a launch
    // registers before its process starts, which may be before this exit is seen here,
    // while the start count still names this process. The calls it started run on: a
    // process started again for the session (`--resume`) asks for them by their keys, and
    // is answered from their records.
    tools.revoke(&session.id.to_string(), &registration.token);
    {
        let mut secret = session
            .launch_secret
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if secret
            .as_ref()
            .is_some_and(|secret| secret.is(&registration.secret))
        {
            *secret = None;
        }
    }
    if status.as_ref().is_ok_and(|status| status.success()) {
        tracing::info!(target: "claude_code", session = %session.reference, ?status, generation, %stderr, "Claude Code exited");
    } else {
        tracing::warn!(target: "claude_code", session = %session.reference, ?status, generation, %stderr, "Claude Code exited");
    }
    let unseen = {
        let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
        state.generation == generation && !state.gateway_seen
    };
    if unseen && !session.closed.load(Ordering::SeqCst) {
        if let Some(host) = host.upgrade().filter(|host| host.observes_gateway()) {
            host.policy_refused(
                &session,
                if first_stderr.is_empty() {
                    "Claude Code exited before its first gateway request"
                } else {
                    &first_stderr
                },
            );
        }
    }
    match host.upgrade() {
        Some(host) => host.exited(&session, generation),
        None => session.mark(|state| {
            state.exited(generation);
        }),
    }
}

/// For tests: the sessions whose processes' exits wait, once published, before what their
/// launch registered is withdrawn, until the test adds a permit ([`held_teardown`]).
#[cfg(test)]
static HELD_TEARDOWNS: Mutex<std::collections::BTreeMap<uuid::Uuid, Arc<tokio::sync::Semaphore>>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: wait while [`HELD_TEARDOWNS`] holds `session`'s exits.
#[cfg(test)]
async fn held_teardown(session: uuid::Uuid) {
    let hold = HELD_TEARDOWNS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&session)
        .cloned();
    if let Some(hold) = hold {
        let _ = hold.acquire().await;
    }
}

/// For tests: how many passes each session's follower has made, by session id.
#[cfg(test)]
static FOLLOW_PASSES: Mutex<std::collections::BTreeMap<uuid::Uuid, u64>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: how many times a pass read the runner's whole entry index, by session id.
#[cfg(test)]
pub(crate) static INDEX_READS: Mutex<std::collections::BTreeMap<uuid::Uuid, u64>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: sessions, by reference, whose model requests the gateway sends as Claude
/// Code wrote them (apart from tool names), as builds before the gateway rendered each
/// request from the plan did, so a test can hold the requests such a build sent.
#[cfg(test)]
pub(crate) static AS_WRITTEN: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: the text the gateway takes Claude Code to send for a session's plan, by
/// session reference, in place of the one it reads.
#[cfg(test)]
pub(crate) static PLAN_TEXTS: Mutex<std::collections::BTreeMap<String, String>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: sessions whose follower keys every entry by its content hash
/// ([`super::journal::EntryRef::hash_mid`]), by session reference, as builds before
/// provider message ids did, so a test can hold the history such a build stored.
#[cfg(test)]
pub(crate) static HASH_IDS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: a delivery held between its hand-over (the ledger's `HandedToHost`
/// transition) and its stdin write. The delivery adds a permit to `reached` once it is
/// there, and waits for one on `go`.
#[cfg(test)]
pub(crate) struct DeliverPause {
    pub(crate) reached: tokio::sync::Semaphore,
    pub(crate) go: tokio::sync::Semaphore,
}

/// For tests: the next delivery to each session, by session reference, that pauses as
/// [`DeliverPause`] says.
#[cfg(test)]
pub(crate) static DELIVER_PAUSES: Mutex<std::collections::BTreeMap<String, Arc<DeliverPause>>> =
    Mutex::new(std::collections::BTreeMap::new());

/// For tests: the sessions, by reference, whose passes over the session file wait: a
/// pass ends at once, marked to run again, until the session is taken out of this list.
/// Other readers of the file read it meanwhile.
#[cfg(test)]
pub(crate) static PAUSED_PASSES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose Claude Code process the test plays. A delivery
/// takes the session's process to be running without starting one (its stdin line goes
/// nowhere), and the test tells the host what that process wrote to its stdout
/// ([`ClaudeCodeHost::played_stdout`]) and to its session file.
#[cfg(test)]
pub(crate) static PLAYED_PROCESSES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose running process isn't told its tools changed
/// when a plan change's tools are put on it, as if it had no event stream open, so it is
/// started again on them instead.
#[cfg(test)]
pub(crate) static SUPPRESSED_RELISTS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose process can't be started on a plan change's
/// tools.
#[cfg(test)]
pub(crate) static FAILED_RELAUNCHES: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose running process is answered the plan in
/// effect's tools when it asks for a plan change's, so its next request offers the tools
/// it had. A process started afterwards is answered the change's.
#[cfg(test)]
pub(crate) static STALE_LISTS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// For tests: sessions, by reference, whose run selection file the host leaves as it is
/// when a prompt goes out, as if writing it failed, so the mod's hook can't read the run's
/// selection. The host still records the selection the gateway checks requests against.
#[cfg(test)]
pub(crate) static UNWRITTEN_SELECTIONS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

#[cfg(test)]
impl ClaudeCodeHost {
    /// The played process of the session hosted under `key` wrote stdout `line`
    /// ([`PLAYED_PROCESSES`]).
    pub(crate) fn played_stdout(&self, key: &str, line: &str) {
        let session = self.session(key).expect("the session is hosted");
        let generation = session
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .generation;
        if let Some(event) = stream::event(line) {
            session.mark(|state| apply(state, generation, event));
        }
    }

    /// The played process of the session hosted under `key` exited.
    pub(crate) fn played_exit(&self, key: &str) {
        let session = self.session(key).expect("the session is hosted");
        let generation = session
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .generation;
        self.exited(&session, generation);
    }

    /// Kill the Claude Code process of the session the runner names `session_ref`, as a
    /// crash of Claude Code would end it.
    pub(crate) fn kill_process(&self, session_ref: &str) {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.reference == session_ref)
            .cloned()
            .expect("the session is hosted");
        let live = session.running().expect("Claude Code runs");
        process::signal(&live.owned, libc::SIGKILL);
    }

    /// How many times a Claude Code process was started for the session the runner names
    /// `session_ref`.
    pub(crate) fn process_starts(&self, session_ref: &str) -> u64 {
        let session = self
            .by_reference(session_ref)
            .expect("the session is hosted");
        let starts = session
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .generation;
        starts
    }

    /// The tools the next Claude Code process of the session the runner names
    /// `session_ref` starts on, and the generation of the plan change the host puts on
    /// the session's process, if it puts one on it.
    pub(crate) fn tools_to_start_on(&self, session_ref: &str) -> (Value, Option<u64>) {
        let session = self
            .by_reference(session_ref)
            .expect("the session is hosted");
        let surface = self
            .runner()
            .expect("the runner is attached")
            .surface_on_record(session_ref)
            .expect("the session's surface");
        let installing = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        (
            start_tools(installing.as_ref(), &surface),
            installing.map(|change| change.generation),
        )
    }

    /// The call keys a launch of the process of the session the runner names `session_ref`
    /// hands its tool lane ([`SessionKeys`]), for tests.
    #[cfg(test)]
    pub(crate) fn call_keys(&self, session_ref: &str) -> Arc<dyn super::mcp::CallKeys> {
        let session = self
            .by_reference(session_ref)
            .expect("the session is hosted");
        Arc::new(SessionKeys {
            session: Arc::downgrade(&session),
            host: self.me.clone(),
        })
    }

    /// What the session the runner names `session_ref` makes of its run's first model
    /// request, Claude Code having sent `sent`, while the host puts a plan change's tools
    /// on the session's process ([`Self::installed_tools`]).
    pub(crate) async fn first_request_tools(
        &self,
        session_ref: &str,
        sent: &Value,
    ) -> Result<Option<String>, crate::runner::Refusal> {
        let session = self
            .by_reference(session_ref)
            .expect("the session is hosted");
        let runner = self.runner().expect("the runner is attached");
        let change = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .expect("a plan change's tools are being put on the process");
        let body = serde_json::to_vec(sent).expect("a request body");
        let request = super::gateway::MainRequest {
            model: sent["model"].as_str().unwrap_or_default(),
            body: &body,
            sent,
        };
        self.installed_tools(&runner, &session, &request, change)
            .await
    }
}

/// Read `session`'s file whenever something may have changed it, and at a steady pace,
/// until the session is detached.
async fn follow(host: Weak<ClaudeCodeHost>, session: Arc<Session>) {
    while !session.closed.load(Ordering::SeqCst) {
        #[cfg(test)]
        {
            *FOLLOW_PASSES.lock().unwrap().entry(session.id).or_default() += 1;
        }
        let fast = {
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state.busy
                || state
                    .settle_until
                    .is_some_and(|until| until > Instant::now())
        };
        let pause = if fast { BUSY_POLL } else { IDLE_POLL };
        tokio::select! {
            _ = session.wake.notified() => {}
            _ = tokio::time::sleep(pause) => {}
        }
        if session.closed.load(Ordering::SeqCst) {
            return;
        }
        let Some(host) = host.upgrade() else {
            return;
        };
        // A timed pass needs no mark: `sync` reads what the file grew by, and does the
        // whole pass only when it grew or something marked the session.
        host.sync(&session).await;
    }
}

/// Wait, in a task of its own, for Claude Code to write answer `message` of `session`, a
/// response that made calls, and store it as soon as it has ([`store_when_written`]). One
/// waiter per answer, however often this is asked.
fn await_answer(host: &Weak<ClaudeCodeHost>, session: &Arc<Session>, message: &str) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let first = session
        .steps
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .awaited
        .insert(message.to_owned());
    if first {
        tokio::spawn(store_when_written(
            host.clone(),
            Arc::downgrade(session),
            message.to_owned(),
        ));
    }
}

/// Read `session`'s file every [`KEY_POLL`] until the runner holds answer `message`, so an
/// answer whose calls run is stored, and its calls' starts reach readers, while they run.
/// Claude Code 2.1.318 runs a call as soon as the model has written it, and writes the
/// answer's rows only after the response ends: about 100 ms after the call starts, long
/// before a held call returns. A pass takes the answer in once its rows are all written
/// ([`RunSteps::whole`]).
///
/// The waiting stops [`JOURNAL_WAIT`] after the response ended, or after it began if no
/// turn runs any more and the response's end was never seen. An answer still not stored
/// then (its process died, or Claude Code dropped a cut response) publishes nothing, nor do
/// its calls, until Claude Code writes it, if it ever does; its run ends as any run whose
/// rows never came. A run that starts meanwhile ends the waiting too.
async fn store_when_written(host: Weak<ClaudeCodeHost>, session: Weak<Session>, message: String) {
    let began = Instant::now();
    loop {
        tokio::time::sleep(KEY_POLL).await;
        let (Some(host), Some(session)) = (host.upgrade(), session.upgrade()) else {
            return;
        };
        if session.closed.load(Ordering::SeqCst) {
            return;
        }
        let Some(runner) = host.runner() else {
            return;
        };
        host.sync(&session).await;
        let stored = runner
            .holds_message(&session.reference, &message)
            .unwrap_or(false);
        let busy = session.state.lock().unwrap_or_else(|p| p.into_inner()).busy;
        let mut steps = session.steps.lock().unwrap_or_else(|p| p.into_inner());
        // A later run's steps no longer name the answer: that run started without it.
        if stored || !steps.awaited.contains(&message) {
            steps.awaited.remove(&message);
            return;
        }
        let since = steps
            .ended
            .get(&message)
            .copied()
            .or((!busy).then_some(began));
        if since.is_some_and(|since| since.elapsed() >= JOURNAL_WAIT) {
            steps.awaited.remove(&message);
            drop(steps);
            tracing::warn!(target: "claude_code", session = %session.reference, %message,
                "Claude Code didn't write an answer whose calls ran within {JOURNAL_WAIT:?} of its response's end; neither it nor its calls are published until it is stored");
            return;
        }
    }
}

/// Pass the live frames of `session`'s responses, as the gateway saw them stream
/// ([`super::gateway::LiveFrame`]), on to the runner, in order, as the display deltas
/// readers follow an answer by: its text and reasoning, by content block, under the
/// provider message id its stored answer carries. Frames that arrived together go in one
/// batch, with a block's consecutive words joined.
///
/// Before the first words of a response go, the runner is brought up to date with the
/// session file ([`ClaudeCodeHost::before_response`]), so the run the response belongs
/// to has started, and the messages before it are stored, ahead of its words. A response
/// that ended without reaching its end (cut, failed or interrupted) may be stored as far
/// as Claude Code got it, with the next request, or never: once any of its words went
/// out, they wait for the session file, and a display reset withdraws them if its message
/// isn't stored by then.
async fn forward_live(
    host: Weak<ClaudeCodeHost>,
    session: Weak<Session>,
    mut frames: tokio::sync::mpsc::UnboundedReceiver<super::gateway::LiveFrame>,
) {
    use super::gateway::LiveFrame;
    // The responses whose words went out and whose end hasn't come yet.
    let mut shown = std::collections::BTreeSet::new();
    // The answer the last response that reached its end wrote: the next response's
    // words wait for it to be stored.
    let mut previous: Option<String> = None;
    while let Some(first) = frames.recv().await {
        let mut taken = vec![first];
        while let Ok(more) = frames.try_recv() {
            taken.push(more);
        }
        let (Some(host), Some(session)) = (host.upgrade(), session.upgrade()) else {
            return;
        };
        let Some(runner) = host.runner() else {
            continue;
        };
        let mut batch: Vec<Value> = Vec::new();
        for frame in taken {
            match frame {
                LiveFrame::Started { .. } => {
                    // The words of an earlier response go out first.
                    send_live(&runner, &session, std::mem::take(&mut batch)).await;
                    host.before_response(&session, previous.as_deref()).await;
                }
                LiveFrame::Delta {
                    message,
                    index,
                    reasoning,
                    text,
                } => {
                    shown.insert(message.clone());
                    let kind = if reasoning {
                        "reasoning_delta"
                    } else {
                        "text_delta"
                    };
                    let part = index.to_string();
                    if let Some(last) = batch.last_mut().filter(|last| {
                        last["event"]["type"] == kind
                            && last["event"]["mid"] == message.as_str()
                            && last["event"]["part"] == part.as_str()
                    }) {
                        let joined =
                            format!("{}{text}", last["event"]["delta"].as_str().unwrap_or(""));
                        last["event"]["delta"] = json!(joined);
                    } else {
                        batch.push(json!({"kind": "display", "event": {"type": kind,
                            "mid": message, "part": part, "delta": text}}));
                    }
                }
                LiveFrame::Ended { message, complete } => {
                    if shown.remove(&message) && !complete {
                        // Claude Code may still store what it got of the response, with the
                        // next request; until it does, or if it never does, its words stay
                        // or go. So the words wait for the file, and are withdrawn only if
                        // the response's message isn't stored by then.
                        send_live(&runner, &session, std::mem::take(&mut batch)).await;
                        host.before_response(&session, Some(&message)).await;
                        if !runner
                            .holds_message(&session.reference, &message)
                            .unwrap_or(true)
                        {
                            batch.push(
                                json!({"kind": "display", "event": {"type": "display_reset"}}),
                            );
                        }
                    }
                    if complete {
                        previous = Some(message);
                    }
                }
            }
        }
        send_live(&runner, &session, batch).await;
    }
}

/// Hand `batch`, a session's live frames, to the runner. Live words are best-effort: a
/// batch the runner can't take is dropped, and the stored answer still reaches readers.
async fn send_live(runner: &Runner, session: &Session, batch: Vec<Value>) {
    if batch.is_empty() {
        return;
    }
    let batch = crate::bridge::shim_v4::EventBatch { batch, gap: false };
    if let Err(error) = runner.ingest_events(&session.reference, batch).await {
        tracing::debug!(target: "claude_code", session = %session.reference, error,
            "a response's live words weren't taken");
    }
}

/// The gateway asks which hosted session a model request comes from, and routes its
/// account through the runner as the hosts' auth plugins do.
#[async_trait]
impl super::gateway::GatewaySessions for ClaudeCodeHost {
    async fn gateway_credential_refused(
        &self,
        session_ref: &str,
        sequence: u64,
        refusal: crate::routing::GatewayCredentialRefused,
    ) {
        if let Some(runner) = self.runner() {
            runner.gateway_credential_refused(session_ref, sequence, &refusal);
        }
    }
    fn session(&self, claude_session_id: &str) -> Option<super::gateway::HostedSession> {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        let session = sessions
            .values()
            .find(|session| session.id.to_string() == claude_session_id)?;
        let secret = session
            .launch_secret
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()?;
        Some(super::gateway::HostedSession {
            session_ref: session.reference.clone(),
            launch_secret: secret,
            image_notes: session.image_notes.clone(),
            continuations_out: session.continuations_out,
        })
    }

    fn hosts(&self, session_ref: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .any(|session| session.reference == session_ref)
    }

    async fn account_for(
        &self,
        session_ref: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> crate::routing::Admission {
        match self.runner() {
            Some(runner) => {
                // The gateway forwards nothing when routing gives it no account: it
                // answers Claude Code itself (`gateway::credential`), so a refusal here
                // kept the request from being sent.
                runner
                    .admit_account(
                        session_ref,
                        provider,
                        model,
                        Some(hold_wait_max_s),
                        None,
                        true,
                    )
                    .await
            }
            // Without the runner there is no relay to routing, and no run either.
            None => crate::routing::Admission::NoRouter,
        }
    }

    async fn route_account(&self, session_ref: &str, request: Value) -> Value {
        match self.runner() {
            Some(runner) => runner.route_account(session_ref, &request).await,
            None => Value::Null,
        }
    }

    async fn rate_limited(
        &self,
        session_ref: &str,
        sequence: u64,
        limit: crate::routing::RateLimited,
    ) {
        if let Some(runner) = self.runner() {
            runner.rate_limited(session_ref, sequence, &limit);
        }
    }

    /// Each main-thread request is rendered from the plan last applied
    /// ([`super::gateway::Rendering`]): the plan's system text in place of the text this
    /// launch was given, the plan notes the runner lists, and the sends the session's
    /// history carries on tool results ([`Self::request_sends`]). A run's first request is
    /// where a waiting plan change meets its reconcile point or is told as a plan note
    /// ([`Self::run_start_plan`]).
    /// A process started with no tool definitions (a session admitted with `tools: []`,
    /// whose plan surface offers none) offers the model no tool.
    fn offers_tools(&self, session_ref: &str) -> bool {
        let Some(session) = self.by_reference(session_ref) else {
            return true;
        };
        let launched = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        !launched.is_some_and(|launched| launched.tools.as_array().is_some_and(Vec::is_empty))
    }

    async fn render_plan(
        &self,
        session_ref: &str,
        request: &super::gateway::MainRequest<'_>,
    ) -> super::gateway::RenderPlan {
        use super::gateway::{Note, RenderPlan, Rendering};
        // Where a rendered request's planning time goes, logged as one `gateway plan` line
        // beside the gateway's own `gateway step` line, whose `plan_us` is the whole of it.
        let begun = std::time::Instant::now();
        let mut mark = begun;
        let mut lap = || {
            let now = std::time::Instant::now();
            let spent = now.duration_since(mark).as_micros();
            mark = now;
            spent
        };
        if let Some(session) = self.by_reference(session_ref) {
            session.mark(|state| state.gateway_seen = true);
        }
        #[cfg(test)]
        if AS_WRITTEN
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(session_ref)
        {
            return RenderPlan::AsWritten;
        }
        let unavailable = |why: &str| RenderPlan::Unavailable(why.to_owned());
        let Some(session) = self.by_reference(session_ref) else {
            return unavailable("the session is no longer hosted");
        };
        let Some(runner) = self.runner() else {
            return unavailable("the runner isn't attached");
        };
        // The limits the session froze when it was admitted hold every run of it.
        let limits = match runner.run_limits(session_ref) {
            Ok(limits) => limits,
            Err(refusal) => return unavailable(&refusal.message),
        };
        // A run that already took the model steps its limit allows takes no more: the
        // request after its last step never reaches the model, and its turn is stopped.
        if let Some(max) = limits.max_steps {
            let taken = session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .completed
                .len() as u64;
            if taken >= max {
                return RenderPlan::HeldAtStepLimit(format!(
                    "its run already took {taken} model steps, and its step limit is {max}"
                ));
            }
        }
        // An answer the output cap cut ends its run at the cap: Claude Code asking the
        // model to go on with it never reaches the model, and its turn is stopped.
        if let Some(cap) = limits.max_output_tokens {
            if super::gateway::continues_cut_answer(request.sent) {
                return RenderPlan::HeldAtOutputCap(format!(
                    "it goes on with an answer the run's output cap of {cap} tokens cut"
                ));
            }
        }
        // A request must go to the model, and at the effort, its run selected: the mod's
        // hook sets them, and falls back to Claude Code's own when it can't read them.
        let selection = session
            .selection
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some((reason, why)) = selection
            .as_ref()
            .and_then(|selection| selection_mismatch(selection, request.model, request.sent))
        {
            return RenderPlan::HeldForSelection { reason, why };
        }
        let Some(launched) = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return unavailable("no launch of the session's process is known");
        };
        let checks_us = lap();
        let run_start = super::gateway::turn_prompt(request.sent).is_some();
        if let Some(prompt) = super::gateway::turn_prompt(request.sent) {
            if !plan_tools(&launched.tools).is_empty()
                && !offered_tools(request.sent)
                    .keys()
                    .any(|name| plan_tools(&launched.tools).contains_key(name))
            {
                return RenderPlan::HeldForSelection {
                    reason: super::gateway::HOST_POLICY_REFUSED,
                    why: "the first request offers none of the plan's tools".into(),
                };
            }
            match self
                .run_start_plan(&runner, &session, request, &launched, &prompt)
                .await
            {
                Ok(None) => {}
                Ok(Some(why)) => return RenderPlan::HeldForTools(why),
                Err(refusal) => return unavailable(&refusal.message),
            }
        }
        let run_start_us = lap();
        let sends = match self.request_sends(&runner, &session, request).await {
            Ok(sends) => sends,
            Err(why) => return unavailable(&why),
        };
        let sends_us = lap();
        let answers = Self::answers(&session, request.sent, &sends).await;
        let answers_us = lap();
        let surface = match runner.surface_in_effect(session_ref).await {
            Ok(surface) => surface,
            Err(refusal) => return unavailable(&refusal.message),
        };
        let surface_us = lap();
        let notes = match runner.listed_plan_notes(session_ref) {
            Ok(notes) => notes,
            Err(refusal) => return unavailable(&refusal.message),
        };
        let notes_us = lap();
        // The text Claude Code sends for the plan: its own record of it, the session
        // file's prompt snapshot, once it wrote one, and before that what this launch
        // was given.
        let (plan_text, plan_text_from) = {
            let mut journal = session.journal.lock().await;
            if let Err(error) = journal.refresh() {
                return unavailable(&error.to_string());
            }
            match journal.prompt_snapshot() {
                None => (launched.system, "the launch's --system-prompt-file"),
                Some(Some([text])) => (text.clone(), "the session file's prompt snapshot"),
                Some(texts) => {
                    tracing::warn!(target: "claude_code", session = %session_ref,
                        texts = texts.map_or(0, <[String]>::len),
                        "the session file's prompt snapshot doesn't hold one system text");
                    return RenderPlan::Held(format!(
                        "the session file's prompt snapshot holds {} system texts, not one",
                        texts.map_or(0, <[String]>::len)
                    ));
                }
            }
        };
        let journal_us = lap();
        #[cfg(test)]
        let plan_text = PLAN_TEXTS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
            .unwrap_or(plan_text);
        let definitions = surface["tools"].as_array().cloned().unwrap_or_default();
        // Compare what the model will receive, not Claude Code's saved definitions.
        // On routes whose thinking signatures bind to the tools, a changed definition
        // makes the signed thinking before it unusable. The runner then moves the
        // session's signed floor, the newest entry at or before which every request
        // strips signed thinking.
        let forwarded = match super::gateway::render_tool_definitions(request.body, &definitions)
            .and_then(|body| {
                serde_json::from_slice::<Value>(&body).map_err(|error| error.to_string())
            }) {
            Ok(forwarded) => forwarded,
            Err(why) => return unavailable(&why),
        };
        if let Err(refusal) = runner.observe_offered_tools(session_ref, &forwarded) {
            return unavailable(&refusal.message);
        }
        let tools_us = lap();
        tracing::info!(target: "claude_code", session = %session_ref, run_start,
            whole_us = begun.elapsed().as_micros(), checks_us, run_start_us, sends_us,
            answers_us, surface_us, notes_us, journal_us, tools_us, "gateway plan");
        RenderPlan::Render(Rendering {
            plan_text,
            plan_text_from,
            system: surface["system_text"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            tools: definitions,
            notes: notes
                .into_iter()
                .map(|note| Note {
                    after: note.after,
                    texts: note.texts,
                })
                .collect(),
            sends,
            answers,
            max_tokens: limits.max_output_tokens,
            generation: surface["generation"].as_u64(),
        })
    }

    /// A request that can't be rendered was held: its turn is stopped, so Claude Code
    /// drops the request. One held for its plan text or its run's selection ends its run
    /// with `reason`; one held for its tools ends its run as [`Self::installed_tools`]
    /// already recorded; one held at its run's step limit ends its run `max_steps`, as the
    /// runner tells from the run's last step, which asked for calls; one going on with an
    /// answer the output cap cut ends its run `completed`, as the runner tells from that
    /// answer's finish.
    async fn held(&self, session_ref: &str, reason: &str) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        if reason == super::gateway::HOST_POLICY_REFUSED {
            self.policy_refused(
                &session,
                "the first request offers none of the plan's tools",
            );
            Self::stop_process(&session).await;
            return;
        }
        if ![
            super::gateway::TOOLS_MISMATCH,
            super::gateway::MAX_STEPS_REACHED,
            super::gateway::OUTPUT_LIMIT_REACHED,
        ]
        .contains(&reason)
        {
            if let Some(runner) = self.runner() {
                runner.refuse_step(session_ref, reason);
            }
        }
        if let Err(error) = self.interrupt_session(&session).await {
            tracing::warn!(target: "claude_code", session = %session_ref, ?error,
                "the turn of a held request couldn't be stopped");
        }
    }

    async fn notes_missing(&self, session_ref: &str, after: &[String]) {
        if let Some(runner) = self.runner() {
            runner.plan_notes_lost(session_ref, after).await;
        }
    }

    fn thinking_budget_lowered(&self, session_ref: &str, written: u64, sent: u64) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        let first = !std::mem::replace(
            &mut session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .budget_lowered_logged,
            true,
        );
        if first {
            tracing::info!(target: "claude_code", session = %session_ref, written, sent,
                "the session's output cap lowered its run's thinking budget, as OpenCode 2 does, so Anthropic takes its requests");
        }
    }

    fn provider_answered(&self, session_ref: &str, status: u16, retry_after_secs: Option<f64>) {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.reference == session_ref)
            .cloned();
        if let Some(session) = session {
            session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .refusal = (!(200..300).contains(&status)).then_some((status, retry_after_secs));
        }
    }

    fn provider_refused_as_too_long(&self, session_ref: &str, message: &str) {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.reference == session_ref)
            .cloned();
        if let Some(session) = session {
            session
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .too_long = Some(message.to_owned());
        }
    }

    fn tool_use(&self, session_ref: &str, message: &str, tool_use: &str) {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.reference == session_ref)
            .cloned();
        if let Some(session) = session {
            session
                .tool_uses
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .entry(tool_use.to_owned())
                .or_default()
                .insert(message.to_owned());
            session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .number(message);
        }
    }

    fn response_complete(&self, session_ref: &str, message: &str, blocks: usize) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        let calls = {
            let mut steps = session.steps.lock().unwrap_or_else(|p| p.into_inner());
            steps.complete(message, blocks);
            steps.numbered.contains_key(message)
        };
        // An answer that made calls is stored as soon as Claude Code has written all of its
        // rows, while its calls run, so its calls' starts reach readers then.
        if calls {
            await_answer(&self.me, &session, message);
        }
    }

    /// Kept until the session's file has the answer, whose step facts take the count.
    fn response_usage(&self, session_ref: &str, message: &str, usage: &super::gateway::Usage) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        let mut kept = session.reasoning.lock().unwrap_or_else(|p| p.into_inner());
        kept.retain(|(seen, _)| seen != message);
        kept.push_back((message.to_owned(), usage.reasoning_tokens));
        while kept.len() > REASONING_KEPT {
            kept.pop_front();
        }
    }

    fn forwarded(&self, session_ref: &str, generation: u64) {
        if let Some(runner) = self.runner() {
            runner.request_handed(session_ref, generation);
        }
    }

    fn model_step(
        &self,
        session_ref: &str,
        message: Option<&str>,
        model: &str,
        timing: crate::bridge::shim_v4::StepTiming,
    ) {
        let Some(session) = self.by_reference(session_ref) else {
            return;
        };
        let mut kept = session
            .observed_steps
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        kept.push_back(ObservedStep {
            message: message.map(str::to_owned),
            model: model.to_owned(),
            timing,
        });
        while kept.len() > REASONING_KEPT {
            kept.pop_front();
        }
    }

    /// Pass the frame on, in order, to the session's forwarder ([`forward_live`]),
    /// starting it with the session's first frame.
    fn live(&self, session_ref: &str, frame: super::gateway::LiveFrame) {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.reference == session_ref)
            .cloned();
        let Some(session) = session else {
            return;
        };
        // A response that ended cut short gives the waiter for its answer, if any, a time
        // to stop waiting from ([`store_when_written`]).
        if let super::gateway::LiveFrame::Ended { message, .. } = &frame {
            session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .ended
                .entry(message.clone())
                .or_insert_with(Instant::now);
        }
        let mut live = session.live.lock().unwrap_or_else(|p| p.into_inner());
        let forwarder = live.get_or_insert_with(|| {
            let (frames, taken) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(forward_live(
                self.me.clone(),
                Arc::downgrade(&session),
                taken,
            ));
            frames
        });
        if forwarder.send(frame).is_err() {
            // The forwarder is gone: the next frame starts another.
            *live = None;
        }
    }

    /// Only while the session's plan names a compaction provider and this host renders
    /// compaction views ([`ClaudeCodeHost::compacts`]).
    async fn compacts(&self, session_ref: &str) -> bool {
        ClaudeCodeHost::compacts(self, session_ref)
    }

    async fn known_messages(
        &self,
        session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownMessage>>, String> {
        ClaudeCodeHost::known_messages(self, session_ref, hashes).await
    }

    /// The parts the session's signed floor leaves out as the runner plans them with no
    /// view (`Runner::floor_drops`), found in `sent` by the entry each message is and the
    /// part id of each of its blocks.
    async fn signed_floor(
        &self,
        session_ref: &str,
        sent: &Value,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let drops = (runner.floor_drops(session_ref, None).await).map_err(|r| r.message)?;
        let messages = sent["messages"].as_array().map_or(&[][..], Vec::as_slice);
        if drops.is_empty() || messages.is_empty() {
            return Ok(Default::default());
        }
        let hashes: Vec<String> = messages.iter().map(super::journal::message_hash).collect();
        // What a floor covers is older than the request, so it is known once the history
        // can be read at all: it is asked again only while its file is busy.
        let started = std::time::Instant::now();
        let known = loop {
            let known = ClaudeCodeHost::known_messages(self, session_ref, &hashes).await?;
            if known.iter().any(Option::is_some) {
                break known;
            }
            if started.elapsed() >= super::gateway::NEWEST_WAIT {
                return Err("the session's history couldn't be read for its signed floor".into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        let mut retired = std::collections::BTreeSet::new();
        for (message, known) in messages.iter().zip(known) {
            let Some((retire, ids)) = known.and_then(|k| Some((drops.get(&k.mid)?, k.parts)))
            else {
                continue;
            };
            let blocks = message["content"].as_array().into_iter().flatten();
            for (block, id) in blocks.zip(ids) {
                let seal = match block["type"].as_str() {
                    Some("thinking") => &block["signature"],
                    Some("redacted_thinking") => &block["data"],
                    _ => continue,
                };
                if let Some(seal) = seal
                    .as_str()
                    .filter(|_| id.is_some_and(|id| retire.contains(&id)))
                {
                    retired.insert(seal.to_owned());
                }
            }
        }
        Ok(retired)
    }

    async fn marker_messages(
        &self,
        session_ref: &str,
        marker: &WrittenMarker,
    ) -> Result<Vec<Vec<u8>>, String> {
        ClaudeCodeHost::marker_messages(self, session_ref, marker).await
    }

    async fn compaction_step(
        &self,
        session_ref: &str,
        at_ms: u64,
    ) -> Result<Option<(crate::neutral::plan::HostPlan, u32)>, String> {
        ClaudeCodeHost::compaction_step(self, session_ref, at_ms).await
    }

    async fn compaction_refused(&self, session_ref: &str, code: &str, why: &str) {
        ClaudeCodeHost::compaction_refused(self, session_ref, code, why);
    }
}

fn refusal(code: &str, message: impl std::fmt::Display) -> Value {
    json!({"ok": false, "error": code, "message": message.to_string()})
}

/// How a call ended as its record tells, in the terms of a stored result
/// ([`super::journal::StoredResult`]); `None` while the record holds no outcome (the call
/// is still out, or may have run with its result lost).
fn recorded_result(
    record: &crate::runner::store::tool_call_records::ToolCallRecord,
) -> Option<super::journal::StoredResult> {
    use super::journal::StoredResult;
    use crate::runner::store::tool_call_records::CallState;
    if record.state != CallState::Done {
        return None;
    }
    let succeeded = record.withdrawal.is_none()
        && record
            .outcome
            .as_ref()
            .is_some_and(|outcome| outcome["outcome"] == "completed");
    Some(if succeeded {
        StoredResult::Succeeded
    } else {
        StoredResult::Failed
    })
}

/// How often a call's key is looked for again while no response is known to hold its
/// `tool_use` id.
const KEY_POLL: Duration = Duration::from_millis(50);

/// A session's call keys ([`super::mcp::CallKeys`]): a call's key is the provider message
/// id of the response that made its `tool_use` id, as the gateway saw the response
/// stream, or, with that lost (a module restart), as the session file holds it.
struct SessionKeys {
    session: Weak<Session>,
    host: Weak<ClaudeCodeHost>,
}

impl SessionKeys {
    /// The responses known to have made `tool_use`: those the gateway saw, and the
    /// answers the session file holds.
    async fn holders(session: &Session, tool_use: &str) -> std::collections::BTreeSet<String> {
        let mut holders = session
            .tool_uses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(tool_use)
            .cloned()
            .unwrap_or_default();
        let mut journal = session.journal.lock().await;
        // A file not written yet holds nothing; the gateway's record may.
        if journal.refresh().is_ok() {
            holders.extend(journal.tool_use_holders(tool_use));
        }
        holders
    }
}

#[async_trait]
impl super::mcp::CallKeys for SessionKeys {
    /// Claude Code writes a response's rows within moments of streaming it, so a
    /// `tool_use` id no response is known to hold is looked for in the file for as long
    /// as a model request may go without its journal entry ([`JOURNAL_WAIT`]).
    async fn key(&self, tool_use: &str) -> Result<String, super::mcp::Unkeyed> {
        let deadline = Instant::now() + JOURNAL_WAIT;
        loop {
            let Some(session) = self.session.upgrade() else {
                return Err(super::mcp::Unkeyed::NotFound);
            };
            let mut holders = Self::holders(&session, tool_use).await.into_iter();
            drop(session);
            match (holders.next(), holders.next()) {
                (Some(_), Some(_)) => return Err(super::mcp::Unkeyed::Ambiguous),
                (Some(message), None) => return Ok(format!("{message}/{tool_use}")),
                (None, _) if Instant::now() >= deadline => {
                    return Err(super::mcp::Unkeyed::NotFound)
                }
                (None, _) => tokio::time::sleep(KEY_POLL).await,
            }
        }
    }

    async fn result_stored(&self, key: &str) -> Result<bool, ()> {
        let (message, tool_use) = key.split_once('/').ok_or(())?;
        let session = self.session.upgrade().ok_or(())?;
        let mut journal = session.journal.lock().await;
        journal.refresh().map_err(|_| ())?;
        journal
            .stored_result(message, tool_use)
            .map(|stored| stored.is_some())
            .map_err(|_| ())
    }

    /// The tools of the plan change the host puts on the session's process, while it does
    /// ([`ClaudeCodeHost::install_tools`]).
    fn listing(&self) -> Option<Vec<Value>> {
        let session = self.session.upgrade()?;
        let installing = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()?;
        #[cfg(test)]
        if installing.stale {
            return installing.previous.as_array().cloned();
        }
        installing.tools.as_array().cloned()
    }

    fn step_of(&self, key: &str) -> Option<u64> {
        let (message, _) = key.split_once('/')?;
        let session = self.session.upgrade()?;
        let step = session
            .steps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .numbered
            .get(message)
            .copied();
        step
    }

    /// The call `key` names is about to run: its answer is stored as soon as Claude Code
    /// has written it, while the call runs ([`store_when_written`]).
    fn dispatched(&self, key: &str) {
        let (Some((message, _)), Some(session)) = (key.split_once('/'), self.session.upgrade())
        else {
            return;
        };
        await_answer(&self.host, &session, message);
    }

    /// Kept with the run's steps, with the time the gate refused it.
    fn refused_at_step_limit(&self, key: &str, content: &Value) {
        let (Some(session), Some(host)) = (self.session.upgrade(), self.host.upgrade()) else {
            return;
        };
        let refusal = crate::runner::host::StepLimitRefusal {
            at_ms: host.now_ms(),
            content: content.clone(),
        };
        session
            .steps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .refused
            .insert(key.to_owned(), refusal);
    }
}

#[async_trait]
impl Host for ClaudeCodeHost {
    fn starts_sessions(&self) -> bool {
        true
    }
    /// Claude Code names a message only when a model request carries it, so a steer's
    /// ids can't be reserved: it goes to Claude Code as a delivery, which lands with the
    /// request that carried it.
    fn steer_handoff(&self) -> SteerHandoff {
        SteerHandoff::Delivered
    }

    /// A delivery lands in the model request that first carried it.
    fn landing_proves_step(&self) -> bool {
        true
    }

    /// The plan's tools are served by the module's own MCP server, from the definitions
    /// the runner freezes for the session, and its system text reaches Claude Code when
    /// the session's process starts. The gateway renders each model request from the plan
    /// last applied, so a change to the system text alone needs no restart.
    fn reinstalls_in_place(&self) -> bool {
        true
    }

    /// The gateway answers forks of these sessions itself (`runner::fork::claude_code`).
    #[allow(private_interfaces)]
    fn fork_host(&self) -> Option<&dyn crate::runner::fork::ForkHost> {
        Some(self)
    }

    /// Every model request passes the module's gateway, which reads its tools.
    fn observes_offered_tools(&self) -> bool {
        true
    }

    /// A due plan change applies between runs. One that changes the tools is put on the
    /// session's process first ([`ClaudeCodeHost::install_tools`]) and goes in effect at
    /// the next run's first request; a change to the system text alone reaches the next
    /// request through the gateway.
    fn applies_between_runs(&self) -> bool {
        true
    }

    /// Put a due plan change's tools on the session's process before the next prompt:
    /// the MCP server lists them from now on and the session's calls run in a lane of
    /// them, and Claude Code, told on its event stream that its tools changed, is given
    /// [`super::mcp::RELIST_WAIT`] to ask for them again. When it doesn't (no stream is
    /// open, or it didn't ask in time), its process stops and starts again with
    /// `--resume`, on them. A process that can't be started again leaves the plan in
    /// effect's tools listed, and the next prompt starts a process on them.
    async fn install_tools(&self, key: &str, offer: &Value) -> Result<(), String> {
        let Some(session) = self.session(key) else {
            return Ok(());
        };
        let generation = offer["generation"].as_u64().unwrap_or_default();
        let tools = offer["tools"].clone();
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let previous = runner
            .surface_on_record(&session.reference)
            .map_err(|refusal| refusal.message)?["tools"]
            .clone();
        let mcp = self.mcp().ok_or("the MCP server isn't running")?;
        let change = {
            let mut installing = session.installing.lock().unwrap_or_else(|p| p.into_inner());
            match installing.as_ref() {
                Some(current) if current.generation == generation && current.tools == tools => {}
                _ => {
                    *installing = Some(Installing {
                        generation,
                        required: offer["required"] == true,
                        tools: tools.clone(),
                        previous,
                        relaunch: false,
                        #[cfg(test)]
                        stale: STALE_LISTS
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .contains(&session.reference),
                    })
                }
            }
            installing.clone().expect("set above")
        };
        // A session whose process never started starts on the change's tools. One whose
        // process stopped is started again on them now, so a process that can't take them
        // is known before the next prompt.
        if session.running().is_none() {
            let launched_before = session
                .launched
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some();
            if !launched_before {
                return Ok(());
            }
            if let Some(installing) = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                installing.relaunch = true;
            }
        }
        let change = session
            .installing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or(change);
        let lists = session
            .launched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|launched| launched.tools.clone());
        if !change.relaunch && lists.as_ref() == Some(&tools) {
            return Ok(());
        }
        let claude_session = session.id.to_string();
        mcp.lane.register_plan(&claude_session, &plan_id(&tools));
        if !change.relaunch {
            #[cfg(test)]
            let suppressed = SUPPRESSED_RELISTS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&session.reference);
            #[cfg(not(test))]
            let suppressed = false;
            if !suppressed
                && mcp
                    .server
                    .list_changed(&claude_session, super::mcp::RELIST_WAIT)
                    .await
            {
                if let Some(launched) = session
                    .launched
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_mut()
                {
                    launched.tools = tools;
                }
                tracing::info!(target: "claude_code", session = %session.reference, generation,
                    "Claude Code asked for a plan change's tools; no restart");
                return Ok(());
            }
            tracing::info!(target: "claude_code", session = %session.reference, generation,
                "Claude Code didn't ask for a plan change's tools; it is started again on them");
            if let Some(installing) = session
                .installing
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                installing.relaunch = true;
            }
        }
        match self.ensure_running(&session).await {
            Ok(_) => Ok(()),
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session.reference, generation, %error,
                    "Claude Code couldn't be started again on a plan change's tools; the plan in effect's stay");
                self.put_back(&session, &change);
                Err(format!("relaunch_failed: {error}"))
            }
        }
    }

    /// A run stopped at its start because the process didn't offer the tools it had to
    /// ([`ClaudeCodeHost::installed_tools`]) is started again: its send goes to the
    /// process started again on the right tools.
    fn redelivers_aborted_start(&self) -> bool {
        true
    }

    /// A Claude Code session's stored messages carry no finish reason, so each turn's end
    /// comes from Claude Code's own `result` line.
    fn reports_turn_endings(&self) -> bool {
        true
    }

    /// What the gate recorded refusing each call of the session's newest run at its step
    /// limit, kept with the run's steps ([`RunSteps::refused`]).
    fn step_limit_refusals(
        &self,
        key: &str,
        session: &SessionId,
    ) -> HashMap<String, crate::runner::host::StepLimitRefusal> {
        self.matching(key, session)
            .map(|found| {
                found
                    .steps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .refused
                    .clone()
            })
            .unwrap_or_default()
    }

    /// Version 1: the note Claude Code adds after a prompt's files, naming the copy of each
    /// image it saved in the session's private folder, is taken out of what the model and
    /// readers see ([`super::journal::image_note`]). Version 2: so is Claude Code's
    /// continuation of an answer a run's output cap cut, with the interrupt marker its held
    /// request left, on the turns after ([`super::journal::held_continuation`]).
    fn host_text_rules(&self) -> Option<u32> {
        Some(super::journal::held_continuation::SINCE)
    }

    /// The module's gateway renders each main-thread request of a session whose plan names
    /// a compaction provider from the session's compaction view
    /// ([`super::gateway::GatewaySessions::compacts`]), and the runner has Claude Code write
    /// a marker at each view's cut ([`Host::place_marker`]). A session whose plan names
    /// none is forwarded as before.
    fn renders_compaction(&self) -> bool {
        true
    }

    /// The markers Claude Code wrote at the runner's request: each compaction row of the
    /// session's transcript ([`super::journal::Journal::transcript`]), which stands once
    /// Claude Code wrote the marker's own row after its boundary, by the id its marker
    /// text names.
    fn written_markers(&self, rows: &[crate::runner::store::harness_content::Row]) -> Vec<String> {
        rows.iter()
            .filter(|row| row["type"] == "compaction")
            .filter_map(|row| row["marker"].as_str())
            .filter_map(super::journal::marker::id_of)
            .map(str::to_owned)
            .collect()
    }

    /// A UUID, which both the marker's text and the module's Claude Code plugin
    /// (`claude-code-plugin/thalamus`) take as a marker id
    /// ([`super::journal::marker::valid_id`]).
    fn marker_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }

    /// Write `/compact <marker>` to the session's process at once, the marker's text and
    /// checkpoint being the runner's marker `id` ([`Runner::compaction_marker`]). Claude
    /// Code runs the line as its `/compact` command, and the module's Claude Code plugin
    /// (`claude-code-plugin/thalamus`) stores the marker as the compaction's only message.
    /// A line written while a turn runs is queued by Claude Code, which runs it once that
    /// turn's `result` is out and before any later prompt, so the marker never waits for
    /// the session to go idle. The line is written unescaped, as no person's text ever is
    /// ([`stream::prompt_text`]). With no process running nothing is written, and the
    /// runner asks again later.
    async fn place_marker(&self, key: &str, session: &SessionId, id: &str) -> Result<(), String> {
        let found = self
            .matching(key, session)
            .ok_or("the session isn't hosted")?;
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let marker = runner
            .compaction_marker(&found.reference)
            .map_err(|refusal| refusal.message)?
            .filter(|marker| marker["id"] == id)
            .ok_or("the runner holds no marker of that id to write")?;
        let checkpoint = marker["checkpoint"]["checkpoint"]
            .as_u64()
            .ok_or("the runner's marker names no checkpoint")?;
        if !super::journal::marker::valid_id(id) {
            return Err(format!("{id:?} can't stand in a marker"));
        }
        let text = super::journal::marker::text(id, checkpoint);
        let line = stream::command_line(&marker_uuid(id), &super::journal::marker::command(&text));
        self.write(&found, &line)
            .await
            .map_err(|error| error.to_string())?;
        tracing::info!(target: "claude_code", session = %found.reference, marker = %id, checkpoint,
            "wrote a compaction marker's /compact line");
        Ok(())
    }

    async fn transcript(&self, key: &str, session: &SessionId) -> Result<Vec<Value>, ReadError> {
        Ok(self
            .history_rows(key, session, None)
            .await?
            .unwrap_or_default())
    }

    /// Only the rows after `after` are read from the session file.
    async fn transcript_after(
        &self,
        key: &str,
        session: &SessionId,
        after: Option<&str>,
    ) -> Result<Option<Vec<crate::runner::store::harness_content::Row>>, ReadError> {
        Ok(self
            .history_rows(key, session, after)
            .await?
            .map(|rows| rows.into_iter().map(Arc::new).collect()))
    }

    /// Read from the session file's journal for those messages alone, as
    /// [`Self::transcript`] reads every row ([`Journal::transcript_rows`]).
    async fn transcript_rows(
        &self,
        key: &str,
        session: &SessionId,
        mids: &[&str],
    ) -> Result<HashMap<String, Value>, ReadError> {
        let found = self.matching(key, session).ok_or(ReadError::SessionGone)?;
        let busy = found.state.lock().unwrap_or_else(|p| p.into_inner()).busy;
        let mut journal = found.journal.lock().await;
        let unreadable = |error: JournalError| {
            tracing::warn!(target: "claude_code", session = %found.reference, %error,
                "the session's messages couldn't be read for its compaction");
            ReadError::TransportUnavailable
        };
        journal.refresh().map_err(unreadable)?;
        let reply_whole = busy
            && journal.latest_reply().is_some_and(|(mid, rows)| {
                found
                    .steps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .whole(mid, rows)
            });
        journal
            .transcript_rows(!busy || reply_whole, mids)
            .map_err(unreadable)
    }

    /// The model's window and output limit as Claude Code 2.1.318 gives them
    /// ([`MODEL_LIMITS`]); `None` for a model the table doesn't list.
    async fn model_limits(
        &self,
        _key: &str,
        _session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(model_limits(model).map(|(window, output)| (window, Some(output))))
    }

    /// Model requests go to Anthropic, through the module's gateway.
    fn serves_provider(&self, provider: &str) -> bool {
        provider == PROVIDER
    }

    /// Each limit is held at the module's gateway and gate, never left to Claude Code:
    /// `tools: []` offers the model no plan tool (the MCP server lists none, and Claude
    /// Code runs none of its own); the output cap is every request's `max_tokens`, with a
    /// fixed thinking budget lowered to fit under it as OpenCode 2 does; and the
    /// step limit stops the calls of the run's last allowed step at the gate and holds the
    /// request after it ([`RunSteps`]).
    fn run_limit_support(&self) -> crate::runner::host::RunLimitSupport {
        crate::runner::host::RunLimitSupport {
            no_tools: true,
            max_output_tokens: true,
            max_steps: true,
        }
    }

    /// A run's model (`head_selection`) reaches Claude Code through the mod's `turn.step`
    /// hook, which hands Claude Code the id the run names, so an Anthropic model is
    /// selectable by its full id alone ([`full_model_id`]), never by an alias.
    async fn model_route(
        &self,
        model: &crate::management::OpenModel,
        _directory: &str,
    ) -> Result<Option<String>, crate::runner::host::ModelsUnknown> {
        Ok((model.provider == PROVIDER && full_model_id(&model.id)).then(|| ROUTE.to_owned()))
    }

    /// A selection's variant is the run's effort level, which must be one Claude Code
    /// names ([`EFFORTS`]).
    fn selects_variant(&self, _model: &crate::management::OpenModel, variant: &str) -> bool {
        EFFORTS.contains(&variant)
    }

    /// What a Claude Code session's model takes beside text: the image and document types
    /// its prompts carry ([`stream::IMAGE_TYPES`], [`stream::DOCUMENT_TYPES`]), which
    /// every Anthropic model Claude Code runs takes. The runner refuses a send attaching
    /// any other type by name before anything is sent. A model of another provider, which
    /// no Claude Code session runs, is unknown.
    async fn model_input(
        &self,
        _key: &str,
        _session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        if model.provider != PROVIDER {
            return Ok(cortexkit_role_llm_runner::read::HeadInput::new("unknown"));
        }
        let mime_types: Vec<&str> = stream::IMAGE_TYPES
            .iter()
            .chain(stream::DOCUMENT_TYPES)
            .copied()
            .collect();
        Ok(serde_json::from_value(json!({
            "attachments": "yes",
            "modalities": ["text", "image", "pdf"],
            "mime_types": mime_types,
        }))?)
    }

    async fn catch_up(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        if let Some(found) = self.matching(key, session) {
            found.mark(|_| {});
            self.sync(&found).await;
        }
        Ok(())
    }

    async fn turn_ending(
        &self,
        key: &str,
        session: &SessionId,
        deliveries: &[DeliveryId],
        _latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        let found = self.matching(key, session)?;
        let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
        // Deliveries this process was never handed (a steer still on its way, or one
        // handed to a process before a module restart) say nothing either way. Nor does a
        // steer released from a stopped run (`State::release_untaken_steers`) say anything
        // of the run it was handed into, while that run still names it: its turn is a run
        // of its own.
        let known: Vec<&Prompt> = deliveries
            .iter()
            .filter_map(|id| state.prompts.get(&delivery_uuid(id)))
            .collect();
        let known: Vec<&Prompt> = if known.iter().all(|prompt| prompt.released) {
            known
        } else {
            known
                .into_iter()
                .filter(|prompt| !prompt.released)
                .collect()
        };
        if known.is_empty() || known.iter().any(|prompt| prompt.ending.is_none()) {
            return None;
        }
        // A steer of the run that Claude Code still owes a turn holds the run open even
        // when the runner's list of the run's deliveries doesn't name it yet.
        if state.steer_open() {
            return None;
        }
        let (turn, ending) = known
            .into_iter()
            .filter_map(|prompt| prompt.ending.as_ref())
            .max_by_key(|(turn, _)| *turn)?;
        // The run ends once the runner holds its rows: its end is published after its
        // last messages, never ahead of them ([`State::stored`]).
        (*turn <= state.stored_through).then(|| ending.clone())
    }

    fn untaken_steers(
        &self,
        key: &str,
        session: &SessionId,
        steers: &[DeliveryId],
    ) -> Vec<UntakenSteers> {
        let Some(found) = self.matching(key, session) else {
            return Vec::new();
        };
        // Every delivery of the session, whatever its receipt says by now: the prompt a
        // stopped turn's successor takes in may have landed already. The ledger is read
        // before the session's state is locked, never while it is.
        let handed: Vec<DeliveryId> = self
            .ledger
            .lock()
            .ok()
            .and_then(|ledger| ledger.session_receipts(&found.handle()).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|receipt| receipt.request.delivery_id)
            .collect();
        let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
        // Released steers by the stop that left them queued: Claude Code takes everything
        // queued at a stop into its next turn together.
        let mut by_stop: std::collections::BTreeMap<u64, Vec<(u64, DeliveryId)>> =
            Default::default();
        for id in steers {
            if let Some(prompt) = state.prompts.get(&delivery_uuid(id)) {
                if let (true, Some(stop)) = (prompt.released, prompt.queued_at_stop) {
                    by_stop
                        .entry(stop)
                        .or_default()
                        .push((prompt.seq, id.clone()));
                }
            }
        }
        by_stop
            .into_iter()
            .map(|(stop, mut members)| {
                members.sort_by_key(|(seq, _)| *seq);
                let joins = handed
                    .iter()
                    .filter_map(|id| {
                        let prompt = state.prompts.get(&delivery_uuid(id))?;
                        (prompt.queued_at_stop == Some(stop) && !prompt.released && !prompt.steer)
                            .then_some((prompt.seq, id))
                    })
                    .min_by_key(|(seq, _)| *seq)
                    .map(|(_, id)| id.clone());
                UntakenSteers {
                    steers: members.into_iter().map(|(_, id)| id).collect(),
                    joins,
                }
            })
            .collect()
    }

    /// A prompt whose turn ended with no model request carrying it: Claude Code reported
    /// the turn's `result`, and the session file holds no request after the prompt's row
    /// that carries its text. 2.1.318 ends a turn that way when it runs the line as one of
    /// its own commands (`/clear`, `/cost`): it writes no user row, or only the command's
    /// own rows, and asks the model nothing. A prompt with no text can't be looked for, so
    /// it is never answered for.
    async fn ended_unsent(
        &self,
        key: &str,
        session: &SessionId,
        delivery: &DeliveryId,
        text: &str,
    ) -> Option<TurnEnding> {
        if text.is_empty() {
            return None;
        }
        let found = self.matching(key, session)?;
        let uuid = delivery_uuid(delivery);
        let ending = {
            let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.busy {
                return None;
            }
            let prompt = state.prompts.get(&uuid)?;
            if prompt.writing {
                return None;
            }
            // A prompt taken in with others is carried by their one row, which its own
            // text needn't be found in; its landing is the group's (`group_landing`).
            if prompt.taken_with.is_some() {
                return None;
            }
            prompt.ending.as_ref()?.1.clone()
        };
        // Claude Code writes a request to the file before it sends it, so once the turn's
        // `result` came, a request that carried the prompt is in the file.
        let mut journal = found.journal.lock().await;
        journal.refresh().ok()?;
        match journal.landing(&uuid, text, &[]) {
            Ok(None) => Some(ending),
            Ok(Some(_)) | Err(_) => None,
        }
    }

    /// Register the session; its process starts with its first delivery, so a head
    /// started with `harness.host_start` stays idle, with no process, until its first
    /// send. A session the host never ran is checked against the pinned Claude Code
    /// first, so a wrong one is refused at admission; a relaunch (after a module restart)
    /// never fails on the process, which starts, or is refused, when the next send needs
    /// it. Without the module's mod no session is taken, since Claude Code's own context
    /// would then reach the model.
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        self.check_managed_settings()
            .map_err(|why| refusal("host_policy_refused", why))?;
        if let Some(problem) = self.config.plugin_problem() {
            return Err(LaunchPrerequisite::Configuration.refusal(problem));
        }
        let id = match &launch.native_id {
            Some(native) => session_uuid(&native.0),
            None => launch.open_id,
        };
        let model = launch
            .model
            .as_ref()
            .map(|model| model.id.clone())
            .ok_or_else(|| refusal("model_required", "a Claude Code session needs a model"))?;
        let project = std::fs::canonicalize(&launch.project_root)
            .map_err(|error| refusal("project_root_missing", error))?;
        let folder = self.folder.join("sessions").join(id.to_string());
        let created = !folder.exists();
        if created {
            self.checked_version()
                .await
                .map_err(|error| LaunchPrerequisite::Version.refusal(error))?;
        }
        process::prepare_folder(&folder)
            .map_err(|error| LaunchPrerequisite::Configuration.refusal(error))?;
        let file = process::session_file(&folder, &project, id);
        // The host-text rules the runner recorded the session with when it was created,
        // so a deploy never changes what an existing session's requests and reads hold.
        let rules = launch.host_text_rules.unwrap_or(0);
        let session = Arc::new(Session {
            reference: launch.session_ref.clone(),
            id,
            project,
            model,
            folder,
            file: file.clone(),
            launch_secret: Mutex::new(None),
            state: Mutex::new(State::default()),
            process: Mutex::new(None),
            starting: tokio::sync::Mutex::new(()),
            // Every read of the file notes where the runner's hand-outs of plan tool calls
            // stood just before it, whichever reader makes it.
            journal: tokio::sync::Mutex::new(
                Journal::for_session(&file, rules).noting_reads(self.read_marks()),
            ),
            handed: Mutex::new(None),
            syncing: tokio::sync::Mutex::new(()),
            wake: tokio::sync::Notify::new(),
            closed: AtomicBool::new(false),
            barrier_since: Mutex::new(None),
            tool_uses: Mutex::default(),
            reasoning: Mutex::default(),
            observed_steps: Mutex::default(),
            live: Mutex::default(),
            launched: Mutex::default(),
            installing: Mutex::default(),
            selection: Mutex::default(),
            steps: Mutex::default(),
            image_notes: super::journal::image_note::Notes::for_session(&file, rules),
            continuations_out: super::journal::held_continuation::applies(rules),
        });
        let replaced = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.to_owned(), session.clone());
        if let Some(replaced) = replaced {
            replaced.closed.store(true, Ordering::SeqCst);
            replaced.wake.notify_one();
            self.ended(&replaced);
            Self::stop_process(&replaced).await;
        }
        tokio::spawn(follow(self.me.clone(), session));
        let handle = SessionId(id.to_string());
        Ok(Launched {
            session: SessionHandle {
                native_id: NativeSessionId(handle.0.clone()),
                id: handle,
                host: HostHandle {
                    id: HostId(super::HARNESS.into()),
                    harness: HarnessIdentity::ClaudeCode,
                },
            },
            registrations: Vec::new(),
            model: launch.model.clone(),
            content: Some(ContentLocator::ClaudeCode {
                file,
                session: id.to_string(),
            }),
            created,
        })
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.matching(key, &request.session)
            .ok_or(DeliverError::SessionGone)?;
        self.ledger
            .lock()
            .map_err(|_| DeliverError::TransportUnavailable)?
            .accept(request, crate::now())
            .map(|admission| admission.receipt)
            .map_err(|_| DeliverError::TransportUnavailable)
    }

    /// Start the process if none runs, accept the delivery, record it as handed over,
    /// then write it to stdin. A transient launch failure stays accepted for a later
    /// launch; policy and permanent prerequisite failures end with their own errors.
    /// A prompt whose process exits before taking it
    /// ends with that process ([`State::exited`]), so its run ends then.
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        let session = self
            .matching(key, &request.session)
            .ok_or(DeliverError::SessionGone)?;
        #[cfg(test)]
        crate::runner::host::pause_admission(&request.delivery_id.0).await;
        let generation = match self.ensure_running(&session).await {
            Ok(generation) => {
                session.mark(|state| state.start_unavailable = false);
                generation
            }
            Err(StartError::Held) => {
                session.mark(|state| state.start_unavailable = true);
                // Held, not refused: the delivery is accepted and handed nothing, so the
                // runner offers it again on its next pass while the session is idle, and it
                // starts the process then, once the earlier one is proven gone.
                tracing::info!(target: "claude_code", session = %session.reference, "a delivery waits for the session's earlier Claude Code to be proven gone");
                return self
                    .ledger
                    .lock()
                    .map_err(|_| DeliverError::TransportUnavailable)?
                    .accept(request, crate::now())
                    .map(|admission| admission.receipt)
                    .map_err(|_| DeliverError::TransportUnavailable);
            }
            Err(StartError::Permanent(prerequisite, error)) => {
                tracing::warn!(target: "claude_code", session = %session.reference, %error,
                    code = prerequisite.code(), "Claude Code cannot be started for this delivery");
                return self.refuse_before_write(
                    &request,
                    DeliverError::NotAdmitted,
                    prerequisite.code(),
                    None,
                );
            }
            Err(StartError::Failed(error)) => {
                if let Some(why) = error.strip_prefix("host_policy_refused: ") {
                    return self.refuse_delivery(&session, &request, why);
                }
                session.mark(|state| state.start_unavailable = true);
                tracing::warn!(target: "claude_code", session = %session.reference, %error, "Claude Code couldn't be started for a delivery; it waits");
                return self
                    .ledger
                    .lock()
                    .map_err(|_| DeliverError::TransportUnavailable)?
                    .accept(request, crate::now())
                    .map(|admission| admission.receipt)
                    .map_err(|_| DeliverError::TransportUnavailable);
            }
        };
        let id = request.delivery_id.clone();
        // The files the send attached go after its text as image and document blocks,
        // read before the delivery is handed over. A broken attachment fails the same
        // way on another attempt, so its own error ends the run rather than a retry.
        let media = match self.media_blocks(&session, &id) {
            Ok(media) => media,
            Err(refusal) => {
                return self.refuse_before_write(&request, refusal, ATTACHMENT_UNREADABLE, None)
            }
        };
        let receipt = {
            let mut ledger = self
                .ledger
                .lock()
                .map_err(|_| DeliverError::TransportUnavailable)?;
            let receipt = ledger
                .accept(request.clone(), crate::now())
                .map_err(|_| DeliverError::TransportUnavailable)?
                .receipt;
            if receipt.state != ReceiptState::Accepted {
                return Ok(receipt);
            }
            ledger
                .transition(&id, ReceiptState::HandedToHost, crate::now())
                .map_err(|_| DeliverError::TransportUnavailable)?
        };
        let uuid = delivery_uuid(&id);
        let steer = request.class == DeliveryClass::Steer;
        session.mark(|state| {
            if steer {
                state.register_steer(uuid.clone(), generation);
            } else {
                state.register(uuid.clone(), generation);
            }
            state
                .prompts
                .get_mut(&uuid)
                .expect("registered prompt")
                .writing = true;
        });
        #[cfg(test)]
        {
            let pause = DELIVER_PAUSES
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&session.reference);
            if let Some(pause) = pause {
                pause.reached.add_permits(1);
                let _ = pause.go.acquire().await;
            }
        }
        Self::select(&session, &request, &uuid);
        if let Err(error) = self
            .write(&session, &stream::prompt_line(&uuid, &request.text, &media))
            .await
        {
            if matches!(error, WriteError::NotRunning) {
                // The checked return precedes write_all: neither a missing process nor
                // an absent pipe can hold any bytes of this prompt. Other write errors
                // may follow a partial or complete write and remain uncertain.
                let receipt = self
                    .ledger
                    .lock()
                    .map_err(|_| DeliverError::TransportUnavailable)?
                    .refuse_not_forwarded(
                        &id,
                        DeliverError::TransportUnavailable,
                        NotForwarded {
                            cause: not_forwarded_causes::NO_STDIN.into(),
                            blocked_by: None,
                        },
                        crate::now(),
                    )
                    .map_err(|_| DeliverError::TransportUnavailable)?;
                session.mark(|state| {
                    state.prompts.remove(&uuid);
                });
                return Ok(receipt);
            }
            tracing::warn!(target: "claude_code", session = %session.reference, delivery = %id.0, %error, "a delivery's write failed; it ends with the process");
        }
        session.mark(|state| {
            if let Some(prompt) = state.prompts.get_mut(&uuid) {
                prompt.writing = false;
            }
        });
        Ok(receipt)
    }

    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let found = self
            .matching(key, session)
            .ok_or(InterruptError::SessionGone)?;
        self.interrupt_session(&found).await
    }

    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        let found = self.matching(key, session).ok_or(ReadError::SessionGone)?;
        let mut journal = found.journal.lock().await;
        journal
            .refresh()
            .map_err(|_| ReadError::TransportUnavailable)?;
        let mut bodies = journal
            .bodies(&[mid])
            .map_err(|_| ReadError::TransportUnavailable)?;
        bodies
            .remove(mid)
            .map(|body| {
                serde_json::value::to_raw_value(&body).map_err(|_| ReadError::TransportUnavailable)
            })
            .transpose()
    }

    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    /// A session with no process is idle: its next delivery starts one. One whose process
    /// still owes a turn to a steer it was handed is busy ([`State::steer_open`]), also in
    /// the moment between the `result` that ended the steered turn and the next turn's
    /// start.
    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        let found = self.matching(key, session).ok_or(ReadError::NotAdmitted)?;
        let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
        Ok((
            if state.busy || state.steer_open() {
                HostState::Busy
            } else {
                HostState::Idle
            },
            None,
        ))
    }

    fn unavailable_cause(&self, key: &str, session: &SessionId) -> Option<&'static str> {
        let found = self.matching(key, session)?;
        let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
        state.start_unavailable.then_some("host_start_failed")
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        if let Some(found) = self.detach(key, session) {
            Self::stop_process(&found).await;
        }
        Ok(())
    }

    /// Declare the session to Astrocyte as the runner records it, so a head started idle
    /// by `harness.host_start` is declared before the start answers, long before its
    /// first process.
    fn session_recorded(
        &self,
        key: &str,
        session_ref: &str,
        owner_session: &str,
        session: &SessionId,
        owner: &subc_protocol::Principal,
        _head: bool,
    ) -> Result<(), String> {
        let found = self
            .matching(key, session)
            .ok_or("the session isn't hosted here")?;
        let owner = super::billing::owner_principal(owner)?;
        self.billing
            .declare(found.id, session_ref, &owner, owner_session)
    }

    /// Retire the session for good: its process stops, and its roots entry becomes done.
    /// Its folder is deleted, and true answered, only once Astrocyte has acknowledged
    /// reading it and an hour has passed since it became done; until then this answers
    /// false, and the runner's retention asks again. A head's folder is never deleted.
    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        if let Some(found) = self.detach(key, session) {
            Self::stop_process(&found).await;
        }
        // The session is gone for good: so are the requests the gateway kept for its forks.
        if let (Some(lane), Some(reference)) = (self.fork_lane(), reference_of(key)) {
            lane.forget(reference);
        }
        if self.recorded_head(key) {
            tracing::warn!(target: "claude_code", session = %session.0, "a head's folder is never deleted");
            return false;
        }
        let Ok(id) = session.0.parse::<uuid::Uuid>() else {
            tracing::warn!(target: "claude_code", session = %session.0, "not a Claude Code session id; no folder is deleted");
            return false;
        };
        let deleted = self.retire_and_delete(key, id, self.now_ms());
        self.report_billing();
        deleted
    }

    /// Undo a launch the runner refused to record: the session is no longer hosted here,
    /// and a folder the launch made is removed while Astrocyte has never been told of it.
    /// Once the folder is declared (the refusal came after the session was declared for
    /// billing), it stays for Astrocyte, and the next start of the same session takes it
    /// up again under the same id.
    async fn abandon(&self, key: &str, launched: &Launched) {
        let session = &launched.session.id;
        if let Some(found) = self.detach(key, session) {
            Self::stop_process(&found).await;
        }
        if !launched.created {
            return;
        }
        let Ok(id) = session.0.parse::<uuid::Uuid>() else {
            return;
        };
        let declared = self
            .billing
            .roots()
            .map(|roots| roots.iter().any(|root| root.session == session.0));
        match declared {
            Ok(false) => {
                let folder = self.folder.join("sessions").join(id.to_string());
                if let Err(error) = std::fs::remove_dir_all(&folder) {
                    if error.kind() != std::io::ErrorKind::NotFound {
                        tracing::warn!(target: "claude_code", session = %id, %error,
                            "a refused start's folder could not be removed");
                    }
                }
            }
            Ok(true) => {}
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %id, %error,
                    "a refused start's folder is kept: the roots file can't be read");
            }
        }
    }
}

#[cfg(test)]
mod handed_tests;
#[cfg(test)]
mod tests;
