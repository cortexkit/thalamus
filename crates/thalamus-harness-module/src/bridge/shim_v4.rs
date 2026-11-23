//! Asynchronous window transport. The ingest owner supplies all durable state;
//! this layer owns only disposable, bounded chunk staging files.
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};

pub const PREFIX: &str = "/bridge/v4/shim/";
pub const OPEN: &str = "/bridge/v4/shim/open";
pub const PI_OPEN: &str = "/pi/open";

// Pi has its own entry point, but shares the existing post-open transport routes.
// Whether Pi runs a turn, stopping one, the model a run uses and the messages Pi is
// given go over Pi's RPC pipe, which the module holds (`pi_hosted::rpc`), not here.
/// At a run's start, the tools and system text that run must use, with any plan change
/// now due offered for install.
pub const PI_SURFACE: &str = "/pi/surface";
/// Whether an offered install was read back as installed.
pub const PI_SURFACE_CONFIRM: &str = "/pi/surface/confirm";
/// A running run's request carried tools other than the run's own; the run is stopped.
pub const PI_SURFACE_DIVERGED: &str = "/pi/surface/diverged";
/// A plan tool call from Pi, run by the module through the provider that serves it.
pub const PI_TOOLS_EXECUTE: &str = "/pi/tools/execute";
/// A call still running after one slice answers `pending`; Pi asks again here.
pub const PI_TOOLS_WAIT: &str = "/pi/tools/wait";
pub const PI_TOOLS_CANCEL: &str = "/pi/tools/cancel";
/// Before each model request of a session whose plan names a compaction provider: the
/// session's compaction runs, and the request renders from the plan it answers.
pub const PI_STEP: &str = "/pi/step";
/// The extension refused a model request; the run ends with its reason.
pub const PI_STEP_REFUSED: &str = "/pi/step/refused";
/// The extension couldn't render the session's compaction view where it says: the view's
/// rendering fallback moves, and the answer says whether to plan the step again.
pub const PI_STEP_RENDER_FAILED: &str = "/pi/step/render_failed";
/// A model request's render, as the extension timed it: reported after the request went
/// out, so it never holds the request up.
pub const PI_STEP_RENDERED: &str = "/pi/step/rendered";
/// The compaction marker the module asked Pi to write: its text, checkpoint and cut.
pub const PI_MARKER: &str = "/pi/marker";
/// An auth plugin in Pi asking routing for an account, or reporting the outcome, through
/// the extension's `cortexkit.routing` accessor.
pub const PI_ROUTING: &str = "/pi/routing";
/// The extension's report queue for a session: the step refusals and render reports it
/// couldn't send, applied once each ([`crate::runner::outbox`]).
pub const PI_OUTBOX: &str = "/pi/outbox";
/// Pi wrote entries to the session's journal (a turn ended): the module reads them from
/// the journal itself. The request carries no entry.
pub const PI_WROTE: &str = "/pi/wrote";
/// The extension takes the question of a fork's attempt the module wrote it a
/// `/thalamus-fork` command for (`runner::fork::pi`).
pub const PI_FORK_TAKE: &str = "/pi/fork/take";
/// The extension hands back the model answer of a fork's attempt, or why it made none.
pub const PI_FORK_ANSWER: &str = "/pi/fork/answer";
/// Permission for the next send in a fork run.
pub const PI_FORK_STEP: &str = "/pi/fork/step";
/// The usage of one model reply, before the extension starts its calls.
pub const PI_FORK_REPORT: &str = "/pi/fork/report";
/// One model tool call on the fork's own run, not the head's transcript.
pub const PI_FORK_TOOL: &str = "/pi/fork/tool";
pub fn pi_route(path: &str) -> bool {
    matches!(
        path,
        PI_OPEN
            // The window's current state for a step that waits on a promised view.
            | OPEN
            | WATCH
            | RIDE
            | EVENTS
            // A message the person types into Pi, through the session's pre-user hooks.
            | PRE_USER
            | "/bridge/v4/shim/hold"
            | PI_SURFACE
            | PI_SURFACE_CONFIRM
            | PI_SURFACE_DIVERGED
            | PI_TOOLS_EXECUTE
            | PI_TOOLS_WAIT
            | PI_TOOLS_CANCEL
            | PI_STEP
            | PI_STEP_REFUSED
            | PI_STEP_RENDER_FAILED
            | PI_STEP_RENDERED
            | PI_MARKER
            | PI_ROUTING
            | PI_OUTBOX
            | PI_WROTE
            | PI_FORK_TAKE
            | PI_FORK_ANSWER
            | PI_FORK_STEP
            | PI_FORK_REPORT
            | PI_FORK_TOOL
    )
}
pub const BATCH: &str = "/bridge/v4/shim/batch";
pub const CHUNK: &str = "/bridge/v4/shim/chunk";
pub const WATCH: &str = "/bridge/v4/shim/watch";
pub const RIDE: &str = "/bridge/v4/shim/ride";
pub const EVENTS: &str = "/bridge/v4/shim/events";
/// A message the person typed into the host, passed through the session's `pre_user`
/// hooks before the host stores it.
pub const PRE_USER: &str = "/bridge/v4/shim/pre_user";
/// The most text blocks a typed message may name to `PRE_USER`.
const MAX_PRE_USER_BLOCKS: usize = 256;
pub const MAX_MESSAGE_BYTES: u64 = 256 * 1024 * 1024;
pub const CHUNK_BYTES: usize = 1024 * 1024 - 4096;

#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) fn open_bounds(state: &mut Value) {
    state["bounds"] = json!({"max_message_bytes":MAX_MESSAGE_BYTES,"queue_bytes":64*1024*1024,
        "queue_messages":1024,"chunk_bytes":CHUNK_BYTES});
}
/// The message id the plugin binds an uploaded `steps` array to on the chunk route.
const STEPS_UPLOAD_MID: &str = "steps";
const MAX_UPLOADS: usize = 128;
const UPLOAD_TTL: Duration = Duration::from_secs(300);
pub const WATCH_TIMEOUT: Duration = Duration::from_secs(25);
/// Window transport requests and replies carry this `protocol_version`.
pub const PROTOCOL_VERSION: u64 = 4;

// OPEN, BATCH and CHUNK are posted by Pi's extension with a 30 s deadline each
// (`post` in pi-extension/thalamus/shim/transport.ts). Every wait they make for
// a shared resource is bounded below that, so a request that cannot get what it
// waits for answers with a named, retryable refusal while the plugin is still
// listening, instead of running into the plugin's own deadline. The plugin retries
// both refusals on its usual backoff; nothing was written when either is answered.
//
// The longest any request waits before doing its work is a BATCH that stages an
// upload: STORE_WAIT for the staging map, SESSION_LOCK_WAIT for the session, then
// STORE_WAIT for the store's writer, 20 s in all, which leaves 10 s of the plugin's
// 30 s for the work itself.

/// How long OPEN and BATCH wait for the runner's per-session lock. The lock is held
/// across one session operation at a time (a send, an observation pass, another
/// batch), and those release it around their own slow I/O, so a wait this long means
/// the session is wedged rather than merely busy.
pub const SESSION_LOCK_WAIT: Duration = Duration::from_secs(10);
/// How long a request waits for storage: the chunk staging map (CHUNK, and BATCH
/// when it reads a staged upload) and the runner store's single writer (OPEN, BATCH,
/// and the oversize refusal a CHUNK or BATCH writes). Matches the store's own SQLite
/// busy timeout, the bound it already puts on waiting for the database file.
pub const STORE_WAIT: Duration = Duration::from_secs(5);

#[cfg(test)]
tokio::task_local! {
    static TEST_STORE_WAIT: (Duration, std::cell::RefCell<Vec<tokio::sync::oneshot::Receiver<()>>>);
}

pub(crate) fn store_wait() -> Duration {
    #[cfg(test)]
    if let Ok(wait) = TEST_STORE_WAIT.try_with(|state| state.0) {
        return wait;
    }
    STORE_WAIT
}

#[cfg(test)]
pub(crate) async fn with_store_wait_for_test<T>(
    wait: Duration,
    work: impl std::future::Future<Output = T>,
) -> (T, Vec<tokio::sync::oneshot::Receiver<()>>) {
    TEST_STORE_WAIT
        .scope((wait, std::cell::RefCell::new(vec![])), async {
            let result = work.await;
            let completed = TEST_STORE_WAIT.with(|state| state.1.take());
            (result, completed)
        })
        .await
}
/// The refusal for a request that could not get the session lock within
/// [`SESSION_LOCK_WAIT`]. Retryable.
pub const SESSION_BUSY: &str = "session_busy";
/// The refusal for a request that could not get storage within [`STORE_WAIT`].
/// Retryable.
pub const STORE_BUSY: &str = "store_busy";

/// Hands a blocking wait to a waiter with a deadline. The blocking task calls
/// [`WaitGate::start`] once it holds what it waited for and does its work only if
/// that succeeds; a waiter whose deadline passed first calls [`WaitGate::abandon`],
/// so a late acquisition does nothing. Only one of the two can win.
#[derive(Default)]
struct WaitGate(std::sync::atomic::AtomicU8);
impl WaitGate {
    const WAITING: u8 = 0;
    const STARTED: u8 = 1;
    const ABANDONED: u8 = 2;
    fn start(&self) -> bool {
        self.claim(Self::STARTED)
    }
    fn abandon(&self) -> bool {
        self.claim(Self::ABANDONED)
    }
    fn claim(&self, state: u8) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        self.0
            .compare_exchange(Self::WAITING, state, SeqCst, SeqCst)
            .is_ok()
    }
}

/// Runs `work` on a blocking thread, refusing [`STORE_BUSY`] if it has not started
/// within `wait`. Work that started before the deadline is waited for to the end:
/// the deadline bounds the wait for the resource, never the work holding it.
async fn within_wait<T: Send + 'static>(
    wait: Duration,
    work: impl FnOnce(&WaitGate) -> Result<T, &'static str> + Send + 'static,
) -> Result<T, &'static str> {
    let gate = Arc::new(WaitGate::default());
    let held = gate.clone();
    #[cfg(test)]
    let completed = TEST_STORE_WAIT
        .try_with(|state| {
            let (done, completed) = tokio::sync::oneshot::channel();
            state.1.borrow_mut().push(completed);
            done
        })
        .ok();
    let mut task = tokio::task::spawn_blocking(move || {
        let result = work(&held);
        #[cfg(test)]
        if let Some(done) = completed {
            let _ = done.send(());
        }
        result
    });
    match tokio::time::timeout(wait, &mut task).await {
        Ok(joined) => joined.map_err(|_| "shim_unavailable")?,
        Err(_) if gate.abandon() => Err(STORE_BUSY),
        Err(_) => task.await.map_err(|_| "shim_unavailable")?,
    }
}

/// The lifetime facts of a runner session record, read without its transcript.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lifetime {
    pub retired: bool,
    pub ended: bool,
    pub parked: bool,
    /// The native session the record's host is bound to.
    pub native: Option<String>,
    /// Tools the host still registers but the owner's pending plan no longer offers,
    /// after restarting the host on that plan failed: each call is refused until the
    /// change applies.
    pub withheld: Vec<String>,
    /// Tools a pending `notes_until_rebuild` change removes: requests still offer them
    /// until the change applies, and each call is refused with the contract's removal
    /// sentence meanwhile.
    pub removed: Vec<String>,
}

/// A message or session id as the transport takes it: non-blank and bounded.
fn valid_id(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|s| !s.trim().is_empty() && s.len() <= 512)
}

/// A request or upload id: a UUID in its hyphenated form.
fn uuid(value: &Value) -> bool {
    value.as_str().is_some_and(|s| {
        s.len() == 36
            && s.bytes().enumerate().all(|(i, b)| {
                if [8, 13, 18, 23].contains(&i) {
                    b == b'-'
                } else {
                    b.is_ascii_hexdigit()
                }
            })
    })
}

mod drain;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Assigned {
    pub mid: String,
    pub ordinal: u64,
}
#[derive(Debug, Default, Serialize)]
pub struct BatchAck {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub staged: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub reopen: bool,
    pub assigned: Vec<Assigned>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cut_ready: Option<bool>,
}
impl From<Vec<Assigned>> for BatchAck {
    fn from(assigned: Vec<Assigned>) -> Self {
        Self {
            assigned,
            ..Self::default()
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Tag {
    pub part_id: String,
    pub n: u64,
}
#[derive(Debug, Deserialize, Serialize)]
pub struct Message {
    pub mid: String,
    #[serde(default)]
    pub live: bool,
    #[serde(default)]
    pub point_read: bool,
    #[serde(default)]
    pub tag_rendered: Option<bool>,
    pub digest: String,
    /// Pi only: the `context_edit` entry the active path last applied to this entry. The
    /// module stores and serves the entry with it applied (its served body).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit: Option<Value>,
    pub tags: Vec<Tag>,
    pub message: Value,
}
#[derive(Debug, Default, Deserialize, Serialize)]
pub struct Step {
    pub included_through_mid: Option<String>,
    /// The id of the model request this step confirms, when its host names one (a Pi
    /// head's `/pi/step`). A confirmation the session's last step already holds for the
    /// same request is a retry of it, and is not recorded again. Absent for any other
    /// confirmation, which is always recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cut_declined: bool,
    #[serde(default)]
    pub live: Option<Value>,
    #[serde(default)]
    pub passed: Vec<String>,
    /// What hosts know about this batch's entries that their message bodies can't say
    /// (see [`StepFacts`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub step_facts: Vec<StepFacts>,
    /// Test-only rendered-window trace, requested only by a crash-hook build.
    #[cfg_attr(not(feature = "runner-crash-hooks"), serde(skip))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_input: Option<Value>,
}
/// What a host knows about the model step that wrote message `mid`, reported beside the
/// message for a host whose message bodies can't carry it. A bare Messages API message,
/// for example, names neither the model that answered nor the tokens it used. Intake fills
/// in only what the message's codec couldn't read from the body itself: a provider or
/// model the body doesn't name, and the usage of a body that reports none. The token
/// counts mean what the runner contract's `StepUsage` fields mean, and a count the
/// provider didn't report is absent.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct StepFacts {
    pub mid: String,
    /// A user-role entry the host knows is part of the current turn, not a new prompt.
    /// Only an in-process host can supply its native journal evidence.
    #[serde(skip)]
    pub(crate) continues_turn: bool,
    /// Ordered call evidence read by an in-process host, never accepted over the bridge.
    #[serde(skip)]
    pub(crate) submit_step: Option<crate::runner::structured::SubmitStep>,
    /// The host's request id for this reply, kept beside its model-visible body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_request_id: Option<String>,
    /// The host's message id for this reply, not a substitute for the served `mid`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub provider: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_timing: Option<StepTiming>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_kind: Option<RowKind>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCallFacts>,
}

/// Whether a stored assistant row came from the model or was written by the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RowKind {
    Normal,
    Synthetic,
    ApiError,
}

/// A model request's recorded timing, kept beside the message rather than in
/// its model-visible body. A failed request can have an API-error row instead of an answer.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct StepTiming {
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
    pub ending: StepEnding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StepEnding {
    Completed,
    Failed,
    Interrupted,
}

/// Row facts for one call: starts accompany the call, finishes accompany its result.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct ToolCallFacts {
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_decision: Option<PermissionDecisionFacts>,
}

/// The host's permission decision and the rule that supplied it, when reported.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionDecisionFacts {
    pub decision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_source: Option<String>,
}
#[derive(Debug, Deserialize, Serialize)]
pub struct Refusal {
    pub reason: String,
    pub detail: Value,
}
#[derive(Debug, Deserialize, Serialize)]
pub struct Batch {
    /// Moved rows are stored history, not live activity. Only the local intake can
    /// suppress their lifecycle events; batches received over the bridge stay live.
    #[serde(skip)]
    pub historical: bool,
    pub lineage: String,
    pub base: Option<Assigned>,
    pub messages: Vec<Message>,
    pub steps: Vec<Step>,
    /// A local hook refusal belongs to the step named by the final confirmation.
    /// Ingest records its run ending in the same transaction as that confirmation.
    #[serde(default)]
    pub refusal: Option<Refusal>,
}

/// Committed session settings returned when a plugin opens the connection.
#[derive(Debug, Serialize)]
pub struct OpenState {
    #[serde(flatten)]
    pub fields: serde_json::Map<String, Value>,
}

/// A committed update. The ingest owner advances seq whenever the session's state
/// changes.
#[derive(Debug, Serialize)]
pub struct WatchState {
    pub seq: u64,
    #[serde(flatten)]
    pub fields: serde_json::Map<String, Value>,
}

/// Implementations commit messages and step confirmations together before returning.
/// Replaying a mid returns its original ordinal and never overwrites its first body
/// or tags. A refusal ends the run named by the batch's final step, by its reason,
/// without requiring a provider call. `base` is an acknowledged prefix, not a requirement that retries start
/// at the latest head. A lineage mismatch is refused as `reopen`.
#[async_trait]
pub trait WindowIngest: Send + Sync {
    async fn events(&self, _session: &str, _batch: EventBatch) -> Result<(), &'static str> {
        Err("events_unsupported")
    }
    async fn cut(&self, _session: &str) -> Result<Value, &'static str> {
        Ok(json!({"nothing":true}))
    }
    async fn hold(&self, _session: &str, _estimate: u64) -> Result<Value, &'static str> {
        Err("hold_unsupported")
    }
    /// Return the current lineage and first ordinal, the cut (window-start marker), the
    /// newest message the runner has stored from the plugin (its acknowledged position),
    /// the view (the runner's own edits) and the run limits.
    async fn open(&self, session: &str) -> Result<OpenState, &'static str>;
    async fn batch(&self, session: &str, batch: Batch) -> Result<BatchAck, &'static str>;
    /// Durably end the active run with this reason and block later steps while mid
    /// survives. Only a revert removing mid may clear the refusal. Return only
    /// after the commit; transport must not acknowledge a merely queued refusal.
    async fn refuse_message(
        &self,
        session: &str,
        mid: &str,
        reason: &'static str,
    ) -> Result<(), &'static str>;
    /// Read durable pushes after seq, waiting for a new commit if necessary.
    /// Run limits and pending tool-result inserts must never be published ahead
    /// of the transaction which records them.
    /// The reply includes `seq`; replay remains possible after a dropped reply.
    async fn watch(&self, session: &str, after_seq: u64) -> Result<WatchState, &'static str>;
    /// Rebuild opportunities never make an otherwise usable view unavailable.
    async fn ride(&self, _session: &str, _request: RewriteRide) -> Result<Value, &'static str> {
        Ok(json!({"nothing":true}))
    }
    /// A typed message's text blocks after the session's `pre_user` hooks. An ingest
    /// without hooks returns them unchanged.
    async fn pre_user(
        &self,
        _session: &str,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, &'static str> {
        Ok(blocks)
    }
    /// The session record's lifetime facts for the tool gate, read without its
    /// transcript; `Ok(None)` when no record exists. An ingest that cannot answer
    /// returns an error, which every reader treats as "not served".
    fn lifetime(&self, _session: &str) -> Result<Option<Lifetime>, &'static str> {
        Err("lifetime_unavailable")
    }
    /// Commit a provider's dispatch identity before its request may be sent.
    fn record_call_dispatch(
        &self,
        _session: &str,
        _key: &str,
        _module: &str,
        _pin: &str,
    ) -> Result<(), &'static str> {
        Err("call_identity_unavailable")
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct EventBatch {
    pub batch: Vec<Value>,
    #[serde(default)]
    pub gap: bool,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RewriteRide {
    pub cause: HostRideCause,
    pub model: String,
    pub surface_digest: Option<String>,
    pub sent_ttl_ms: Option<u64>,
    pub deadline_ms: u64,
}

/// What a host saw before a step that rewrites the prompt cache anyway.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostRideCause {
    ModelChange,
    SurfaceChange,
    TtlExpired,
}

struct Upload {
    session: String,
    mid: String,
    sha256: String,
    path: PathBuf,
    file: File,
    length: u64,
    hash: Sha256,
    complete: bool,
    touched: Instant,
}
impl Drop for Upload {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
#[derive(Default)]
pub struct Transport {
    ingest: RwLock<Option<Arc<dyn WindowIngest>>>,
    uploads: Mutex<BTreeMap<String, Upload>>,
    activity: drain::Activity,
}
impl Transport {
    pub fn set_ingest(&self, ingest: Arc<dyn WindowIngest>) {
        *self.ingest.write().expect("window ingest lock") = Some(ingest);
    }
    fn ingest(&self) -> Result<Arc<dyn WindowIngest>, &'static str> {
        self.ingest
            .read()
            .map_err(|_| "shim_unavailable")?
            .clone()
            .ok_or("shim_unavailable")
    }
    /// The runner session's lifetime facts, for the tool gate and the execution fence.
    pub(crate) fn lifetime(&self, session: &str) -> Result<Option<Lifetime>, &'static str> {
        self.ingest()?.lifetime(session)
    }
    pub(crate) fn record_call_dispatch(
        &self,
        session: &str,
        key: &str,
        module: &str,
        pin: &str,
    ) -> Result<(), &'static str> {
        self.ingest()?
            .record_call_dispatch(session, key, module, pin)
    }
    fn chunk(&self, session: &str, value: &Value, gate: &WaitGate) -> Result<(), &'static str> {
        let id = value["upload_id"]
            .as_str()
            .filter(|_| uuid(&value["upload_id"]))
            .ok_or("invalid_request")?;
        let mid = value["mid"]
            .as_str()
            .filter(|_| valid_id(&value["mid"]))
            .ok_or("invalid_request")?;
        let offset = value["offset"].as_u64().ok_or("invalid_request")?;
        let final_chunk = value["final"].as_bool().ok_or("invalid_request")?;
        let sha256 = value["sha256"]
            .as_str()
            .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or("invalid_request")?;
        let data = value["data"]
            .as_str()
            .filter(|s| s.len() <= CHUNK_BYTES)
            .ok_or("invalid_request")?;
        let data = STANDARD.decode(data).map_err(|_| "invalid_request")?;
        if data.is_empty() {
            return Err("invalid_request");
        }
        if offset
            .checked_add(data.len() as u64)
            .ok_or("message_too_large")?
            > MAX_MESSAGE_BYTES
        {
            return Err("message_too_large");
        }
        let mut uploads = self.uploads.lock().map_err(|_| "shim_unavailable")?;
        if !gate.start() {
            return Err(STORE_BUSY);
        }
        uploads.retain(|_, upload| upload.touched.elapsed() < UPLOAD_TTL);
        if !uploads.contains_key(id) {
            if offset != 0 {
                return Err("upload_offset");
            }
            uploads.retain(|_, upload| upload.session != session);
            if uploads.len() >= MAX_UPLOADS {
                return Err("uploads_full");
            }
            // Random names plus create_new prevent another local process from
            // substituting a symlink. Content is never world-readable.
            let path = std::env::temp_dir().join(format!("thalamus-shim-{}", uuid::Uuid::new_v4()));
            let mut options = OpenOptions::new();
            options.read(true).write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.open(&path).map_err(|_| "upload_unavailable")?;
            uploads.insert(
                id.to_owned(),
                Upload {
                    session: session.to_owned(),
                    mid: mid.to_owned(),
                    sha256: sha256.to_owned(),
                    path,
                    file,
                    length: 0,
                    hash: Sha256::new(),
                    complete: false,
                    touched: Instant::now(),
                },
            );
        }
        let upload = uploads.get_mut(id).expect("inserted upload");
        if upload.session != session || upload.mid != mid || upload.sha256 != sha256 {
            return Err("upload_mismatch");
        }
        upload.touched = Instant::now();
        if offset < upload.length {
            // A chunk ack can be lost independently of the batch ack. Exact
            // replay succeeds without hashing or appending the bytes twice.
            if offset + data.len() as u64 > upload.length {
                return Err("upload_offset");
            }
            upload
                .file
                .seek(SeekFrom::Start(offset))
                .map_err(|_| "upload_unavailable")?;
            let mut previous = vec![0; data.len()];
            upload
                .file
                .read_exact(&mut previous)
                .map_err(|_| "upload_unavailable")?;
            if previous != data {
                return Err("upload_mismatch");
            }
        } else {
            if offset != upload.length || upload.complete {
                return Err("upload_offset");
            }
            upload
                .file
                .seek(SeekFrom::Start(offset))
                .map_err(|_| "upload_unavailable")?;
            upload
                .file
                .write_all(&data)
                .map_err(|_| "upload_unavailable")?;
            upload.hash.update(&data);
            upload.length += data.len() as u64;
        }
        if final_chunk {
            let actual = format!("{:x}", upload.hash.clone().finalize());
            if actual != upload.sha256 {
                uploads.remove(id);
                return Err("chunk_sha256_mismatch");
            }
            upload.complete = true;
        }
        Ok(())
    }
    fn resolve_batch(
        &self,
        session: &str,
        value: &Value,
        gate: &WaitGate,
    ) -> Result<Batch, &'static str> {
        let mut value = value.clone();
        let messages = value["messages"]
            .as_array_mut()
            .filter(|m| m.len() <= 1024)
            .ok_or("invalid_request")?;
        let mut uploads = self.uploads.lock().map_err(|_| "shim_unavailable")?;
        if !gate.start() {
            return Err(STORE_BUSY);
        }
        for message in messages {
            if let Some(id) = message["upload_id"].as_str() {
                if !message["message"].is_null() {
                    return Err("invalid_request");
                }
                let upload = uploads.get_mut(id).ok_or("unknown_upload")?;
                if upload.session != session || message["mid"] != upload.mid || !upload.complete {
                    return Err("upload_incomplete");
                }
                upload
                    .file
                    .seek(SeekFrom::Start(0))
                    .map_err(|_| "upload_unavailable")?;
                // Parse directly from the file; don't create a second 256 MiB
                // byte buffer alongside the decoded message.
                message["message"] =
                    serde_json::from_reader(std::io::BufReader::new(&mut upload.file))
                        .map_err(|_| "invalid_message")?;
            }
            // The message names its own id at its top level, as the entries of Pi, the
            // only host whose batches come through this bridge, do. Ingest then decodes
            // it with the session's own codec, which checks the id against the
            // harness's shape.
            let named = message["message"]["id"] == message["mid"];
            if !valid_id(&message["mid"]) || !named {
                return Err("invalid_message");
            }
        }
        // Step confirmations too large for one request arrive as one upload
        // holding the whole `steps` array; the batch itself carries none.
        if let Some(id) = value.get("steps_upload_id").cloned() {
            let id = id.as_str().filter(|_| uuid(&id)).ok_or("invalid_request")?;
            if value["steps"]
                .as_array()
                .is_none_or(|steps| !steps.is_empty())
            {
                return Err("invalid_request");
            }
            let upload = uploads.get_mut(id).ok_or("unknown_upload")?;
            if upload.session != session || upload.mid != STEPS_UPLOAD_MID || !upload.complete {
                return Err("upload_incomplete");
            }
            upload
                .file
                .seek(SeekFrom::Start(0))
                .map_err(|_| "upload_unavailable")?;
            value["steps"] = serde_json::from_reader(std::io::BufReader::new(&mut upload.file))
                .map_err(|_| "invalid_request")?;
            if let Some(fields) = value.as_object_mut() {
                fields.remove("steps_upload_id");
            }
        }
        serde_json::from_value(value).map_err(|_| "invalid_request")
    }
    pub(crate) async fn request(
        self: &Arc<Self>,
        session: &str,
        path: &str,
        value: Value,
    ) -> Result<Value, &'static str> {
        let _request = self.activity.enter()?;
        let ingest = self.ingest()?;
        match path {
            OPEN => {
                let mut state = serde_json::to_value(ingest.open(session).await?)
                    .map_err(|_| "shim_unavailable")?;
                open_bounds(&mut state);
                Ok(state)
            }
            "/bridge/v4/shim/cut" => ingest.cut(session).await,
            BATCH => {
                if let Some(mid) = value["messages"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|m| {
                        m["message_bytes"]
                            .as_u64()
                            .is_some_and(|n| n > MAX_MESSAGE_BYTES)
                    })
                    .and_then(|m| m["mid"].as_str())
                    .filter(|s| !s.is_empty())
                {
                    ingest
                        .refuse_message(session, mid, "message_too_large")
                        .await?;
                    return Err("message_too_large");
                }
                let transport = self.clone();
                let session_owned = session.to_owned();
                let batch = within_wait(store_wait(), move |gate| {
                    transport.resolve_batch(&session_owned, &value, gate)
                })
                .await?;
                let ack = ingest.batch(session, batch).await?;
                let mut reply = serde_json::to_value(ack).map_err(|_| "shim_unavailable")?;
                reply["accepted"] = json!(true);
                Ok(reply)
            }
            EVENTS => {
                let batch: EventBatch =
                    serde_json::from_value(value).map_err(|_| "invalid_request")?;
                if batch.batch.len() > 256 {
                    return Err("invalid_request");
                }
                ingest.events(session, batch).await?;
                Ok(json!({"accepted":true}))
            }
            CHUNK => {
                let mid = value["mid"]
                    .as_str()
                    .filter(|_| valid_id(&value["mid"]))
                    .ok_or("invalid_request")?
                    .to_owned();
                let transport = self.clone();
                let session_owned = session.to_owned();
                let result = within_wait(store_wait(), move |gate| {
                    transport.chunk(&session_owned, &value, gate)
                })
                .await;
                if result == Err("message_too_large") {
                    ingest
                        .refuse_message(session, &mid, "message_too_large")
                        .await?;
                }
                result?;
                Ok(json!({"accepted":true}))
            }
            WATCH => {
                let after = value["after_seq"].as_u64().ok_or("invalid_request")?;
                tokio::select! {
                    biased;
                    _ = self.activity.stopped() => Err("shim_unavailable"),
                    result = tokio::time::timeout(WATCH_TIMEOUT, ingest.watch(session, after)) => match result {
                        Ok(result) => serde_json::to_value(result?).map_err(|_| "shim_unavailable"),
                        Err(_) => Ok(json!({"seq":after})),
                    },
                }
            }
            RIDE => {
                let request: RewriteRide =
                    serde_json::from_value(value).map_err(|_| "invalid_request")?;
                if request.model.is_empty()
                    || request.model.len() > 1024
                    || request.deadline_ms == 0
                    || request.deadline_ms > 10_000
                    || request
                        .surface_digest
                        .as_ref()
                        .is_some_and(|s| s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
                {
                    return Err("invalid_request");
                }
                let budget = Duration::from_millis(request.deadline_ms);
                match tokio::time::timeout(budget, ingest.ride(session, request)).await {
                    Ok(Ok(answer)) => Ok(answer),
                    _ => Ok(json!({"nothing":true})),
                }
            }
            PRE_USER => {
                let blocks: Vec<String> = serde_json::from_value(value["blocks"].clone())
                    .map_err(|_| "invalid_request")?;
                let deadline = value["deadline_ms"].as_u64().ok_or("invalid_request")?;
                if blocks.len() > MAX_PRE_USER_BLOCKS || deadline == 0 || deadline > 10_000 {
                    return Err("invalid_request");
                }
                match tokio::time::timeout(
                    Duration::from_millis(deadline),
                    ingest.pre_user(session, blocks),
                )
                .await
                {
                    Ok(Ok(blocks)) => Ok(json!({"blocks": blocks})),
                    // A hook planned `refuse` was unavailable: the host must not store the
                    // message as typed.
                    Ok(Err("pre_user_unavailable")) => {
                        Ok(json!({"refused": "pre_user_unavailable"}))
                    }
                    Ok(Err(error)) => Err(error),
                    // The module's own hook calls are bounded by their budgets; a deadline
                    // passed here leaves the message as typed.
                    Err(_) => Ok(json!({"blocks": null})),
                }
            }
            "/bridge/v4/shim/hold" => {
                ingest
                    .hold(
                        session,
                        value["estimate"].as_u64().ok_or("invalid_estimate")?,
                    )
                    .await
            }
            _ => Err("unknown_route"),
        }
    }
}

// Decode only the small, authenticated watch query. Invalid escapes, duplicate
// fields and overflowing sequence numbers fail closed instead of changing cursors.
pub(crate) fn watch_query(query: &str) -> Value {
    fn decode(text: &str) -> Option<String> {
        let mut output = Vec::new();
        let mut bytes = text.bytes();
        while let Some(byte) = bytes.next() {
            output.push(match byte {
                b'+' => b' ',
                b'%' => {
                    let hi = (bytes.next()? as char).to_digit(16)?;
                    let lo = (bytes.next()? as char).to_digit(16)?;
                    (hi * 16 + lo) as u8
                }
                b => b,
            });
        }
        String::from_utf8(output).ok()
    }
    let mut fields = serde_json::Map::new();
    if query.len() > 8192 {
        return Value::Null;
    }
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            return Value::Null;
        };
        let (Some(key), Some(value)) = (decode(key), decode(value)) else {
            return Value::Null;
        };
        let value = if key == "after_seq" || key == "protocol_version" {
            let Ok(value) = value.parse::<u64>() else {
                return Value::Null;
            };
            json!(value)
        } else {
            json!(value)
        };
        if fields.insert(key, value).is_some() {
            return Value::Null;
        }
    }
    if fields.get("session").is_some() && fields.get("session") != fields.get("session_id") {
        return Value::Null;
    }
    Value::Object(fields)
}

#[cfg(test)]
mod tests {
    #[test]
    fn absent_entry_facts_preserve_existing_step_bytes() {
        let previous = serde_json::json!({"mid":"msg_a", "provider":"anthropic",
            "model":"model", "input_tokens":4, "output_tokens":2});
        let facts: super::StepFacts = serde_json::from_value(previous.clone()).unwrap();
        assert_eq!(serde_json::to_value(facts).unwrap(), previous);
        let step: super::Step = serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(serde_json::to_value(step)
            .unwrap()
            .get("step_facts")
            .is_none());
        assert!(serde_json::from_value::<super::RowKind>(serde_json::json!("unknown")).is_err());
    }

    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use tokio::sync::Notify;

    #[cfg(not(feature = "runner-crash-hooks"))]
    #[test]
    fn normal_build_discards_model_input_at_decode_and_serialization() {
        let value = json!({"included_through_mid":"native", "model_input":{"id":"trace","messages":[{"secret":"not a stored step field"}]}});
        let mut step: Step = serde_json::from_value(value).unwrap();
        assert!(step.model_input.is_none());
        assert!(serde_json::to_value(&step)
            .unwrap()
            .get("model_input")
            .is_none());
        step.model_input = Some(json!({"id":"constructed-internally"}));
        assert!(
            serde_json::to_value(step)
                .unwrap()
                .get("model_input")
                .is_none(),
            "last_step persistence uses the same serialization"
        );
    }

    #[derive(Default)]
    struct Fake {
        rows: Mutex<BTreeMap<String, (u64, Value)>>,
        refused: Mutex<Option<(String, String)>>,
        steps: Mutex<Vec<Option<String>>>,
        committed: AtomicBool,
        seq: AtomicU64,
        changed: Notify,
        rides: Mutex<Vec<RewriteRide>>,
        opens: AtomicU64,
        hold_open: AtomicBool,
        opening: Notify,
        release_open: Notify,
    }
    #[async_trait]
    impl WindowIngest for Fake {
        async fn ride(&self, _: &str, request: RewriteRide) -> Result<Value, &'static str> {
            self.rides.lock().unwrap().push(request.clone());
            if request.model == "slow/model" {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            Ok(
                json!({"nothing":true,"cache_ttl":{"model":request.model,"ms":123,"configured":false}}),
            )
        }
        async fn open(&self, _: &str) -> Result<OpenState, &'static str> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            self.opening.notify_one();
            if self.hold_open.load(Ordering::SeqCst) {
                self.release_open.notified().await;
            }
            Ok(OpenState {
                fields: serde_json::from_value(json!({"lineage":"lineage","first_ordinal":0,"cut":null,"acked":null,
                    "view":null,"limits":{},"ceiling":null,"cache_ttl":null,"step_budget_ms":300000})).unwrap(),
            })
        }
        async fn batch(&self, _: &str, batch: Batch) -> Result<BatchAck, &'static str> {
            if self
                .refused
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|(mid, _)| mid != "step")
            {
                return Err("message_too_large");
            }
            if batch.lineage != "lineage" {
                return Err("reopen");
            }
            let mut rows = self.rows.lock().unwrap();
            let mut assigned = Vec::new();
            for message in batch.messages {
                let next = rows.len() as u64;
                let row = rows
                    .entry(message.mid.clone())
                    .or_insert((next, message.message));
                assigned.push(Assigned {
                    mid: message.mid,
                    ordinal: row.0,
                });
            }
            self.steps
                .lock()
                .unwrap()
                .extend(batch.steps.into_iter().map(|s| s.included_through_mid));
            if let Some(refusal) = batch.refusal {
                *self.refused.lock().unwrap() = Some(("step".into(), refusal.reason));
            }
            self.committed.store(true, Ordering::SeqCst);
            self.seq.fetch_add(1, Ordering::SeqCst);
            self.changed.notify_one();
            Ok(assigned.into())
        }
        async fn refuse_message(
            &self,
            _: &str,
            mid: &str,
            reason: &'static str,
        ) -> Result<(), &'static str> {
            *self.refused.lock().unwrap() = Some((mid.to_owned(), reason.to_owned()));
            self.committed.store(true, Ordering::SeqCst);
            self.seq.fetch_add(1, Ordering::SeqCst);
            self.changed.notify_one();
            Ok(())
        }
        async fn watch(&self, _: &str, after_seq: u64) -> Result<WatchState, &'static str> {
            loop {
                let changed = self.changed.notified();
                let seq = self.seq.load(Ordering::SeqCst);
                if seq > after_seq {
                    assert!(self.committed.load(Ordering::SeqCst));
                    return Ok(WatchState {
                        seq,
                        fields: serde_json::from_value(json!({"limits":{"final_step":true}}))
                            .unwrap(),
                    });
                }
                changed.await;
            }
        }
    }
    #[tokio::test]
    async fn opencode_open_path_is_unchanged_and_pi_open_is_not_registered() {
        let (transport, _) = fixture();
        assert_eq!(
            transport.request("session", PI_OPEN, json!({})).await,
            Err("unknown_route")
        );
        let reply = transport.request("session", OPEN, json!({})).await.unwrap();
        assert!(reply.get("bounds").is_some());
        assert!(reply.get("session_token").is_none());
        // The Pi endpoint admits the window open (a Pi step reopens the window while
        // Magic Context's first view, announced at Setup by version, hasn't arrived) and
        // the pre-user route (a message the person types into Pi passes the session's
        // pre-user hooks). OpenCode's own cut route stays OpenCode's: Pi's cut has its own
        // routes.
        assert!(pi_route(OPEN));
        assert!(pi_route(PRE_USER));
        assert!(pi_route(PI_ROUTING));
        assert!(!pi_route("/bridge/v4/shim/cut"));
    }

    fn fixture() -> (Arc<Transport>, Arc<Fake>) {
        let transport = Arc::new(Transport::default());
        let fake = Arc::new(Fake::default());
        transport.set_ingest(fake.clone());
        (transport, fake)
    }
    fn chunk(
        id: &str,
        mid: &str,
        offset: u64,
        data: &[u8],
        final_chunk: bool,
        hash: &str,
    ) -> Value {
        json!({"upload_id":id,"mid":mid,"offset":offset,"data":STANDARD.encode(data),"final":final_chunk,"sha256":hash})
    }
    fn batch(messages: Value) -> Value {
        json!({"lineage":"lineage","base":null,"messages":messages,"steps":[{"included_through_mid":"m"}]})
    }
    #[tokio::test(start_paused = true)]
    async fn rewrite_route_accepts_only_rebuild_causes_and_bounds_the_entire_call() {
        let (transport, fake) = fixture();
        for cause in ["model_change", "surface_change", "ttl_expired"] {
            let reply = transport.request("s", RIDE, json!({"cause":cause,"model":"p/m","surface_digest":"a".repeat(64),"sent_ttl_ms":123,"deadline_ms":10000})).await.unwrap();
            assert_eq!(reply["cache_ttl"]["ms"], 123);
        }
        for (cause, deadline) in [
            ("ceiling", 10000),
            ("future", 10000),
            ("model_change", 10001),
            ("model_change", 0),
        ] {
            assert_eq!(
                transport
                    .request(
                        "s",
                        RIDE,
                        json!({"cause":cause,"model":"p/m","deadline_ms":deadline})
                    )
                    .await,
                Err("invalid_request")
            );
        }
        let start = tokio::time::Instant::now();
        assert_eq!(
            transport
                .request(
                    "s",
                    RIDE,
                    json!({"cause":"model_change","model":"slow/model","deadline_ms":10000})
                )
                .await
                .unwrap(),
            json!({"nothing":true})
        );
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        assert_eq!(fake.rides.lock().unwrap().len(), 4);
    }
    #[tokio::test]
    async fn chunk_corruption_is_refused() {
        let (transport, fake) = fixture();
        let raw = br#"{"id":"m","content":[]}"#;
        let hash = format!("{:x}", Sha256::digest(raw));
        let id = uuid::Uuid::new_v4().to_string();
        let mut corrupt = raw.to_vec();
        corrupt[1] = b'x';
        assert_eq!(
            transport
                .request("s", CHUNK, chunk(&id, "m", 0, &corrupt, true, &hash))
                .await,
            Err("chunk_sha256_mismatch")
        );
        assert!(fake.rows.lock().unwrap().is_empty());
        assert!(transport.uploads.lock().unwrap().is_empty());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn chunk_and_batch_refuse_store_busy_when_staging_stays_held_and_write_nothing() {
        let (transport, fake) = fixture();
        let raw = br#"{"id":"m","content":[]}"#;
        let hash = format!("{:x}", Sha256::digest(raw));
        let id = uuid::Uuid::new_v4().to_string();
        // Another request holds the staging map for longer than the bridge waits.
        let (holding, held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = {
            let transport = transport.clone();
            std::thread::spawn(move || {
                let _uploads = transport.uploads.lock().unwrap();
                holding.send(()).unwrap();
                released.recv().unwrap();
            })
        };
        held.recv().unwrap();
        assert_eq!(store_wait(), STORE_WAIT);
        let wait = Duration::from_millis(25);
        let started = Instant::now();
        let replies = tokio::time::timeout(
            Duration::from_secs(30),
            with_store_wait_for_test(wait, async {
                let chunked = transport
                    .request("s", CHUNK, chunk(&id, "m", 0, raw, true, &hash))
                    .await;
                let mut staged = batch(
                    json!([{"mid":"m","digest":"d","tags":[],"upload_id":id,"message":null}]),
                );
                staged["steps"] = json!([]);
                let batched = transport.request("s", BATCH, staged).await;
                (chunked, batched)
            }),
        )
        .await;
        release.send(()).unwrap();
        holder.join().unwrap();
        let ((chunked, batched), completed) =
            replies.expect("requests waited behind the held staging map");
        assert_eq!(chunked, Err(STORE_BUSY));
        assert_eq!(batched, Err(STORE_BUSY));
        assert!(started.elapsed() >= wait * 2);
        assert_eq!(completed.len(), 2);
        // The abandoned chunk never stages after the map frees, and nothing reached ingest.
        for done in completed {
            done.await.unwrap();
        }
        assert!(transport.uploads.lock().unwrap().is_empty());
        assert!(fake.rows.lock().unwrap().is_empty());
        assert!(!fake.committed.load(Ordering::SeqCst));
        // With the map free the same chunk is accepted.
        transport
            .request("s", CHUNK, chunk(&id, "m", 0, raw, true, &hash))
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn dropped_ack_replays_without_duplicate_ordinals() {
        let (transport, fake) = fixture();
        let value =
            batch(json!([{"mid":"m","digest":"d","tags":[],"message":{"id":"m","content":[]}}]));
        let first = transport.request("s", BATCH, value.clone()).await.unwrap();
        let retry = transport.request("s", BATCH, value).await.unwrap();
        assert_eq!(first, retry);
        assert_eq!(fake.rows.lock().unwrap().len(), 1);
        assert_eq!(first["assigned"][0]["ordinal"], 0);
    }
    #[tokio::test]
    async fn batch_refusal_records_the_run_ending_without_a_provider_call() {
        let (transport, fake) = fixture();
        let mut value = batch(json!([]));
        value["refusal"] = json!({"reason":"host_compaction_enabled","detail":"compaction.auto"});
        transport.request("s", BATCH, value).await.unwrap();
        assert_eq!(
            fake.refused.lock().unwrap().as_ref().unwrap().1,
            "host_compaction_enabled"
        );
        assert!(fake.committed.load(Ordering::SeqCst));
        assert_eq!(*fake.steps.lock().unwrap(), vec![Some("m".into())]);
        assert!(fake.rows.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn message_above_256_mib_is_refused_by_name_and_recorded() {
        let (transport, fake) = fixture();
        let result = transport
            .request(
                "s",
                BATCH,
                batch(json!([
                    {"mid":"large","digest":"d","tags":[],"message_bytes":300*1024*1024u64}
                ])),
            )
            .await;
        assert_eq!(result, Err("message_too_large"));
        assert_eq!(
            *fake.refused.lock().unwrap(),
            Some(("large".into(), "message_too_large".into()))
        );
        let id = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            transport
                .request(
                    "s",
                    CHUNK,
                    chunk(&id, "large", MAX_MESSAGE_BYTES, b"x", true, &"0".repeat(64))
                )
                .await,
            Err("message_too_large")
        );
        assert!(transport.uploads.lock().unwrap().is_empty());
        assert_eq!(
            transport.request("s", BATCH, batch(json!([]))).await,
            Err("message_too_large")
        );
        // Clearing the fake's refusal slot unblocks transport requests; no actual
        // message removal or revert is performed by this fake.
        *fake.refused.lock().unwrap() = None;
        assert!(transport
            .request("s", BATCH, batch(json!([])))
            .await
            .is_ok());
    }
    #[tokio::test]
    async fn tool_output_of_200_mib_arrives_intact_through_chunks() {
        let (transport, fake) = fixture();
        let id = uuid::Uuid::new_v4().to_string();
        let prefix = br#"{"id":"m","content":[{"type":"tool","state":{"output":""#;
        let suffix = br#""}}]}"#;
        let body = vec![b'x'; 512 * 1024];
        let mut digest = Sha256::new();
        digest.update(prefix);
        for _ in 0..400 {
            digest.update(&body);
        }
        digest.update(suffix);
        let hash = format!("{:x}", digest.finalize());
        let first = chunk(&id, "m", 0, prefix, false, &hash);
        transport.request("s", CHUNK, first.clone()).await.unwrap();
        transport.request("s", CHUNK, first).await.unwrap();
        let mut offset = prefix.len() as u64;
        for _ in 0..400 {
            transport
                .request("s", CHUNK, chunk(&id, "m", offset, &body, false, &hash))
                .await
                .unwrap();
            offset += body.len() as u64;
        }
        let final_chunk = chunk(&id, "m", offset, suffix, true, &hash);
        transport
            .request("s", CHUNK, final_chunk.clone())
            .await
            .unwrap();
        transport.request("s", CHUNK, final_chunk).await.unwrap();
        let request = batch(json!([{"mid":"m","digest":"d","tags":[],"upload_id":id}]));
        transport
            .request("s", BATCH, request.clone())
            .await
            .unwrap();
        transport.request("s", BATCH, request).await.unwrap();
        let rows = fake.rows.lock().unwrap();
        let output = rows["m"].1["content"][0]["state"]["output"]
            .as_str()
            .unwrap();
        assert_eq!(output.len(), 200 * 1024 * 1024);
        assert!(output.bytes().all(|b| b == b'x'));
        assert_eq!(rows.len(), 1);
    }
    #[tokio::test]
    async fn an_uploaded_steps_array_is_resolved_into_the_batch() {
        let (transport, fake) = fixture();
        let steps = serde_json::to_vec(&json!([
            {"included_through_mid":"m","passed":["x".repeat(2 * 1024 * 1024)]}
        ]))
        .unwrap();
        let hash = format!("{:x}", Sha256::digest(&steps));
        let id = uuid::Uuid::new_v4().to_string();
        let size = CHUNK_BYTES / 4 * 3;
        for (index, piece) in steps.chunks(size).enumerate() {
            let offset = (index * size) as u64;
            let last = offset as usize + piece.len() == steps.len();
            transport
                .request(
                    "s",
                    CHUNK,
                    chunk(&id, STEPS_UPLOAD_MID, offset, piece, last, &hash),
                )
                .await
                .unwrap();
        }
        let message = json!([{"mid":"m","digest":"d","tags":[],"message":{"id":"m","content":[]}}]);
        let mut request = batch(message.clone());
        request["steps"] = json!([]);
        request["steps_upload_id"] = json!(id);
        transport.request("s", BATCH, request).await.unwrap();
        assert_eq!(*fake.steps.lock().unwrap(), [Some("m".to_owned())]);
        // The upload replaces the batch's steps; it never adds to steps sent inline,
        // and an upload bound to a message id is not a steps array.
        let mut both = batch(message.clone());
        both["steps_upload_id"] = json!(id);
        assert_eq!(
            transport.request("s", BATCH, both).await,
            Err("invalid_request")
        );
        let other = uuid::Uuid::new_v4().to_string();
        let body = b"[]";
        let body_hash = format!("{:x}", Sha256::digest(body));
        transport
            .request("s", CHUNK, chunk(&other, "m", 0, body, true, &body_hash))
            .await
            .unwrap();
        let mut misbound = batch(message);
        misbound["steps"] = json!([]);
        misbound["steps_upload_id"] = json!(other);
        assert_eq!(
            transport.request("s", BATCH, misbound).await,
            Err("upload_incomplete")
        );
    }
    #[tokio::test(start_paused = true)]
    async fn watch_waits_for_a_durable_commit_and_times_out_at_25_seconds() {
        let (transport, _) = fixture();
        let started = tokio::time::Instant::now();
        assert_eq!(
            transport
                .request("s", WATCH, json!({"after_seq":3}))
                .await
                .unwrap(),
            json!({"seq":3})
        );
        assert_eq!(started.elapsed(), WATCH_TIMEOUT);
        transport
            .request("s", BATCH, batch(json!([])))
            .await
            .unwrap();
        assert_eq!(
            transport
                .request("s", WATCH, json!({"after_seq":0}))
                .await
                .unwrap()["seq"],
            1
        );
    }
    #[test]
    fn watch_query_refuses_invalid_escapes_duplicates_and_overflow() {
        assert_eq!(
            watch_query("session_id=a%2Fb&session=a%2Fb&after_seq=1")["session_id"],
            "a/b"
        );
        for query in [
            "session_id=%xx",
            "after_seq=1&after_seq=2",
            "after_seq=18446744073709551616",
            "session_id=a&session=b",
        ] {
            assert!(watch_query(query).is_null());
        }
    }
}

#[cfg(test)]
mod step_facts_compatibility_tests {
    use super::*;

    #[test]
    fn legacy_step_facts_wire_bytes_are_unchanged() {
        // Both existing hosts omit row-only facts; adding the optional channel members
        // must not change either the empty step or a previously serialized usage report.
        assert_eq!(
            serde_json::to_string(&Step::default()).unwrap(),
            r#"{"included_through_mid":null,"live":null,"passed":[]}"#
        );
        let facts = StepFacts {
            mid: "message-1".into(),
            provider: "provider".into(),
            model: "model".into(),
            input_tokens: Some(12),
            output_tokens: Some(3),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&facts).unwrap(),
            r#"{"mid":"message-1","provider":"provider","model":"model","input_tokens":12,"output_tokens":3}"#
        );
        let decoded: StepFacts = serde_json::from_str(r#"{"mid":"message-1","provider":"provider","model":"model","input_tokens":12,"output_tokens":3}"#).unwrap();
        assert_eq!(decoded, facts);
    }
}
