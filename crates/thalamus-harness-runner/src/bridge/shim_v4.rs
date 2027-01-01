//! Pi's post-open window transport. Durable state belongs to the runner's window adapter.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    sync::{Arc, RwLock},
    time::Duration,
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
pub const PI_RESTART: &str = "/pi/restart";
/// The extension refused a model request; the run ends with its reason.
pub const PI_STEP_REFUSED: &str = "/pi/step/refused";
/// The first request of a newly picked model failed before an answer; the answer says
/// whether the turn has its earlier model again.
pub const PI_STEP_FAILED: &str = "/pi/step/failed";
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
            | PI_RESTART
            | PI_STEP_REFUSED
            | PI_STEP_FAILED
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
pub const WATCH: &str = "/bridge/v4/shim/watch";
pub const RIDE: &str = "/bridge/v4/shim/ride";
pub const EVENTS: &str = "/bridge/v4/shim/events";
/// How long a reply's first words wait for the messages before it to be stored. That takes
/// milliseconds unless the host or the store is busy, and words late by more than this would look
/// like a chat that stands still.
pub const WORDS_WAIT: std::time::Duration = std::time::Duration::from_secs(3);
/// A message the person typed into the host, passed through the session's `pre_user`
/// hooks before the host stores it.
pub const PRE_USER: &str = "/bridge/v4/shim/pre_user";
/// The most text blocks a typed message may name to `PRE_USER`.
const MAX_PRE_USER_BLOCKS: usize = 256;
pub const MAX_MESSAGE_BYTES: u64 = 256 * 1024 * 1024;
pub const CHUNK_BYTES: usize = 1024 * 1024 - 4096;

pub fn open_bounds(state: &mut Value) {
    state["bounds"] = json!({"max_message_bytes":MAX_MESSAGE_BYTES,"queue_bytes":64*1024*1024,
        "queue_messages":1024,"chunk_bytes":CHUNK_BYTES});
}
pub const WATCH_TIMEOUT: Duration = Duration::from_secs(25);
/// Window transport requests and replies carry this `protocol_version`.
pub const PROTOCOL_VERSION: u64 = 4;

/// How long the window open and in-process batch intake wait for the runner's
/// per-session lock. Session operations release it around slow I/O, so a wait
/// this long means the session is wedged rather than merely busy.
pub const SESSION_LOCK_WAIT: Duration = Duration::from_secs(10);
/// How long window open and in-process batch intake wait for the store's writer.
/// Matches the bound SQLite puts on waiting for the database file.
pub const STORE_WAIT: Duration = Duration::from_secs(5);

#[cfg(any(test, feature = "test-seams"))]
tokio::task_local! {
    static TEST_STORE_WAIT: Duration;
}

pub(crate) fn store_wait() -> Duration {
    #[cfg(any(test, feature = "test-seams"))]
    if let Ok(wait) = TEST_STORE_WAIT.try_with(|wait| *wait) {
        return wait;
    }
    STORE_WAIT
}

#[cfg(any(test, feature = "test-seams"))]
pub async fn with_store_wait_for_test<T>(
    wait: Duration,
    work: impl std::future::Future<Output = T>,
) -> T {
    TEST_STORE_WAIT.scope(wait, work).await
}
/// The refusal for a request that could not get the session lock within
/// [`SESSION_LOCK_WAIT`]. Retryable.
pub const SESSION_BUSY: &str = "session_busy";
/// The refusal for a request that could not get storage within [`STORE_WAIT`].
/// Retryable.
pub const STORE_BUSY: &str = "store_busy";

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
    /// Tools removed by an apply inside the run, while that run is still active.
    pub mid_run_removed: Vec<String>,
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
    pub continues_turn: bool,
    /// Ordered call evidence read by an in-process host, never accepted over the bridge.
    #[serde(skip)]
    pub submit_step: Option<crate::runner::structured::SubmitStep>,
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
    /// Native cache-write lifetime counters beside a Claude Code message.
    #[serde(skip)]
    pub cache_write_split: (Option<u64>, Option<u64>),
    /// In-process gateway evidence for a stopped reply, never read off the bridge.
    #[serde(skip)]
    pub stopped_gateway_usage: Option<crate::payer::report::Usage>,
    #[serde(skip)]
    pub reply_marker: bool,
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
    /// The pictures of the step, which its body can't carry. Only an in-process host reads
    /// them from its harness's store.
    #[serde(skip)]
    pub pictures: Option<crate::runner::step_pictures::StepPictures>,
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
    /// without hooks returns them unchanged. `mid` is the message's id, when the host has
    /// given it one already.
    async fn pre_user(
        &self,
        _session: &str,
        _mid: Option<&str>,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, &'static str> {
        Ok(blocks)
    }
    /// Whether a typed message must not go on when its hooks haven't answered in time.
    fn message_hook_must_answer(&self, _session: &str) -> bool {
        false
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

/// A block start in the shared event batch. Send it before the part's first delta,
/// using the same message identity and host position as the delta.
pub fn block_started(
    message: BlockMessage<'_>,
    position: u32,
    block: &str,
    tool: Option<(&str, &str)>,
) -> Value {
    let mut event = serde_json::json!({
        "kind": "block_started", "part": position.to_string(), "block": block,
    });
    let (key, id) = match message {
        BlockMessage::Mid(id) => ("mid", id),
        BlockMessage::LiveId(id) => ("live_id", id),
    };
    event[key] = Value::String(id.to_owned());
    if let Some((id, name)) = tool.filter(|_| block == "tool_call") {
        event["tool_call_id"] = Value::String(id.to_owned());
        event["name"] = Value::String(name.to_owned());
    }
    event
}

/// Name the part that the deltas of a started block carry, for a host whose parts aren't named
/// by the block's position.
pub fn with_delta_part(mut start: Value, part: &str) -> Value {
    start["delta_part"] = Value::String(part.to_owned());
    start
}

/// A private barrier after the last block announcement, not a reader event.
pub fn display_ended(mid: &str) -> Value {
    serde_json::json!({"kind": "control", "event": {"type": "display_ended", "mid": mid}})
}

/// A host's live queue has passed its run boundary for these messages.
pub fn display_drained(mids: Vec<&str>) -> Value {
    serde_json::json!({"kind": "control", "event": {"type": "display_drained", "mids": mids}})
}

pub enum BlockMessage<'a> {
    Mid(&'a str),
    LiveId(&'a str),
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

#[derive(Default)]
pub struct Transport {
    ingest: RwLock<Option<Arc<dyn WindowIngest>>>,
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
    pub async fn request(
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
            EVENTS => {
                let batch: EventBatch =
                    serde_json::from_value(value).map_err(|_| "invalid_request")?;
                if batch.batch.len() > 256 {
                    return Err("invalid_request");
                }
                ingest.events(session, batch).await?;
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
                    ingest.pre_user(session, value["message_id"].as_str(), blocks),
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
                    // The module's own hook calls are bounded by their budgets. A deadline
                    // passed here leaves the message as typed, unless a hook must answer.
                    Err(_) if ingest.message_hook_must_answer(session) => {
                        Ok(json!({"refused": "pre_user_unavailable"}))
                    }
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
pub fn watch_query(query: &str) -> Value {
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
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;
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
        seq: AtomicU64,
        changed: Notify,
        rides: Mutex<Vec<RewriteRide>>,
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
            Ok(OpenState {
                fields: serde_json::from_value(json!({"lineage":"lineage","first_ordinal":0,"cut":null,"acked":null,
                    "view":null,"limits":{},"ceiling":null,"cache_ttl":null,"step_budget_ms":300000})).unwrap(),
            })
        }
        async fn batch(&self, _: &str, _: Batch) -> Result<BatchAck, &'static str> {
            self.seq.fetch_add(1, Ordering::SeqCst);
            self.changed.notify_one();
            Ok(Vec::new().into())
        }
        async fn refuse_message(
            &self,
            _: &str,
            _: &str,
            _: &'static str,
        ) -> Result<(), &'static str> {
            unreachable!("the transport cannot record oversize refusals")
        }
        async fn watch(&self, _: &str, after_seq: u64) -> Result<WatchState, &'static str> {
            loop {
                let changed = self.changed.notified();
                let seq = self.seq.load(Ordering::SeqCst);
                if seq > after_seq {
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
        // the pre-user route (a message the person types into Pi passes the plan's
        // `pre_user` step transforms, which may rewrite it before Pi sees it).
        assert!(pi_route(OPEN));
        assert!(pi_route(PRE_USER));
        assert!(pi_route(PI_ROUTING));
    }

    fn fixture() -> (Arc<Transport>, Arc<Fake>) {
        let transport = Arc::new(Transport::default());
        let fake = Arc::new(Fake::default());
        transport.set_ingest(fake.clone());
        (transport, fake)
    }

    #[tokio::test]
    async fn retired_window_routes_are_unknown_to_the_transport() {
        let (transport, _) = fixture();
        for path in [
            "/bridge/v4/shim/batch",
            "/bridge/v4/shim/chunk",
            "/bridge/v4/shim/cut",
        ] {
            assert!(!pi_route(path));
            assert_eq!(
                transport.request("session", path, json!({})).await,
                Err("unknown_route"),
                "{path}"
            );
        }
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
    #[tokio::test(start_paused = true)]
    async fn watch_waits_for_a_durable_commit_and_times_out_at_25_seconds() {
        let (transport, fake) = fixture();
        let started = tokio::time::Instant::now();
        assert_eq!(
            transport
                .request("s", WATCH, json!({"after_seq":3}))
                .await
                .unwrap(),
            json!({"seq":3})
        );
        assert_eq!(started.elapsed(), WATCH_TIMEOUT);
        fake.batch(
            "s",
            serde_json::from_value(json!({"lineage":"lineage","messages":[],"steps":[]})).unwrap(),
        )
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
