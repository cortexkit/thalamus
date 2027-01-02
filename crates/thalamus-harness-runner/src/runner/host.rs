//! The host operations the runner drives, behind one trait so the runner's rules can be
//! tested against an in-memory host. The OpenCode 2 server (`crate::opencode2`), Pi heads
//! (`crate::pi_head`) and Claude Code (`crate::claude_code`) implement it.
use crate::management::{Bootstrap, OpenModel, SessionScope};
use crate::native_tools::{Registration, Selection};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use std::sync::Arc;
use thalamus_harness::{
    contract::*,
    ledger::{DeliveryRequest, Receipt},
    read_surface::{ReadError, Usage},
};

pub use super::model_unavailable::{ModelLogin, ModelUnavailable};

pub const CLAUDE_CODE: &str = "claude-code";
pub const ANTIGRAVITY: &str = "antigravity";

/// Digest a native row with the same codec as host intake.
pub fn stored_message_identity(
    session: &super::SessionRecord,
    mid: String,
    body: &Value,
) -> Result<StoredMessageIdentity, ReadError> {
    use super::store::entry_codec;
    let codec = entry_codec::for_session(session).map_err(|_| ReadError::Unsupported)?;
    let entry = entry_codec::decode_with_id(codec, body, &mid);
    if entry.mid != Some(mid.as_str()) || entry.semantic_digest.is_empty() {
        return Err(ReadError::Unsupported);
    }
    let digest = entry.semantic_digest;
    Ok(StoredMessageIdentity::Digested { mid, digest })
}

/// A native identifier is enough only when the host never reuses it on a fork.
pub enum StoredMessageIdentity {
    UniqueId(String),
    Digested { mid: String, digest: String },
}
pub const OPENCODE2: &str = "opencode2";
pub const PI: &str = "pi";

pub const OPENCODE2_HOLDER: &str = "opencode2";
pub const OPENCODE2_WORKERS_HOLDER: &str = "opencode2-workers";

/// The code an operation is refused with while its host's state is unknown: the host's
/// holder didn't answer, and the host isn't proven gone.
pub const HOST_UNKNOWN: &str = "host_unknown";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ServerRole {
    Heads,
    Workers,
}

impl ServerRole {
    pub fn holder_id(self) -> &'static str {
        match self {
            Self::Heads => OPENCODE2_HOLDER,
            Self::Workers => OPENCODE2_WORKERS_HOLDER,
        }
    }

    // The HostHandle id and the folder name are both persisted.
    pub fn handle_id(self) -> &'static str {
        match self {
            Self::Heads => "opencode2-server",
            Self::Workers => "opencode2-worker-server",
        }
    }
}

pub(super) fn holder_of_session(
    harness: &str,
    content: Option<&super::store::harness_content::ContentLocator>,
    root: &std::path::Path,
) -> Option<&'static str> {
    let Some(super::store::harness_content::ContentLocator::Opencode2 { server, .. }) =
        content.filter(|_| harness == OPENCODE2)
    else {
        return None;
    };
    [ServerRole::Heads, ServerRole::Workers]
        .into_iter()
        .find(|role| server == root.join(role.handle_id()).to_string_lossy().as_ref())
        .map(ServerRole::holder_id)
}

#[derive(Debug)]
pub enum HandoverError {
    HostNotReady,
    Adapter(DeliverError),
}

impl std::fmt::Display for HandoverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HostNotReady => f.write_str("host not ready"),
            Self::Adapter(error) => error.fmt(f),
        }
    }
}

/// Hold an adapter before it starts or reaches its host, before ledger admission.
/// Tests use this to race a durable timeout against a delayed host connection.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Default)]
pub struct AdmissionPause {
    pub reached: tokio::sync::Notify,
    pub go: tokio::sync::Notify,
}

#[cfg(any(test, feature = "test-seams"))]
pub static ADMISSION_PAUSES: std::sync::Mutex<
    std::collections::BTreeMap<String, std::sync::Arc<AdmissionPause>>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(any(test, feature = "test-seams"))]
pub async fn pause_admission(id: &str) {
    let pause = ADMISSION_PAUSES.lock().unwrap().remove(id);
    if let Some(pause) = pause {
        pause.reached.notify_one();
        pause.go.notified().await;
    }
}

/// Where a host keeps a chat on this computer.
pub struct ChatPlace {
    pub content: super::store::harness_content::ContentLocator,
    /// The chat's [`Launch::private_host_paths`] there.
    pub private_host_paths: Option<PrivateHostPaths>,
}

/// A change to the host's data that is safe to record now.
pub struct FolderPlacement {
    pub place: Option<ChatPlace>,
    /// The new length when a journal's first line names the working directory.
    pub journal_header_bytes: Option<u64>,
    /// Old names remain readable until the runner has committed the new locator.
    pub after_commit: Option<Box<dyn FnOnce() + Send>>,
}

/// Everything one host launch needs. It is stored with the session so a module restart
/// can relaunch the same native session with the same frozen settings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Launch {
    #[serde(default)]
    pub session_ref: String,
    pub project_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<OpenModel>,
    /// The model variant every prompt carries (OpenCode's `variant` prompt input).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default)]
    pub bootstrap: crate::runner::Shared<Bootstrap>,
    #[serde(default)]
    pub selections: crate::runner::Shared<Vec<Selection>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<SessionScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_id: Option<NativeSessionId>,
    /// The server the host previously placed the session on, or `None` for a
    /// new session or a host with only one server. On relaunch this comes from
    /// the recorded content locator, so the launch record doesn't store it again.
    #[serde(skip)]
    pub server: Option<String>,
    /// The manager's open idempotency key: a retried launch after a crash replays the
    /// recorded open instead of starting a second host.
    pub open_id: uuid::Uuid,
    /// The session's first send, the one that admitted it, asked for no tools
    /// (`tools: []`). The OpenCode session is then created with every tool denied, so
    /// the model is offered none.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_tools: bool,
    /// The runner's own `submit_result` definition, for a session admitted with
    /// `structured_output` in `submit_tool` mode. The host offers it from its first
    /// request, so every relaunch must offer it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit: Option<Value>,
    /// The agent core's stamp named when the session was admitted. A relaunch after a
    /// module restart or a plan change carries no route stamp, so its published session
    /// events take their `agent` header from here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// The version of the host's rules for text it writes into the session's messages on
    /// its own, which the module takes out of what the model and readers see
    /// ([`Host::host_text_rules`]). Set from the host when the session is created and never
    /// changed, so a deploy never changes bytes an existing session already sent (which
    /// would throw away its prompt cache) or the messages its readers were served. Absent is
    /// version 0, the rules from before there were any, which change nothing. A host reads
    /// only the versions it has rules for: for Claude Code, version 1 takes out the note
    /// naming its saved copy of each image. Builds before this field ignore it when they
    /// read a stored launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_text_rules: Option<u32>,
    /// Binding selected when a private host first opens a journal outside its
    /// default session root. A relaunch uses these values rather than deriving
    /// new names for the same process and journal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_host_paths: Option<PrivateHostPaths>,
    /// Billing identity as attested at admission. Restarts use the same owner, even
    /// when no caller is present to attest it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_principal: Option<String>,
    /// The admitted system text and ordered tool definitions, available to the
    /// host before the runner record exists.
    #[serde(skip)]
    pub open_surface: Option<OpenSurface>,
}

/// Resolve the project root or return `project_root_missing` so the runner can
/// report an invalid scope to the caller.
pub fn canonicalize_project_root(project_root: &str) -> Result<std::path::PathBuf, Value> {
    std::fs::canonicalize(project_root).map_err(|error| {
        serde_json::json!({"ok": false, "error": "project_root_missing", "folder": project_root,
            "message": error.to_string()})
    })
}

/// Whether `a` and `b` name the same folder, also when one of them goes through a symbolic link.
/// Folders that aren't there, or lie on a drive that doesn't answer in time, are the same only
/// if they are written the same.
pub async fn same_folder(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let (a, b) = (a.to_owned(), b.to_owned());
    let compared = tokio::task::spawn_blocking(move || {
        let real = |folder: &str| std::fs::canonicalize(folder).ok();
        real(&a).is_some_and(|a| Some(a) == real(&b))
    });
    let waited = tokio::time::timeout(super::send::folder::LOOK_TIME, compared).await;
    matches!(waited, Ok(Ok(true)))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OpenSurface {
    pub generation: u64,
    pub system_text: Option<String>,
    pub tools: Vec<Value>,
    /// How much longer each tool may take to answer because of its `pre_tool` and
    /// `post_tool` hooks ([`super::pre_tool::serve_waits`]). Not a part of the tools the plan offers.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub pre_tool_wait_ms: serde_json::Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivateHostPaths {
    pub holder_id: String,
    pub session_dir: std::path::PathBuf,
}

/// A host owns an uncommitted launch until the transaction that names it commits.
/// Dropping an uncommitted lease must retire it, without waiting on the writer.
pub trait LaunchLease: std::fmt::Debug + Send + Sync {
    fn committed(self: Box<Self>);
}

/// Session snapshots never inherit an uncommitted launch. The writer or its patch
/// takes the lease explicitly from the record prepared by the launching operation.
#[derive(Debug, Default)]
pub struct LaunchCommit(std::sync::Mutex<Option<Box<dyn LaunchLease>>>);

impl Clone for LaunchCommit {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl LaunchCommit {
    pub fn new(lease: impl LaunchLease + 'static) -> Self {
        Self(std::sync::Mutex::new(Some(Box::new(lease))))
    }

    pub(super) fn take(&self) -> Option<Box<dyn LaunchLease>> {
        self.0.lock().unwrap().take()
    }

    pub(super) fn transfer(&self) -> Self {
        Self(std::sync::Mutex::new(self.take()))
    }

    pub(super) fn pending(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }
}

#[derive(Clone, Debug)]
pub struct Launched {
    pub session: SessionHandle,
    pub registrations: Vec<Registration>,
    /// The model the host runs this session's prompts with, when the host knows it:
    /// the launch's own model, or the host's configured default when the launch named
    /// none.
    pub model: Option<OpenModel>,
    /// Where the host keeps this session's messages, when it knows.
    pub content: Option<crate::runner::store::harness_content::ContentLocator>,
    /// Whether this launch created the host's session, as opposed to finding one the host
    /// already held (a relaunch, or a head moved in with its history). A start refused
    /// after the launch removes the session only when the launch created it.
    pub created: bool,
    /// Paths first selected by the host, to be persisted with its handle.
    pub private_host_paths: Option<PrivateHostPaths>,
    pub commit: LaunchCommit,
}

impl super::Runner {
    /// Undo a launch refused before its record was written. Ask without the session lock;
    /// a failed cleanup does not turn the refused start into an accepted send.
    pub(super) async fn abandon_launch(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        selected_host: &std::sync::Arc<dyn Host>,
        key: &str,
        launched: &Launched,
    ) {
        if let Err(error) = self
            .session_io_host(session_ref, guard, selected_host.abandon(key, launched))
            .await
        {
            tracing::info!(target: "runner", session = %session_ref, %error,
                "the session changed while a refused start's host session was undone");
        }
    }
}

/// Which per-send run limits the host can enforce for a new run. A limit the host
/// cannot enforce is refused naming its member, never run without it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunLimitSupport {
    pub no_tools: bool,
    pub max_output_tokens: bool,
    pub max_steps: bool,
    pub temperature: bool,
}

/// What a host's own gate recorded when it refused a call of a run's last allowed step
/// unrun (`stop_when.max_steps`): when it refused it, in Unix milliseconds, and the
/// result content it answered the call with, which the model reads as the call's error.
#[derive(Clone, Debug, PartialEq)]
pub struct StepLimitRefusal {
    pub at_ms: u64,
    pub content: Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostState {
    Idle,
    Busy,
    /// The host is gone; nothing more will happen in it.
    Ended,
    /// The host is up but its status could not be read.
    Unknown,
}

/// Information a shared host needs to bind a recorded session without starting its server.
pub struct StandbySession<'a> {
    pub key: &'a str,
    pub handle: Option<&'a SessionHandle>,
    pub launch: &'a Launch,
    pub lineage: &'a str,
}

impl<'a> From<&'a super::SessionRecord> for StandbySession<'a> {
    fn from(session: &'a super::SessionRecord) -> Self {
        Self {
            key: &session.key,
            handle: session.host.as_ref(),
            launch: &session.launch,
            lineage: &session.lineage,
        }
    }
}

pub enum StandbyCheck {
    Recovery,
    Observation,
}

pub enum StandbyBind {
    /// No standby handling blocks this operation.
    NotHeld,
    /// The session is bound in memory, with no need to wake its server.
    Bound,
    /// Wait for readiness without marking the host unreachable.
    Starting,
    /// The host's server is not reachable.
    Unreachable,
}

/// What this module instance has learned about the session's held host.
/// This is independent of taking that session's stored history in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HeldClassification {
    /// The host answered this instance, or the session has no held host to adopt.
    #[default]
    Attached,
    /// The host did not answer within its bounded adoption attempt.
    Unknown,
    /// This instance has not finished asking the host yet.
    NotClassified,
}

/// Steers a host still held untaken when their runs' turn was stopped, which it runs in
/// one turn of their own after the stop ([`Host::untaken_steers`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UntakenSteers {
    /// The steers, in the order they were handed over.
    pub steers: Vec<DeliveryId>,
    /// A prompt that is no steer, handed over before the stop and waiting with them, whose
    /// turn takes them in too: an interrupting send's. The steers then join its run.
    pub joins: Option<DeliveryId>,
}

/// How a host takes a steer for its running turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SteerHandoff {
    /// The runner reserves the steer's message ids up front; the host's plugin stages
    /// the steer and posts it at the next step boundary.
    Staged,
    /// The host names a message only when it stores it, so ids can't be reserved: the
    /// steer goes to the host as a delivery, which the host claims before handing it to
    /// the model loop and then reports where it landed.
    Delivered,
}

/// How a host's own turn ended, for a host that reports the end of a turn itself rather
/// than in the messages it stores.
#[derive(Clone, Debug, PartialEq)]
pub enum TurnEnding {
    /// The turn ran to its answer.
    Completed,
    /// The turn was interrupted before its answer, without evidence of a process exit.
    Interrupted,
    /// The process running the turn exited before reporting its end.
    HostExited,
    /// The turn ended with an error the host reported.
    Failed(Box<cortexkit_role_llm_runner::run::RunError>),
}

/// What a host wrote for [`Host::export`]: its file's extension, and the count its
/// export reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostExport {
    /// The export file's extension, without its dot: `json` for OpenCode 2's own export of
    /// a session, `jsonl` for a copy of a Pi journal.
    pub extension: &'static str,
    pub count: ExportCount,
}

/// What an export's reply counts, as the importer checks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportCount {
    /// The rows of the export's own message list (OpenCode 2's `messages`).
    Messages(u64),
    /// The file's bytes: a journal copy has no message list of its own to count.
    Bytes,
}

/// Why a host made no export of a session.
#[derive(Debug)]
pub enum ExportError {
    /// This host can't export its sessions.
    Unsupported,
    /// The host no longer holds the session's history.
    Gone,
    /// The export doesn't hold the newest message the runner stored for the session: the
    /// host's history changed after the runner looked.
    Changed,
    /// The host couldn't be read, or the file couldn't be written; asking again may work.
    Unavailable(String),
}

/// A host can't say yet whether it can select a model in a folder: it learns which
/// models it may select from something that isn't up at the moment, such as a Pi that
/// hasn't attached since the module started. A model check then gets a retryable
/// refusal, never "unsupported model", because asking again shortly gets the real answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelsUnknown {
    Unavailable,
    /// The catalog needs a host, but an operator must fix its launch configuration.
    LaunchRefused(Value),
}

pub type ProjectRootCheck<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Value>> + Send + 'a>>;

/// A tool call in the model's order. Refused calls still occupy their original positions.
#[derive(Clone, Debug)]
pub struct ModelToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Value,
    pub refused: bool,
}

/// A call's position in the assistant message readers are served, and its lower positions.
pub struct ToolPosition {
    pub message_id: String,
    pub index: u32,
    pub earlier: Vec<ModelToolCall>,
}

impl ToolPosition {
    pub fn find(message_id: &str, id: &str, mut calls: Vec<ModelToolCall>) -> Option<Self> {
        let index = calls.iter().position(|call| call.id == id)?;
        if calls[index + 1..].iter().any(|call| call.id == id) {
            return None;
        }
        calls.truncate(index);
        Some(Self {
            message_id: message_id.to_owned(),
            index: u32::try_from(index).ok()?,
            earlier: calls,
        })
    }
}

/// A durable offer for a later main request. The admission id identifies the offer across retries.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct RunModelOffer {
    pub run_id: String,
    pub admission_id: String,
    pub generation: u64,
    pub selection: cortexkit_role_llm_runner::head_selection::PlanModel,
}

#[async_trait]
pub trait Host: std::any::Any + Send + Sync {
    /// Whether this host can accept a new selection between main requests.
    fn takes_run_model_offers(&self) -> bool {
        false
    }

    /// Restore the selection after an offer that did not take effect. For the same
    /// generation a take-back wins over a delayed offer; a newer generation wins over both.
    async fn take_back_run_model(
        &self,
        _reference: &str,
        _run_id: &str,
        _generation: u64,
        _selection: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<(), super::Refusal> {
        Ok(())
    }

    /// Select `offer` for a later request without altering a request already being built or sent.
    /// The same offer can reach the host again after a restart. A late offer must not
    /// replace one for a newer generation of the same run.
    async fn offer_run_model(
        &self,
        _reference: &str,
        _offer: &RunModelOffer,
    ) -> Result<(), super::Refusal> {
        Err(super::Refusal::new(
            "unsupported_model",
            "the host cannot change the run's model",
            None,
        ))
    }

    /// What would open an idle chat, for moves where no version was observed in this run.
    async fn installed_move_version(
        &self,
    ) -> Result<Option<String>, super::program_refusal::NoProgram> {
        Ok(None)
    }

    /// The order the host observed for the plan in force, if it observes tool order.
    /// Reads only local state; the runner holds the session lock while calling it.
    fn plan_view_tool_order(
        &self,
        _runner: &super::Runner,
        _reference: &str,
        _session: &super::SessionRecord,
    ) -> Result<Option<Vec<String>>, super::Refusal> {
        Ok(None)
    }

    /// The name the model sees for a tool from the plan's catalog.
    fn model_tool_name<'a>(&self, name: &'a str) -> std::borrow::Cow<'a, str> {
        name.into()
    }

    /// This host's own limit for failed tool results, when it shortens such results
    /// itself (llm-runner §11.3.1). The runner's cut then fits them to it. None by default:
    /// only a limit measured on the host belongs here.
    fn failed_results(&self) -> Option<crate::native_tools::HostFailedResults> {
        None
    }

    /// The host's own limit for successful text-only tool results, if it shortens them.
    fn successful_results(
        &self,
    ) -> Option<&'static cortexkit_role_llm_runner::tool_result_limit::HostErrorLimit> {
        None
    }

    /// The assistant message and lower tool-call positions the host knows for `key`.
    /// An older host that cannot identify the message or position returns nothing.
    async fn tool_position(
        &self,
        _reference: &str,
        _native: &str,
        _key: &str,
        _call: &str,
    ) -> Option<ToolPosition> {
        None
    }

    /// An alternate instance of this host serving the recorded content. A host
    /// with one server needs no alternate. Resolving it does not perform host I/O.
    fn for_content(
        &self,
        _content: Option<&super::store::harness_content::ContentLocator>,
    ) -> Result<Option<&Arc<dyn Host>>, crate::Error> {
        Ok(None)
    }

    /// Where this host keeps the chat `session` on this computer, for a chat that comes back
    /// from a backup without its data. Its record may name folders of the computer that the
    /// backup is from, and nothing may be written there. `project` is the folder on this
    /// computer that the chat works in from now on. Asked anew at each try, so the same
    /// chat and folder always give the same place, and nothing is made or written. A place
    /// that something else than this chat has taken is refused, with a code and why.
    ///
    /// By default the chat stays where its record says: the host's records name no folder.
    async fn place_here(
        &self,
        _reference: &str,
        session: &super::SessionRecord,
        _project: &std::path::Path,
    ) -> Result<ChatPlace, (String, String)> {
        Ok(ChatPlace {
            content: session.content.clone().ok_or_else(|| {
                (
                    "agent_stream_no_session_record".to_owned(),
                    "the chat's record doesn't say where its data live".to_owned(),
                )
            })?,
            private_host_paths: session.launch.private_host_paths.clone(),
        })
    }

    /// Prepare an idle chat's local data for a new working directory. Repeating the
    /// operation after a stop must leave the data in the same place. The default
    /// leaves the host's files and their locator alone.
    async fn move_workdir(
        &self,
        _reference: &str,
        _session: &super::SessionRecord,
        _folder: &std::path::Path,
    ) -> Result<FolderPlacement, crate::Error> {
        Ok(FolderPlacement {
            place: None,
            journal_header_bytes: None,
            after_commit: None,
        })
    }

    /// Make `data`, a chat's stored data about to be written to the place that
    /// [`Self::place_here`] gave, name `folder`, the folder the chat works in now.
    ///
    /// By default the data name no folder that the host goes by.
    fn fit_to_folder(&self, _data: &mut Vec<u8>, _folder: &str) {}

    /// Before replacing a journal file, tell the billing reader how many bytes to skip:
    /// the computer that previously ran the chat already accounted for those messages.
    fn before_restored_file_replacement(
        &self,
        _path: &std::path::Path,
        _reference: &str,
        _native: &str,
        _bytes: u64,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Hand the runner the messages that this host's store holds of the chat `session` and
    /// the runner's index doesn't, as [`Self::catch_up`] does for one that runs. The chat
    /// isn't open: no process or turn is started for it, and it stays closed afterwards. It
    /// returns once every stored message is taken in. A host whose store is reached through
    /// a server that all its chats share may start that server.
    ///
    /// By default there is nothing to take in: the host's store holds no more than the runner.
    async fn take_in_stored(
        &self,
        _runner: &super::Runner,
        _reference: &str,
        _session: &super::SessionRecord,
    ) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Put the chat `session`, whose data came back, on the list by which the usage in this
    /// host's store is read, as a start of the chat does. The list is no part of a backup. Its
    /// reader knows a reply it has counted by the reply's own id, so all of the chat may lie
    /// before it again, except what an earlier move of the chat put behind a limit: that was
    /// never counted on the computer the backup is from. A chat on the list keeps its entry.
    ///
    /// By default there is no such list.
    async fn declare_returned(
        &self,
        _runner: &super::Runner,
        _reference: &str,
        _session: &super::SessionRecord,
    ) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Whether the place that the record `session` names isn't one of this host's: the record
    /// came with the backup of another computer, and the chat was never brought back here. Its
    /// clean-up then has nothing to stop, to wait for or to delete on this host.
    ///
    /// By default false: the host finds a chat's data by its id in its own folder.
    fn names_nothing_here(&self, _session: &super::SessionRecord) -> bool {
        false
    }

    /// Bind a dormant session or report readiness using local state only. By default,
    /// observation waits for the recorded content endpoint instead of reading bodies
    /// or trying to start a server.
    fn bind_standby(
        &self,
        runner: &super::Runner,
        reference: &str,
        _session: StandbySession<'_>,
        check: StandbyCheck,
    ) -> Result<StandbyBind, crate::Error> {
        if matches!(check, StandbyCheck::Observation)
            && runner
                .recorded_content_locator(reference)?
                .is_some_and(|locator| {
                    runner
                        .store
                        .content
                        .adapters
                        .read_endpoint_unpublished(&locator)
                })
        {
            return Ok(StandbyBind::Unreachable);
        }
        Ok(StandbyBind::NotHeld)
    }

    /// The session is idle. Drop the messages kept in memory for reads of its window when
    /// none was read for `unused_for`.
    async fn let_go_of_window(&self, _session: &SessionId, _unused_for: std::time::Duration) {}

    /// How long an agent's chat (a head) stays idle before its own process is stopped; its
    /// next message starts it again. `None` leaves the process running: it serves other
    /// chats too, or a supervisor of its own looks after it.
    fn stops_idle_heads_after(&self) -> Option<std::time::Duration> {
        None
    }

    /// The sessions, by the runner's reference, that have a process of their own running
    /// now, on a host whose idle processes the runner stops.
    fn running_processes(&self) -> Vec<String> {
        Vec::new()
    }

    /// Whether resuming a session starts its process at once. Reads of a session that was
    /// stopped while idle are then answered from what is stored, without resuming it.
    fn resumes_with_a_process(&self) -> bool {
        false
    }

    /// A private process supervisor can own idle parking instead of the runner's timer.
    fn supervises_idle_parking(&self) -> bool {
        false
    }

    /// Check a new session's project folder before admission uses it for model lookup.
    /// Return a future only if host I/O is needed to decide whether the folder is required.
    fn check_new_session_project_root<'a>(
        &'a self,
        _project_root: &str,
        _native_id: Option<&NativeSessionId>,
        _open_id: &uuid::Uuid,
        _server: Option<&str>,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Option<ProjectRootCheck<'a>> {
        None
    }

    /// A cold private host may need to start before it can validate a named model.
    fn checks_launch_model(&self, _reference: &str) -> bool {
        false
    }

    /// What serves fork answers on this host's sessions (`runner::fork`); `None` from a
    /// host that serves none.
    #[allow(private_interfaces)]
    fn fork_host(&self) -> Option<&dyn crate::runner::fork::ForkHost> {
        None
    }
    /// How this host takes a steer for its running turn.
    fn steer_handoff(&self) -> SteerHandoff {
        SteerHandoff::Staged
    }
    /// Whether this host reports a delivery as landed only once a model step has
    /// carried it. When it doesn't (OpenCode records a landing when the message is
    /// written, perhaps while a tool call is held), a landed steer is final only after
    /// a step reports carrying it.
    fn landing_proves_step(&self) -> bool {
        false
    }
    /// Whether the host holds `delivery`, a delivery of session `key` whose receipt moved
    /// past acceptance: a host given its messages on a task of its own (Pi) holds one only
    /// once it took it. Every other host is given the message before its receipt moves.
    fn holds_handed(&self, _key: &str, _delivery: &str) -> bool {
        true
    }
    /// Whether a steer reaches this host's next model request only once the host has
    /// claimed it: its receipt moved past acceptance and the host holds it
    /// ([`Self::holds_handed`]). Pi queues a steer only then. Every other host has the
    /// steer before its send is answered.
    fn steer_reaches_model_once_claimed(&self) -> bool {
        false
    }
    /// Whether this host's native steer only joins a turn already running, so a steer
    /// accepted as a run of its own (a legacy steer, not an ordered one) is handed over
    /// as a prompt that starts the turn. Pi's does.
    fn steer_joins_only_a_running_turn(&self) -> bool {
        false
    }
    /// Whether this host keeps a steer itself until its running turn can take it, with the
    /// receipt still `accepted` until its agent has stored the message. Antigravity's agent
    /// takes no message during a turn, so its host does. A steer the turn ended without is
    /// then one the host never handed on: it is given a run of its own
    /// ([`Self::untaken_steers`], [`super::Runner::delivery_place`]).
    fn keeps_steers_until_stored(&self) -> bool {
        false
    }
    /// Whether a steer this host keeps is already with the agent though its receipt still
    /// says `accepted`, so that it can neither be withdrawn nor expire any more
    /// ([`Self::keeps_steers_until_stored`]). Asked with the receipt ledger locked: an answer
    /// must not wait on a lock that is held while the ledger is taken.
    fn steer_with_agent(&self, _delivery: &DeliveryId) -> bool {
        false
    }
    /// Keep a queued send without an explicit delivery order in the runner while
    /// this host has an active turn.
    fn runner_holds_queued_sends(&self) -> bool {
        false
    }
    /// Whether the run before must have ended before this host is handed another queued
    /// prompt: starting a new turn replaces the host's only record of how the last one
    /// ended, or the host is idle before the runner knows that.
    fn needs_settled_predecessor(&self) -> bool {
        false
    }
    /// Whether a send on this host may carry `structured_output`, served by the runner's
    /// structured lane at every send. A host that gates structured executes by its own
    /// journal says so per session instead ([`Self::journal_ordered_submits`]).
    fn structured_output_on_send(&self) -> bool {
        false
    }
    /// Whether a steer this host was handed for a run that ended without it can still
    /// reach the model with the host's next run. Pi can: a steer that reaches it as its
    /// turn ends stays in its queue, and its next run takes it in right after that run's
    /// own message. Such a steer then joins that run ([`super::Runner::join_late_steers`]),
    /// so the reply that follows it is that run's.
    fn runs_late_steers_with_its_next_run(&self) -> bool {
        false
    }
    /// Whether a send can start a new session on this host, without a process attaching
    /// first. The runner relies on this to choose where a compaction provider can create
    /// its child sessions, such as summarizers.
    fn starts_sessions(&self) -> bool;

    /// Prefer another hosted harness for summarizer children to avoid starting an
    /// extra process on this host for each child.
    fn prefers_off_host_summarizers(&self) -> bool {
        false
    }
    /// Whether this host installs a changed plan's tools and system text itself, in
    /// place, at the start of its next run, instead of being restarted on the new plan.
    /// Such a host asks for the surface each run must use (`run_start_surface`) and
    /// confirms an install only once it has read the result back (`confirm_surface`).
    fn reinstalls_in_place(&self) -> bool {
        false
    }

    /// Whether this host serves exactly the tools admission froze, through the module's
    /// own tool server, rather than registering tools from a fetch of its own. Such a
    /// host is handed the admitted surface at launch and has no registrations of its own
    /// to compare. Every host that reinstalls in place does; a host can also do so and
    /// still take a changed plan by starting its process again.
    fn serves_admitted_tools(&self) -> bool {
        self.reinstalls_in_place()
    }

    /// Whether this session's host can use a newly applied surface between model steps
    /// without restarting the run or registering new tools.
    fn mid_run_apply(&self, _launch: &Launch) -> bool {
        false
    }

    /// This session's host gates structured executes by their stored reply order.
    fn journal_ordered_submits(&self, _reference: &str, _launch: Option<&Launch>) -> bool {
        false
    }

    /// The structured attempts on the journal path after the run's first prompt.
    #[allow(private_interfaces)]
    async fn journal_submit_attempts(
        &self,
        _content: Option<&super::store::harness_content::ContentLocator>,
        _start: &str,
    ) -> Result<Vec<super::structured::JournalSubmit>, crate::Error> {
        Ok(Vec::new())
    }
    /// Whether the runner sees each model request's tools as the host sends them (a host
    /// whose requests go through the module's gateway). Such a host's signed floor
    /// (llm-runner §11.1.1) moves only when the tools a request offers differ from the
    /// last request's ([`super::Runner::observe_offered_tools`]), never at a plan change:
    /// the host may go on offering the tools it had, and a floor then would strip the
    /// model's earlier reasoning for nothing. Every other host's floor moves in the write
    /// that applies a change of the plan's tools.
    fn observes_offered_tools(&self) -> bool {
        false
    }
    /// Whether the host serves llm-runner `tool_versions`: calls carry versioned pins, a
    /// provider's new major version raises `tool_changed`, and a compatible new version is
    /// taken at the reconcile point ([`Host::installs_discovered_tools`]).
    fn declares_tool_versions(&self) -> bool {
        false
    }
    /// Whether the host can put a compatible tool version, found by background catalog
    /// discovery (`runner::tool_discovery`), on the session in the first model request of
    /// the run that reaches the reconcile point. A version changes no tool name, so the
    /// host needs nothing that request can't carry. Discovery runs, and the catalog
    /// requests it repeats are kept, only on such hosts.
    fn installs_discovered_tools(&self) -> bool {
        false
    }
    /// Whether a plan change that is due is put in effect between runs, at the idle
    /// boundary or before the send that starts the next run, rather than offered at that
    /// run's start (`run_start_surface`). Only for a host that `reinstalls_in_place`: the
    /// runner does not restart such a host. A change that leaves the tools alone is
    /// committed there; one that changes them is handed to the host first
    /// ([`Host::install_tools`]), and goes in effect once the next run's first model
    /// request shows the host's process took the new tools (`confirm_surface`).
    fn applies_between_runs(&self) -> bool {
        false
    }
    /// Whether a tool change must be installed at the delivery that starts the next
    /// run, rather than depending on a visit while the session is quiescent.
    fn tools_at_run_start(&self, _required: bool, _tools: &Value, _previous: &Value) -> bool {
        false
    }
    /// Put a due plan change's tools on the session's running process, between runs, for
    /// a host that `applies_between_runs`. `offer` is the surface the change offers
    /// (`run_start_surface`, with `install` and `required`). Answers why the tools
    /// couldn't be put on it; the host then keeps the plan in effect's tools.
    async fn install_tools(&self, _key: &str, _offer: &Value) -> Result<(), String> {
        Ok(())
    }
    /// Whether a run this host stopped at its start, because its process didn't offer the
    /// tools of the plan being applied (`relaunch_abort`), has its send delivered again as
    /// a new run once it ends: the host then started its process again on the right tools.
    fn redelivers_aborted_start(&self) -> bool {
        false
    }
    /// Whether an interrupting send's prompt must reach this host after the interrupt,
    /// not before. A host that wakes its session when a prompt is posted, and whose
    /// interrupt takes every wake recorded before it as part of the turn it stops
    /// (OpenCode 2), would otherwise park that prompt with nothing left to start it.
    fn interrupts_before_delivery(&self) -> bool {
        false
    }
    /// Whether the turn that an interrupting send stops can still ask the module for tool
    /// calls and model requests until the host reports that it ended. The module refuses
    /// both from when the send is recorded until its stop is settled, also across a module
    /// restart in between, so nothing new of the stopped turn starts.
    fn fences_interrupted_turn(&self) -> bool {
        false
    }
    /// Whether the session the runner keeps under `content` runs on a host a holder keeps
    /// (`thalamus_holder`), which outlives the module. A start adopts such a host and never
    /// launches the session again, and its runs end only from the host's own evidence,
    /// never from what a restart's recovery infers.
    fn holder_managed(
        &self,
        _content: Option<&super::store::harness_content::ContentLocator>,
    ) -> bool {
        false
    }
    /// Whether this host's programs stop at every stop of the module, also at a restart that
    /// leaves the hosts a holder keeps running ([`Host::holder_managed`]). Such a restart
    /// seals the active runs of this host's sessions before it stops the programs. `false`
    /// from a host whose programs can go on without the module.
    fn ends_with_module(&self) -> bool {
        false
    }
    /// Whether the session the runner keeps under `content` may turn out to run on a host a
    /// holder keeps ([`Host::holder_managed`]) once the start has adopted its held hosts,
    /// which it does only after the store opened. A restored store's repair of such a
    /// session waits until then ([`super::Runner::restore_lost`]), so that it can be checked
    /// against the host's history first.
    fn may_be_held(
        &self,
        _content: Option<&super::store::harness_content::ContentLocator>,
    ) -> bool {
        false
    }
    /// When a held session's resume after a restart ([`Host::holder_managed`]) is refused
    /// with `refusal` only because the session isn't attached in this module instance yet,
    /// and the host's own side attaches it again by itself: what the log says about it.
    /// `None` for any other refusal, which says nothing about the session ever resuming.
    fn awaiting_reattach(&self, _refusal: &str) -> Option<&'static str> {
        None
    }
    /// One page of the native session `native`'s history on this host, newest first, read
    /// from `cursor` (`None` for the newest page): what a session of a restored store is
    /// checked against ([`super::restored::reconcile`]). A host that can't list a
    /// session's history answers an error, and the session waits until it can.
    async fn history_ids(
        &self,
        _native: &str,
        _content: Option<&super::store::harness_content::ContentLocator>,
        _cursor: Option<String>,
    ) -> Result<super::restored::HistoryPage, String> {
        Err("this host can't list a session's history".into())
    }
    /// Whether this host names the account each model request goes out on before the
    /// runner plans that request ([`super::Runner::compaction_step_with_thinking_mode`]'s
    /// `account`), so the runner can ride `account_change`. Only Claude Code's gateway
    /// does: on other hosts an auth plugin chooses the account after the step.
    fn names_request_accounts(&self) -> bool {
        false
    }
    /// Whether this host can compact session `session`. Only then can a person leave the
    /// compaction of their sessions to it. The hosts that this module runs have it switched off.
    fn can_compact(&self, _session: &SessionId) -> bool {
        false
    }
    /// Whether nothing runs session `session` until a person opens it again, in an app of
    /// theirs. This module opens the sessions of its own hosts whenever it needs them.
    fn waits_for_a_person(&self, _session: &SessionId) -> bool {
        false
    }
    /// Whether this host renders each step from a compaction view's render plan, so a
    /// session whose plan names a compaction provider can run on it
    /// (`cortexkit-role-compaction`).
    fn renders_compaction(&self) -> bool {
        false
    }
    /// Whether this host reports how each turn ended ([`Host::turn_ending`]). Only such a
    /// host is asked: asking means waiting on the host in the middle of an observation
    /// pass, without the session's lock, so a host whose stored messages always tell a
    /// run's end is never asked at all.
    fn reports_turn_endings(&self) -> bool {
        false
    }
    /// Whether this host retries a reply that failed within the same turn, so a failed
    /// reply alone doesn't end the run: the run waits for a later reply or the host's own
    /// word that the turn failed ([`Host::turn_ending`]). Such a host must report turn
    /// endings, or a turn whose retries all failed would end only by the idle backstop.
    fn retries_failed_replies(&self) -> bool {
        false
    }
    /// The newest version of this host's rules for text it writes into a session's
    /// messages on its own and the module keeps from the model and readers. A session this
    /// host creates is recorded with it ([`Launch::host_text_rules`]), and keeps that
    /// version for good. `None` for a host with no such rules.
    fn host_text_rules(&self) -> Option<u32> {
        None
    }
    /// Whether the host needs the attested owner at launch to tell the billing reader
    /// where the session journal will be. Store the owner so a relaunch can reuse it.
    fn records_billing_owner(&self) -> bool {
        false
    }
    /// How the host's turn ended for a run whose deliveries are `deliveries` and whose
    /// newest prompt the runner holds is `latest_user`, for a host whose stored messages
    /// don't say how a step ended (an `anthropic-messages` body carries no finish reason)
    /// or don't hold the turn's error (OpenCode 2 records a turn it failed itself only on
    /// an `idle` row the runner never stores), but which reports the end of each turn
    /// itself. `None` while one of them is still waiting or running, and from a host whose
    /// messages tell the run's end.
    async fn turn_ending(
        &self,
        _key: &str,
        _session: &SessionId,
        _deliveries: &[DeliveryId],
        _latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        None
    }
    /// Whether this host answers how a turn ended from what it keeps in memory, with no
    /// I/O ([`Host::local_turn_ending`]). The runner then asks it while holding the
    /// session's lock, with no wait on the host and nothing to check again afterwards. A
    /// host whose answer needs I/O is asked through [`Host::turn_ending`] with the lock
    /// released, which costs a lock round trip and a recheck of the session per run on
    /// every observation pass.
    fn turn_endings_local(&self) -> bool {
        false
    }
    /// Among `steers`, the deliveries of steers runs handed this host, the ones the host
    /// still held untaken when their run's turn was stopped, and which it now runs in a
    /// turn of their own instead of dropping them, grouped by the turn that takes them in.
    /// Each group becomes one run. Kept in memory, it must not block: the runner asks while
    /// it decides how runs end.
    fn untaken_steers(
        &self,
        _key: &str,
        _session: &SessionId,
        _steers: &[DeliveryId],
    ) -> Vec<UntakenSteers> {
        Vec::new()
    }
    /// Start the successor turn only after the runner has durably assigned its
    /// untaken steers to their new run. Hosts that start that turn themselves do nothing.
    async fn resume_untaken_steers(&self, _key: &str, _session: &SessionId) {}

    fn needs_steer_replay(&self) -> bool {
        false
    }

    /// Prevent successor turns from being started while the module drains.
    fn close_steer_replays(&self) {}
    /// [`Host::turn_ending`]'s answer, from a host whose [`Host::turn_endings_local`] is
    /// true. It must not block: the session's lock is held while it runs.
    fn local_turn_ending(
        &self,
        _key: &str,
        _session: &SessionId,
        _deliveries: &[DeliveryId],
        _latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        None
    }
    /// Whether the end that [`Host::local_turn_ending`] reports came with messages that the
    /// runner doesn't have yet. Those say first how the run ended: an answer given with
    /// `submit_result` completes it, and the host reports that turn as failed. So the runner
    /// leaves the run open until they are stored. It must not block either.
    fn turn_end_waits(&self, _session: &SessionId, _latest_user: Option<&str>) -> bool {
        false
    }
    /// The calls of the session's newest run that this host's own gate refused unrun
    /// because the run's last allowed step made them (`stop_when.max_steps`), by call key,
    /// as the gate recorded each refusal. A host whose stored messages hold a refused
    /// call's result whenever its run ends at the limit records none. Kept in memory, it
    /// must not block: the runner asks while it decides how the run ends.
    fn step_limit_refusals(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> std::collections::HashMap<String, StepLimitRefusal> {
        std::collections::HashMap::new()
    }

    /// Whether this host writes each tool result after the reply and tries another
    /// request after its tool calls were refused at a limit. The runner waits for
    /// the turn to end and reads the host's stored results before ending the run.
    fn waits_for_limit_stop_record(&self) -> bool {
        false
    }

    /// Whether `entry` can be the host's own record of an attempt stopped before it
    /// reached the model. When a recorded limit refusal names the run, the entry is
    /// retained in history but is not one of that run's model responses. No I/O.
    fn is_limit_stop_entry(&self, _entry: &Value) -> bool {
        false
    }
    /// Bring the runner up to date with what the host stored for the session since its
    /// last look, before an operation reads or writes it: new messages, and messages a
    /// person removed. A host that reports every change itself as it happens needs nothing
    /// here.
    async fn catch_up(&self, _key: &str, _session: &SessionId) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Read the first history of an adopted chat. A resumed background report may
    /// use a host that's already running but must not start one (`start_host` is false).
    /// Return true if the runner should close the intake now. A host that closes it
    /// in the transaction storing its final batch reports false here.
    async fn intake_history(
        &self,
        key: &str,
        session: &SessionId,
        _start_host: bool,
    ) -> Result<bool, crate::Error> {
        self.catch_up(key, session).await.map(|()| true)
    }
    /// Whether this host writes its own compaction marker at a view's cut
    /// ([`Host::place_marker`]). A host that doesn't still renders every step from the
    /// view: its requests keep the whole history, and the render leaves out what the view
    /// cuts.
    fn writes_markers(&self) -> bool {
        true
    }
    /// Ask the host to write its own compaction marker for the session as message `id`,
    /// at the session's tail once it is idle (`cortexkit-role-compaction`). The host
    /// asks the runner for the marker's text when it writes it.
    async fn place_marker(
        &self,
        _key: &str,
        _session: &SessionId,
        _id: &str,
    ) -> Result<(), String> {
        Err("this host writes no compaction markers".into())
    }
    /// The ids of the compaction markers this host wrote at the runner's request, among
    /// `rows`, the session's transcript as [`Self::transcript`] (or the harness's store)
    /// gives it: a marker counts once it is there and finished.
    fn written_markers(&self, _rows: &[crate::runner::store::harness_content::Row]) -> Vec<String> {
        Vec::new()
    }
    /// The ids of the compaction markers among `rows` that the host started and that
    /// ended without being written. A host that keeps such a marker's id refuses a second
    /// marker under it, so the runner asks again under a new id.
    fn failed_markers(&self, _rows: &[crate::runner::store::harness_content::Row]) -> Vec<String> {
        Vec::new()
    }
    /// Whether the host holds marker `id` as one it started and ended unwritten, read by
    /// that one id. The runner asks only after the host refused a marker under `id`: the
    /// rows a notice pass reads can miss a marker that failed long before, and a host that
    /// keeps such an id refuses every later marker under it.
    async fn marker_failed(&self, _key: &str, _session: &SessionId, _id: &str) -> bool {
        false
    }
    /// The id of a finished compaction marker among `rows` that already stands for a cut
    /// through message `through` with numbering checkpoint `checkpoint`, though the
    /// runner never asked for it: the marker a move script writes when it places a moved
    /// session's history, so that its first turn loads only what follows the cut. The
    /// runner records such a marker as its own instead of asking the host for a second
    /// one at the same cut.
    fn standing_marker(
        &self,
        _rows: &[crate::runner::store::harness_content::Row],
        _through: &str,
        _checkpoint: u64,
    ) -> Option<String> {
        None
    }
    /// A new id for a compaction marker the runner asks this host for, in the form the
    /// host recognises its marker by.
    fn marker_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
    /// The session's finished messages on its active path, oldest first, as the host
    /// stores them: what the session's compaction entries are mapped from.
    async fn transcript(&self, _key: &str, _session: &SessionId) -> Result<Vec<Value>, ReadError> {
        Err(ReadError::Unsupported)
    }
    /// Drop the copy of the session's window the host keeps in memory, so the next
    /// [`Self::transcript_after`] reads it from the host's store again. A host keeping no
    /// copy has nothing to drop.
    async fn drop_held_window(&self, _key: &str, _session: &SessionId) {}
    /// The session's finished messages after message `after` on its active path (all of
    /// them when `after` is `None`), oldest first: what a step maps when the session's
    /// window starts after `after`. `Ok(None)` when `after` isn't on the path any more.
    async fn transcript_after(
        &self,
        key: &str,
        session: &SessionId,
        after: Option<&str>,
    ) -> Result<Option<Vec<crate::runner::store::harness_content::Row>>, ReadError> {
        let rows = self.transcript(key, session).await?;
        Ok(
            crate::runner::store::harness_content::rows_after(&rows, after)
                .map(|rows| rows.into_iter().map(std::sync::Arc::new).collect()),
        )
    }
    /// Whether this host can hand an upload's MIME type to its model at all,
    /// independently of the selected model's input modalities.
    fn accepts_upload(&self, _mime: &str) -> bool {
        true
    }
    /// Whether a send of `prompt` with images of `images` (each image's MIME type and size
    /// in bytes) is too large for this host to take as one delivery: `Some((bytes,
    /// limit))`, what it would take and the most the host takes, and send admission
    /// refuses it `too_large`. A host with no such bound takes any size.
    fn delivery_too_large(&self, _prompt: &str, _images: &[(&str, u64)]) -> Option<(u64, u64)> {
        None
    }
    /// Replace inline media with contract markers for readers that did not request
    /// bytes. None leaves the shared legacy formatter in charge.
    fn inline_media(&self, _message: &Value) -> Option<Value> {
        None
    }
    async fn model_input(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        Ok(cortexkit_role_llm_runner::read::HeadInput::new("unknown"))
    }
    /// The run limits this host enforces. None by default.
    fn run_limit_support(&self) -> RunLimitSupport {
        RunLimitSupport::default()
    }

    /// Whether this host's installed program can ask a model for persistent reasoning
    /// (llm-runner 9.3.7).
    async fn sends_persistent_reasoning(&self) -> bool {
        false
    }

    fn session_run_limit_support(
        &self,
        _reference: &str,
        _launch: Option<&Launch>,
    ) -> RunLimitSupport {
        self.run_limit_support()
    }
    /// The newest prompt this host refused before its first model step: the user
    /// message it was given as, and the error the host reported. None by default.
    async fn refused_prompt(&self, _key: &str, _session: &SessionId) -> Option<(String, Value)> {
        None
    }
    /// The error the host recorded when it refused a prompt it was handed without ever
    /// storing it, once the prompt is withdrawn so it can't run later: `message` is the id
    /// the prompt was posted under, and `since` when it was handed over. None when the
    /// prompt was stored, may still be, or the host can't tell. A run whose prompt this
    /// answers for never starts, so it ends with the error.
    async fn refused_delivery(
        &self,
        _key: &str,
        _session: &SessionId,
        _message: &str,
        _since_ms: u64,
    ) -> Option<Value> {
        None
    }
    /// How the host's own turn ended for a prompt handed over as `delivery` (whose text is
    /// `text`) with no known landing. Claude Code reports commands it ran without asking
    /// the model, or a failure if the ended turn's journal cannot be read. A journal
    /// failure says nothing about whether the model received the prompt.
    /// `None` while the prompt waits or its turn runs, once a request is known to have
    /// carried it, or if the host has no ending to report.
    async fn ended_unsent(
        &self,
        _key: &str,
        _session: &SessionId,
        _delivery: &DeliveryId,
        _text: &str,
    ) -> Option<TurnEnding> {
        None
    }
    /// A locally recorded terminal refusal for this delivery, with proof that its prompt never landed
    /// and cannot still run. The runner settles the delivery and keeps the supplied
    /// run error. A turn ending without that proof is reported via [`Host::ended_unsent`].
    fn refused_unsent(
        &self,
        _key: &str,
        _session: &SessionId,
        _delivery: &DeliveryId,
    ) -> Option<cortexkit_role_llm_runner::run::RunError> {
        None
    }
    /// Make sure a prompt handed over as `message` and never stored can't run later. A host
    /// that holds handed prompts until it runs them (OpenCode 2 parks them in the session's
    /// inbox) withdraws it here. `Ok` once nothing of it is left to run; an error when the
    /// host couldn't be asked, so it may still run. A host that holds nothing it hasn't
    /// stored has nothing to withdraw.
    async fn withdraw_unstored(
        &self,
        _key: &str,
        _session: &SessionId,
        _message: &str,
    ) -> Result<(), crate::Error> {
        Ok(())
    }
    /// Whether the host shows that it holds a prompt handed over as `message` (delivery
    /// `delivery`) and not yet stored, to run later (OpenCode 2 parks such prompts in the
    /// session's inbox; Pi keeps a steer its turn didn't take). Read without changing
    /// anything. `Ok(false)` from a host that holds no such prompts; an error when the
    /// host couldn't be asked.
    async fn holds_unstored(
        &self,
        _key: &str,
        _session: &SessionId,
        _delivery: &str,
        _message: &str,
    ) -> Result<bool, crate::Error> {
        Ok(false)
    }
    /// Whether this host can run a model of `provider`. A host that can't would refuse
    /// the prompt only after the send was admitted, so admission asks first.
    fn serves_provider(&self, _provider: &str) -> bool {
        true
    }
    /// Whether the deployment explicitly configures a default model for this host.
    fn has_configured_model(&self) -> bool {
        false
    }

    /// The launch default, when known before opening a native session.
    fn configured_model(&self) -> Option<OpenModel> {
        None
    }
    /// The wire API this host would drive `model` with for a session in `directory`, or
    /// `None` when it can't select or serve that model there. Read without changing any
    /// session: a selected model is checked against it before it is accepted. Only a host
    /// whose harness declares `head_selection` is asked; others select no model.
    /// [`ModelsUnknown`] when the host can't say yet, because what it learns its models
    /// from isn't up at the moment.
    async fn model_route(
        &self,
        _model: &OpenModel,
        _directory: &str,
    ) -> Result<Option<String>, ModelsUnknown> {
        Ok(None)
    }
    /// Like `model_route`, but for the newly launched idle instance before it gets a prompt.
    async fn launched_model_route(
        &self,
        _key: &str,
        _launched: &Launched,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<String>, ModelsUnknown> {
        self.model_route(model, directory).await
    }
    /// Whether this host can run `model` in `variant`, for a model [`Host::model_route`]
    /// can select: asked before a selection naming a variant is accepted, which is refused
    /// otherwise. Every variant by default.
    fn selects_variant(&self, _model: &OpenModel, _variant: &str) -> bool {
        true
    }
    /// Why no turn could run on `model` now. Asked at every message, before anything of it is
    /// stored, and again when its turn starts; the message is then refused, or ends undelivered.
    ///
    /// [`ModelUnavailable::NotSignedIn`] only when the credential vault answered just now and
    /// holds no active login that the host would use for the provider. `None` in every doubt,
    /// such as a vault that can't be asked: a wrong refusal stops a chat that works. An answer
    /// that waits for the vault takes at most two seconds.
    ///
    /// By default the host can't tell. Whether the list of models published for its harness
    /// ([`super::serves::State`]) lacks the model isn't the host's to answer.
    async fn model_unavailable(&self, _model: &OpenModel) -> Option<ModelUnavailable> {
        None
    }

    /// A stored sign-in wait needs a positive answer to release it, not just an absent refusal.
    async fn model_login(&self, model: &OpenModel) -> ModelLogin {
        self.model_unavailable(model)
            .await
            .map_or(ModelLogin::Available, ModelLogin::Unavailable)
    }
    /// Whether a running program of this host offers `model`, for a host whose published list
    /// can lag behind its programs or be read from another one. Such a model isn't unknown.
    fn offers_model(&self, _model: &OpenModel) -> bool {
        false
    }
    /// The model the host has in use for the session now, when it keeps one on the
    /// session and can say; `None` otherwise. Read without changing anything.
    async fn current_model(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Option<thalamus_harness::ledger::RunModel> {
        None
    }
    /// Why no program can run for this host, for a host that looks for its program on this
    /// computer; `None` from a host whose program is named by the deployment. `key` is the
    /// session the work is for, when it exists. The check answers `None` as well while that
    /// session's process runs, because it then needs no program.
    fn program_refusal<'a>(
        &'a self,
        _key: Option<&'a str>,
    ) -> Option<super::program_refusal::ProgramCheck<'a>> {
        None
    }
    /// Work that needs this host's program was admitted. A host that starts nothing until
    /// somebody asks for it may start from here on.
    fn program_needed(&self) {}
    /// Whether nothing of this host runs because nobody has asked for it yet, although there
    /// is a program.
    fn program_waits(&self) -> bool {
        false
    }
    /// Why this host's program couldn't be got ready the last time, as a sentence for the
    /// person, while that is so. It is tried again.
    fn setup_trouble(&self) -> Option<String> {
        None
    }
    /// Whether a stored chat can only be read through this host's running program, so that a
    /// read fails while [`Self::program_refusal`] has an answer.
    fn reads_through_program(&self) -> bool {
        false
    }
    /// Put the chat `native`, which was imported into this host's store, into `folder` before
    /// its first start: the person's project folder was renamed or moved since the import's
    /// source was written. `reference` is the runner's name for the chat. No turn of the chat
    /// has run here, and none runs now. `folder` is there, the old one may be gone. The runner
    /// asks without the session's lock and records the new folder afterwards.
    ///
    /// This has to be repeatable. A start that is cut off before the runner's record is
    /// written asks again, and a chat that is in `folder` already must stay as it is. A failure
    /// is answered as [`Self::launch`] answers one, and refuses the start.
    ///
    /// By default there is nothing to do: the host's store names no folder that a chat works in,
    /// or no chat can be imported to the host.
    async fn move_unstarted(
        &self,
        _reference: &str,
        _native: &NativeSessionId,
        _folder: &str,
    ) -> Result<(), Value> {
        Ok(())
    }
    /// Launch (or relaunch, with `launch.native_id`) the private host. A refusal is the
    /// manager's `{"ok":false,...}` reply.
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value>;
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError>;
    /// The turn ended at an account limit but the run will resume later. A host whose
    /// live process cannot continue that turn may stop the current process now.
    fn plan_paused(&self, _key: &str, _session: &SessionId) {}
    /// Ask an idle replacement host to continue the existing run, not to take a new send.
    /// `Ok(false)` means no replacement is ready; an error is a permanent refusal.
    async fn restart_turn(
        &self,
        _key: &str,
        _session: &SessionId,
        _trigger: &str,
        _original_delivery: Option<&str>,
    ) -> Result<bool, &'static str> {
        Err("restart_unsupported")
    }
    /// Keep tool admission fenced until the endpoint answers the replacement step.
    fn restart_waits_for_step(&self) -> bool {
        false
    }
    /// Runner hand-over, with a transient readiness refusal distinct from an adapter
    /// failure. The refusal is in memory only; it never becomes a receipt variant.
    async fn hand_over(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, HandoverError> {
        self.deliver(key, request)
            .await
            .map_err(HandoverError::Adapter)
    }
    /// In-memory evidence that only a transient host failure holds a due send. The
    /// runner stores the deadline, so losing this evidence on restart does not reset
    /// the wait; the first failed start attempt records the evidence again.
    fn unavailable_cause(&self, _key: &str, _session: &SessionId) -> Option<&'static str> {
        None
    }
    /// A run of session `key`, stored under `content`, has ended because it had no connection
    /// to its provider ([`super::connection::failed`]). For a host whose program keeps the
    /// network settings of its start: they may be out of date. Called once the end is stored,
    /// possibly under the session's lock, so it only notes the fact.
    fn connection_failed(
        &self,
        _key: &str,
        _content: Option<&super::store::harness_content::ContentLocator>,
    ) {
    }
    /// Why the program that serves the session under `content` can't start a turn now
    /// because of the model catalog's trust state, or why none could be launched for it.
    /// Asked under the session's lock on every observation, so it reads local state only.
    fn catalog_turn(
        &self,
        _key: &str,
        _content: Option<&super::store::harness_content::ContentLocator>,
    ) -> Option<super::catalog_trust::TrustRefusal> {
        None
    }
    /// Whether the saved catalog data a program launched now would get is no longer the
    /// trusted one, so it has to be read again first. Reads local state only.
    fn catalog_stale(&self) -> bool {
        false
    }
    /// Make sure that a program could be launched with trusted catalog data: ask Model
    /// Catalog what this computer can't tell, and read the catalog again when the saved
    /// data is stale. Called without the session's lock.
    async fn prepare_catalog(&self) -> Result<(), super::catalog_trust::TrustRefusal> {
        Ok(())
    }
    /// The catalog's trust period now, for work prepared now and used later.
    fn catalog_now(&self) -> Option<super::catalog_trust::Held> {
        None
    }
    /// Whether work built from `held` may still send. Called without the session's lock.
    async fn check_catalog(
        &self,
        _held: &super::catalog_trust::Held,
    ) -> Result<(), super::catalog_trust::TrustRefusal> {
        Ok(())
    }
    /// The trust period a run admitted now belongs to, on a host whose model requests the
    /// module checks one by one. A host whose program holds the catalog data itself is
    /// checked as a whole ([`Host::catalog_turn`]) and answers `None`.
    fn catalog_period(&self) -> Option<super::catalog_trust::Held> {
        None
    }
    /// The message and detail of a launch refused by the host. Read only to explain
    /// an undelivered run; it must not start or contact the host.
    fn launch_block(&self) -> Option<(String, Value)> {
        None
    }
    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError>;
    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError>;
    /// The process a held session belongs to, from its holder's existing record.
    /// Reading this fact must not contact, adopt or start a host.
    fn held_identity(
        &self,
        _content: Option<&super::store::harness_content::ContentLocator>,
    ) -> Option<thalamus_harness::process_identity::ProcessIdentity> {
        None
    }
    /// Read only this host's in-memory adoption result, without I/O or waiting for
    /// another session's recovery. Hosts without holders need no adoption.
    fn held_classification(&self, _key: &str) -> HeldClassification {
        HeldClassification::Attached
    }
    /// The time, in milliseconds since the Unix epoch, before which no process that still
    /// runs can have written a plugin report for this host. `None` while a process that an
    /// earlier module instance started may still run. Read from memory, without I/O.
    fn plugin_since_ms(&self, _key: &str) -> Option<u64> {
        None
    }
    /// Whether this host path can promise restart survival. Test or legacy RPC
    /// registrations may share the held-host API without an OS holder attachment.
    fn restart_survives(
        &self,
        content: Option<&super::store::harness_content::ContentLocator>,
    ) -> bool {
        self.holder_managed(content)
    }
    /// Interrupt through an already-attached transport for exactly `expected`.
    /// The default refuses rather than falling back to a path that could launch a host.
    async fn interrupt_held(
        &self,
        _key: &str,
        _session: &SessionId,
        _op_id: &str,
        _expected: &thalamus_harness::process_identity::ProcessIdentity,
    ) -> Result<(), InterruptError> {
        Err(InterruptError::TransportUnavailable)
    }
    /// One native message, without reading the session's message list.
    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError>;
    /// The rows of messages `mids` as [`Self::transcript`] lists them, by id, read for
    /// those messages alone; an id the transcript doesn't hold is left out. For a host whose
    /// [`Self::message`] serves a message in another form than the row its compaction maps
    /// (Claude Code serves the body a model request carried), so a compaction read that
    /// needs a few messages from before the session's window reads just their rows.
    /// `Unsupported` where [`Self::message`] serves the row itself.
    async fn transcript_rows(
        &self,
        _key: &str,
        _session: &SessionId,
        _mids: &[&str],
    ) -> Result<std::collections::HashMap<String, Value>, ReadError> {
        Err(ReadError::Unsupported)
    }
    /// The newest native messages, used only to recover an unfinished crash tail.
    async fn newest(&self, key: &str, session: &SessionId)
        -> Result<Vec<Box<RawValue>>, ReadError>;

    /// The newest message in an offline chat, as its intake would identify and digest it.
    /// An implementation must not start a chat, write its index, or fall back to reading
    /// its whole history when the tail isn't enough to identify the message.
    async fn stored_message_tail(
        &self,
        _reference: &str,
        _session: &super::SessionRecord,
    ) -> Result<Option<StoredMessageIdentity>, ReadError> {
        Err(ReadError::Unsupported)
    }
    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError>;
    /// The runner is about to record the session it launched as `key`, owned by `owner`
    /// (a head when `head`). `owner_session` is the session's name as its owner addresses
    /// it, the same name reads and events carry. A host may need that name to declare
    /// the session before its runner record exists; an error refuses the start. Hosts
    /// that do not declare sessions use the default no-op.
    fn session_recorded(
        &self,
        _key: &str,
        _session_ref: &str,
        _owner_session: &str,
        _session: &SessionId,
        _owner: &subc_protocol::Principal,
        _head: bool,
    ) -> Result<(), String> {
        Ok(())
    }
    /// Erase the session's private host history. True when it is gone.
    async fn delete(&self, key: &str, session: &SessionId) -> bool;
    /// Delete a recorded lifetime, even if its private host is parked and cannot
    /// supply the last generation's path.
    async fn delete_recorded(&self, key: &str, session: &SessionId, _launch: &Launch) -> bool {
        self.delete(key, session).await
    }

    /// Trim old native copies after a move's rebuilt chat has been verified and committed.
    async fn prune_return_copies(
        &self,
        _native: &str,
        _original_launch: Option<uuid::Uuid>,
    ) -> Result<(), String> {
        Ok(())
    }
    /// Publish that an idle session is due and query the host's reader without
    /// erasing anything. Until the reader permits retirement, history stays live.
    async fn retirement_reader_ready(
        &self,
        _runner: &super::Runner,
        _reference: &str,
        _key: &str,
        _session: &SessionId,
    ) -> Result<bool, crate::Error> {
        Ok(true)
    }
    /// Whether [`Self::retirement_reader_ready`] stops the process of the session `launch`
    /// for good while the runner still serves the session. The runner then records the
    /// session as parked first: it goes on reading as idle, and nothing takes the missing
    /// process for a lost one.
    fn parks_before_retirement(&self, _launch: &Launch) -> bool {
        false
    }
    /// The owner of the retired session `reference` adopts it again. True when this host
    /// starts such a session by itself, as it did the first time, without a start of the
    /// runner's: it is told to do so by this call, and the owner adopts it once it runs.
    fn adopts_retired(&self, _reference: &str) -> bool {
        false
    }
    /// Undo `launched`, a launch whose session the runner refused before recording it, so
    /// the refusal leaves no host session behind (llm-runner §9.5.1). A session the launch
    /// created is deleted. One it found is left as it was, since its history isn't the
    /// runner's to erase, and the next start of the same session finds it again.
    async fn abandon(&self, key: &str, launched: &Launched) {
        if launched.created && !self.delete(key, &launched.session.id).await {
            tracing::warn!(target: "runner", session = %launched.session.id.0,
                "a refused start's host session could not be deleted");
        }
    }
    /// Stop the private process and remove its inventory, retaining native history.
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error>;

    /// Whether a process launch is still the one serving this binding. A host
    /// that does not offer generation-fenced parking has no matching generation.
    fn serves_generation(&self, _key: &str, _session: &SessionId, _generation: &str) -> bool {
        false
    }

    /// Local check under a SessionGuard, without host I/O. A host must opt in
    /// before room-making can stop it, even if the durable session is idle.
    fn may_park_generation(&self, _key: &str, _session: &SessionId, _generation: &str) -> bool {
        false
    }

    /// As `stop`, but only for the named launch. `false` means it was superseded.
    async fn stop_generation(
        &self,
        _key: &str,
        _session: &SessionId,
        _generation: &str,
    ) -> Result<bool, crate::Error> {
        Ok(false)
    }
    /// Write the session's history, as the host itself keeps or exports it, into `file`, a
    /// staged owner-only file in the import folder (`session.export`). `content` is where
    /// the runner recorded the session's messages live, and `newest` the newest message
    /// the runner holds: an export that doesn't hold it is [`ExportError::Changed`]. The
    /// file comes back for the runner to finish; dropped, it is removed. A host that
    /// can't export refuses, so a host that never needs to (Claude Code) changes nothing.
    async fn export(
        &self,
        _key: &str,
        _session: &SessionId,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
        _newest: Option<&str>,
        _file: crate::runner::export::ExportFile,
    ) -> Result<(crate::runner::export::ExportFile, HostExport), ExportError> {
        Err(ExportError::Unsupported)
    }
    /// The context window and output limit the host resolved for `model`. `None` when
    /// the host knows no window for it.
    async fn model_limits(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn pi_session_launch_lease_follows_the_store_commit_exactly_once() {
        use super::{LaunchCommit, LaunchLease};
        use crate::runner::stand_in::{fixture, owner};
        use std::sync::{
            atomic::{AtomicUsize, Ordering::SeqCst},
            Arc,
        };

        #[derive(Debug)]
        struct Lease(Arc<(AtomicUsize, AtomicUsize)>);
        impl LaunchLease for Lease {
            fn committed(self: Box<Self>) {
                self.0 .0.fetch_add(1, SeqCst);
            }
        }
        impl Drop for Lease {
            fn drop(&mut self) {
                self.0 .1.fetch_add(1, SeqCst);
            }
        }

        let f = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        f.call(
            &binding,
            "session.send",
            serde_json::json!({"prompt":"one", "send_id":"first"}),
        )
        .await
        .unwrap();
        f.handover_finished(&reference).await;
        let mut record = f.runner.session(&reference).unwrap().unwrap();
        let counts = Arc::new((AtomicUsize::new(0), AtomicUsize::new(0)));
        record.launch_commit = LaunchCommit::new(Lease(counts.clone()));
        let cloned = record.clone();
        let failed = f.runner.store.write(&reference, |tx| {
            tx.put_session(&record, 1)?;
            assert_eq!(counts.0.load(SeqCst), 0);
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(failed.is_err());
        assert_eq!(counts.0.load(SeqCst), 0);
        assert!(!cloned.launch_commit.pending());
        assert_eq!(
            counts.1.load(SeqCst),
            1,
            "rollback retires the lease even while another clone lives"
        );
        record.launch_commit = LaunchCommit::new(Lease(counts.clone()));
        let cloned = record.clone();
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&record, 2))
            .unwrap();
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&cloned, 3))
            .unwrap();
        assert_eq!(counts.0.load(SeqCst), 1);
        assert_eq!(counts.1.load(SeqCst), 2);
        assert!(serde_json::to_value(record)
            .unwrap()
            .get("launch_commit")
            .is_none());
    }

    use super::Launch;
    use serde_json::json;

    #[test]
    fn relaunch_server_is_not_part_of_the_stored_launch() {
        let mut launch: Launch = serde_json::from_value(json!({
            "project_root": "/p",
            "open_id": "00000000-0000-0000-0000-000000000000"
        }))
        .unwrap();
        let bytes = serde_json::to_vec(&launch).unwrap();
        launch.server = Some("/data/opencode2-worker-server".into());
        assert_eq!(serde_json::to_vec(&launch).unwrap(), bytes);
        assert_eq!(
            serde_json::from_slice::<Launch>(&bytes).unwrap().server,
            None
        );
    }

    /// A stored launch from before host-text rules has version 0 (none), and one is stored
    /// only when set, so a launch without it is stored exactly as before. Builds from
    /// before the field ignore it when they read a stored launch that has it: their
    /// `Launch` doesn't refuse members it doesn't know.
    #[test]
    fn host_text_rules_are_stored_only_when_set() {
        let stored = json!({"session_ref": "s", "project_root": "/p",
            "open_id": "00000000-0000-0000-0000-000000000000"});
        let launch: Launch = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(launch.host_text_rules, None);
        let written = serde_json::to_value(&launch).unwrap();
        assert!(written.get("host_text_rules").is_none(), "{written}");
        let ruled = Launch {
            host_text_rules: Some(1),
            ..launch
        };
        let written = serde_json::to_value(&ruled).unwrap();
        assert_eq!(written["host_text_rules"], 1, "{written}");
        assert_eq!(serde_json::from_value::<Launch>(written).unwrap(), ruled);
    }
}
