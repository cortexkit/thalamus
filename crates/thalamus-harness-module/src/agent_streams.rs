//! Per-agent chat history streams to Engram's `session-door`, for backup and moves.
//!
//! Every runner session that is an agent's head streams its harness's own history into an
//! Engram container of its own: OpenCode 2 as records (`record_put`, `record_remove`,
//! `blob`, `session_info`, `record_snapshot`), Pi and Claude Code as their session file's
//! bytes (`file_append`, `file_snapshot`). Replaying a stream's frames in order rebuilds
//! the harness data exactly. The design is `agent-streams.md`; the stream format is
//! [`frame`], Engram's door [`door`], and the durable cursor [`cursor`].
//!
//! One background task produces every stream ([`producer`]). It never runs on a step or
//! turn path, never holds a session's lock across an Engram call, and reads harness data
//! with its own read-only handles. It is off unless the configuration's `agent_streams`
//! section turns it on.
pub mod command;
pub(crate) mod cursor;
pub mod door;
pub(crate) mod files;
pub mod frame;
pub(crate) mod hash;
pub mod live;
pub(crate) mod producer;
pub(crate) mod records;
pub mod refusals;
pub mod restore;
#[cfg(test)]
pub(crate) mod round_trip;
pub(crate) mod server;
pub(crate) mod sources;
#[cfg(any(test, feature = "test-support"))]
pub mod stand_in;
pub(crate) mod writer;

#[cfg(test)]
mod tests;

use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, Weak};

const MIB: u64 = 1024 * 1024;

/// How fast the producer may run ahead of Engram's cloud copy. All of the module's pacing
/// is here, by name, so a change to Engram's upload plan is one edit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pacing {
    /// Once its first fill is covered, a session admits only while its durable end is at
    /// most this far past its `cloudOffset`.
    pub steady_window: u64,
    /// All covered sessions together stay within this much past their cloud offsets.
    pub steady_total: u64,
    /// During its first fill, a session admits up to this far past its `cloudOffset`, then
    /// calls `session.cover` once. Engram's direct fold stores a session's first copy once
    /// when at least 4 MiB waits and nothing was uploaded yet, so the window is large.
    pub first_fill_window: u64,
    /// All sessions in their first fill together stay within this much past their cloud
    /// offsets.
    pub first_fill_total: u64,
    /// Bytes one pass derives and admits for one session before the next session's turn.
    pub pass_budget: u64,
    /// How often a session over its window polls `session.offsets`.
    pub poll: std::time::Duration,
    /// The first retry delay after a Retry-class refusal, doubling up to `backoff_max`.
    pub backoff_start: std::time::Duration,
    pub backoff_max: std::time::Duration,
    /// How often the producer looks for new sessions and grown files when nothing wakes it.
    pub sweep: std::time::Duration,
    /// A record stream is rewritten as a `record_snapshot` once its bytes since its last
    /// snapshot pass this many times the session's current message bytes.
    pub snapshot_ratio: u64,
}

impl Default for Pacing {
    fn default() -> Self {
        Self {
            steady_window: 8 * MIB,
            steady_total: 256 * MIB,
            first_fill_window: 1024 * MIB,
            first_fill_total: 2048 * MIB,
            pass_budget: 8 * MIB,
            poll: std::time::Duration::from_secs(5),
            backoff_start: std::time::Duration::from_secs(1),
            backoff_max: std::time::Duration::from_secs(60),
            sweep: std::time::Duration::from_secs(30),
            snapshot_ratio: 2,
        }
    }
}

/// The `agent_streams` section of the module's configuration file. A missing file, a
/// missing section and `{}` all leave streaming off.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub enabled: bool,
}

/// The container a session's stream lives in: the first 16 bytes of
/// SHA-256(`"thalamus-agent-stream/v1\0"` + `session_ref`), as 32 lowercase hex digits.
/// A session reference names the module, harness and native session and no machine, so
/// one agent's container is the same on every machine; the label keeps it apart from the
/// OpenCode 1 head-backup streams.
pub fn container_ref(session_ref: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"thalamus-agent-stream/v1\0");
    hasher.update(session_ref.as_bytes());
    door::hex(&hasher.finalize()[..16])
}

/// The module id that marks a session's owner as an agent: core's heads.
const AGENT_OWNER: &str = "prefrontal-core";

/// Whether a runner session is an agent's head, the sessions this module streams: owned
/// by core under a scope core stamped with an agent (`launch.agent`). Forks for side
/// questions have no session record of their own, and Magic Context's summarizer
/// children and other helpers belong to their own module, so none is streamed.
pub(crate) fn is_agent_head(record: &crate::runner::SessionRecord) -> bool {
    matches!(&record.owner.principal, subc_protocol::Principal::Reserved { module_id } if module_id == AGENT_OWNER)
        && record
            .launch
            .agent
            .as_deref()
            .is_some_and(|agent| !agent.is_empty())
        && record.expired_at.is_none()
}

/// A change a host noticed in a session's harness data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    /// A newly finished message: the session has something to stream.
    Finished,
    /// The session's run ended: compare its record ids with the stream's.
    RunEnded,
    /// The host saw messages removed (an undo): compare record ids now.
    Removed,
}

type Inbox = Mutex<Vec<(String, Change)>>;
type Inboxes = Mutex<Vec<(Weak<Inbox>, Arc<tokio::sync::Notify>)>>;

/// Every running producer's inbox. Hosts call [`note`] without a handle to the producer;
/// a producer ignores sessions it doesn't stream.
fn inboxes() -> &'static Inboxes {
    static INBOXES: OnceLock<Inboxes> = OnceLock::new();
    INBOXES.get_or_init(Default::default)
}

/// Tell every running producer that `session_ref`'s harness data changed. Cheap and never
/// blocks: a turn path may call it.
pub fn note(session_ref: &str, change: Change) {
    let mut inboxes = inboxes().lock().unwrap_or_else(|p| p.into_inner());
    inboxes.retain(|(inbox, _)| inbox.strong_count() > 0);
    for (inbox, wake) in inboxes.iter() {
        if let Some(inbox) = inbox.upgrade() {
            inbox
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((session_ref.to_owned(), change));
            wake.notify_one();
        }
    }
}

pub(crate) fn subscribe() -> (Arc<Inbox>, Arc<tokio::sync::Notify>) {
    let inbox: Arc<Inbox> = Arc::default();
    let wake = Arc::new(tokio::sync::Notify::new());
    inboxes()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push((Arc::downgrade(&inbox), wake.clone()));
    (inbox, wake)
}

impl Config {
    /// Read the section from the module's configuration file, as the other sections are
    /// read ([`crate::config`]).
    pub fn read(root: &Path) -> Result<Self, crate::Error> {
        crate::config::section(root, "agent_streams")
    }
}

pub use producer::{start, Producer};
pub use restore::{RestoreRequest, Restorer};

/// The management operation that rebuilds missing harness data from the streams.
pub const RESTORE_OPERATION: &str = "agent_streams.restore";

/// What a start runs when the configuration turns agent streams on: the producer, and the
/// restore operation's service. Dropping it stops the producer.
pub struct Started {
    pub producer: Producer,
    pub restorer: Arc<Restorer>,
}

/// Apply the agent streams' cursor chain to `store`.
pub(crate) fn migrate(store: &Arc<cortexkit_store::SqliteStore>) -> Result<(), crate::Error> {
    cursor::Cursors::open(store.clone()).map(|_| ())
}

/// Whether the store's restore check found it restored or replaced since its last run, so
/// every stream cursor is checked against Engram before anything is admitted.
pub fn restore_reported(report: &thalamus_high_water::Report) -> bool {
    use thalamus_high_water::Case;
    report.scrubbed
        || matches!(
            report.case,
            Case::Replaced | Case::ReplacedAfterCrash | Case::SidecarLost | Case::PreFeatureStore
        )
}

/// Start agent streams for a module start when the configuration's `agent_streams`
/// section turns them on; `None` when it doesn't.
pub fn open(
    root: &Path,
    store: &Arc<cortexkit_store::SqliteStore>,
    door: Arc<dyn door::Transport>,
    runner: &Arc<crate::runner::Runner>,
    opencode2: Option<Arc<crate::opencode2::Opencode2Host>>,
    health: &Arc<crate::health::Health>,
    restored: bool,
) -> Result<Option<Started>, crate::Error> {
    if !Config::read(root)?.enabled {
        return Ok(None);
    }
    let claude_code_version = crate::claude_code::configured(root)?.map(|config| config.version);
    let restorer = Arc::new(Restorer::new(
        store.clone(),
        door.clone(),
        runner,
        opencode2.clone(),
    )?);
    let producer = start(
        store.clone(),
        door,
        runner,
        opencode2,
        claude_code_version,
        health,
        restored,
    )?;
    tracing::info!(target: "agent_streams", restored, "agent streams started");
    Ok(Some(Started { producer, restorer }))
}

/// Serve one `agent_streams.restore` request. Only the operator may call it: an unscoped
/// direct binding, the way `ck` reaches a module's management surface. Every module
/// principal is refused, agents' included.
pub async fn serve_restore(
    restorer: Option<&Restorer>,
    principal: Option<&subc_protocol::Principal>,
    scoped: bool,
    body: &[u8],
) -> Result<serde_json::Value, (&'static str, String)> {
    admit_operator(RESTORE_OPERATION, principal, scoped)?;
    let Some(restorer) = restorer else {
        return Err((
            "unavailable",
            "agent streams are off in this module's configuration".into(),
        ));
    };
    #[derive(serde::Deserialize)]
    struct Body {
        #[serde(default)]
        params: Option<serde_json::Value>,
    }
    let params = serde_json::from_slice::<Body>(body)
        .ok()
        .and_then(|body| body.params)
        .unwrap_or_else(|| serde_json::json!({}));
    let request: RestoreRequest = serde_json::from_value(params)
        .map_err(|error| ("invalid_request", format!("{RESTORE_OPERATION}: {error}")))?;
    restorer
        .run(request)
        .await
        .map_err(|error| ("unavailable", error.to_string()))
}

pub(crate) fn admit_operator(
    operation: &str,
    principal: Option<&subc_protocol::Principal>,
    scoped: bool,
) -> Result<(), (&'static str, String)> {
    if scoped || !matches!(principal, Some(subc_protocol::Principal::Direct)) {
        return Err((
            "caller_forbidden",
            format!("{operation} is the operator's: call it unscoped, as ck does"),
        ));
    }
    Ok(())
}

/// Whether a management request names the restore operation.
pub fn is_restore(body: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: Option<&'a str>,
    }
    serde_json::from_slice::<Method<'_>>(body)
        .ok()
        .and_then(|body| body.method)
        == Some(RESTORE_OPERATION)
}
