//! Per-agent chat history streams to Engram's `session-door`, for backup and moves.
//!
//! Every runner session that is an agent's head, and every other one whose starter asked for
//! a backup, streams its harness's own history into an Engram container of its own: OpenCode 2 as records (`record_put`, `record_remove`,
//! `blob`, `session_info`, `record_snapshot`), Pi and Claude Code as their session file's
//! bytes (`file_append`, `file_snapshot`), and Antigravity as the rows of the chat's own
//! database (`record_put`, `record_remove`, `blob`, `session_info`; [`journal`]). Replaying
//! a stream's frames in order rebuilds the harness data exactly. See [`frame`] for the stream format, [`door`] for
//! the Engram interface, and [`cursor`] for the durable read position.
//!
//! One background task produces every stream ([`producer`]). It never runs on a step or
//! turn path, never holds a session's lock across an Engram call, and reads harness data
//! with its own read-only handles. The module starts it once for all of them; it backs
//! off when Engram's door is unavailable.
pub(crate) mod backup;
pub mod bring_back;
pub mod cursor;
pub mod discard;
pub mod door;
pub mod fetched;
pub(crate) mod files;
pub mod frame;
pub mod hash;
pub mod journal;
pub mod kept_parts;
pub mod live;
pub mod producer;
pub mod records;
pub mod refusals;
pub mod restore;
mod runner_state;
pub(crate) use runner_state::check_journaled;
#[cfg(any(test, feature = "test-seams"))]
pub(crate) use runner_state::measure_runner_state_append;
pub mod sources;
#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
pub mod stand_in;
mod version;
pub(crate) mod writer;

#[cfg(test)]
mod tests;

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
    /// How long after comparing all of a record stream with the harness's rows a run's end
    /// compares only that run's.
    pub compare_all: std::time::Duration,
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
            compare_all: std::time::Duration::from_secs(24 * 60 * 60),
        }
    }
}

/// The legacy backup container: the first 16 bytes of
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

/// A producer writes exactly one container per head. The cursor and record index are
/// separate so switching modes never resumes another container at the wrong offset.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ContainerNaming {
    Legacy,
    SessionRef,
}

impl ContainerNaming {
    fn container(self, session_ref: &str) -> String {
        match self {
            Self::Legacy => container_ref(session_ref),
            Self::SessionRef => producer::move_container(session_ref),
        }
    }
}

/// Whether a runner session is an agent's head: owned by core under a scope core stamped
/// with an agent (`launch.agent`). Forks for side questions have no session record of their
/// own, and Magic Context's summarizer children and other helpers belong to their own module.
pub fn is_agent_head(record: &crate::runner::SessionRecord) -> bool {
    record.expired_at.is_none()
        && agent_head_identity(&record.owner.principal, record.launch.agent.as_deref())
}

/// Whether sessions on `harness` can be streamed, and so backed up, message by message:
/// whether [`sources::Source::of`] names a source for them. OpenCode 1, which no host runs
/// any more, has none.
pub(crate) fn streams_harness(harness: &str) -> bool {
    use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
    [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY].contains(&harness)
}

/// Whether a session on `harness` is streamed: an agent's `head` always, any other one if
/// its starter `asked` for a backup. A start's policy is accepted by the same answer.
pub(crate) fn streams(harness: &str, head: bool, asked: bool) -> bool {
    streams_harness(harness) && (head || asked)
}

/// Whether the messages of the session in `record` are backed up.
pub(crate) fn backs_up(record: &crate::runner::SessionRecord) -> bool {
    record.expired_at.is_none()
        && streams(
            &record.harness,
            is_agent_head(record),
            record.asks_for_backup(),
        )
}

/// Whether the session is streamed only because its starter asked for it. No agent stands
/// behind such a stream, so it ends with the session itself.
pub(crate) fn ends_with_its_session(record: &crate::runner::SessionRecord) -> bool {
    backs_up(record) && !is_agent_head(record)
}

/// The same coverage check for a candidate whose record has not been written yet.
pub(crate) fn agent_head_identity(owner: &subc_protocol::Principal, agent: Option<&str>) -> bool {
    crate::module_identity::is_prefrontal(owner) && agent.is_some_and(|agent| !agent.is_empty())
}

/// A change a host noticed in a session's harness data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    /// A newly finished message: the session has something to stream.
    Finished,
    /// The session's run ended: compare what it left with the stream.
    RunEnded,
    /// The host saw messages removed (an undo): compare record ids now.
    Removed,
}

type Inbox = Mutex<Vec<(String, Change)>>;
struct ProducerInbox {
    store: Weak<cortexkit_store::SqliteStore>,
    inbox: Weak<Inbox>,
    wake: Arc<tokio::sync::Notify>,
}
type Inboxes = Mutex<Vec<ProducerInbox>>;

/// A producer sees notes only from its own open store, even when other stores use the
/// same session references.
fn inboxes() -> &'static Inboxes {
    static INBOXES: OnceLock<Inboxes> = OnceLock::new();
    INBOXES.get_or_init(Default::default)
}

impl crate::runner::Runner {
    /// Queue a change for the backup producer of this runner's store, if one is running.
    pub fn note_agent_stream_change(&self, session_ref: &str, change: Change) {
        note(self.db(), session_ref, change);
    }
}

fn note(store: &cortexkit_store::SqliteStore, session_ref: &str, change: Change) {
    let mut inboxes = inboxes().lock().unwrap_or_else(|p| p.into_inner());
    inboxes.retain(|producer| producer.inbox.strong_count() > 0);
    for producer in inboxes.iter() {
        if producer.store.as_ptr() != std::ptr::from_ref(store) {
            continue;
        }
        if let Some(inbox) = producer.inbox.upgrade() {
            inbox
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((session_ref.to_owned(), change));
            producer.wake.notify_one();
        }
    }
}

#[cfg(feature = "test-seams")]
pub fn note_change_for_test(
    store: &cortexkit_store::SqliteStore,
    session_ref: &str,
    change: Change,
) {
    note(store, session_ref, change);
}

/// What a producer of `store` would hear from now on, oldest first.
#[cfg(feature = "test-seams")]
pub fn changes_for_test(
    store: &Arc<cortexkit_store::SqliteStore>,
) -> impl Fn() -> Vec<(String, Change)> {
    let (inbox, _) = subscribe(store);
    move || inbox.lock().unwrap_or_else(|p| p.into_inner()).clone()
}

fn subscribe(store: &Arc<cortexkit_store::SqliteStore>) -> (Arc<Inbox>, Arc<tokio::sync::Notify>) {
    let inbox: Arc<Inbox> = Arc::default();
    let wake = Arc::new(tokio::sync::Notify::new());
    inboxes()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push(ProducerInbox {
            store: Arc::downgrade(store),
            inbox: Arc::downgrade(&inbox),
            wake: wake.clone(),
        });
    (inbox, wake)
}

pub use producer::{start, Producer};
pub use restore::{RestoreRequest, Restorer};

/// The management operation that rebuilds missing harness data from the streams.
pub const RESTORE_OPERATION: &str = "agent_streams.restore";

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
            "the agent stream restorer is not running".into(),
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

pub fn admit_operator(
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
