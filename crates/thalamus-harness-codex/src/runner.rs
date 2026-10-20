//! Drives Codex 0.144.0 app-server threads for the harness module: one module session is
//! one Codex thread on one app-server process. Host behavior relied on here was measured
//! in `.cortexkit/internal-docs/investigations/harness-step3-codex.md` §1.2 and §7.1:
//!
//! - `turn/start` and `turn/steer` carry a `clientUserMessageId`, and Codex reports it back
//!   as `clientId` on the user-message item, live and in `thread/read`. The runner allocates
//!   that id once per delivery, saves it in the shared receipt ledger before the first
//!   write, and reuses it for every later attempt. Codex does not deduplicate on it, so the
//!   id is a correlation key, never permission to resend.
//! - `turn/steer` names the turn it expects to be active. A stale turn id is answered with a
//!   JSON-RPC error and the text never reaches the model, so the delivery is `not_sent`.
//! - Codex has no queue: a `turn/start` sent to a busy thread is folded into the running turn
//!   as steering. Queue deliveries therefore stay in the module (as `accepted` receipts)
//!   until the turn ends, and are rechecked for currentness at that moment.
//! - A correlated `turn/completed` with a terminal status is the strong turn-end signal.
//!
//! Receipts live only in the shared ledger; the runner's own per-session state (event
//! sequence, open turn, recorded interrupt intent) is an adapter checkpoint in that same
//! ledger. Every ledger call goes through `receipts.rs`.
//!
//! The runner is synchronous and caller-driven: events are processed while the caller
//! pumps a running turn (`pump`, `interrupt_session`). An event wait that reaches its
//! deadline leaves the process running and reports the session as lapsed, not gone.
use crate::protocol::{Event, Id, Method};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use thalamus_harness::{
    contract::*,
    ledger::*,
    liveness::{merge_liveness, LivenessFact, LivenessUpdate, ReportedLiveness},
};
use tokio::sync::broadcast;

mod adapter;
#[cfg(test)]
mod conformance;
mod delivery;
#[cfg(test)]
mod fake;
mod host_connection;
#[cfg(test)]
mod live_tests;
mod receipts;
#[cfg(test)]
mod tests;
mod turns;

pub use host_connection::{HostConnection, HostLauncher, ToolFronts};

/// How a request to the app-server failed, as far as delivery accounting is concerned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// Codex answered this request with a JSON-RPC error: it did not accept the input.
    Rejected { code: i64, message: String },
    /// Refused locally before any byte was written, for example by the protocol reader's
    /// active-turn check; the process is unchanged.
    Refused(String),
    /// Not written because the process can no longer be used.
    Unavailable(String),
    /// The request may have been written; whether Codex acted on it is unknown.
    Uncertain(String),
}
/// Why no event was returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventError {
    /// Nothing arrived before the deadline; the process is still running.
    Timeout,
    /// The process or its transport is gone.
    Gone(String),
}

/// One initialized app-server process, as the runner sees it.
pub trait Connection: Send {
    /// `thread/start` parameters equal to the model, provider, instructions, approval
    /// policy, sandbox and workspace this process was launched with; `Host` refuses others.
    fn thread_start_params(&self) -> Value;
    /// Where this process keeps its private state, for relaunching it on resume. The
    /// runner saves it in its ledger checkpoint and hands it back in `LaunchMode::Resume`.
    fn locator(&self) -> Option<String>;
    fn call(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError>;
    /// The next notification or reverse request.
    fn next_event(&mut self, timeout: Duration) -> Result<Event, EventError>;
    fn answer(&mut self, id: &Id, result: Value, timeout: Duration) -> Result<(), CallError>;
    fn alive(&self) -> bool;
    /// The shared identity check, when available, determines whether this process still belongs
    /// to this host.
    fn process_alive(&self) -> Option<bool> {
        None
    }
    /// Classify a failed host connection from process status and identity, never from its
    /// diagnostic text.
    fn exit_reason(&mut self) -> ExitReason {
        match self.process_alive() {
            Some(true) => ExitReason::TransportLost,
            Some(false) | None => ExitReason::Unknown,
        }
    }
    fn stop(&mut self);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchMode {
    /// A new process that will start a new thread.
    Start,
    /// A new process that will resume this existing thread, from the private state at
    /// `locator` (see `Connection::locator`).
    Resume {
        thread: NativeSessionId,
        locator: Option<String>,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchError {
    HostBusy,
    HostGone,
    SessionGone,
    /// This launcher cannot reach an existing thread from a new process.
    Unsupported,
    Unavailable,
}
pub trait Launcher: Send + Sync {
    fn launch(
        &self,
        host: &HostHandle,
        mode: &LaunchMode,
    ) -> Result<Box<dyn Connection>, LaunchError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CurrentnessError {
    Unavailable,
}
/// Whether the sender still authorizes a delivery, asked immediately before each handoff.
pub trait Currentness: Send + Sync {
    fn still_current(
        &self,
        effect_id: &DeliveryId,
        session: &SessionId,
        class: DeliveryClass,
    ) -> Result<bool, CurrentnessError>;
}
/// Milliseconds in the ledger's clock domain, used for hold deadlines.
pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}

#[derive(Debug, Clone)]
pub struct RunnerOptions {
    pub rpc_timeout: Duration,
    /// How long a running turn may go without any event before the host is treated as gone.
    pub turn_event_timeout: Duration,
}
impl Default for RunnerOptions {
    fn default() -> Self {
        Self {
            rpc_timeout: Duration::from_secs(20),
            turn_event_timeout: Duration::from_secs(300),
        }
    }
}

#[derive(Debug)]
pub enum RunnerError {
    Ledger(LedgerError),
    Launch(LaunchError),
    Transport,
    InvalidResponse,
    NotAdmitted,
    Gone,
    /// No event arrived within `turn_event_timeout`; the process is still running and the
    /// session's liveness is lapsed until an event arrives.
    Timeout,
}
impl From<LedgerError> for RunnerError {
    fn from(e: LedgerError) -> Self {
        Self::Ledger(e)
    }
}
impl std::fmt::Display for RunnerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Codex runner: {self:?}")
    }
}
impl std::error::Error for RunnerError {}

/// Durable per-session runner state, kept as an adapter checkpoint in the receipt ledger.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Checkpoint {
    handle: SessionHandle,
    /// Last adapter event sequence emitted for this session handle.
    sequence: u64,
    /// The turn seen starting and not yet seen ending.
    active_turn: Option<String>,
    /// The turn a `turn/interrupt` was recorded for before it was written. Only a terminal
    /// `interrupted` status for this turn counts as the interrupt winning.
    interrupting: Option<String>,
    /// Where the thread's process keeps its private state (`Connection::locator`).
    #[serde(default)]
    locator: Option<String>,
}

struct Session {
    checkpoint: Checkpoint,
    conn: Box<dyn Connection>,
    events: broadcast::Sender<Result<AdapterEvent, EventsError>>,
    /// The app-server process is gone; nothing more can be sent to or read from it.
    gone: bool,
    /// `close_session` ended this attachment; a later resume makes a new one.
    closed: bool,
    liveness: Option<LivenessFact>,
    liveness_sequence: u64,
}

struct Inner {
    ledger: Arc<Mutex<Ledger>>,
    currentness: Arc<dyn Currentness>,
    clock: Arc<dyn Clock>,
    launcher: Arc<dyn Launcher>,
    options: RunnerOptions,
    facts: HostFacts,
    sessions: Mutex<BTreeMap<SessionId, Arc<Mutex<Session>>>>,
}

#[derive(Clone)]
pub struct Runner {
    inner: Arc<Inner>,
}

/// Codex thread ids are UUIDs; this also keeps the `@` in the module session id unambiguous.
fn valid_native_id(id: &NativeSessionId) -> bool {
    !id.0.is_empty()
        && id
            .0
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn session_id(host: &HostHandle, native_id: &NativeSessionId) -> SessionId {
    SessionId(format!("codex:{}@{}", native_id.0, host.id.0))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Receipts stay transactional in SQLite; recovering the guard only contains another
    // session's panic.
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Runner {
    /// The caller supplies the tool and scope facts it verified for the hosts it launches;
    /// the runner fills in the capabilities it implements itself.
    pub fn new(
        ledger: Arc<Mutex<Ledger>>,
        currentness: Arc<dyn Currentness>,
        clock: Arc<dyn Clock>,
        launcher: Arc<dyn Launcher>,
        facts: HostFacts,
        options: RunnerOptions,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                ledger,
                currentness,
                clock,
                launcher,
                options,
                facts,
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    fn session(&self, handle: &SessionHandle) -> Result<Arc<Mutex<Session>>, RunnerError> {
        if handle.host.harness != HarnessIdentity::Codex {
            return Err(RunnerError::NotAdmitted);
        }
        lock(&self.inner.sessions)
            .get(&handle.id)
            .cloned()
            .ok_or(RunnerError::NotAdmitted)
    }

    /// Run `operation` with the session for `handle` locked, refusing a stale handle or a
    /// closed attachment.
    fn with_session<T>(
        &self,
        handle: &SessionHandle,
        operation: impl FnOnce(&mut Session) -> Result<T, RunnerError>,
    ) -> Result<T, RunnerError> {
        let session = self.session(handle)?;
        let mut state = lock(&session);
        if state.checkpoint.handle != *handle || state.closed {
            return Err(RunnerError::NotAdmitted);
        }
        operation(&mut state)
    }

    fn emit(&self, state: &mut Session, kind: AdapterEventKind) -> Result<(), RunnerError> {
        state.checkpoint.sequence += 1;
        self.save(state)?;
        let _ = state.events.send(Ok(AdapterEvent {
            session: state.checkpoint.handle.id.clone(),
            sequence: state.checkpoint.sequence,
            // Every event is read from Codex's own protocol pipe. Turn ends come from a
            // correlated `turn/completed` with a terminal status, measured as authoritative.
            quality: Quality::Strong,
            source: FactSource::Protocol,
            kind,
        }));
        Ok(())
    }

    fn report_liveness(&self, state: &mut Session, reported: ReportedLiveness) {
        state.liveness_sequence += 1;
        let (fact, _) = merge_liveness(
            state.liveness,
            LivenessUpdate::Report {
                state: reported,
                source: FactSource::Protocol,
                authority: Quality::Strong,
                sequence: state.liveness_sequence,
            },
        );
        state.liveness = fact;
    }

    fn window_elapsed(&self, state: &mut Session) {
        state.liveness_sequence += 1;
        let (fact, _) = merge_liveness(
            state.liveness,
            LivenessUpdate::WindowElapsed {
                sequence: state.liveness_sequence,
            },
        );
        state.liveness = fact;
    }

    /// `active` from a turn's start to its correlated terminal event, `idle` after,
    /// `lapsed` when a running turn sent nothing within `turn_event_timeout`, `gone` once
    /// the process has exited or been stopped.
    pub fn liveness(&self, handle: &SessionHandle) -> Result<Option<LivenessFact>, RunnerError> {
        let session = self.session(handle)?;
        let state = lock(&session);
        if state.checkpoint.handle != *handle {
            return Err(RunnerError::NotAdmitted);
        }
        Ok(state.liveness)
    }

    /// Process events until the turn running now ends; a turn that its end starts for held
    /// work is left for the next call. Returns at once when no turn is running: an idle
    /// thread sends nothing to wait for.
    pub fn pump(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        self.with_session(handle, |state| {
            let Some(turn) = state.checkpoint.active_turn.clone() else {
                return Ok(());
            };
            while !state.gone && state.checkpoint.active_turn.as_deref() == Some(turn.as_str()) {
                self.next(state)?;
            }
            if state.gone {
                return Err(RunnerError::Gone);
            }
            Ok(())
        })
    }

    /// Launch a process, start or resume its thread, and attach it as a session.
    fn attach(&self, host: &HostHandle, mode: LaunchMode) -> Result<SessionHandle, RunnerError> {
        if host.harness != HarnessIdentity::Codex {
            return Err(RunnerError::NotAdmitted);
        }
        // A resume knows its handle before launching: refuse a second live process for the
        // thread, and find where the first one kept its private state.
        let (mode, saved) = match mode {
            LaunchMode::Start => (LaunchMode::Start, None),
            LaunchMode::Resume { thread, .. } => {
                if !valid_native_id(&thread) {
                    return Err(RunnerError::NotAdmitted);
                }
                let handle = SessionHandle {
                    id: session_id(host, &thread),
                    host: host.clone(),
                    native_id: thread.clone(),
                };
                self.refuse_live_duplicate(&handle)?;
                let saved = self.load_checkpoint(&handle.id)?;
                if saved.as_ref().is_some_and(|saved| saved.handle != handle) {
                    return Err(RunnerError::NotAdmitted);
                }
                let locator = saved.as_ref().and_then(|saved| saved.locator.clone());
                (LaunchMode::Resume { thread, locator }, saved)
            }
        };
        let mut conn = self
            .inner
            .launcher
            .launch(host, &mode)
            .map_err(RunnerError::Launch)?;
        let timeout = self.inner.options.rpc_timeout;
        let reply = match &mode {
            LaunchMode::Start => {
                let params = conn.thread_start_params();
                conn.call(Method::ThreadStart, params, timeout)
            }
            LaunchMode::Resume { thread, .. } => {
                conn.call(Method::ThreadResume, json!({"threadId": thread.0}), timeout)
            }
        };
        let thread = match reply {
            Ok(reply) => reply["thread"]["id"].as_str().map(str::to_owned),
            Err(_) => {
                conn.stop();
                return Err(RunnerError::Transport);
            }
        };
        let native_id = match (thread, &mode) {
            (Some(thread), LaunchMode::Resume { thread: wanted, .. }) if thread == wanted.0 => {
                wanted.clone()
            }
            (Some(thread), LaunchMode::Start)
                if valid_native_id(&NativeSessionId(thread.clone())) =>
            {
                NativeSessionId(thread)
            }
            _ => {
                conn.stop();
                return Err(RunnerError::InvalidResponse);
            }
        };
        let handle = SessionHandle {
            id: session_id(host, &native_id),
            host: host.clone(),
            native_id,
        };
        if let Err(error) = self.refuse_live_duplicate(&handle) {
            conn.stop();
            return Err(error);
        }
        let sequence_floor = self.sequence_floor(&handle)?;
        let mut checkpoint = saved.unwrap_or(Checkpoint {
            handle: handle.clone(),
            sequence: sequence_floor,
            active_turn: None,
            interrupting: None,
            locator: None,
        });
        checkpoint.sequence = checkpoint.sequence.max(sequence_floor);
        checkpoint.locator = conn.locator();
        let (events, _) = broadcast::channel(1024);
        let session = Arc::new(Mutex::new(Session {
            checkpoint,
            conn,
            events,
            gone: false,
            closed: false,
            liveness: None,
            liveness_sequence: 0,
        }));
        lock(&self.inner.sessions).insert(handle.id.clone(), session.clone());
        let mut state = lock(&session);
        // A turn or interrupt left open belonged to a previous process, which is gone with
        // it. That interrupt is not proof of anything, so nothing is withdrawn for it.
        state.checkpoint.interrupting = None;
        if let Some(turn) = state.checkpoint.active_turn.take() {
            self.emit(
                &mut state,
                AdapterEventKind::TurnEnded {
                    turn_id: TurnId(turn),
                    outcome: TurnOutcome::Failed,
                },
            )?;
        }
        self.report_liveness(&mut state, ReportedLiveness::Idle);
        self.save(&state)?;
        // A new process cannot report on deliveries handed to an earlier one; only the
        // thread's history can settle them.
        self.settle_from_history(&mut state)?;
        self.drain(&mut state)?;
        Ok(handle)
    }

    /// Two live processes for one thread would both accept deliveries.
    fn refuse_live_duplicate(&self, handle: &SessionHandle) -> Result<(), RunnerError> {
        if let Ok(existing) = self.session(handle) {
            let existing = lock(&existing);
            if !existing.gone && !existing.closed {
                return Err(RunnerError::NotAdmitted);
            }
        }
        Ok(())
    }
}
