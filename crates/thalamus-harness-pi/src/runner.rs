//! Drives Pi sessions: assigns each run a turn ID that advances after confirmed completion,
//! manages steer/queue/notice delivery and interruption, and reads transcript pages into the
//! receipt ledger. Pi has no idempotency key and emits `message_end` before some history rows
//! are stored, so the runner confirms delivery from history after a saved anchor, not from the
//! RPC acknowledgement; host behavior is documented in
//! `.cortexkit/internal-docs/investigations/harness-step3-pi.md` §2.3-§2.6 and §5, re-measured
//! for Pi 1.3.0 in `.cortexkit/internal-docs/investigations/harness-pi-1.3.0.md`.
//!
//!
//! One Pi RPC child serves one session. The runner owns it through the JSONL client in
//! `crate::rpc`, over whatever pipes the launcher hands it, and serializes every host
//! interaction for a session behind that session's lock: deliveries, the event pump,
//! interrupt, transcript reads and maintenance never interleave their RPC calls.
//!
//! Receipts live only in the shared ledger. Pi has no idempotency key, so a delivery is
//! confirmed by reading history from an anchor recorded before handoff, never by the RPC
//! acknowledgement, and an uncertain handoff is never re-sent.
use crate::rpc::{Command, Response, RpcClient, RpcError, StreamingBehavior};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness::{
    contract::*,
    ledger::*,
    liveness::{merge_liveness, LivenessFact, LivenessUpdate, ReportedLiveness},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{broadcast, Mutex as AsyncMutex, OwnedMutexGuard},
};

mod adapter;
mod delivery;
#[cfg(test)]
mod fake;
#[cfg(test)]
mod live_tests;
mod read_surface;
#[cfg(test)]
mod tests;
mod turns;

/// The extension command the bridge registers for notices. It carries only the delivery
/// id; the extension fetches the exact bytes from the module, so argument parsing in Pi
/// can never alter the text.
pub const NOTICE_COMMAND: &str = "/thalamus-notice";
/// The `customType` of the `custom_message` entry a notice is stored as.
pub const NOTICE_CUSTOM_TYPE: &str = "thalamus-notice";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CurrentnessError {
    Unavailable,
}
#[async_trait]
pub trait Currentness: Send + Sync {
    async fn still_current(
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
/// Reports whether the module recorded bridge admission for this native session. The runner
/// waits for it when attaching and checks it again immediately before every handoff, so a
/// session whose fences are not loaded never receives text.
pub trait Admission: Send + Sync {
    fn admitted(&self, native_id: &NativeSessionId) -> bool;
}
struct Unadmitted;
impl Admission for Unadmitted {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        false
    }
}

/// A launched Pi RPC child as the runner sees it: its stdio and a future that resolves with
/// the process exit reason when it exits. The launcher retains the process identity, signal
/// handling, and stop sequence.
pub struct PiStdio {
    pub stdin: Box<dyn AsyncWrite + Send + Unpin>,
    pub stdout: Box<dyn AsyncRead + Send + Unpin>,
    pub exited: Pin<Box<dyn Future<Output = ExitReason> + Send>>,
    /// The process identity used to distinguish a broken RPC pipe from a dead child.
    pub process_identity: Option<thalamus_harness::process_identity::ProcessIdentity>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchMode {
    /// A new session with a module-chosen id.
    Create,
    /// Reopen an existing session file; the launcher refuses `SessionGone` when it is
    /// absent rather than letting Pi create an empty session under that id.
    Resume,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchError {
    HostBusy,
    HostGone,
    SessionGone,
    Unavailable,
}
#[async_trait]
pub trait Launcher: Send + Sync {
    async fn launch(
        &self,
        host: &HostHandle,
        native_id: &NativeSessionId,
        mode: LaunchMode,
    ) -> Result<PiStdio, LaunchError>;
}

#[derive(Clone)]
pub struct RunnerOptions {
    /// A durable module reservation, allocated before starting the host.
    pub session_id: Option<SessionId>,
    pub admission: Arc<dyn Admission>,
    /// Bounds the first `get_state` after launch and the wait for bridge admission.
    pub open_timeout: Duration,
    pub rpc_timeout: Duration,
    pub currentness_timeout: Duration,
    /// How long `get_state` may go unanswered while a turn or delivery is outstanding
    /// before liveness lapses.
    pub liveness_window: Duration,
    pub maintenance_interval: Option<Duration>,
    /// Session entries examined per transcript page.
    pub transcript_page_entries: usize,
}
impl Default for RunnerOptions {
    fn default() -> Self {
        Self {
            session_id: None,
            admission: Arc::new(Unadmitted),
            open_timeout: Duration::from_secs(30),
            rpc_timeout: Duration::from_secs(5),
            currentness_timeout: Duration::from_secs(1),
            liveness_window: Duration::from_secs(5),
            maintenance_interval: Some(Duration::from_millis(250)),
            transcript_page_entries: 200,
        }
    }
}

#[derive(Debug)]
pub enum RunnerError {
    Ledger(LedgerError),
    Transport,
    InvalidResponse,
    NotAdmitted,
    Gone,
}
impl From<LedgerError> for RunnerError {
    fn from(e: LedgerError) -> Self {
        Self::Ledger(e)
    }
}
impl std::fmt::Display for RunnerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Pi runner: {self:?}")
    }
}
impl std::error::Error for RunnerError {}

/// What was recorded under the session lock right before a handoff: the session's leaf
/// entry (the landing check reads only entries after it) and Pi's answer to the prompt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Anchor {
    leaf: Option<String>,
    disposition: Option<String>,
}

/// Durable per-session runner state. It survives a module restart beside the ledger, so a
/// resumed session can still check landing from the anchors its deliveries were sent at.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Checkpoint {
    handle: SessionHandle,
    /// Last adapter event sequence emitted for this session handle.
    sequence: u64,
    /// Turns opened so far; the current turn id is derived from it.
    epoch: u64,
    turn_open: bool,
    #[serde(default)]
    turn_start_cursor: Option<String>,
    #[serde(default)]
    finished: Option<read_surface::Finished>,
    /// `stopReason` of the newest assistant `message_end` in the open turn.
    last_stop: Option<String>,
    /// An `agent_settled` seen but not yet confirmed idle by `get_state`, with its
    /// `aborted` flag.
    settle: Option<bool>,
    /// Newest entry already announced as `message_appended`.
    cursor: Option<String>,
    anchors: BTreeMap<DeliveryId, Anchor>,
    /// Deliveries `clear_queue` returned from Pi's queue during an interrupt: handed over,
    /// provably never landed. The ledger has no not-sent reason for this yet, so they stay
    /// `outcome_unknown` and this set is the retained evidence.
    withdrawn: BTreeSet<DeliveryId>,
}

struct Session {
    checkpoint: Checkpoint,
    rpc: RpcClient,
    events: broadcast::Sender<Result<AdapterEvent, EventsError>>,
    /// The child exited; nothing more can be read from or sent to it.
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
    sessions: Mutex<BTreeMap<SessionId, Arc<AsyncMutex<Session>>>>,
}

#[derive(Clone)]
pub struct Runner {
    inner: Arc<Inner>,
}

const CHECKPOINT_KEY: &str = "pi-v1";

/// Pi session ids are restricted to these characters (`--session-id`), which also keeps
/// the `@` separator in the module's session id unambiguous.
fn valid_native_id(id: &NativeSessionId) -> bool {
    !id.0.is_empty()
        && id
            .0
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn session_id(host: &HostHandle, native_id: &NativeSessionId) -> SessionId {
    SessionId(format!("pi:{}@{}", native_id.0, host.id.0))
}

impl Runner {
    /// The caller supplies the bridge, tool and scope facts it verified for the hosts it
    /// launches; the runner fills in the capabilities it implements itself.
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

    fn ledger(&self) -> std::sync::MutexGuard<'_, Ledger> {
        // Receipts stay transactional in SQLite; recovering the guard only contains another
        // session's panic.
        self.inner
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn session(&self, handle: &SessionHandle) -> Result<Arc<AsyncMutex<Session>>, RunnerError> {
        if handle.host.harness != HarnessIdentity::Pi {
            return Err(RunnerError::NotAdmitted);
        }
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&handle.id)
            .cloned()
            .ok_or(RunnerError::NotAdmitted)
    }

    /// Lock the session for `handle`, refusing a stale handle or a closed attachment.
    async fn locked(
        &self,
        handle: &SessionHandle,
    ) -> Result<OwnedMutexGuard<Session>, RunnerError> {
        let state = self.session(handle)?.lock_owned().await;
        if state.checkpoint.handle != *handle || state.closed {
            return Err(RunnerError::NotAdmitted);
        }
        Ok(state)
    }

    fn save(&self, state: &Session) -> Result<(), RunnerError> {
        self.ledger().save_adapter_checkpoint(
            CHECKPOINT_KEY,
            &state.checkpoint.handle.id,
            &state.checkpoint,
        )?;
        Ok(())
    }

    fn transition(&self, id: &DeliveryId, to: ReceiptState) -> Result<Receipt, RunnerError> {
        Ok(self.ledger().transition(id, to, self.inner.clock.now())?)
    }

    fn record(&self, id: &DeliveryId) -> Result<Receipt, RunnerError> {
        self.ledger()
            .record(id)?
            .ok_or(RunnerError::InvalidResponse)
    }

    fn receipts(&self, session: &SessionId) -> Result<Vec<Receipt>, RunnerError> {
        Ok(self.ledger().session_receipts(session)?)
    }

    fn emit(&self, state: &mut Session, kind: AdapterEventKind) -> Result<(), RunnerError> {
        state.checkpoint.sequence += 1;
        self.save(state)?;
        let _ = state.events.send(Ok(AdapterEvent {
            session: state.checkpoint.handle.id.clone(),
            sequence: state.checkpoint.sequence,
            // Every event is read from Pi's own protocol pipe. Turn-end quality stays weak until
            // the tests for prompts arriving during settle, and for work started after it, are
            // accepted as grounds to report it strong.
            quality: Quality::Weak,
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

    async fn call(&self, state: &Session, command: &Command) -> Result<Response, RpcError> {
        state
            .rpc
            .call(command, self.inner.options.rpc_timeout)
            .await
    }

    /// The module's view of the session's liveness: `active` from `agent_start` to a
    /// confirmed settle, `idle` after, `lapsed` when `get_state` went unanswered while
    /// work was outstanding, `gone` at child exit.
    pub async fn liveness(
        &self,
        handle: &SessionHandle,
    ) -> Result<Option<LivenessFact>, RunnerError> {
        let session = self.session(handle)?;
        let state = session.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(RunnerError::NotAdmitted);
        }
        Ok(state.liveness)
    }

    /// Deliveries an interrupt withdrew from Pi's queue (see `Checkpoint::withdrawn`).
    pub async fn withdrawn_by_interrupt(
        &self,
        handle: &SessionHandle,
    ) -> Result<Vec<DeliveryId>, RunnerError> {
        let session = self.session(handle)?;
        let state = session.lock().await;
        if state.checkpoint.handle != *handle {
            return Err(RunnerError::NotAdmitted);
        }
        Ok(state.checkpoint.withdrawn.iter().cloned().collect())
    }

    /// Attach a launched Pi child to the session it serves. `native_id` must be the
    /// `--session-id` it was launched with; Pi's own `get_state` must agree.
    pub async fn attach(
        &self,
        host: &HostHandle,
        native_id: NativeSessionId,
        stdio: PiStdio,
    ) -> Result<SessionHandle, RunnerError> {
        if host.harness != HarnessIdentity::Pi || !valid_native_id(&native_id) {
            return Err(RunnerError::NotAdmitted);
        }
        let PiStdio {
            stdin,
            stdout,
            exited,
            process_identity,
        } = stdio;
        let (rpc, events) = RpcClient::spawn(stdout, stdin);
        let open = self.inner.options.open_timeout;
        let state = rpc
            .call(&Command::GetState, open)
            .await
            .map_err(|_| RunnerError::Transport)?;
        if !state.success || state.data["sessionId"] != native_id.0 {
            rpc.shutdown().await;
            return Err(RunnerError::InvalidResponse);
        }
        let streaming = state.data["isStreaming"] == true;
        let deadline = tokio::time::Instant::now() + open;
        while !self.inner.options.admission.admitted(&native_id) {
            if tokio::time::Instant::now() >= deadline {
                rpc.shutdown().await;
                return Err(RunnerError::NotAdmitted);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let leaf = rpc
            .call(&Command::GetEntries { since: None }, open)
            .await
            .map_err(|_| RunnerError::Transport)?;
        if !leaf.success {
            rpc.shutdown().await;
            return Err(RunnerError::InvalidResponse);
        }
        let leaf = leaf.data["leafId"].as_str().map(str::to_owned);
        let handle = SessionHandle {
            id: self
                .inner
                .options
                .session_id
                .clone()
                .unwrap_or_else(|| session_id(host, &native_id)),
            host: host.clone(),
            native_id,
        };
        if let Ok(existing) = self.session(&handle) {
            let existing = existing.lock().await;
            // Two live children for one session would both accept deliveries.
            if !existing.gone && !existing.closed {
                drop(existing);
                rpc.shutdown().await;
                return Err(RunnerError::NotAdmitted);
            }
        }
        self.ledger()
            .prepare_adapter_session(&handle, &HarnessIdentity::Pi, None)?;
        let saved = self
            .ledger()
            .adapter_checkpoint::<Checkpoint>(CHECKPOINT_KEY, &handle.id)?;
        let mut stale_turn = false;
        let checkpoint = match saved {
            Some(saved) if saved.handle != handle => {
                rpc.shutdown().await;
                return Err(RunnerError::NotAdmitted);
            }
            Some(mut saved) => {
                // A turn left open belonged to a previous child, which is gone with its run.
                stale_turn = saved.turn_open;
                saved.settle = None;
                saved.cursor = leaf;
                saved
            }
            None => Checkpoint {
                handle: handle.clone(),
                sequence: self.ledger().adapter_sequence_floor_for(&handle.id)?,
                epoch: 0,
                turn_open: false,
                turn_start_cursor: None,
                finished: None,
                last_stop: None,
                settle: None,
                cursor: leaf,
                anchors: BTreeMap::new(),
                withdrawn: BTreeSet::new(),
            },
        };
        let (sender, _) = broadcast::channel(1024);
        let session = Arc::new(AsyncMutex::new(Session {
            checkpoint,
            rpc,
            events: sender,
            gone: false,
            closed: false,
            liveness: None,
            liveness_sequence: 0,
        }));
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(handle.id.clone(), session.clone());
        let mut state = session.lock().await;
        if stale_turn {
            self.close_turn(&mut state, TurnOutcome::Failed)?;
        }
        if streaming {
            self.open_turn(&mut state)?;
            self.report_liveness(&mut state, ReportedLiveness::Active);
        } else {
            self.report_liveness(&mut state, ReportedLiveness::Idle);
        }
        self.save(&state)?;
        // The pump starts now but waits for this lock, so it sees every event after the
        // reconcile below, in order.
        tokio::spawn(
            self.clone()
                .pump(session.clone(), events, exited, process_identity),
        );
        // Resolve what a previous child or module left uncertain, from the recorded anchors.
        // A new child starts with an empty queue, so absence now is final.
        self.check_outstanding(&mut state, true).await?;
        self.drain(&mut state).await?;
        drop(state);
        self.start_maintenance(handle.clone());
        Ok(handle)
    }

    fn start_maintenance(&self, handle: SessionHandle) {
        let Some(interval) = self.inner.options.maintenance_interval else {
            return;
        };
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval.max(Duration::from_millis(10)));
            loop {
                ticks.tick().await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                if (Runner { inner }).tick(&handle).await.is_err() {
                    break;
                }
            }
        });
    }
}
