//! Drives OMP deliveries and agent turns, but remains unregistered until bridge and history
//! qualification. An RPC acknowledgement means input was accepted, a prompt result means
//! that input finished, and session quiescence means all work is idle. None proves that text
//! was durably recorded: a landed receipt requires an exact row in the native session JSONL.
//! OMP-specific differences follow `.cortexkit/internal-docs/designs/harness-step3-omp.md`
//! §4.3–5; they must not weaken the separate Pi adapter.
use crate::{
    host::NativeSession,
    rpc::{
        client::{Events, RpcClient, RpcError},
        Command, Frame, PromptStatus, Reply, RestoredQueue, State, StreamingBehavior,
    },
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    future::Future,
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness::{contract::*, ledger::*};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{broadcast, Mutex as AsyncMutex, OwnedMutexGuard},
};

mod adapter;
mod delivery;
mod history;
#[cfg(test)]
mod tests;
mod turns;

pub const NOTICE_COMMAND: &str = "/thalamus-notice";
pub const NOTICE_CUSTOM_TYPE: &str = "thalamus-notice";
const CHECKPOINT: &str = "omp-v1";
const NATIVE_MAP: &str = "omp-native-v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CurrentnessError {
    Unavailable,
}
#[async_trait]
pub trait Currentness: Send + Sync {
    async fn still_current(
        &self,
        effect: &DeliveryId,
        session: &SessionId,
        class: DeliveryClass,
    ) -> Result<bool, CurrentnessError>;
}
pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}
/// Admission is the authenticated bridge handshake, not successful process startup (§4.3).
pub trait Admission: Send + Sync {
    fn admitted(&self, native: &NativeSessionId) -> bool;
}
struct Unadmitted;
impl Admission for Unadmitted {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        false
    }
}

pub struct OmpStdio {
    pub stdin: Box<dyn AsyncWrite + Send + Unpin>,
    pub stdout: Box<dyn AsyncRead + Send + Unpin>,
    pub exited: Pin<Box<dyn Future<Output = ExitReason> + Send>>,
}
#[derive(Debug, Clone, Copy)]
pub enum LaunchError {
    HostBusy,
    HostGone,
    SessionGone,
    Unavailable,
}
#[async_trait]
pub trait Launcher: Send + Sync {
    /// None creates a session. Resume must reopen exactly this recorded file or refuse;
    /// OMP generates ids and has no Pi `--session-id` flag (design §2.2 / §4.3).
    async fn launch(
        &self,
        host: &HostHandle,
        resume: Option<&NativeSession>,
    ) -> Result<OmpStdio, LaunchError>;
}
#[derive(Clone)]
pub struct RunnerOptions {
    pub admission: Arc<dyn Admission>,
    pub rpc_timeout: Duration,
    pub currentness_timeout: Duration,
    pub maintenance_interval: Option<Duration>,
    pub transcript_page_entries: usize,
}
impl Default for RunnerOptions {
    fn default() -> Self {
        Self {
            admission: Arc::new(Unadmitted),
            rpc_timeout: Duration::from_secs(5),
            currentness_timeout: Duration::from_secs(1),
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
        write!(f, "OMP runner: {self:?}")
    }
}
impl std::error::Error for RunnerError {}

#[derive(Clone, Serialize, Deserialize)]
struct Anchor {
    leaf: Option<String>,
    rpc_id: String,
    result: Option<PromptStatus>,
    ambiguous: bool,
}
#[derive(Clone, Serialize, Deserialize)]
struct Checkpoint {
    handle: SessionHandle,
    native: NativeSession,
    sequence: u64,
    epoch: u64,
    turn_open: bool,
    busy: bool,
    settle: bool,
    no_run_settle: bool,
    interrupt: bool,
    last_stop: Option<String>,
    status: Option<PromptStatus>,
    cursor: Option<String>,
    anchors: BTreeMap<DeliveryId, Anchor>,
    /// Keep object-shaped native withdrawal evidence, including truncation/image flags.
    restored: Vec<RestoredQueue>,
}
struct Session {
    checkpoint: Checkpoint,
    rpc: RpcClient,
    events: broadcast::Sender<Result<AdapterEvent, EventsError>>,
    gone: bool,
    closed: bool,
}
struct Inner {
    ledger: Arc<Mutex<Ledger>>,
    currentness: Arc<dyn Currentness>,
    clock: Arc<dyn Clock>,
    launcher: Arc<dyn Launcher>,
    options: RunnerOptions,
    facts: HostFacts,
    sessions: Mutex<BTreeMap<SessionId, Arc<AsyncMutex<Session>>>>,
    /// Serializes opening/resuming so two children cannot attach to one native session.
    opening: AsyncMutex<()>,
}
#[derive(Clone)]
pub struct Runner {
    inner: Arc<Inner>,
}
fn native_key(host: &HostHandle, id: &NativeSessionId) -> SessionId {
    SessionId(format!(
        "omp-native:{}:{}:{}",
        host.id.0.len(),
        host.id.0,
        id.0
    ))
}
impl Runner {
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
                facts,
                options,
                sessions: Mutex::new(BTreeMap::new()),
                opening: AsyncMutex::new(()),
            }),
        }
    }
    fn ledger(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.inner.ledger.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn record(&self, id: &DeliveryId) -> Result<Receipt, RunnerError> {
        self.ledger()
            .record(id)?
            .ok_or(RunnerError::InvalidResponse)
    }
    fn receipts(&self, state: &Session) -> Result<Vec<Receipt>, RunnerError> {
        Ok(self
            .ledger()
            .session_receipts(&state.checkpoint.handle.id)?)
    }
    fn transition(&self, id: &DeliveryId, to: ReceiptState) -> Result<Receipt, RunnerError> {
        Ok(self.ledger().transition(id, to, self.inner.clock.now())?)
    }
    fn save(&self, state: &Session) -> Result<(), RunnerError> {
        Ok(self.ledger().save_adapter_checkpoint(
            CHECKPOINT,
            &state.checkpoint.handle.id,
            &state.checkpoint,
        )?)
    }
    async fn locked(
        &self,
        handle: &SessionHandle,
    ) -> Result<OwnedMutexGuard<Session>, RunnerError> {
        let session = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&handle.id)
            .cloned()
            .ok_or(RunnerError::NotAdmitted)?;
        let state = session.lock_owned().await;
        if handle.host.harness != HarnessIdentity::Omp
            || state.checkpoint.handle != *handle
            || state.closed
        {
            return Err(RunnerError::NotAdmitted);
        }
        Ok(state)
    }
    fn emit(&self, state: &mut Session, kind: AdapterEventKind) -> Result<(), RunnerError> {
        state.checkpoint.sequence += 1;
        self.save(state)?;
        let _ = state.events.send(Ok(AdapterEvent {
            session: state.checkpoint.handle.id.clone(),
            sequence: state.checkpoint.sequence,
            quality: Quality::Weak,
            source: FactSource::Protocol,
            kind,
        }));
        Ok(())
    }
    async fn call(&self, state: &Session, command: &Command) -> Result<Reply, RpcError> {
        state
            .rpc
            .call(
                &format!("control-{:032x}", rand::random::<u128>()),
                command,
                self.inner.options.rpc_timeout,
            )
            .await
    }
    fn valid_state(state: &Session, observed: &State) -> bool {
        observed.session_id == state.checkpoint.native.id
            && Path::new(&observed.session_file) == state.checkpoint.native.file
    }
    async fn attach(
        &self,
        host: &HostHandle,
        stdio: OmpStdio,
        saved: Option<Checkpoint>,
    ) -> Result<SessionHandle, RunnerError> {
        let (rpc, events) = RpcClient::spawn(stdio.stdout, stdio.stdin);
        let initialized = async {
            let Reply::State(observed) = rpc
                .call("open", &Command::GetState, self.inner.options.rpc_timeout)
                .await
                .map_err(|_| RunnerError::Transport)?
            else {
                return Err(RunnerError::InvalidResponse);
            };
            let native_id = NativeSessionId(observed.session_id.clone());
            if native_id.0.is_empty()
                || !Path::new(&observed.session_file).is_absolute()
                || !self.inner.options.admission.admitted(&native_id)
            {
                return Err(RunnerError::NotAdmitted);
            }
            let native = NativeSession {
                id: native_id.0.clone(),
                file: observed.session_file.clone().into(),
            };
            let checkpoint = match saved {
                Some(mut saved) if saved.native == native && saved.handle.host == *host => {
                    // A dead child's unconfirmed turn cannot become a successful turn on resume.
                    saved.turn_open = false;
                    saved.busy = !observed.quiescent();
                    saved.settle = false;
                    saved.no_run_settle = false;
                    saved
                }
                Some(_) => return Err(RunnerError::NotAdmitted),
                None => {
                    if self
                        .ledger()
                        .adapter_checkpoint::<SessionId>(NATIVE_MAP, &native_key(host, &native_id))?
                        .is_some()
                    {
                        return Err(RunnerError::NotAdmitted);
                    }
                    let handle = SessionHandle {
                        id: SessionId(format!("omp:{:032x}", rand::random::<u128>())),
                        host: host.clone(),
                        native_id,
                    };
                    let sequence = self.ledger().adapter_sequence_floor_for(&handle.id)?;
                    Checkpoint {
                        handle,
                        native,
                        sequence,
                        epoch: 0,
                        turn_open: false,
                        busy: !observed.quiescent(),
                        settle: false,
                        no_run_settle: false,
                        interrupt: false,
                        last_stop: None,
                        status: None,
                        cursor: None,
                        anchors: BTreeMap::new(),
                        restored: Vec::new(),
                    }
                }
            };
            Ok((checkpoint, observed))
        }
        .await;
        let (mut checkpoint, observed) = match initialized {
            Ok(v) => v,
            Err(e) => {
                rpc.shutdown().await;
                return Err(e);
            }
        };
        self.ledger()
            .prepare_adapter_session(&checkpoint.handle, &HarnessIdentity::Omp, None)?;
        checkpoint.sequence = checkpoint.sequence.max(
            self.ledger()
                .adapter_sequence_floor_for(&checkpoint.handle.id)?,
        );
        let handle = checkpoint.handle.clone();
        let (sender, _) = broadcast::channel(1024);
        let mut state = Session {
            checkpoint,
            rpc,
            events: sender,
            gone: false,
            closed: false,
        };
        // Persist OMP's exact generated id/file mapping before any possible delivery (§4.3).
        self.save(&state)?;
        self.ledger().save_adapter_checkpoint(
            NATIVE_MAP,
            &native_key(host, &handle.native_id),
            &handle.id,
        )?;
        self.check_outstanding(&mut state, observed.quiescent())
            .await?;
        self.advance_cursor(&mut state).await?;
        let session = Arc::new(AsyncMutex::new(state));
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(handle.id.clone(), session.clone());
        tokio::spawn(self.clone().pump(session, events, stdio.exited));
        if let Some(interval) = self.inner.options.maintenance_interval {
            let weak = Arc::downgrade(&self.inner);
            let handle = handle.clone();
            tokio::spawn(async move {
                let mut ticks = tokio::time::interval(interval.max(Duration::from_millis(10)));
                loop {
                    ticks.tick().await;
                    let Some(inner) = weak.upgrade() else { break };
                    if (Runner { inner }).tick(&handle).await.is_err() {
                        break;
                    }
                }
            });
        }
        Ok(handle)
    }
}
