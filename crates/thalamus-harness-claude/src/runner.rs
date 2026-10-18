//! Serial session actor for Claude Code's stream-json pipe and the shared receipt ledger.
//! The actor is the session lock: writes, lifecycle changes and queue release share one mailbox.

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use serde_json::Value;
use thalamus_harness::{
    contract::{
        DeliveryClass, DeliveryId, DeliveryOrigin, ExitReason, LandedVia, MessageId,
        NativeSessionId, Quality, SessionId,
    },
    ledger::{
        DeliveryRequest, HostDeliveryMetadata, LandedEvidence, Ledger, NotSentReason, Receipt,
        ReceiptState, Timestamp,
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{broadcast, mpsc, oneshot, watch},
    task::JoinHandle,
};
use uuid::Uuid;

mod delivery;
mod events;
pub mod protocol_shim;
#[cfg(test)]
mod tests;
mod turn;

use protocol_shim::{ControlAsk, Inbound, Outbound, PermissionDecision, Priority};
use turn::Turns;
pub use turn::{Failure, Outcome};

#[derive(Clone, Debug, PartialEq, Eq)]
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
pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}
pub trait Admission: Send + Sync {
    fn admitted(&self, native_id: &NativeSessionId) -> bool;
}
pub struct DenyAdmission;
impl Admission for DenyAdmission {
    fn admitted(&self, _: &NativeSessionId) -> bool {
        false
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Landing {
    Landed { row: MessageId },
    Absent,
    Conflict,
}

/// The transcript reader must check exact bytes, including folded queued-command attachments.
pub trait LandingReader: Send + Sync {
    fn landing(&self, uuid: Uuid, text: &str) -> Landing;
}

/// A native agent identity; module wiring resolves this identity to the corresponding core scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentRef(pub String);
pub trait ToolUseOwners: Send + Sync {
    fn owner(&self, tool_use_id: &str) -> Option<AgentRef>;
}
#[derive(Clone, Default)]
pub struct Owners(Arc<RwLock<HashMap<String, AgentRef>>>);
impl ToolUseOwners for Owners {
    fn owner(&self, tool_use_id: &str) -> Option<AgentRef> {
        self.0
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(tool_use_id)
            .cloned()
    }
}
impl Owners {
    fn insert(&self, id: String, owner: AgentRef) {
        self.0
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, owner);
    }
}

#[derive(Clone, Debug)]
pub struct ConsentAsk {
    pub session: SessionId,
    pub tool_use_id: String,
    pub agent_id: Option<String>,
    pub tool_name: String,
    pub input: Value,
    pub title: Option<String>,
    pub description: Option<String>,
}
#[async_trait]
pub trait Consent: Send + Sync {
    async fn decide(&self, ask: ConsentAsk) -> PermissionDecision;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Liveness {
    Active,
    Idle,
    Lapsed,
    Gone,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    TurnStarted {
        epoch: u64,
    },
    TurnEnded {
        epoch: u64,
        outcome: Outcome,
    },
    DeliveryLanded {
        delivery_id: DeliveryId,
        row: MessageId,
    },
    InterruptAcknowledged {
        still_queued: Vec<Uuid>,
    },
    MessageAppended {
        raw: Value,
        parent_tool_use_id: Option<String>,
    },
    ToolStarted {
        tool_use_id: String,
        owner: AgentRef,
    },
    ToolEnded {
        tool_use_id: String,
    },
    CompactBoundary {
        uuid: Option<Uuid>,
    },
    HostExited {
        reason: ExitReason,
    },
}

#[derive(Clone, Debug)]
pub struct RunnerOptions {
    pub currentness_timeout: Duration,
    pub consent_timeout: Duration,
    pub maintenance_interval: Duration,
    pub ping_interval: Duration,
    pub liveness_timeout: Duration,
    pub compact_threshold: u64,
    pub head: AgentRef,
}
impl Default for RunnerOptions {
    fn default() -> Self {
        Self {
            currentness_timeout: Duration::from_secs(1),
            consent_timeout: Duration::from_secs(60),
            maintenance_interval: Duration::from_millis(50),
            ping_interval: Duration::from_secs(1),
            liveness_timeout: Duration::from_secs(5),
            compact_threshold: 150_000,
            head: AgentRef("head".into()),
        }
    }
}

pub struct Seams {
    pub ledger: Arc<Mutex<Ledger>>,
    pub currentness: Arc<dyn Currentness>,
    pub clock: Arc<dyn Clock>,
    pub admission: Arc<dyn Admission>,
    pub landing: Arc<dyn LandingReader>,
    pub consent: Arc<dyn Consent>,
}

#[derive(Debug)]
pub enum RunnerError {
    NotAdmitted,
    WrongSession,
    Gone,
    Ledger(String),
    Transport(String),
    ActorStopped,
}
impl fmt::Display for RunnerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for RunnerError {}

/// UUIDv5 is both the host's idempotency key and the transcript landing lookup key.
pub fn prompt_uuid(id: &DeliveryId) -> Uuid {
    const NAMESPACE: Uuid = Uuid::from_u128(0xc9a9d381_d34b_5a07_b801_c1a6e5944638);
    Uuid::new_v5(&NAMESPACE, id.0.as_bytes())
}

#[derive(Clone)]
pub struct Session {
    tx: mpsc::Sender<Command>,
    events: broadcast::Sender<Event>,
    live: watch::Receiver<Liveness>,
    owners: Owners,
}
impl Session {
    pub fn events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }
    pub fn liveness(&self) -> Liveness {
        *self.live.borrow()
    }
    pub fn owners(&self) -> Owners {
        self.owners.clone()
    }
    // Keep Weak until real-CLI tests cover a new write racing with its final result
    // and unsolicited background turns; either can postpone the observed turn boundary.
    pub fn turn_end_quality(&self) -> Quality {
        Quality::Weak
    }
    pub async fn deliver(&self, request: DeliveryRequest) -> Result<Receipt, RunnerError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Deliver(request, tx))
            .await
            .map_err(|_| RunnerError::ActorStopped)?;
        rx.await.map_err(|_| RunnerError::ActorStopped)?
    }
    pub async fn interrupt(&self) -> Result<(), RunnerError> {
        self.command(Command::Interrupt).await
    }
    pub async fn compact(&self) -> Result<(), RunnerError> {
        self.command(Command::Compact).await
    }
    pub async fn maintain(&self) -> Result<(), RunnerError> {
        self.command(Command::Maintain).await
    }
    /// Called by the process watcher; stdout EOF alone does not prove the process is dead.
    pub async fn host_exited(&self, reason: ExitReason) -> Result<(), RunnerError> {
        self.command(|reply| Command::HostExited(reason, reply))
            .await
    }
    async fn command(&self, build: impl FnOnce(Reply) -> Command) -> Result<(), RunnerError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(build(tx))
            .await
            .map_err(|_| RunnerError::ActorStopped)?;
        rx.await.map_err(|_| RunnerError::ActorStopped)?
    }
}
type Reply = oneshot::Sender<Result<(), RunnerError>>;
enum Command {
    Deliver(
        DeliveryRequest,
        oneshot::Sender<Result<Receipt, RunnerError>>,
    ),
    Interrupt(Reply),
    Compact(Reply),
    Maintain(Reply),
    HostExited(ExitReason, Reply),
    Permission {
        request_id: String,
        decision: PermissionDecision,
    },
}

pub struct Runner;
impl Runner {
    pub fn spawn<R, W>(
        session: SessionId,
        native_id: NativeSessionId,
        read: R,
        write: W,
        seams: Seams,
        options: RunnerOptions,
    ) -> Result<(Session, JoinHandle<Result<(), RunnerError>>), RunnerError>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        if !seams.admission.admitted(&native_id) {
            return Err(RunnerError::NotAdmitted);
        }
        let (tx, rx) = mpsc::channel(128);
        let (events, _) = broadcast::channel(256);
        let (live, live_rx) = watch::channel(Liveness::Idle);
        let owners = Owners::default();
        let handle = Session {
            tx: tx.clone(),
            events: events.clone(),
            live: live_rx,
            owners: owners.clone(),
        };
        let actor = Actor {
            session,
            native_id,
            seams,
            options,
            write,
            tx: tx.downgrade(),
            rx,
            events,
            live,
            owners,
            turns: Turns::default(),
            compact_pending: false,
            compact_uuid: None,
            gone: false,
            ping: None,
            last_ping: Timestamp(0),
            next_control: 0,
            interrupt_request: None,
            permissions: HashMap::new(),
            host_exit_emitted: false,
        };
        Ok((handle, tokio::spawn(actor.run(read))))
    }
}

struct Actor<W> {
    session: SessionId,
    native_id: NativeSessionId,
    seams: Seams,
    options: RunnerOptions,
    write: W,
    tx: mpsc::WeakSender<Command>,
    rx: mpsc::Receiver<Command>,
    events: broadcast::Sender<Event>,
    live: watch::Sender<Liveness>,
    owners: Owners,
    turns: Turns,
    compact_pending: bool,
    compact_uuid: Option<Uuid>,
    gone: bool,
    ping: Option<(String, Timestamp)>,
    last_ping: Timestamp,
    next_control: u64,
    interrupt_request: Option<String>,
    permissions: HashMap<String, JoinHandle<()>>,
    host_exit_emitted: bool,
}

impl<W: AsyncWrite + Unpin + Send + 'static> Actor<W> {
    async fn run<R: AsyncRead + Unpin>(mut self, read: R) -> Result<(), RunnerError> {
        let mut lines = BufReader::new(read).lines();
        let mut timer = tokio::time::interval(self.options.maintenance_interval);
        let mut readable = true;
        loop {
            let result = tokio::select! {
                line = lines.next_line(), if readable => match line {
                    Ok(Some(line)) if line.trim().is_empty() => Ok(()),
                    Ok(Some(line)) => match protocol_shim::decode_line(line.as_bytes()) {
                        Ok(frame) => self.inbound(frame).await,
                        Err(_) => { readable = false; self.exit(false, None) }
                    },
                    _ => { readable = false; self.exit(false, None) }
                },
                command = self.rx.recv() => match command {
                    Some(Command::Deliver(request, reply)) => { let _ = reply.send(self.deliver(request).await); Ok(()) },
                    Some(Command::Interrupt(reply)) => { let result = self.interrupt().await; let _ = reply.send(result); Ok(()) },
                    Some(Command::Compact(reply)) => { self.compact_pending = true; let result = self.drain().await; let _ = reply.send(result); Ok(()) },
                    Some(Command::Maintain(reply)) => { let result = self.maintain().await; let _ = reply.send(result); Ok(()) },
                    Some(Command::HostExited(reason, reply)) => { let result = self.exit(true, Some(reason)); let _ = reply.send(result); return Ok(()); },
                    Some(Command::Permission { request_id, decision }) => {
                        if self.permissions.remove(&request_id).is_some() && !self.gone {
                            self.send(Outbound::PermissionAnswer { request_id, decision }).await
                        } else { Ok(()) }
                    },
                    None => { self.exit(false, None)?; return Ok(()); },
                },
                _ = timer.tick() => self.maintain().await,
            };
            if let Err(error) = result {
                self.exit(false, None)?;
                return Err(error);
            }
        }
    }

    fn emit(&self, event: Event) {
        let _ = self.events.send(event);
    }
    fn live(&self, value: Liveness) {
        self.live.send_replace(value);
    }
    fn control_id(&mut self) -> String {
        self.next_control += 1;
        format!("runner-{}-{}", self.native_id.0, self.next_control)
    }
    async fn send(&mut self, msg: Outbound) -> Result<(), RunnerError> {
        if self.gone {
            return Err(RunnerError::Gone);
        }
        self.write
            .write_all(&protocol_shim::encode(&msg))
            .await
            .map_err(|e| RunnerError::Transport(e.to_string()))?;
        self.write
            .flush()
            .await
            .map_err(|e| RunnerError::Transport(e.to_string()))
    }
}

impl<W> Drop for Actor<W> {
    fn drop(&mut self) {
        for (_, task) in self.permissions.drain() {
            task.abort();
        }
    }
}
