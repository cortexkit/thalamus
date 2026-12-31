//! The module's side of Pi's RPC mode, for a Pi the module started itself: one JSON
//! record per line on Pi's stdin and stdout (Pi 1.5.0 `docs/rpc.md`).
//!
//! Pi's own events say whether it is running a turn: `agent_start` starts one, and
//! `agent_settled` means Pi will do nothing more by itself. `get_state` reads the same
//! thing (`isStreaming`) when the module doesn't know it yet. Commands stop a turn
//! (`clear_queue`, then `abort`, whose answer comes once Pi is idle) and choose the model
//! a run uses (`set_model`, `set_thinking_level`). Each command carries an id, and Pi's
//! answer repeats it, so answers are matched by id, never by order.
//!
//! Pi's stdout must always be read, since Pi waits for it to drain. Records are split on
//! LF only: U+2028 and U+2029 are valid inside JSON strings and Pi doesn't escape them.
//! Pi writes a record for every delta of a streamed reply and repeats the whole reply in
//! several more, so only the fields acted on are read from each record ([`Head`]), and
//! only answers and retry announcements are parsed whole. A record longer than
//! [`MAX_RECORD_BYTES`] is read but kept only in part: the records acted on are short,
//! but a stored message or an answer can be long, and the count of stored messages and
//! the settling of a call must not depend on its length, so the fields acted on are read
//! from the part kept. The one exception is the list of models, which has a longer limit
//! ([`thalamus_holder::rpc::MODEL_LIST_KEEP`]).

use crate::runner::host_retry::{RetryEvent, RetryScheduled, RetryTime};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{oneshot, watch};

/// Records longer than this are kept only in part (see the module comment).
pub const MAX_RECORD_BYTES: usize = thalamus_holder::rpc::RECORD_KEEP - 1;
/// How long Pi's answer with its models may be.
#[cfg(test)]
pub(crate) const MODEL_LIST_BYTES: usize = thalamus_holder::rpc::MODEL_LIST_KEEP - 1;

/// How much is kept of the record that begins with `start`: one byte less than the holder
/// keeps, so that a record cut there is a long one here.
fn record_limit(start: &[u8]) -> usize {
    thalamus_holder::rpc::record_keep(start) - 1
}

/// What an extension can ask that Pi waits on an answer for.
const QUESTIONS: [&str; 4] = ["select", "confirm", "input", "editor"];
/// How long an ordinary command may take to be written and answered.
pub const COMMAND_DEADLINE: Duration = Duration::from_secs(10);
const MODELS_PENDING: &str = "cortexkit:claustrum-auth:models-pending:v1";
const MODELS_READY: &str = "cortexkit:claustrum-auth:models-ready:v1";
/// Sent by the module's own extension when Pi learned other models from its online list
/// (pi-extension/thalamus/head/models.ts).
const MODELS_CHANGED: &str = "cortexkit:thalamus:models-changed:v1";
/// How long `abort` may take: Pi answers it only once the turn it stops has ended, which
/// includes ending a running tool.
pub const ABORT_DEADLINE: Duration = Duration::from_secs(60);
/// How long `prompt` and `steer` may take: Pi answers once its extensions' input hooks
/// have run, which may ask a module first.
pub const HANDOFF_DEADLINE: Duration = Duration::from_secs(30);

/// The module removes this subject before writing the command to Pi.
pub(super) const DELIVERY_SUBJECT: &str = "_thalamus_delivery";

/// Pi's thinking levels (`set_thinking_level`, Pi 1.5.0 `docs/rpc-commands.md`). A run's
/// model variant names one of them.
pub const THINKING_LEVELS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];

/// Pi's thinking level for a run's model variant, `None` when Pi has no such level. The lists
/// of models call thinking that is switched off `none`, and Pi calls it `off`.
pub fn thinking_level(variant: &str) -> Option<&'static str> {
    let named = if variant == "none" { "off" } else { variant };
    let mut levels = THINKING_LEVELS.iter().copied();
    levels.find(|level| *level == named)
}

/// The level Pi starts a model at when its settings name none (Pi 1.5.0
/// `core/defaults.js` `DEFAULT_THINKING_LEVEL`).
pub const PI_DEFAULT_THINKING_LEVEL: &str = "medium";

/// The thinking level Pi runs, as far as the module knows it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Level {
    /// Not known: Pi has just started, at whatever level its session last ran (Pi
    /// restores it), or the model was switched since, which keeps Pi's level.
    #[default]
    Unknown,
    /// The level a fresh session would start the model Pi runs at ([`PiRpc::reset_level`]).
    Default,
    /// This level, as Pi said it runs it once it was set.
    Set(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcError {
    /// The call was refused before a line was built, or its holder proved that none
    /// of the matching delivery's line reached Pi.
    NotWritten,
    /// Pi's stdin or stdout is closed: Pi is stopping or gone. The command may or may
    /// not have reached it.
    Closed,
    /// Pi didn't answer in time. It may still act on the command.
    Timeout,
    /// Pi answered `success: false`, with its own error text if supplied.
    Refused {
        command: Option<&'static str>,
        message: Option<String>,
    },
    /// Pi answered a delivery with `disposition: "handled"`; it did not take the input
    /// into a turn or queue it.
    InputHandled,
    /// Pi carried out the command, but its answer was too long to read in full.
    Unreadable,
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotWritten => f.write_str("nothing of the command was written to Pi"),
            Self::Closed => f.write_str("Pi's RPC pipe is closed"),
            Self::Timeout => f.write_str("Pi didn't answer in time"),
            Self::Refused { message, .. } => write!(
                f,
                "Pi refused the command: {}",
                message.as_deref().unwrap_or("no reason given")
            ),
            Self::InputHandled => {
                f.write_str("a Pi extension took the input without starting a turn")
            }
            Self::Unreadable => f.write_str("Pi's answer was too long to read"),
        }
    }
}

impl std::error::Error for RpcError {}

type Answer = oneshot::Sender<Result<Value, RpcError>>;

struct PendingAnswer<'a> {
    rpc: &'a PiRpc,
    id: String,
    answer: oneshot::Receiver<Result<Value, RpcError>>,
}

impl Drop for PendingAnswer<'_> {
    fn drop(&mut self) {
        self.rpc.take_answer(&self.id);
    }
}

#[derive(Default)]
struct Calls {
    next: u64,
    waiting: HashMap<String, Answer>,
    subjects: HashMap<String, String>,
    /// Pi's stdout ended: no answer will come.
    closed: bool,
}

/// What the module has read from Pi's own records.
#[derive(Default)]
struct Observed {
    /// Whether Pi is running a turn, once known.
    busy: Option<bool>,
    /// How many user and extension messages Pi has stored since it started. A message
    /// handed to Pi and then cleared from its queue never adds to this count.
    stored: u64,
    /// How many of Pi's turns ended aborted since it started, whoever aborted them.
    aborts: u64,
    /// The model Pi runs (`provider`, `id`), as `get_state` or the last `set_model`
    /// named it.
    model: Option<(String, String)>,
    /// Pi's last successful `set_model` reply describes just the selected model.
    selected_model: Value,
    level: Level,
    /// Pi's inventory, until its sign-in extension signals a registry change.
    models: Option<Arc<Vec<Value>>>,
    retry_generation: u64,
    retry: Option<RetryTurn>,
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum Activation {
    #[default]
    Unannounced,
    Pending,
    Ready,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ModelRevision {
    generation: u64,
    activation: Activation,
    /// Pi has said that it learned other models since it started.
    learned: bool,
    closed: bool,
}

impl ModelRevision {
    /// The revision Pi last announced a list for. A Pi without claustrum-auth never says that
    /// its list is complete, so there a change that Pi learned counts. If the plugin does
    /// start after that, its Pending notice comes before Pi's next answer and takes it back.
    pub(crate) fn ready_generation(self) -> Option<u64> {
        (self.activation == Activation::Ready
            || (self.learned && self.activation == Activation::Unannounced))
            .then_some(self.generation)
    }
}

/// A read of Pi's registry, tied to the revision it describes without retaining Pi.
pub(crate) struct ModelRoster {
    revision: watch::Receiver<ModelRevision>,
    generation: u64,
    models: Arc<Vec<Value>>,
}

impl ModelRoster {
    pub(crate) fn belongs_to(&self, rpc: &PiRpc) -> bool {
        self.revision.same_channel(&rpc.model_revision())
    }

    /// Run a short, synchronous operation before the roster can be invalidated.
    pub(crate) fn while_current<T>(&self, read: impl FnOnce(&[Value]) -> T) -> Option<T> {
        let revision = self.revision.borrow();
        (revision.generation == self.generation && revision.activation != Activation::Pending)
            .then(|| read(&self.models))
    }

    pub(crate) fn rows(&self) -> &[Value] {
        &self.models
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }
}

type Writer = Option<Box<dyn AsyncWrite + Send + Unpin>>;

/// An inventory caller may be cancelled during a write. Retire a cut pipe before
/// unlocking it so the next command can't be appended to an incomplete JSON line.
struct InventoryWrite<'a> {
    writer: tokio::sync::MutexGuard<'a, Writer>,
    partial: bool,
}

impl Drop for InventoryWrite<'_> {
    fn drop(&mut self) {
        if self.partial {
            self.writer.take();
        }
    }
}

enum RetryTurn {
    Running,
    Settled { aborted: bool, ingested: bool },
}

enum ModelInventory {
    CachedOnly,
    FetchOnMiss,
}

type Listener = Arc<dyn Fn() + Send + Sync>;
type RetryListener = Arc<dyn Fn(RetryEvent) + Send + Sync>;
type LearnedListener = Arc<dyn Fn() + Send + Sync>;

/// One Pi process's RPC pipe.
pub struct PiRpc {
    held: std::sync::OnceLock<Arc<thalamus_holder::attached::Attached>>,
    /// The head's name, for the log.
    name: String,
    /// What each command's id starts with. A held head's commands carry the generation of
    /// the module instance that sent them, so an answer to a displaced instance's command
    /// that reaches a newer one never settles one of its own.
    ids: String,
    writer: tokio::sync::Mutex<Writer>,
    calls: Mutex<Calls>,
    observed: Mutex<Observed>,
    model_revision: watch::Sender<ModelRevision>,
    model_refresh: tokio::sync::Mutex<()>,
    /// Called after each change of [`Self::busy`].
    listener: Mutex<Option<Listener>>,
    retry_listener: Mutex<Option<RetryListener>>,
    /// Called each time Pi said that it learned other models.
    learned_listener: Mutex<Option<LearnedListener>>,
    /// Every record Pi writes, for tests that follow Pi's events.
    #[cfg(test)]
    tap: Mutex<Option<std::sync::mpsc::Sender<Value>>>,
    /// How many records were parsed whole, for the test that only answers are.
    #[cfg(test)]
    parsed_whole: std::sync::atomic::AtomicUsize,
}

impl PiRpc {
    /// Start reading `stdout` on the current runtime. Dropping every handle, or
    /// [`Self::close`], closes `stdin`, which Pi takes as an orderly shutdown.
    pub fn spawn(
        name: impl Into<String>,
        stdout: impl AsyncRead + Send + Unpin + 'static,
        stdin: impl AsyncWrite + Send + Unpin + 'static,
    ) -> Arc<Self> {
        Self::spawn_with_ids(name, "thalamus", stdout, stdin)
    }

    /// As [`Self::spawn`], with each command's id starting with `ids`.
    pub fn spawn_with_ids(
        name: impl Into<String>,
        ids: impl Into<String>,
        stdout: impl AsyncRead + Send + Unpin + 'static,
        stdin: impl AsyncWrite + Send + Unpin + 'static,
    ) -> Arc<Self> {
        let rpc = Arc::new(Self {
            held: std::sync::OnceLock::new(),
            name: name.into(),
            ids: ids.into(),
            writer: tokio::sync::Mutex::new(Some(Box::new(stdin))),
            calls: Mutex::new(Calls::default()),
            observed: Mutex::new(Observed::default()),
            model_revision: watch::Sender::new(ModelRevision::default()),
            model_refresh: tokio::sync::Mutex::new(()),
            listener: Mutex::new(None),
            retry_listener: Mutex::new(None),
            learned_listener: Mutex::new(None),
            #[cfg(test)]
            tap: Mutex::new(None),
            #[cfg(test)]
            parsed_whole: Default::default(),
        });
        tokio::spawn(read(Arc::downgrade(&rpc), stdout));
        rpc
    }

    /// Whether Pi is running a turn: `None` until Pi has said, and again once its stdout
    /// has ended.
    pub fn busy(&self) -> Option<bool> {
        let observed = self.observed.lock().unwrap();
        observed.busy.map(|busy| {
            busy || matches!(
                observed.retry,
                Some(
                    RetryTurn::Running
                        | RetryTurn::Settled {
                            ingested: false,
                            ..
                        }
                )
            )
        })
    }

    /// Pi can settle before the runner takes in its final reply. A journal read
    /// that began after this signal can release the turn's last failed reply.
    pub(crate) fn settled_retry(&self) -> Option<u64> {
        let observed = self.observed.lock().unwrap();
        matches!(
            observed.retry,
            Some(RetryTurn::Settled {
                ingested: false,
                ..
            })
        )
        .then_some(observed.retry_generation)
    }

    pub(crate) fn ingested_retry(&self, generation: u64) -> bool {
        let mut observed = self.observed.lock().unwrap();
        if observed.retry_generation != generation {
            return false;
        }
        match observed.retry.as_mut() {
            Some(RetryTurn::Settled { ingested, .. }) if !*ingested => {
                *ingested = true;
                true
            }
            _ => false,
        }
    }

    /// Aborting during backoff can leave no aborted assistant entry in Pi's journal.
    pub(crate) fn retry_aborted(&self) -> bool {
        let observed = self.observed.lock().unwrap();
        observed.busy == Some(false)
            && matches!(
                observed.retry,
                Some(RetryTurn::Settled {
                    aborted: true,
                    ingested: true
                })
            )
    }

    pub(crate) fn held_classification(&self) -> crate::runner::host::HeldClassification {
        use crate::runner::host::HeldClassification;
        let calls = self.calls.lock().unwrap();
        if calls.closed {
            HeldClassification::Unknown
        } else if self.busy().is_some() {
            HeldClassification::Attached
        } else {
            HeldClassification::NotClassified
        }
    }

    /// How many user and extension messages Pi has stored since it started.
    pub fn stored(&self) -> u64 {
        self.observed.lock().unwrap().stored
    }

    /// How many of Pi's turns ended aborted since it started.
    pub fn aborts(&self) -> u64 {
        self.observed.lock().unwrap().aborts
    }

    /// The model Pi runs, when known: `(provider, id)`.
    pub fn model(&self) -> Option<(String, String)> {
        self.observed.lock().unwrap().model.clone()
    }

    /// The thinking level Pi runs, as far as the module knows it.
    pub fn level(&self) -> Level {
        self.observed.lock().unwrap().level.clone()
    }

    /// Call `listener` after each change of [`Self::busy`] and after each aborted turn,
    /// replacing any earlier one. It runs on the task reading Pi's stdout, so it must be
    /// quick.
    pub fn on_change(&self, listener: Listener) {
        *self.listener.lock().unwrap() = Some(listener);
    }

    pub(crate) fn on_retry(&self, listener: RetryListener) {
        *self.retry_listener.lock().unwrap() = Some(listener);
    }

    /// Call `listener` each time Pi says that it learned other models, replacing any earlier
    /// one. It runs on the task reading Pi's stdout, so it must be quick.
    pub(crate) fn on_learned(&self, listener: LearnedListener) {
        *self.learned_listener.lock().unwrap() = Some(listener);
    }

    #[cfg(test)]
    pub fn tap(&self, sender: std::sync::mpsc::Sender<Value>) {
        *self.tap.lock().unwrap() = Some(sender);
    }

    /// Close Pi's stdin: Pi's orderly shutdown. Later commands fail as [`RpcError::Closed`].
    pub async fn close(&self) {
        let writer = self.writer.lock().await.take();
        if let Some(mut writer) = writer {
            let _ = writer.shutdown().await;
        }
    }

    /// Pi's output pipe, or the connection that relays it from the holder, ended.
    pub(crate) fn is_closed(&self) -> bool {
        self.calls.lock().unwrap().closed
    }

    /// Send `command` (an object with its `type`) and wait for Pi's answer: its `data`
    /// on success, or [`RpcError::Refused`] with Pi's error.
    pub async fn call(&self, command: Value, deadline: Duration) -> Result<Value, RpcError> {
        self.call_with_subject(command, deadline, None).await
    }

    async fn call_with_subject(
        &self,
        command: Value,
        deadline: Duration,
        subject: Option<&str>,
    ) -> Result<Value, RpcError> {
        let kind = match command["type"].as_str() {
            Some("set_model") => Some("set_model"),
            Some("set_thinking_level") => Some("set_thinking_level"),
            Some("get_state") => Some("get_state"),
            _ => None,
        };
        let (line, mut pending) = self.start_call(command, subject)?;
        match tokio::time::timeout(deadline, self.write(&line)).await {
            Ok(result) => result?,
            Err(_) => {
                drop(pending);
                // A record cut off mid-write would corrupt the next one, so the pipe
                // can't be used again; closing it stops Pi, and its head starts again.
                tracing::warn!(target: "pi_hosted", head = %self.name, "a command to the hosted Pi head could not be written in time; its stdin is closed");
                self.close().await;
                return Err(RpcError::Timeout);
            }
        }
        match tokio::time::timeout(deadline, &mut pending.answer).await {
            Ok(Ok(Err(RpcError::Refused { message, .. }))) => Err(RpcError::Refused {
                command: kind,
                message,
            }),
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(RpcError::Closed),
            Err(_) => Err(RpcError::Timeout),
        }
    }

    fn start_call(
        &self,
        mut command: Value,
        subject: Option<&str>,
    ) -> Result<(Vec<u8>, PendingAnswer<'_>), RpcError> {
        let (id, answer) = {
            let mut calls = self.calls.lock().unwrap();
            if calls.closed {
                return Err(if subject.is_some() {
                    RpcError::NotWritten
                } else {
                    RpcError::Closed
                });
            }
            calls.next += 1;
            let id = format!("{}-{}", self.ids, calls.next);
            let (sender, answer) = oneshot::channel();
            calls.waiting.insert(id.clone(), sender);
            if let Some(subject) = subject {
                calls.subjects.insert(id.clone(), subject.to_owned());
            }
            (id, answer)
        };
        command["id"] = json!(id);
        if self.held.get().is_some() {
            if let Some(subject) = subject {
                command[DELIVERY_SUBJECT] = json!(subject);
            }
        }
        // serde_json escapes LF inside strings, so the only raw LF ends the record.
        let mut line = serde_json::to_vec(&command).expect("a command is JSON");
        line.push(b'\n');
        Ok((
            line,
            PendingAnswer {
                rpc: self,
                id,
                answer,
            },
        ))
    }

    /// Ask Pi for its state. The answer is read in order with Pi's events, so the run
    /// state it gives is never older than one already observed.
    pub async fn get_state(&self) -> Result<Value, RpcError> {
        self.call(json!({"type": "get_state"}), COMMAND_DEADLINE)
            .await
    }

    pub(crate) async fn replay_op(
        &self,
        key: &str,
    ) -> Result<Option<thalamus_holder::protocol::OpRecord>, RpcError> {
        match self.held.get() {
            Some(holder) => holder.op(key).await.map_err(|_| RpcError::Closed),
            None => Ok(None),
        }
    }

    pub(crate) fn has_holder(&self) -> bool {
        self.held.get().is_some()
    }

    /// Keep only the keyed write's outcome in the holder, not the command body.
    pub(crate) async fn replay_call(
        &self,
        key: &str,
        mut command: Value,
    ) -> Result<Value, RpcError> {
        use thalamus_holder::{client::Mutation, protocol::OpState};
        let Some(holder) = self.held.get() else {
            return self.call(command, HANDOFF_DEADLINE).await;
        };
        command["id"] = json!(key);
        let (sender, answer) = oneshot::channel();
        self.calls
            .lock()
            .unwrap()
            .waiting
            .insert(key.into(), sender);
        let result = holder
            .mutate(
                Mutation {
                    op_id: key.into(),
                    fingerprint: crate::pi_head::launch_hash(&command.to_string()),
                    conflict: Some("stdin".into()),
                    method: "LINE".into(),
                    path: String::new(),
                    body: Some(command),
                    once: false,
                    subject: None,
                },
                COMMAND_DEADLINE,
            )
            .await;
        let written = result.is_ok_and(|op| {
            op.state == OpState::Done
                && op
                    .result
                    .as_ref()
                    .is_some_and(|result| result["written"] == true)
        });
        let result = if written {
            match tokio::time::timeout(HANDOFF_DEADLINE, answer).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(RpcError::Closed),
                Err(_) => Err(RpcError::Timeout),
            }
        } else {
            Err(RpcError::Unreadable)
        };
        self.calls.lock().unwrap().waiting.remove(key);
        result
    }

    /// Give Pi a user message that starts a turn (`prompt`). Pi answers once its input
    /// handling accepted the message, so messages given one after another are stored in
    /// that order. Should Pi be running a turn after all, it keeps the message for when
    /// that turn ends (`followUp`), so the message still starts a turn of its own.
    /// A steer joins the current turn instead. The private subject travels only as far as
    /// the holder, which can prove a zero-byte write for this delivery, not another.
    pub async fn deliver(
        &self,
        delivery: &str,
        message: &str,
        images: &[Value],
        steer: bool,
    ) -> Result<(), RpcError> {
        Self::delivery_result(
            self.call_with_subject(
                Self::delivery_command(message, images, steer),
                HANDOFF_DEADLINE,
                Some(delivery),
            )
            .await,
        )
    }

    /// Delivery text cannot invoke an extension command. A successful `handled` reply
    /// therefore means an input hook consumed it before Pi could start or queue a turn.
    /// Do not apply this to non-delivery RPCs such as extension commands.
    pub(crate) fn delivery_result(result: Result<Value, RpcError>) -> Result<(), RpcError> {
        let data = result?;
        if data["disposition"] == "handled" {
            Err(RpcError::InputHandled)
        } else {
            Ok(())
        }
    }

    /// Replays use the same command shape as first handoffs. The holder hashes the
    /// whole command to recognize a retried write, so adding an empty image list
    /// would make an existing text-only replay look like a conflicting command.
    pub(crate) fn delivery_command(message: &str, images: &[Value], steer: bool) -> Value {
        let mut command = if steer {
            json!({"type": "steer", "message": message})
        } else {
            json!({"type": "prompt", "message": message, "streamingBehavior": "followUp"})
        };
        if !images.is_empty() {
            command["images"] = json!(images);
        }
        command
    }

    /// Run the extension command `line` (`/name args`) in Pi: a `prompt` naming the
    /// command runs its handler at once, even while a turn runs, and stores nothing. It
    /// carries no `streamingBehavior`, so a Pi whose extension lacks the command refuses
    /// it while it runs a turn rather than keep it as a message for later.
    pub(crate) async fn command(&self, line: &str) -> Result<(), RpcError> {
        self.call(json!({"type": "prompt", "message": line}), COMMAND_DEADLINE)
            .await
            .map(drop)
    }

    /// Only a new holder's zero-write marker, for the exact pending operation and
    /// delivery, proves non-delivery. Old holders and lost/partial writes prove nothing.
    #[cfg(any(unix, windows, test))]
    pub(crate) fn not_written(&self, op: &thalamus_holder::protocol::OpRecord) {
        use thalamus_holder::protocol::{code, OpState};
        if op.state != OpState::Done
            || !op.result.as_ref().is_some_and(|result| {
                result["error"] == code::NOT_SENT && result["not_forwarded"] == true
            })
        {
            return;
        }
        let mut calls = self.calls.lock().unwrap();
        if !op
            .subject
            .as_ref()
            .is_some_and(|subject| calls.subjects.get(&op.op_id) == Some(subject))
        {
            return;
        }
        calls.subjects.remove(&op.op_id);
        if let Some(answer) = calls.waiting.remove(&op.op_id) {
            let _ = answer.send(Err(RpcError::NotWritten));
        }
    }

    /// The command whose id is `op_id` was never handed to the holder, so it reached
    /// neither the holder nor Pi: its caller is answered that it wasn't written.
    #[cfg(any(unix, windows, test))]
    pub(crate) fn never_sent(&self, op_id: &str) {
        let mut calls = self.calls.lock().unwrap();
        calls.subjects.remove(op_id);
        if let Some(answer) = calls.waiting.remove(op_id) {
            let _ = answer.send(Err(RpcError::NotWritten));
        }
    }

    /// Stop Pi's turn: queued messages are removed first, so Pi doesn't run them once
    /// the turn stops, then the turn is aborted. Answers once Pi is idle, with what
    /// `cleared` returned: it is called once Pi has answered the clear and before the
    /// abort, so the caller can note what was handed to Pi by then, which is everything
    /// the clear can have removed.
    pub async fn stop_turn<T>(&self, cleared: impl FnOnce() -> T) -> Result<T, RpcError> {
        self.clear_queue().await?;
        let noted = cleared();
        self.call(json!({"type": "abort"}), ABORT_DEADLINE).await?;
        Ok(noted)
    }

    /// Remove every message waiting in Pi's queue. Answers the user texts Pi says it
    /// removed, or `None` when its answer was too long to read (it lists a long message).
    /// Pi queues an extension's own message too, but never lists it.
    pub async fn clear_queue(&self) -> Result<Option<Vec<String>>, RpcError> {
        match self
            .call(json!({"type": "clear_queue"}), COMMAND_DEADLINE)
            .await
        {
            Ok(data) => Ok(Some(
                [&data["steering"], &data["followUp"]]
                    .into_iter()
                    .filter_map(Value::as_array)
                    .flatten()
                    .filter_map(|text| text.as_str().map(str::to_owned))
                    .collect(),
            )),
            Err(RpcError::Unreadable) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Resolve a fleet provider before comparing it with Pi's current model or sending a
    /// model switch. Only an aliased provider needs to read Pi's inventory.
    pub(crate) async fn native_provider<'a>(&self, provider: &'a str, id: &str) -> &'a str {
        use crate::runner::pi_model;
        if !pi_model::has_native_alias(provider) {
            return provider;
        }
        if let Some(models) = &self.observed.lock().unwrap().models {
            return pi_model::native_provider(provider, id, Some(models), None);
        }
        let _ = self.available_models().await;
        let observed = self.observed.lock().unwrap();
        let current = observed
            .model
            .as_ref()
            .map(|(provider, id)| (provider.as_str(), id.as_str()));
        pi_model::native_provider(
            provider,
            id,
            observed.models.as_deref().map(Vec::as_slice),
            current,
        )
    }

    /// Switch Pi to a model using its native registry name. Pi applies the thinking level its settings give that
    /// model, and keeps the level it runs when they give none (Pi 1.5.0
    /// `AgentSession._getThinkingLevelForModelSwitch`), so the level is unknown after.
    pub async fn set_model(&self, provider: &str, id: &str) -> Result<(), RpcError> {
        let selected = self
            .call(
                json!({"type": "set_model", "provider": provider, "modelId": id}),
                COMMAND_DEADLINE,
            )
            .await?;
        let mut observed = self.observed.lock().unwrap();
        observed.model = Some((provider.to_owned(), id.to_owned()));
        observed.selected_model = selected;
        observed.level = Level::Unknown;
        Ok(())
    }

    /// Have Pi run `provider`/`id` at the level a fresh session would start it at: the
    /// level Pi's settings give the model, else Pi's own default, clamped to what the
    /// model supports. Pi has no command for that. `set_model` applies the settings'
    /// level but keeps the current one when they name none (Pi 1.5.0
    /// `AgentSession._getThinkingLevelForModelSwitch`), so the current level is first set
    /// to Pi's default and `set_model` then puts the settings' level over it. When
    /// `switch`, Pi first switches to the model, so the default is clamped to that model
    /// rather than to the one Pi ran before.
    pub async fn reset_level(
        &self,
        provider: &str,
        id: &str,
        switch: bool,
    ) -> Result<(), RpcError> {
        if switch {
            self.set_model(provider, id).await?;
        }
        self.call(
            json!({"type": "set_thinking_level", "level": PI_DEFAULT_THINKING_LEVEL}),
            COMMAND_DEADLINE,
        )
        .await?;
        self.set_model(provider, id).await?;
        self.observed.lock().unwrap().level = Level::Default;
        Ok(())
    }

    /// Set Pi's thinking level, one of [`THINKING_LEVELS`], and answer the level Pi then
    /// says it runs: Pi takes any level, and runs the nearest one the model supports
    /// (Pi 1.5.0 `AgentSession.setThinkingLevel`). `None` when Pi doesn't say.
    pub async fn set_thinking_level(&self, level: &str) -> Result<Option<String>, RpcError> {
        self.call(
            json!({"type": "set_thinking_level", "level": level}),
            COMMAND_DEADLINE,
        )
        .await?;
        let state = self.get_state().await?;
        let running = state["thinkingLevel"].as_str().map(str::to_owned);
        self.observed.lock().unwrap().level = match &running {
            Some(running) => Level::Set(running.clone()),
            None => Level::Unknown,
        };
        Ok(running)
    }

    pub async fn model_limits(
        &self,
        provider: &str,
        id: &str,
    ) -> Result<Option<(u64, Option<u64>)>, RpcError> {
        self.model_fact(provider, id, ModelInventory::FetchOnMiss, |model| {
            let window = model["contextWindow"].as_u64().filter(|n| *n > 0)?;
            Some((window, model["maxTokens"].as_u64().filter(|n| *n > 0)))
        })
        .await
    }

    /// Input facts are also needed at send admission, which must not wait for a model
    /// inventory download. Use the inventory only if it has already been read.
    pub async fn model_input(
        &self,
        provider: &str,
        id: &str,
    ) -> Result<Option<Vec<String>>, RpcError> {
        self.model_fact(provider, id, ModelInventory::CachedOnly, |model| {
            model["input"]
                .as_array()?
                .iter()
                .map(|kind| kind.as_str().map(str::to_owned))
                .collect()
        })
        .await
    }

    async fn model_fact<T>(
        &self,
        provider: &str,
        id: &str,
        inventory: ModelInventory,
        read: impl Fn(&Value) -> Option<T>,
    ) -> Result<Option<T>, RpcError> {
        use crate::runner::pi_model;
        let fact = |model: &Value, native: Option<&str>| {
            let native = native.unwrap_or_else(|| {
                pi_model::native_provider(
                    provider,
                    id,
                    None,
                    model["provider"].as_str().zip(model["id"].as_str()),
                )
            });
            if model["provider"] != native || model["id"] != id {
                return None;
            }
            read(model)
        };
        // Prefer a model switch's reply or the cached inventory. If neither has the
        // fact, ask for the current model alone: an inventory can exceed the RPC record
        // limit even when a single model fits easily.
        let native = {
            let observed = self.observed.lock().unwrap();
            let native = observed
                .models
                .as_deref()
                .map(|models| pi_model::native_provider(provider, id, Some(models), None));
            if let Some(found) = fact(&observed.selected_model, native) {
                return Ok(Some(found));
            }
            if let Some(found) = observed
                .models
                .as_deref()
                .and_then(|models| pi_model::available(models, provider, id))
                .and_then(&read)
            {
                return Ok(Some(found));
            }
            native
        };
        let fetch_inventory = matches!(inventory, ModelInventory::FetchOnMiss);
        match self.get_state().await {
            Ok(state) => {
                if let Some(found) = fact(&state["model"], native) {
                    return Ok(Some(found));
                }
            }
            Err(error) if !fetch_inventory => return Err(error),
            Err(_) => {}
        }
        if native.is_some() || !fetch_inventory {
            return Ok(None);
        }
        Ok(pi_model::available(&self.available_models().await?, provider, id).and_then(read))
    }

    /// The models Pi can switch to, from `get_available_models`. Ordinary reads use
    /// the cache; an extension notice changes when to read, not what Pi serves.
    pub async fn available_models(&self) -> Result<Vec<Value>, RpcError> {
        let roster = self.model_roster().await?;
        Ok(roster.models.as_ref().clone())
    }

    pub(crate) fn model_revision(&self) -> watch::Receiver<ModelRevision> {
        self.model_revision.subscribe()
    }

    fn cached_roster(&self) -> Option<ModelRoster> {
        let observed = self.observed.lock().unwrap();
        let revision = self.model_revision();
        let generation = revision.borrow().generation;
        Some(ModelRoster {
            revision,
            generation,
            models: observed.models.clone()?,
        })
    }

    pub(crate) async fn model_roster(&self) -> Result<ModelRoster, RpcError> {
        self.model_roster_within(COMMAND_DEADLINE).await
    }

    pub(crate) async fn model_roster_within(
        &self,
        deadline: Duration,
    ) -> Result<ModelRoster, RpcError> {
        if let Some(roster) = self.cached_roster() {
            return Ok(roster);
        }
        tokio::time::timeout(deadline, self.refresh_models())
            .await
            .map_err(|_| RpcError::Timeout)?
    }

    async fn refresh_models(&self) -> Result<ModelRoster, RpcError> {
        let mut revision = self.model_revision();
        loop {
            let refresh = self.model_refresh.lock().await;
            let start = *revision.borrow_and_update();
            if start.closed {
                return Err(RpcError::Closed);
            }
            if start.activation == Activation::Pending {
                // Pi's reader must remain free to deliver Ready while callers wait.
                drop(refresh);
                let _ = revision.changed().await;
                continue;
            }
            if let Some(roster) = self.cached_roster() {
                return Ok(roster);
            }
            let (line, mut pending) =
                self.start_call(json!({"type": "get_available_models"}), None)?;
            self.write_inventory(&line).await?;
            let answer = tokio::select! {
                _ = revision.changed() => continue,
                answer = &mut pending.answer => answer.map_err(|_| RpcError::Closed)?,
            };
            let mut observed = self.observed.lock().unwrap();
            if *revision.borrow() != start {
                // A notice can be read after the reply but before we regain the lock.
                continue;
            }
            let models = Arc::new(answer?["models"].as_array().cloned().unwrap_or_default());
            observed.models = Some(models.clone());
            return Ok(ModelRoster {
                revision,
                generation: start.generation,
                models,
            });
        }
    }

    async fn write_inventory(&self, mut line: &[u8]) -> Result<(), RpcError> {
        let mut write = InventoryWrite {
            writer: self.writer.lock().await,
            partial: false,
        };
        while !line.is_empty() {
            let pipe = write.writer.as_mut().ok_or(RpcError::Closed)?;
            let bytes = pipe.write(line).await.map_err(|_| RpcError::Closed)?;
            if bytes == 0 {
                return Err(RpcError::Closed);
            }
            write.partial = true;
            line = &line[bytes..];
        }
        write
            .writer
            .as_mut()
            .unwrap()
            .flush()
            .await
            .map_err(|_| RpcError::Closed)?;
        write.partial = false;
        Ok(())
    }

    fn model_notice(&self, activation: Activation) {
        let mut observed = self.observed.lock().unwrap();
        self.model_revision.send_if_modified(|revision| {
            if activation == Activation::Pending && revision.activation != Activation::Unannounced {
                return false;
            }
            observed.models = None;
            revision.activation = activation;
            revision.generation = revision.generation.wrapping_add(1);
            true
        });
    }

    /// Pi learned other models. While claustrum-auth still discovers its own, nothing is
    /// read: its Ready follows, and the list read then has these models too.
    fn models_learned(&self) {
        let mut observed = self.observed.lock().unwrap();
        let changed = self.model_revision.send_if_modified(|revision| {
            if revision.activation == Activation::Pending {
                return false;
            }
            observed.models = None;
            revision.learned = true;
            revision.generation = revision.generation.wrapping_add(1);
            true
        });
        drop(observed);
        let listener = self.learned_listener.lock().unwrap().clone();
        if let Some(listener) = listener.filter(|_| changed) {
            listener();
        }
    }

    async fn write(&self, line: &[u8]) -> Result<(), RpcError> {
        let mut writer = self.writer.lock().await;
        let pipe = writer.as_mut().ok_or(RpcError::Closed)?;
        pipe.write_all(line).await.map_err(|_| RpcError::Closed)?;
        pipe.flush().await.map_err(|_| RpcError::Closed)
    }

    fn changed(&self) {
        let listener = self.listener.lock().unwrap().clone();
        if let Some(listener) = listener {
            listener();
        }
    }

    /// Set [`Self::busy`], telling the listener when it changed; answers whether it did.
    fn set_busy(&self, busy: Option<bool>) -> bool {
        let changed = {
            let mut observed = self.observed.lock().unwrap();
            std::mem::replace(&mut observed.busy, busy) != busy
        };
        if changed {
            self.changed();
        }
        changed
    }

    fn answered(&self, record: &Value) {
        let Some(id) = record["id"].as_str() else {
            return;
        };
        let Some(answer) = self.take_answer(id) else {
            // A call that gave up at its deadline, or one this module didn't make.
            return;
        };
        if record["success"] != true {
            let _ = answer.send(Err(RpcError::Refused {
                command: None,
                message: record["error"].as_str().map(str::to_owned),
            }));
            return;
        }
        let data = record.get("data").cloned().unwrap_or(Value::Null);
        if record["command"] == "get_state" {
            if let Some((provider, id)) = data["model"]["provider"]
                .as_str()
                .zip(data["model"]["id"].as_str())
            {
                self.observed.lock().unwrap().model = Some((provider.to_owned(), id.to_owned()));
            }
            if let Some(streaming) = data["isStreaming"].as_bool() {
                self.set_busy(Some(streaming));
            }
        }
        let _ = answer.send(Ok(data));
    }

    fn take_answer(&self, id: &str) -> Option<Answer> {
        let mut calls = self.calls.lock().unwrap();
        calls.subjects.remove(id);
        calls.waiting.remove(id)
    }

    /// An extension asked Pi's user something (a choice, confirmation, text or editor).
    /// No person is there to answer, and Pi would wait for one, so it is answered as
    /// cancelled.
    fn question(self: &Arc<Self>, record: &Head, method: &str) {
        tracing::warn!(target: "pi_hosted", head = %self.name, method, title = ?record.title.as_deref(), "an extension asked the hosted Pi head a question; answered cancelled");
        let id = record.id.clone().unwrap_or(Value::Null);
        let mut answer =
            json!({"type": "extension_ui_response", "id": id, "cancelled": true}).to_string();
        answer.push('\n');
        // Written from its own task, so the reader never waits on Pi's stdin.
        let rpc = self.clone();
        tokio::spawn(async move {
            let _ = rpc.write(answer.as_bytes()).await;
        });
    }

    /// Act on one of Pi's records, `line`, from its fields the module acts on, `record`.
    /// Only answers and retry announcements are parsed whole: Pi writes every streamed
    /// delta as a record and repeats the whole reply in several more. The module needs
    /// only the first fields of those records.
    fn record(self: &Arc<Self>, record: &Head, line: &[u8]) {
        match (record.kind.as_deref(), record.method.as_deref()) {
            (Some("response"), _) => {
                #[cfg(test)]
                self.parsed_whole
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                match serde_json::from_slice::<Value>(line) {
                    Ok(answer) => self.answered(&answer),
                    // Cut by a holder of an earlier version, which kept less of the list of
                    // models. Without an answer the call would wait until its deadline.
                    Err(_) => self.long_record(record),
                }
            }
            (Some("agent_start"), _) => {
                let mut observed = self.observed.lock().unwrap();
                if matches!(observed.retry, Some(RetryTurn::Settled { .. })) {
                    observed.retry = None;
                }
                drop(observed);
                self.set_busy(Some(true));
            }
            (Some("agent_settled"), _) => {
                let aborted = record.aborted == Some(true);
                if aborted {
                    tracing::info!(target: "pi_hosted", head = %self.name, "the hosted Pi head's turn was aborted");
                }
                let retry = {
                    let mut observed = self.observed.lock().unwrap();
                    observed.aborts += u64::from(aborted);
                    let retry = matches!(observed.retry, Some(RetryTurn::Running));
                    if retry {
                        observed.retry = Some(RetryTurn::Settled {
                            aborted,
                            ingested: false,
                        });
                    }
                    retry
                };
                // The listener hears every aborted turn, even one Pi was already
                // thought idle for: a turn Pi aborts keeps its queue, which the host
                // may have to clear.
                if !self.set_busy(Some(false)) && (aborted || retry) {
                    self.changed();
                }
            }
            (Some("auto_retry_start" | "auto_retry_end"), _) => {
                if let Some(retry) = retry_event(line) {
                    if matches!(retry, RetryEvent::Scheduled(_)) {
                        let mut observed = self.observed.lock().unwrap();
                        observed.retry_generation = observed.retry_generation.wrapping_add(1);
                        observed.retry = Some(RetryTurn::Running);
                    }
                    let listener = self.retry_listener.lock().unwrap().clone();
                    if let Some(listener) = listener {
                        listener(retry);
                    }
                }
            }
            (Some("message_end"), _)
                if matches!(record.role.as_deref(), Some("user" | "custom")) =>
            {
                self.observed.lock().unwrap().stored += 1;
            }
            (Some("extension_ui_request"), Some("notify")) => {
                let message = record.text.as_deref().unwrap_or_default();
                if record.notify_type.as_deref() == Some("info") {
                    match message {
                        MODELS_PENDING => self.model_notice(Activation::Pending),
                        MODELS_READY => self.model_notice(Activation::Ready),
                        MODELS_CHANGED => self.models_learned(),
                        _ => {
                            tracing::info!(target: "pi_hosted", head = %self.name, notice_text = %message, "hosted Pi head notice")
                        }
                    }
                } else {
                    tracing::warn!(target: "pi_hosted", head = %self.name, notice_text = %message, kind = ?record.notify_type.as_deref(), "hosted Pi head notice");
                }
            }
            (Some("extension_ui_request"), Some(method)) if QUESTIONS.contains(&method) => {
                self.question(record, method);
            }
            (Some("extension_error"), _) => {
                tracing::warn!(
                    target: "pi_hosted",
                    head = %self.name,
                    extension = ?record.extension_path.as_deref(),
                    event = ?record.event.as_deref(),
                    error = ?record.error.as_deref(),
                    "hosted Pi head extension error"
                );
            }
            _ => {}
        }
    }

    /// Handle a record that was too long to keep in full, from the fields in the part that was
    /// kept:
    /// - A user or extension message that Pi stored is still counted. Otherwise a stop would
    ///   take that message for one that Pi had dropped from its queue.
    /// - A response still settles its call, as [`RpcError::Unreadable`] unless Pi refused the
    ///   command. Otherwise the call would wait until it times out.
    /// - An extension's question still gets its answer.
    fn long_record(self: &Arc<Self>, record: &Head) {
        match (record.kind.as_deref(), record.method.as_deref()) {
            (Some("message_end"), _)
                if matches!(record.role.as_deref(), Some("user" | "custom")) =>
            {
                self.observed.lock().unwrap().stored += 1;
            }
            (Some("extension_ui_request"), Some(method)) if QUESTIONS.contains(&method) => {
                self.question(record, method);
            }
            (Some("response"), _) => {
                let Some(id) = record.id.as_ref().and_then(Value::as_str) else {
                    return;
                };
                let Some(answer) = self.take_answer(id) else {
                    return;
                };
                let result = match record.success {
                    Some(false) => Err(RpcError::Refused {
                        command: None,
                        message: record.error.clone(),
                    }),
                    _ => Err(RpcError::Unreadable),
                };
                let _ = answer.send(result);
            }
            _ => {}
        }
    }

    /// Pi's stdout ended: no answer and no state will come. Stdin stays open: closing it
    /// would ask Pi to stop, and that is for the head's task to decide.
    fn ended(&self) {
        let waiting = {
            let mut calls = self.calls.lock().unwrap();
            calls.closed = true;
            calls.subjects.clear();
            std::mem::take(&mut calls.waiting)
        };
        for (_, answer) in waiting {
            let _ = answer.send(Err(RpcError::Closed));
        }
        self.model_revision
            .send_modify(|revision| revision.closed = true);
        self.set_busy(None);
    }
}

pub(crate) fn retry_event(line: &[u8]) -> Option<RetryEvent> {
    let value: Value = serde_json::from_slice(line).ok()?;
    match value["type"].as_str()? {
        "auto_retry_start" => {
            #[cfg(test)]
            crate::runner::host_retry::tests::record("pi-event", &value);
            Some(RetryEvent::Scheduled(RetryScheduled {
                when: RetryTime::After(value["delayMs"].as_u64()?),
                attempt: value["attempt"].as_u64()?.try_into().ok()?,
                reason: RetryScheduled::reason(None, None),
                status: None,
            }))
        }
        "auto_retry_end" => Some(RetryEvent::Cleared),
        _ => None,
    }
}

/// Whether `line` is one of the records Pi writes for every piece of a reply or of a tool's
/// output. The module does nothing with them: Pi's extension reports each piece as it comes,
/// and the whole message and result come in records of their own.
pub(super) fn is_progress(line: &str) -> bool {
    let (record, _) = Head::read(line.as_bytes());
    matches!(
        record.kind.as_deref(),
        Some("message_update" | "tool_execution_update")
    )
}

/// The fields of one of Pi's records that the module acts on. They are read in place,
/// in whatever order the record holds them, and reading stops once the fields its type
/// needs are found ([`Head::complete`]), so a record costs only its first fields: Pi
/// builds an event with its `type` first and a message with its `role` before its
/// content, and an answer with its `id`, `success` and `error` before its `data` (Pi
/// 1.5.0 `modes/rpc/rpc-mode.js` `success`, `error`; `JSON.stringify` keeps that order).
/// That also makes them readable from the part kept of a record too long to keep whole.
#[derive(Debug, Default, PartialEq)]
struct Head {
    kind: Option<String>,
    /// As Pi wrote it: an answer's id is matched as text, and a question's is echoed.
    id: Option<Value>,
    success: Option<bool>,
    error: Option<String>,
    /// A message's role.
    role: Option<String>,
    aborted: Option<bool>,
    /// What an extension asked of Pi's user (`notify`, `confirm`, ...).
    method: Option<String>,
    /// A notice's text: an `extension_ui_request`'s `message`.
    text: Option<String>,
    notify_type: Option<String>,
    title: Option<String>,
    extension_path: Option<String>,
    event: Option<String>,
}

impl Head {
    /// The fields of the record `line`, and whether the read went as far as it needed:
    /// `false` when the record isn't JSON where it was read. A record cut off at the size
    /// limit is never whole, so its fields are only as many as were read before the cut.
    fn read(line: &[u8]) -> (Self, bool) {
        let mut record = Self::default();
        let mut reader = serde_json::Deserializer::from_slice(line);
        let read = serde::Deserializer::deserialize_map(&mut reader, Fields(&mut record));
        // Reading stops on purpose with an error of its own, which serde counts as a
        // data error; any other means the bytes read aren't JSON.
        let whole = read
            .as_ref()
            .map_or_else(serde_json::Error::is_data, |_| true);
        (record, whole)
    }

    /// Whether every field acted on for a record of its type has been read.
    fn complete(&self) -> bool {
        match self.kind.as_deref() {
            None => false,
            Some("message_end") => self.role.is_some(),
            Some("response") => {
                self.id.is_some()
                    && match self.success {
                        Some(true) => true,
                        Some(false) => self.error.is_some(),
                        None => false,
                    }
            }
            Some("agent_settled") => self.aborted.is_some(),
            // Rare and short: read whole.
            Some("extension_ui_request" | "extension_error") => false,
            Some(_) => true,
        }
    }
}

/// Reads a record's own fields into a [`Head`].
struct Fields<'a>(&'a mut Head);

impl<'de> serde::de::Visitor<'de> for Fields<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a record from Pi")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        use serde::de::Error;
        let text = |value: Value| value.as_str().map(str::to_owned);
        while !self.0.complete() {
            let Some(key) = map.next_key::<String>()? else {
                return Ok(());
            };
            match &*key {
                "type" => self.0.kind = text(map.next_value()?),
                "id" => self.0.id = Some(map.next_value()?),
                "error" => self.0.error = text(map.next_value()?),
                "success" => self.0.success = map.next_value::<Value>()?.as_bool(),
                "aborted" => self.0.aborted = map.next_value::<Value>()?.as_bool(),
                "method" => self.0.method = text(map.next_value()?),
                "notifyType" => self.0.notify_type = text(map.next_value()?),
                "title" => self.0.title = text(map.next_value()?),
                "extensionPath" => self.0.extension_path = text(map.next_value()?),
                "event" => self.0.event = text(map.next_value()?),
                "message" => map.next_value_seed(Message(&mut *self.0))?,
                _ => {
                    map.next_value::<serde::de::IgnoredAny>()?;
                }
            }
        }
        Err(A::Error::custom("read no further"))
    }
}

/// Reads a record's `message` into a [`Head`]: a message's `role`, or a notice's text.
struct Message<'a>(&'a mut Head);

impl<'de> serde::de::DeserializeSeed<'de> for Message<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, reader: D) -> Result<(), D::Error> {
        reader.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for Message<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a message from Pi")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        use serde::de::Error;
        while let Some(key) = map.next_key::<String>()? {
            if key == "role" {
                self.0.role = map.next_value::<Value>()?.as_str().map(str::to_owned);
                // The rest of the message is its content, which nothing here reads.
                if self.0.complete() {
                    return Err(A::Error::custom("read no further"));
                }
                continue;
            }
            map.next_value::<serde::de::IgnoredAny>()?;
        }
        Ok(())
    }

    fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<(), E> {
        self.0.text = Some(text.to_owned());
        Ok(())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut items: A) -> Result<(), A::Error> {
        while items.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(())
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        Ok(())
    }
}

/// Reads Pi's stdout for as long as Pi writes it, or until every handle to the pipe is
/// gone.
async fn read(rpc: std::sync::Weak<PiRpc>, stdout: impl AsyncRead + Unpin) {
    let mut reader = tokio::io::BufReader::new(stdout);
    let mut line = Vec::new();
    while let Ok(Some(fits)) = next_record(&mut reader, &mut line, record_limit).await {
        let Some(rpc) = rpc.upgrade() else {
            return;
        };
        let (head, whole) = Head::read(&line);
        if !fits {
            rpc.long_record(&head);
            continue;
        }
        if !whole {
            continue;
        }
        rpc.record(&head, &line);
        #[cfg(test)]
        {
            let tap = rpc.tap.lock().unwrap().clone();
            if let Some(tap) = tap {
                if let Ok(record) = serde_json::from_slice::<Value>(&line) {
                    let _ = tap.send(record);
                }
            }
        }
    }
    if let Some(rpc) = rpc.upgrade() {
        rpc.ended();
    }
}

/// Reads one LF-terminated record into `line`, keeping at most as many bytes as `limit`
/// says for the part read so far; the rest of a longer record is read and dropped so the
/// pipe keeps draining. A CR before the LF is
/// dropped too. Answers `None` at end of file and otherwise whether the record fit.
pub(crate) async fn next_record(
    reader: &mut (impl AsyncBufRead + Unpin),
    line: &mut Vec<u8>,
    limit: impl Fn(&[u8]) -> usize,
) -> std::io::Result<Option<bool>> {
    line.clear();
    let mut fits = true;
    loop {
        let buffer = reader.fill_buf().await?;
        if buffer.is_empty() {
            return Ok((!line.is_empty() || !fits).then_some(fits));
        }
        let end = buffer.iter().position(|byte| *byte == b'\n');
        let chunk = &buffer[..end.unwrap_or(buffer.len())];
        let room = limit(if line.is_empty() { chunk } else { line }).saturating_sub(line.len());
        if chunk.len() > room {
            fits = false;
        }
        line.extend_from_slice(&chunk[..chunk.len().min(room)]);
        let used = chunk.len() + usize::from(end.is_some());
        reader.consume(used);
        if end.is_some() {
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            return Ok(Some(fits));
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;

mod deferred_stop;
