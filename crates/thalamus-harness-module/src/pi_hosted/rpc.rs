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
//! LF only: U+2028 and U+2029 are valid inside JSON strings and Pi doesn't escape them. A
//! record longer than [`MAX_RECORD_BYTES`] is read and dropped unparsed: the records acted
//! on here are short, and a long one is a message or tool output the module has no use
//! for here.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::oneshot;

/// Records longer than this are dropped unparsed (see the module comment).
pub const MAX_RECORD_BYTES: usize = 1 << 20;
/// How long an ordinary command may take to be written and answered.
pub const COMMAND_DEADLINE: Duration = Duration::from_secs(10);
/// How long `abort` may take: Pi answers it only once the turn it stops has ended, which
/// includes ending a running tool.
pub const ABORT_DEADLINE: Duration = Duration::from_secs(60);

/// Pi's thinking levels (`set_thinking_level`, Pi 1.5.0 `docs/rpc-commands.md`). A run's
/// model variant names one of them.
pub const THINKING_LEVELS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcError {
    /// Pi's stdin or stdout is closed: Pi is stopping or gone. The command may or may
    /// not have reached it.
    Closed,
    /// Pi didn't answer in time. It may still act on the command.
    Timeout,
    /// Pi answered `success: false`; this is its own error text.
    Refused(String),
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("Pi's RPC pipe is closed"),
            Self::Timeout => f.write_str("Pi didn't answer in time"),
            Self::Refused(error) => write!(f, "Pi refused the command: {error}"),
        }
    }
}

impl std::error::Error for RpcError {}

type Answer = oneshot::Sender<Result<Value, RpcError>>;

#[derive(Default)]
struct Calls {
    next: u64,
    waiting: HashMap<String, Answer>,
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
    /// The model Pi runs (`provider`, `id`), as `get_state` or the last `set_model`
    /// named it.
    model: Option<(String, String)>,
    /// The thinking level a run's variant set, or `None` while Pi runs at the level its
    /// own settings give the model.
    level: Option<String>,
    /// The models Pi can switch to, once read. Pi reads its models when it starts, so
    /// one read serves the process's life.
    models: Option<Vec<Value>>,
}

type Listener = Arc<dyn Fn() + Send + Sync>;

/// One Pi process's RPC pipe.
pub struct PiRpc {
    /// The head's name, for the log.
    name: String,
    writer: tokio::sync::Mutex<Option<Box<dyn AsyncWrite + Send + Unpin>>>,
    calls: Mutex<Calls>,
    observed: Mutex<Observed>,
    /// Called after each change of [`Self::busy`].
    listener: Mutex<Option<Listener>>,
    /// Every record Pi writes, for tests that follow Pi's events.
    #[cfg(test)]
    tap: Mutex<Option<std::sync::mpsc::Sender<Value>>>,
}

impl PiRpc {
    /// Start reading `stdout` on the current runtime. Dropping every handle, or
    /// [`Self::close`], closes `stdin`, which Pi takes as an orderly shutdown.
    pub fn spawn(
        name: impl Into<String>,
        stdout: impl AsyncRead + Send + Unpin + 'static,
        stdin: impl AsyncWrite + Send + Unpin + 'static,
    ) -> Arc<Self> {
        let rpc = Arc::new(Self {
            name: name.into(),
            writer: tokio::sync::Mutex::new(Some(Box::new(stdin))),
            calls: Mutex::new(Calls::default()),
            observed: Mutex::new(Observed::default()),
            listener: Mutex::new(None),
            #[cfg(test)]
            tap: Mutex::new(None),
        });
        tokio::spawn(read(Arc::downgrade(&rpc), stdout));
        rpc
    }

    /// Whether Pi is running a turn: `None` until Pi has said, and again once its stdout
    /// has ended.
    pub fn busy(&self) -> Option<bool> {
        self.observed.lock().unwrap().busy
    }

    /// How many user and extension messages Pi has stored since it started.
    pub fn stored(&self) -> u64 {
        self.observed.lock().unwrap().stored
    }

    /// The model Pi runs, when known: `(provider, id)`.
    pub fn model(&self) -> Option<(String, String)> {
        self.observed.lock().unwrap().model.clone()
    }

    /// The thinking level a run's variant set, or `None` at Pi's own level for the model.
    pub fn level(&self) -> Option<String> {
        self.observed.lock().unwrap().level.clone()
    }

    /// Call `listener` after each change of [`Self::busy`], replacing any earlier one.
    /// It runs on the task reading Pi's stdout, so it must be quick.
    pub fn on_change(&self, listener: Listener) {
        *self.listener.lock().unwrap() = Some(listener);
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

    /// Send `command` (an object with its `type`) and wait for Pi's answer: its `data`
    /// on success, or [`RpcError::Refused`] with Pi's error.
    pub async fn call(&self, mut command: Value, deadline: Duration) -> Result<Value, RpcError> {
        let (id, answer) = {
            let mut calls = self.calls.lock().unwrap();
            if calls.closed {
                return Err(RpcError::Closed);
            }
            calls.next += 1;
            let id = format!("thalamus-{}", calls.next);
            let (sender, answer) = oneshot::channel();
            calls.waiting.insert(id.clone(), sender);
            (id, answer)
        };
        command["id"] = json!(id);
        // serde_json escapes LF inside strings, so the only raw LF ends the record.
        let mut line = serde_json::to_vec(&command).expect("a command is JSON");
        line.push(b'\n');
        let forget = || {
            self.calls.lock().unwrap().waiting.remove(&id);
        };
        match tokio::time::timeout(deadline, self.write(&line)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                forget();
                return Err(error);
            }
            Err(_) => {
                forget();
                // A record cut off mid-write would corrupt the next one, so the pipe
                // can't be used again; closing it stops Pi, and its head starts again.
                tracing::warn!(target: "pi_hosted", head = %self.name, "a command to the hosted Pi head could not be written in time; its stdin is closed");
                self.close().await;
                return Err(RpcError::Timeout);
            }
        }
        match tokio::time::timeout(deadline, answer).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(RpcError::Closed),
            Err(_) => {
                forget();
                Err(RpcError::Timeout)
            }
        }
    }

    /// Ask Pi for its state. The answer is read in order with Pi's events, so the run
    /// state it gives is never older than one already observed.
    pub async fn get_state(&self) -> Result<Value, RpcError> {
        self.call(json!({"type": "get_state"}), COMMAND_DEADLINE)
            .await
    }

    /// Stop Pi's turn: queued messages are removed first, so Pi doesn't run them once
    /// the turn stops, then the turn is aborted. Answers once Pi is idle, with what
    /// `cleared` returned: it is called once Pi has answered the clear and before the
    /// abort, so the caller can note what was handed to Pi by then, which is everything
    /// the clear can have removed.
    pub async fn stop_turn<T>(&self, cleared: impl FnOnce() -> T) -> Result<T, RpcError> {
        self.call(json!({"type": "clear_queue"}), COMMAND_DEADLINE)
            .await?;
        let noted = cleared();
        self.call(json!({"type": "abort"}), ABORT_DEADLINE).await?;
        Ok(noted)
    }

    /// Switch Pi to `provider`/`id`. Pi then applies the thinking level its settings give
    /// that model.
    pub async fn set_model(&self, provider: &str, id: &str) -> Result<(), RpcError> {
        self.call(
            json!({"type": "set_model", "provider": provider, "modelId": id}),
            COMMAND_DEADLINE,
        )
        .await?;
        let mut observed = self.observed.lock().unwrap();
        observed.model = Some((provider.to_owned(), id.to_owned()));
        observed.level = None;
        Ok(())
    }

    /// Set Pi's thinking level, one of [`THINKING_LEVELS`].
    pub async fn set_thinking_level(&self, level: &str) -> Result<(), RpcError> {
        self.call(
            json!({"type": "set_thinking_level", "level": level}),
            COMMAND_DEADLINE,
        )
        .await?;
        self.observed.lock().unwrap().level = Some(level.to_owned());
        Ok(())
    }

    /// The models Pi can switch to, as Pi describes them (`get_available_models`), read
    /// once and kept: a send's model is checked against them, and the check must not
    /// wait on Pi each time.
    pub async fn available_models(&self) -> Result<Vec<Value>, RpcError> {
        if let Some(models) = self.observed.lock().unwrap().models.clone() {
            return Ok(models);
        }
        let data = self
            .call(json!({"type": "get_available_models"}), COMMAND_DEADLINE)
            .await?;
        let models = data["models"].as_array().cloned().unwrap_or_default();
        self.observed.lock().unwrap().models = Some(models.clone());
        Ok(models)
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

    fn set_busy(&self, busy: Option<bool>) {
        let changed = {
            let mut observed = self.observed.lock().unwrap();
            std::mem::replace(&mut observed.busy, busy) != busy
        };
        if changed {
            self.changed();
        }
    }

    fn answered(&self, record: &Value) {
        let Some(id) = record["id"].as_str() else {
            return;
        };
        let Some(answer) = self.calls.lock().unwrap().waiting.remove(id) else {
            // A call that gave up at its deadline, or one this module didn't make.
            return;
        };
        if record["success"] != true {
            let error = record["error"].as_str().unwrap_or("no reason given");
            let _ = answer.send(Err(RpcError::Refused(error.to_owned())));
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

    /// An extension asked Pi's user something (a choice, confirmation, text or editor).
    /// No person is there to answer, and Pi would wait for one, so it is answered as
    /// cancelled.
    fn question(self: &Arc<Self>, record: &Value, method: &str) {
        tracing::warn!(target: "pi_hosted", head = %self.name, method, title = ?record["title"].as_str(), "an extension asked the hosted Pi head a question; answered cancelled");
        let mut answer =
            json!({"type": "extension_ui_response", "id": record["id"], "cancelled": true})
                .to_string();
        answer.push('\n');
        // Written from its own task, so the reader never waits on Pi's stdin.
        let rpc = self.clone();
        tokio::spawn(async move {
            let _ = rpc.write(answer.as_bytes()).await;
        });
    }

    fn record(self: &Arc<Self>, record: &Value) {
        match (record["type"].as_str(), record["method"].as_str()) {
            (Some("response"), _) => self.answered(record),
            (Some("agent_start"), _) => self.set_busy(Some(true)),
            (Some("agent_settled"), _) => {
                if record["aborted"] == true {
                    tracing::info!(target: "pi_hosted", head = %self.name, "the hosted Pi head's turn was aborted");
                }
                self.set_busy(Some(false));
            }
            (Some("message_end"), _)
                if matches!(record["message"]["role"].as_str(), Some("user" | "custom")) =>
            {
                self.observed.lock().unwrap().stored += 1;
            }
            (Some("extension_ui_request"), Some("notify")) => {
                let message = record["message"].as_str().unwrap_or_default();
                if record["notifyType"] == "info" {
                    tracing::info!(target: "pi_hosted", head = %self.name, %message, "hosted Pi head notice");
                } else {
                    tracing::warn!(target: "pi_hosted", head = %self.name, %message, kind = ?record["notifyType"].as_str(), "hosted Pi head notice");
                }
            }
            (
                Some("extension_ui_request"),
                Some(method @ ("select" | "confirm" | "input" | "editor")),
            ) => self.question(record, method),
            (Some("extension_error"), _) => {
                tracing::warn!(
                    target: "pi_hosted",
                    head = %self.name,
                    extension = ?record["extensionPath"].as_str(),
                    event = ?record["event"].as_str(),
                    error = ?record["error"].as_str(),
                    "hosted Pi head extension error"
                );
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
            std::mem::take(&mut calls.waiting)
        };
        for (_, answer) in waiting {
            let _ = answer.send(Err(RpcError::Closed));
        }
        self.set_busy(None);
    }
}

/// Reads Pi's stdout for as long as Pi writes it, or until every handle to the pipe is
/// gone.
async fn read(rpc: std::sync::Weak<PiRpc>, stdout: impl AsyncRead + Unpin) {
    let mut reader = tokio::io::BufReader::new(stdout);
    let mut line = Vec::new();
    while let Ok(Some(fits)) = next_record(&mut reader, &mut line, MAX_RECORD_BYTES).await {
        let Some(rpc) = rpc.upgrade() else {
            return;
        };
        if !fits {
            continue;
        }
        let Ok(record) = serde_json::from_slice::<Value>(&line) else {
            continue;
        };
        rpc.record(&record);
        #[cfg(test)]
        {
            let tap = rpc.tap.lock().unwrap().clone();
            if let Some(tap) = tap {
                let _ = tap.send(record);
            }
        }
    }
    if let Some(rpc) = rpc.upgrade() {
        rpc.ended();
    }
}

/// Reads one LF-terminated record into `line`, keeping at most `limit` bytes; the rest of
/// a longer record is read and dropped so the pipe keeps draining. A CR before the LF is
/// dropped too. Answers `None` at end of file and otherwise whether the record fit.
pub(crate) async fn next_record(
    reader: &mut (impl AsyncBufRead + Unpin),
    line: &mut Vec<u8>,
    limit: usize,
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
        let room = limit.saturating_sub(line.len());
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
