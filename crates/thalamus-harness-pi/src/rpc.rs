//! JSONL client over a Pi RPC child's stdio. It uses LF-only framing and request-ID
//! correlation while delivering host events. The Pi host record includes unescaped
//! U+2028/U+2029 examples that make LF-only splitting necessary:
//! `.cortexkit/internal-docs/investigations/harness-step3-pi.md` §2.1-§2.3. Pi 1.3.0's RPC mode is
//! byte-identical to 1.1.0's and its record shape was re-measured in
//! `.cortexkit/internal-docs/investigations/harness-pi-1.3.0.md`.
//!
//! The client takes any async byte pipe pair, so it runs unchanged over a real child's
//! stdin/stdout and over an in-memory duplex in tests. Records are split on LF only:
//! U+2028 and U+2029 are valid inside JSON strings and Pi does not escape them, so a reader
//! that also splits on Unicode line separators would cut a record in half. A trailing CR is
//! stripped so CRLF input still parses.
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{mpsc, oneshot, Mutex as AsyncMutex},
};

#[cfg(test)]
mod tests;

/// One record larger than this ends the connection. `get_entries` returns a session's
/// whole tail in one record, so the bound is generous; it exists so a runaway child
/// cannot grow the read buffer without limit.
pub const MAX_RECORD_BYTES: usize = 64 << 20;

/// Streaming deltas the client never forwards. Each is superseded by the completed
/// record (`message_end`, `tool_execution_end`), and dropping them keeps the unbounded
/// event queue proportional to lifecycle events rather than to generated tokens.
const SUPERSEDED_EVENTS: &[&str] = &["message_update", "tool_execution_update"];

/// How a prompt joins the session. Pi decides between starting a run and queueing it
/// under its own state, so the runner never acts on a stale idle/busy reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamingBehavior {
    Steer,
    FollowUp,
}

/// The only commands the runner sends. There is deliberately no bare `steer` or
/// `follow_up`: on an idle session Pi accepts either as `queued` and never runs it, so a
/// delivery sent that way is stranded until some later prompt happens to start a run.
/// Every person or notice delivery is a `prompt` carrying `streamingBehavior` instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Prompt {
        message: String,
        behavior: StreamingBehavior,
    },
    GetState,
    GetEntries {
        since: Option<String>,
    },
    Abort,
    ClearQueue,
}

impl Command {
    /// The exact JSON object written for this command under correlation id `id`.
    pub fn encode(&self, id: &str) -> Value {
        match self {
            Command::Prompt { message, behavior } => json!({
                "id": id,
                "type": "prompt",
                "message": message,
                "streamingBehavior": match behavior {
                    StreamingBehavior::Steer => "steer",
                    StreamingBehavior::FollowUp => "followUp",
                },
            }),
            Command::GetState => json!({"id": id, "type": "get_state"}),
            Command::GetEntries { since: None } => json!({"id": id, "type": "get_entries"}),
            Command::GetEntries { since: Some(since) } => {
                json!({"id": id, "type": "get_entries", "since": since})
            }
            Command::Abort => json!({"id": id, "type": "abort"}),
            Command::ClearQueue => json!({"id": id, "type": "clear_queue"}),
        }
    }
}

/// A correlated command response. `success:false` is a refusal before acceptance, not a
/// transport failure; its `error` is Pi's text.
#[derive(Debug, Clone, PartialEq)]
pub struct Response {
    pub command: String,
    pub success: bool,
    pub data: Value,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcError {
    /// The pipe closed, or the call was failed when it closed. The command may or may not
    /// have reached Pi.
    Closed,
    /// No response within the caller's deadline. The command may still be acted on.
    Timeout,
    /// Pi wrote something that is not a protocol record; the connection is closed.
    Protocol(String),
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Pi RPC: {self:?}")
    }
}
impl std::error::Error for RpcError {}

type Reply = oneshot::Sender<Result<Response, RpcError>>;

#[derive(Default)]
struct Pending {
    calls: HashMap<String, Reply>,
    closed: Option<RpcError>,
}

struct Inner {
    writer: AsyncMutex<Option<Box<dyn AsyncWrite + Send + Unpin>>>,
    pending: Mutex<Pending>,
    next_id: AtomicU64,
}

impl Inner {
    fn pending(&self) -> std::sync::MutexGuard<'_, Pending> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    /// Close once and fail every waiting call, so no caller waits on a dead pipe until its
    /// own deadline.
    fn fail(&self, error: RpcError) {
        let calls = {
            let mut pending = self.pending();
            if pending.closed.is_none() {
                pending.closed = Some(error.clone());
            }
            std::mem::take(&mut pending.calls)
        };
        for (_, reply) in calls {
            let _ = reply.send(Err(error.clone()));
        }
    }
}

/// Session events in arrival order, ending when the pipe closes. Unbounded on purpose: the
/// reader must never stop reading stdout to wait for the consumer, because the consumer
/// itself awaits command responses that arrive on the same pipe.
pub struct Events {
    receiver: mpsc::UnboundedReceiver<Value>,
}

impl Events {
    pub async fn next(&mut self) -> Option<Value> {
        self.receiver.recv().await
    }
}

#[derive(Clone)]
pub struct RpcClient {
    inner: Arc<Inner>,
}

impl RpcClient {
    /// Start reading `stdout` on the current runtime. The returned events end at EOF.
    pub fn spawn(
        stdout: impl AsyncRead + Send + Unpin + 'static,
        stdin: impl AsyncWrite + Send + Unpin + 'static,
    ) -> (Self, Events) {
        let inner = Arc::new(Inner {
            writer: AsyncMutex::new(Some(Box::new(stdin))),
            pending: Mutex::new(Pending::default()),
            next_id: AtomicU64::new(0),
        });
        let (sender, receiver) = mpsc::unbounded_channel();
        tokio::spawn(read_loop(stdout, inner.clone(), sender));
        (Self { inner }, Events { receiver })
    }

    /// The reason the connection closed, if it has.
    pub fn closed(&self) -> Option<RpcError> {
        self.inner.pending().closed.clone()
    }

    /// Send one command and wait for its correlated response. Responses are matched by id,
    /// never by order: Pi handles commands asynchronously and may answer out of order.
    pub async fn call(&self, command: &Command, deadline: Duration) -> Result<Response, RpcError> {
        let started = tokio::time::Instant::now();
        let id = format!(
            "thalamus-{}",
            self.inner.next_id.fetch_add(1, Ordering::Relaxed) + 1
        );
        let (reply, response) = oneshot::channel();
        {
            let mut pending = self.inner.pending();
            if let Some(error) = &pending.closed {
                return Err(error.clone());
            }
            pending.calls.insert(id.clone(), reply);
        }
        // serde_json escapes LF and CR inside strings, so the only raw LF is the terminator.
        let mut line = serde_json::to_vec(&command.encode(&id))
            .map_err(|error| RpcError::Protocol(error.to_string()))?;
        line.push(b'\n');
        let written = tokio::time::timeout(deadline, async {
            let mut writer = self.inner.writer.lock().await;
            let pipe = writer.as_mut().ok_or(RpcError::Closed)?;
            pipe.write_all(&line).await.map_err(|_| RpcError::Closed)?;
            pipe.flush().await.map_err(|_| RpcError::Closed)
        })
        .await;
        match written {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                self.inner.pending().calls.remove(&id);
                return Err(error);
            }
            Err(_) => {
                // A write cut off mid-record would corrupt the next one, so the pipe cannot be
                // reused after a write deadline.
                self.inner.fail(RpcError::Closed);
                self.shutdown().await;
                return Err(RpcError::Timeout);
            }
        }
        let remaining = deadline.saturating_sub(started.elapsed());
        match tokio::time::timeout(remaining, response).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(self.closed().unwrap_or(RpcError::Closed)),
            Err(_) => {
                self.inner.pending().calls.remove(&id);
                Err(RpcError::Timeout)
            }
        }
    }

    /// Close stdin. Pi treats stdin EOF as an orderly shutdown request; later calls fail.
    pub async fn shutdown(&self) {
        let writer = self.inner.writer.lock().await.take();
        if let Some(mut writer) = writer {
            let _ = writer.shutdown().await;
        }
    }
}

async fn read_loop(
    mut stdout: impl AsyncRead + Unpin,
    inner: Arc<Inner>,
    events: mpsc::UnboundedSender<Value>,
) {
    let mut buffer = Vec::new();
    let mut scan_from = 0;
    let mut chunk = vec![0u8; 64 * 1024];
    let outcome = loop {
        let read = match stdout.read(&mut chunk).await {
            Ok(0) if !buffer.is_empty() => break RpcError::Protocol("EOF inside a record".into()),
            Ok(0) | Err(_) => break RpcError::Closed,
            Ok(read) => read,
        };
        buffer.extend_from_slice(&chunk[..read]);
        let mut start = 0;
        let mut failure = None;
        while let Some(end) = buffer[scan_from..].iter().position(|byte| *byte == b'\n') {
            let end = scan_from + end - start;
            if end > MAX_RECORD_BYTES {
                failure = Some(RpcError::Protocol("record exceeds the size limit".into()));
                break;
            }
            let mut record = &buffer[start..start + end];
            start += end + 1;
            scan_from = start;
            if let Some(stripped) = record.strip_suffix(b"\r") {
                record = stripped;
            }
            if record.is_empty() {
                continue;
            }
            if let Err(error) = dispatch(record, &inner, &events) {
                failure = Some(error);
                break;
            }
        }
        if let Some(error) = failure {
            break error;
        }
        buffer.drain(..start);
        // An incomplete record was already scanned; search only its newly received bytes.
        scan_from = buffer.len();
        if buffer.len() > MAX_RECORD_BYTES {
            break RpcError::Protocol("record exceeds the size limit".into());
        }
    };
    inner.fail(outcome);
    if let Some(mut writer) = inner.writer.lock().await.take() {
        let _ = writer.shutdown().await;
    }
}

fn dispatch(
    record: &[u8],
    inner: &Inner,
    events: &mpsc::UnboundedSender<Value>,
) -> Result<(), RpcError> {
    let mut value: Value = serde_json::from_slice(record)
        .map_err(|error| RpcError::Protocol(format!("malformed record: {error}")))?;
    if value["type"] == "response" && value["command"] == "get_entries" {
        value = thalamus_harness::read_surface::decode_host_history(record)
            .map_err(|error| RpcError::Protocol(format!("malformed history: {error}")))?;
    }
    if !value.is_object() {
        return Err(RpcError::Protocol("record is not an object".into()));
    }
    if value["type"] == "response" {
        // Every command this client writes carries an id. A response without one is Pi
        // refusing to parse something on our pipe, which no caller can be told about.
        let id = value["id"]
            .as_str()
            .ok_or_else(|| RpcError::Protocol("uncorrelated response".into()))?;
        let reply = inner.pending().calls.remove(id);
        // An unknown id belongs to a call that already gave up at its deadline.
        if let Some(reply) = reply {
            let _ = reply.send(Ok(Response {
                command: value["command"].as_str().unwrap_or_default().to_owned(),
                success: value["success"] == true,
                data: value.get("data").cloned().unwrap_or(Value::Null),
                error: value["error"].as_str().map(str::to_owned),
            }));
        }
        return Ok(());
    }
    if value["type"]
        .as_str()
        .is_some_and(|kind| SUPERSEDED_EVENTS.contains(&kind))
    {
        return Ok(());
    }
    let _ = events.send(value);
    Ok(())
}
