//! OMP's default LF-delimited v1 protocol. Never negotiates v2 or reassembles chunks.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};

pub mod client;

pub const MAX_FRAME_BYTES: usize = 1_048_576;

#[derive(Clone, Copy, Debug, Serialize)]
pub enum StreamingBehavior {
    #[serde(rename = "steer")]
    Steer,
    #[serde(rename = "followUp")]
    FollowUp,
}

/// This intentionally excludes arbitrary commands, extension commands and side questions:
/// those can start additional model requests whose admission and history handling
/// have not been tested by this adapter (OMP design §2.1 and §4.3).
#[derive(Clone, Debug)]
pub enum Command {
    GetState,
    Prompt {
        message: String,
        behavior: StreamingBehavior,
    },
    Interrupt,
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::GetState => "get_state",
            Self::Prompt { .. } => "prompt",
            Self::Interrupt => "abort_and_restore_queue",
        }
    }

    pub fn encode(&self, id: &str) -> io::Result<Vec<u8>> {
        let mut value = json!({"id": id, "type": self.name()});
        if let Self::Prompt { message, behavior } = self {
            value["message"] = json!(message);
            value["streamingBehavior"] = json!(behavior);
        }
        let mut bytes = serde_json::to_vec(&value)?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(invalid("outbound v1 frame exceeds 1 MiB"));
        }
        bytes.push(b'\n');
        Ok(bytes)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct State {
    pub session_id: String,
    pub session_file: String,
    pub model: Value,
    pub is_streaming: bool,
    pub is_compacting: bool,
    pub is_settled: bool,
    pub queued_message_count: u64,
    pub has_pending_async_work: bool,
    pub auto_compaction_enabled: bool,
}

impl State {
    pub fn quiescent(&self) -> bool {
        self.is_settled
            && !self.is_streaming
            && !self.is_compacting
            && self.queued_message_count == 0
            && !self.has_pending_async_work
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct QueuedMessage {
    pub text: String,
    #[serde(default)]
    pub images: Vec<Image>,
}

/// Fields follow the pinned @oh-my-pi/pi-ai 18.11.1 ImageContent declaration.
/// This schema is source-derived: the recorded live probe returned text-only queue
/// records and does not demonstrate how real image-bearing restores behave.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Image {
    #[serde(rename = "type")]
    pub kind: ImageKind,
    pub data: String,
    pub mime_type: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub enum ImageKind {
    #[serde(rename = "image")]
    Image,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RestoredQueue {
    pub steering: Vec<QueuedMessage>,
    pub follow_up: Vec<QueuedMessage>,
    // Source-derived rpc-types.ts:309–317: a large restore may omit images or tail
    // records. Preserve these flags so reconciliation cannot mistake it for completeness.
    #[serde(default)]
    pub images_dropped: bool,
    #[serde(default)]
    pub truncated: bool,
}

#[derive(Clone, Debug)]
pub enum Reply {
    State(State),
    /// Accepted by OMP, without Pi's started/queued/handled scheduling classification.
    /// This does not prove the input was durably recorded or executed (§4.3).
    Accepted,
    Interrupted(RestoredQueue),
    Refused(String),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PromptStatus {
    Completed,
    Aborted,
    Error,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptResult {
    pub id: String,
    pub agent_invoked: bool,
    pub status: PromptStatus,
    pub session_settled: bool,
    pub error: Option<PromptError>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptError {
    pub message: String,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub http_status: Option<u16>,
    pub retryable: bool,
}

#[derive(Clone, Debug)]
pub enum Frame {
    Ready,
    Response {
        id: String,
        command: String,
        reply: Reply,
    },
    PromptResult(PromptResult),
    /// No outcome/aborted flag. Confirm State::quiescent before advancing queued work;
    /// the event alone does not establish a successful or interrupted turn (§2.5).
    SessionSettled,
    MessageEnd {
        message: Value,
    },
    /// UI and future events may interleave. These never imply readiness or settlement.
    Other(Value),
}

pub fn decode(bytes: &[u8]) -> io::Result<Frame> {
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(invalid("inbound v1 frame exceeds 1 MiB"));
    }
    let value: Value = serde_json::from_slice(bytes)?;
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("frame lacks type"))?;
    Ok(match kind {
        "ready" => {
            if value["protocolVersion"] != 1
                || value["maxFrameBytes"] != MAX_FRAME_BYTES
                || value["maxReassembledFrameBytes"] != 67_108_864
                || value["supportedProtocolVersions"] != json!([1, 2])
            {
                return Err(invalid("unsupported OMP framing advertisement"));
            }
            Frame::Ready
        }
        "response" => {
            let id = string(&value, "id")?;
            let command = string(&value, "command")?;
            let success = value["success"]
                .as_bool()
                .ok_or_else(|| invalid("response lacks success"))?;
            let reply = if !success {
                Reply::Refused(string(&value, "error")?)
            } else {
                match command.as_str() {
                    "get_state" => Reply::State(serde_json::from_value(value["data"].clone())?),
                    "prompt" => Reply::Accepted,
                    "abort_and_restore_queue" => {
                        Reply::Interrupted(serde_json::from_value(value["data"].clone())?)
                    }
                    _ => return Err(invalid("unexpected command response")),
                }
            };
            Frame::Response { id, command, reply }
        }
        "prompt_result" => Frame::PromptResult(serde_json::from_value(value)?),
        "session_settled" => Frame::SessionSettled,
        "message_end" => {
            let message = value
                .get("message")
                .filter(|v| v.is_object())
                .ok_or_else(|| invalid("message_end lacks message"))?
                .clone();
            Frame::MessageEnd { message }
        }
        "rpc_chunk" => return Err(invalid("v2 chunks are not supported")),
        _ => Frame::Other(value),
    })
}

fn string(value: &Value, key: &str) -> io::Result<String> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| invalid("missing string field"))
}

pub(crate) fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Bounded even when the peer never sends LF. EOF with an unterminated record is fatal.
pub async fn read_frame(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<Frame> {
    let mut bytes = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "OMP stdout ended",
            ));
        }
        let lf = available.iter().position(|b| *b == b'\n');
        let take = lf.unwrap_or(available.len());
        if bytes.len() + take > MAX_FRAME_BYTES {
            return Err(invalid("inbound v1 frame exceeds 1 MiB"));
        }
        bytes.extend_from_slice(&available[..take]);
        reader.consume(take + usize::from(lf.is_some()));
        if lf.is_some() {
            return decode(&bytes);
        }
    }
}

#[cfg(test)]
mod tests;
