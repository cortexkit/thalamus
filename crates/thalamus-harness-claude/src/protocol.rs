//! Claude Code's headless stream-json codec. Each frame is a JSON object separated only by an LF
//! byte; Unicode text separators inside strings are content, not framing. User, assistant, system,
//! result, command lifecycle and control frames are projected into typed variants. All other types
//! remain opaque JSON. Control replies echo the caller's request id without rewriting it.
//!
//! `Frame`, `ResultMsg`, `ControlAsk`, `System` and `Other` retain complete raw frames so new
//! producer fields survive decoding. The lifecycle and control envelope variants expose only their
//! named fields to the runner. Extra lifecycle fields and outer control-response fields are dropped
//! by design; a control request's outer extras remain available through `ControlAsk::raw`. A control
//! response retains its complete inner envelope, including errors.

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::fmt;
use uuid::Uuid;

/// A user or assistant message, with the original frame retained for unmodeled content blocks.
#[derive(Clone, Debug, PartialEq)]
pub struct Frame {
    pub uuid: Option<Uuid>,
    pub session_id: Option<String>,
    pub parent_tool_use_id: Option<String>,
    pub message: Value,
    pub raw: Value,
}

/// A control ask's discriminator and complete frame, preserving permission and dialog metadata.
#[derive(Clone, Debug, PartialEq)]
pub struct ControlAsk {
    pub subtype: String,
    pub raw: Value,
}

/// Claude Code's scheduling priorities; admission policy belongs to the runner, not the codec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Priority {
    Now,
    Next,
    Later,
}

/// An explicit tool-consent answer; allowing a tool supplies the input approved by the caller.
#[derive(Clone, Debug, PartialEq)]
pub enum PermissionDecision {
    Allow { updated_input: Value },
    Deny { message: String },
}

/// A decoded stdout frame; unrecognized types remain inspectable rather than stopping the stream.
#[derive(Clone, Debug, PartialEq)]
pub enum Inbound {
    System(Value),
    Assistant(Frame),
    User(Frame),
    Result(ResultMsg),
    Lifecycle {
        command_uuid: Uuid,
        state: LifecycleState,
    },
    ControlRequest {
        request_id: String,
        request: ControlAsk,
    },
    ControlResponse {
        request_id: String,
        response: Value,
    },
    Other(Value),
}

/// Unknown lifecycle states stay typed so a newer CLI cannot hide a command's identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LifecycleState {
    Queued,
    Started,
    Completed,
    Cancelled,
    Other(String),
}

/// A turn's outcome, preserving provider-error information independently of its subtype.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultMsg {
    pub subtype: String,
    pub is_error: bool,
    pub terminal_reason: Option<String>,
    pub user_message_uuids: Vec<Uuid>,
    pub api_error_status: Option<u16>,
    pub usage: Option<Value>,
    pub raw: Value,
}

/// The stdin frames used by the runner; every encoded frame is terminated by one LF byte.
#[derive(Clone, Debug, PartialEq)]
pub enum Outbound {
    User {
        uuid: Uuid,
        text: String,
        priority: Option<Priority>,
        client_composed: bool,
    },
    Interrupt {
        request_id: String,
    },
    ContextUsage {
        request_id: String,
    },
    PermissionAnswer {
        request_id: String,
        decision: PermissionDecision,
    },
}

/// Bad JSON or a malformed known frame; an unfamiliar frame type is not a protocol error.
#[derive(Debug)]
pub enum ProtocolError {
    Json(serde_json::Error),
    InvalidFrame(&'static str),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(error) => write!(f, "invalid stream-json frame: {error}"),
            Self::InvalidFrame(reason) => write!(f, "invalid stream-json frame: {reason}"),
        }
    }
}

impl std::error::Error for ProtocolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Json(error) => Some(error),
            Self::InvalidFrame(_) => None,
        }
    }
}

impl From<serde_json::Error> for ProtocolError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

fn required<T: DeserializeOwned>(raw: &Value, field: &'static str) -> Result<T, ProtocolError> {
    let value = raw.get(field).ok_or(ProtocolError::InvalidFrame(field))?;
    Ok(serde_json::from_value(value.clone())?)
}

fn optional<T: DeserializeOwned>(
    raw: &Value,
    field: &'static str,
) -> Result<Option<T>, ProtocolError> {
    match raw.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => Ok(Some(serde_json::from_value(value.clone())?)),
    }
}

fn message_frame(raw: Value) -> Result<Frame, ProtocolError> {
    Ok(Frame {
        uuid: optional(&raw, "uuid")?,
        session_id: optional(&raw, "session_id")?,
        parent_tool_use_id: optional(&raw, "parent_tool_use_id")?,
        message: required(&raw, "message")?,
        raw,
    })
}

/// Decode one LF-delimited object, with or without its final LF. Callers must split only on
/// byte 0x0a, not on Unicode line separators, and must retain incomplete bytes until the next LF.
pub fn decode_line(line: &[u8]) -> Result<Inbound, ProtocolError> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    if line.contains(&b'\n') {
        return Err(ProtocolError::InvalidFrame(
            "more than one LF-delimited line",
        ));
    }
    let raw: Value = serde_json::from_slice(line)?;
    let frame_type: String = required(&raw, "type")?;
    match frame_type.as_str() {
        "system" => Ok(Inbound::System(raw)),
        "assistant" => Ok(Inbound::Assistant(message_frame(raw)?)),
        "user" => Ok(Inbound::User(message_frame(raw)?)),
        "result" => {
            // Prefer the plural user_message_uuids; older producers send only
            // user_message_uuid, which becomes a one-element list.
            let user_message_uuids = match optional(&raw, "user_message_uuids")? {
                Some(uuids) => uuids,
                None => optional::<Uuid>(&raw, "user_message_uuid")?
                    .into_iter()
                    .collect(),
            };
            Ok(Inbound::Result(ResultMsg {
                subtype: required(&raw, "subtype")?,
                is_error: required(&raw, "is_error")?,
                terminal_reason: optional(&raw, "terminal_reason")?,
                user_message_uuids,
                api_error_status: optional(&raw, "api_error_status")?,
                usage: optional(&raw, "usage")?,
                raw,
            }))
        }
        "command_lifecycle" => {
            let state: String = required(&raw, "state")?;
            Ok(Inbound::Lifecycle {
                command_uuid: required(&raw, "command_uuid")?,
                state: match state.as_str() {
                    "queued" => LifecycleState::Queued,
                    "started" => LifecycleState::Started,
                    "completed" => LifecycleState::Completed,
                    "cancelled" => LifecycleState::Cancelled,
                    _ => LifecycleState::Other(state),
                },
            })
        }
        "control_request" => {
            let request = raw
                .get("request")
                .ok_or(ProtocolError::InvalidFrame("request"))?;
            Ok(Inbound::ControlRequest {
                request_id: required(&raw, "request_id")?,
                request: ControlAsk {
                    subtype: required(request, "subtype")?,
                    raw,
                },
            })
        }
        "control_response" => {
            // The request id is inside the response object, not on the outer frame. Keep
            // the whole response object: subtype="error" and error describe a refusal,
            // while subtype="success" can acknowledge a request without any payload.
            let response = raw
                .get("response")
                .ok_or(ProtocolError::InvalidFrame("response"))?;
            Ok(Inbound::ControlResponse {
                request_id: required(response, "request_id")?,
                response: response.clone(),
            })
        }
        _ => Ok(Inbound::Other(raw)),
    }
}

/// Encode a stdin frame. The wire field `client_composed` is optional and only sent as `true`,
/// so `false` is represented by omitting it. Sending `true` suppresses slash-command and file
/// expansion, keeping module-composed content from being interpreted as CLI instructions.
pub fn encode(msg: &Outbound) -> Vec<u8> {
    let frame = match msg {
        Outbound::User {
            uuid,
            text,
            priority,
            client_composed,
        } => {
            let mut frame = json!({
                "type": "user", "uuid": uuid,
                "message": { "role": "user", "content": text },
                "parent_tool_use_id": null
            });
            if let Some(priority) = priority {
                frame["priority"] = Value::String(
                    match priority {
                        Priority::Now => "now",
                        Priority::Next => "next",
                        Priority::Later => "later",
                    }
                    .to_owned(),
                );
            }
            if *client_composed {
                frame["client_composed"] = Value::Bool(true);
            }
            frame
        }
        Outbound::Interrupt { request_id } => json!({
            "type": "control_request", "request_id": request_id,
            "request": { "subtype": "interrupt" }
        }),
        Outbound::ContextUsage { request_id } => json!({
            "type": "control_request", "request_id": request_id,
            "request": { "subtype": "get_context_usage" }
        }),
        Outbound::PermissionAnswer {
            request_id,
            decision,
        } => {
            let response = match decision {
                PermissionDecision::Allow { updated_input } => {
                    json!({ "behavior": "allow", "updatedInput": updated_input })
                }
                PermissionDecision::Deny { message } => {
                    json!({ "behavior": "deny", "message": message })
                }
            };
            json!({
                "type": "control_response",
                "response": { "subtype": "success", "request_id": request_id, "response": response }
            })
        }
    };
    let mut bytes = serde_json::to_vec(&frame).expect("a JSON value serializes without failure");
    bytes.push(b'\n');
    bytes
}

#[cfg(test)]
#[path = "protocol/tests.rs"]
mod tests;
