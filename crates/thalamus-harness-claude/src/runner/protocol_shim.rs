//! Temporary protocol copy; replace this module with `crate::protocol` once the shared codec lands.
//! Keeping the wire shapes here lets the runner be checked independently of the codec implementation.

use serde_json::{json, Value};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct Frame {
    pub uuid: Option<Uuid>,
    pub session_id: Option<String>,
    pub parent_tool_use_id: Option<String>,
    pub message: Value,
    pub raw: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecycleState {
    Queued,
    Started,
    Completed,
    Cancelled,
    Other(String),
}

#[derive(Clone, Debug)]
pub struct ResultMsg {
    pub subtype: String,
    pub is_error: bool,
    pub terminal_reason: Option<String>,
    pub user_message_uuids: Vec<Uuid>,
    pub api_error_status: Option<u16>,
    pub usage: Option<Value>,
    pub raw: Value,
}

#[derive(Clone, Debug)]
pub struct ControlAsk {
    pub subtype: String,
    pub raw: Value,
}

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Priority {
    Now,
    Next,
    Later,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PermissionDecision {
    Allow { updated_input: Value },
    Deny { message: String },
}

#[derive(Clone, Debug)]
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

pub type ProtocolError = serde_json::Error;

pub fn decode_line(line: &[u8]) -> Result<Inbound, ProtocolError> {
    let raw: Value = serde_json::from_slice(line)?;
    let string = |key: &str| raw[key].as_str().unwrap_or_default().to_owned();
    Ok(match raw["type"].as_str() {
        Some("system") => Inbound::System(raw),
        Some("assistant") => Inbound::Assistant(frame(raw)),
        Some("user") => Inbound::User(frame(raw)),
        Some("result") => Inbound::Result(ResultMsg {
            subtype: string("subtype"),
            is_error: raw["is_error"].as_bool().unwrap_or(false),
            terminal_reason: raw["terminal_reason"].as_str().map(str::to_owned),
            user_message_uuids: raw["user_message_uuids"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str()?.parse().ok())
                .collect(),
            api_error_status: raw["api_error_status"]
                .as_u64()
                .and_then(|n| n.try_into().ok()),
            usage: raw.get("usage").cloned(),
            raw,
        }),
        Some("command_lifecycle") => {
            let Some(command_uuid) = raw["command_uuid"].as_str().and_then(|s| s.parse().ok())
            else {
                return Ok(Inbound::Other(raw));
            };
            let state = match raw["state"].as_str().unwrap_or_default() {
                "queued" => LifecycleState::Queued,
                "started" => LifecycleState::Started,
                "completed" => LifecycleState::Completed,
                "cancelled" => LifecycleState::Cancelled,
                other => LifecycleState::Other(other.to_owned()),
            };
            Inbound::Lifecycle {
                command_uuid,
                state,
            }
        }
        Some("control_request") => {
            let request_id = string("request_id");
            let subtype = raw["request"]["subtype"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            Inbound::ControlRequest {
                request_id,
                request: ControlAsk { subtype, raw },
            }
        }
        Some("control_response") => {
            let response = raw["response"].clone();
            Inbound::ControlResponse {
                request_id: response["request_id"]
                    .as_str()
                    .or_else(|| raw["request_id"].as_str())
                    .unwrap_or_default()
                    .to_owned(),
                response,
            }
        }
        _ => Inbound::Other(raw),
    })
}

pub fn encode(msg: &Outbound) -> Vec<u8> {
    let raw = match msg {
        Outbound::User {
            uuid,
            text,
            priority,
            client_composed,
        } => {
            let mut v =
                json!({"type":"user", "uuid":uuid, "message":{"role":"user", "content":text}});
            if let Some(p) = priority {
                v["priority"] = json!(match p {
                    Priority::Now => "now",
                    Priority::Next => "next",
                    Priority::Later => "later",
                });
            }
            if *client_composed {
                v["client_composed"] = json!(true);
                v["origin"] = json!({"kind":"channel", "server":"thalamus"});
            }
            v
        }
        Outbound::Interrupt { request_id } => {
            json!({"type":"control_request", "request_id":request_id, "request":{"subtype":"interrupt"}})
        }
        Outbound::ContextUsage { request_id } => {
            json!({"type":"control_request", "request_id":request_id, "request":{"subtype":"get_context_usage"}})
        }
        Outbound::PermissionAnswer {
            request_id,
            decision,
        } => {
            let response = match decision {
                PermissionDecision::Allow { updated_input } => {
                    json!({"behavior":"allow", "updatedInput":updated_input})
                }
                PermissionDecision::Deny { message } => {
                    json!({"behavior":"deny", "message":message})
                }
            };
            json!({"type":"control_response", "response":{"subtype":"success", "request_id":request_id, "response":response}})
        }
    };
    let mut bytes = serde_json::to_vec(&raw).expect("JSON values serialize");
    bytes.push(b'\n');
    bytes
}

fn frame(raw: Value) -> Frame {
    Frame {
        uuid: raw["uuid"].as_str().and_then(|s| s.parse().ok()),
        session_id: raw["session_id"].as_str().map(str::to_owned),
        parent_tool_use_id: raw["parent_tool_use_id"].as_str().map(str::to_owned),
        message: raw["message"].clone(),
        raw,
    }
}
