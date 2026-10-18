//! Magic Context's dream-claim v1 boundary, frozen by its upstream protocol
//! document and vectors (MC commit b90bb49004f8ecd0ffd88e7e84899d8c766fdbec),
//! and the claimant side of its dream-ownership v1 route (MC commit
//! 3d4c3dbdd1429282bd9c2b4047684d618c148e21).
//! Every request this claimant sends and every response it reads is shaped
//! here and nowhere else. ERROR frames stay distinct from `{ok:false,refusal}`
//! bodies. The attempt token is an opaque secret and is never logged.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub const VERSION: u64 = 1;
/// MC refuses any inbound body over 1 MiB, and caps prompt plus system at the same size.
pub const MAX_BYTES: usize = 1_048_576;
/// The only MC task tools this claimant can route. File and search tools would
/// need the filesystem fence, which this claimant does not declare.
pub const SUPPORTED_TOOLS: &[&str] = &["ctx_memory"];

pub fn identity_valid(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 512
}

pub fn request(method: &str) -> Value {
    json!({"method":format!("dream.child.{method}"),"v":VERSION})
}

pub fn pending() -> Value {
    request("pending")
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    pub child_guard: bool,
    pub steps: bool,
    pub tokens: bool,
    pub stop: bool,
    pub retire: bool,
    pub task_tools: bool,
    pub filesystem_fence: bool,
    pub default_model: bool,
    pub tools: Vec<String>,
}
impl Capabilities {
    /// What this claimant actually enforces. It has no file-open fence, so a
    /// descriptor naming any tool other than `ctx_memory` is refused by MC as
    /// `unavailable` before any prompt is handed out. It also does not resolve a
    /// creating session's default model, so a model-less descriptor is refused too.
    pub fn declared() -> Self {
        Self {
            child_guard: true,
            steps: true,
            tokens: true,
            stop: true,
            retire: true,
            task_tools: true,
            filesystem_fence: false,
            default_model: false,
            tools: SUPPORTED_TOOLS.iter().map(|t| (*t).to_owned()).collect(),
        }
    }
}

/// MC's dream-ownership v1 route (MC commit 3d4c3dbdd1429282bd9c2b4047684d618c148e21).
/// MC queues dream children for a module claimant only while that claimant has
/// a fresh declaration on its attested route, so it is not a `dream.child.*` call.
pub const OWNERSHIP_METHOD: &str = "dream.ownership";

/// The hidden agents this claimant can carry, each with the fixed tools MC's
/// child for that agent is given. Every tool listed is one this claimant routes,
/// and an agent given no tools (the classifier and reviewer) needs nothing from
/// the host at all. Agents that read files are absent, so MC never publishes
/// their tasks to this claimant.
pub const AGENTS: &[(&str, &[&str])] = &[
    ("dreamer", &["ctx_memory"]),
    ("dreamer-classifier", &[]),
    ("dreamer-reviewer", &[]),
];

/// What a claimant declares to `dream.ownership`: the same capabilities it sends
/// with every claim, and the agents it can carry.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Claimant {
    pub capabilities: Capabilities,
    pub agents: BTreeMap<String, Vec<String>>,
}
impl Claimant {
    pub fn declared() -> Self {
        Self {
            capabilities: Capabilities::declared(),
            agents: AGENTS
                .iter()
                .map(|(agent, tools)| {
                    (
                        (*agent).to_owned(),
                        tools.iter().map(|t| (*t).to_owned()).collect(),
                    )
                })
                .collect(),
        }
    }
}

/// `Some` declares (or renews) the claimant on this route; `None` sends
/// `claimant: null`, which withdraws it.
pub fn ownership(claimant: Option<&Claimant>) -> Value {
    json!({"method":OWNERSHIP_METHOD,"v":VERSION,"claimant":claimant})
}

pub fn claim(entry_id: &str, epoch: &str, capabilities: &Capabilities) -> Value {
    let mut value = request("claim");
    value["entry_id"] = json!(entry_id);
    value["claimant_epoch"] = json!(epoch);
    value["capabilities"] = serde_json::to_value(capabilities).expect("capabilities object");
    value
}

/// The four fields that authenticate one attempt. MC resolves authority from its
/// own record of these; nothing else in a request grants anything.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct Credential {
    pub entry_id: String,
    pub token: String,
    pub child_id: String,
    pub claimant_epoch: String,
}
impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credential")
            .field("entry_id", &self.entry_id)
            .finish_non_exhaustive()
    }
}

pub fn owned(method: &str, credential: &Credential) -> Value {
    let mut value = request(method);
    value["entry_id"] = json!(credential.entry_id);
    value["token"] = json!(credential.token);
    value["child_id"] = json!(credential.child_id);
    value["claimant_epoch"] = json!(credential.claimant_epoch);
    value
}
pub fn opened(credential: &Credential, host_child_id: &str) -> Value {
    let mut value = owned("opened", credential);
    value["host_child_id"] = json!(host_child_id);
    value
}
pub fn heartbeat(credential: &Credential) -> Value {
    owned("heartbeat", credential)
}
/// Callers send `true, true` only after the hidden child is actually stopped and
/// deleted. Other values exist so the frozen `cleanup_unknown` case can be replayed.
pub fn cleanup(credential: &Credential, quiescent: bool, retired: bool) -> Value {
    let mut value = owned("cleanup", credential);
    value["quiescent"] = json!(quiescent);
    value["retired"] = json!(retired);
    value
}
/// Pre-start shortcut: the child (if any) is already gone and no prompt was sent.
pub fn unavailable(credential: &Credential) -> Value {
    let mut value = owned("unavailable", credential);
    value["quiescent"] = json!(true);
    value["retired"] = json!(true);
    value
}
pub fn event(credential: &Credential, seq: u64, event: &Event) -> Value {
    let mut value = owned("event", credential);
    value["seq"] = json!(seq);
    value["event"] = serde_json::to_value(event).expect("event object");
    value
}
pub fn tool(credential: &Credential, call_id: &str, tool: &str, arguments: &Value) -> Value {
    let mut value = owned("tool", credential);
    value["call_id"] = json!(call_id);
    value["tool"] = json!(tool);
    value["arguments"] = arguments.clone();
    value
}

pub fn encode(value: &Value) -> Result<Vec<u8>, crate::Error> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > MAX_BYTES {
        return Err("dreamer_body_too_large".into());
    }
    Ok(bytes)
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
}

/// Ordered child events. The claimant never manufactures receipts: a receipt
/// event only names a call MC itself already answered with a receipt.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    Step,
    Message {
        message_id: String,
        role: String,
        text: String,
    },
    Usage {
        message_id: String,
        usage: Usage,
        completed: bool,
    },
    Receipt {
        call_id: String,
    },
    Complete {
        text: String,
        length_capped: bool,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PendingEntry {
    pub entry_id: String,
    pub deadline_ms: i64,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Control {
    pub ok: bool,
    pub start: bool,
    pub stop: bool,
    pub retire: bool,
    pub claim_deadline_ms: Option<i64>,
    pub heartbeat_interval_ms: u64,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub project: String,
    pub session: String,
    pub generation: u64,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskLease {
    pub scope: Scope,
    pub invocation: String,
    pub expires_at_ms: i64,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Domain {
    pub key: String,
    pub holder: String,
    pub generation: u64,
    pub expires_at_ms: i64,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Model {
    pub model: String,
    pub qualifier: Option<String>,
}
/// The one already-selected attempt. Unknown fields are refused rather than
/// ignored: a descriptor carrying constraints this claimant cannot read must
/// not be run as if they were absent.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Descriptor {
    pub scope: Scope,
    pub invocation: String,
    pub task: String,
    pub task_lease: TaskLease,
    pub domain: Domain,
    pub parent_session_id: String,
    pub child_id: String,
    pub directory: String,
    pub agent: String,
    pub allowed_tools: Vec<String>,
    pub max_steps: u32,
    pub model: Option<Model>,
    pub system: String,
    pub prompt: String,
    pub deadline_ms: i64,
    pub token_budget: Option<u64>,
}
impl std::fmt::Debug for Descriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Descriptor")
            .field("task", &self.task)
            .field("allowed_tools", &self.allowed_tools)
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BudgetAction {
    Continue,
    Finalize,
    Stop,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub tool: String,
    pub affected_ids: Vec<String>,
    pub details: Value,
}
/// MC refusals are open strings (`stale_attempt`, `LeaseLost`, `observer_failed: …`).
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct Refusal(pub String);
impl Refusal {
    pub fn is(&self, name: &str) -> bool {
        self.0 == name
    }
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RpcError {
    pub code: String,
    #[serde(default)]
    pub message: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Runner {
    pub kind: String,
    pub source: String,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Withheld {
    pub task: String,
    pub reason: String,
}
/// MC's answer to `dream.ownership`: the dream tasks it now publishes for the
/// route's project. `claimant_declared` says whether a fresh claimant
/// declaration counted towards that list.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Ownership {
    pub ok: bool,
    pub v: u64,
    pub activated: bool,
    pub runner: Runner,
    pub claimant_declared: bool,
    pub published: Vec<String>,
    pub withheld: Vec<Withheld>,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(untagged)]
pub enum Response {
    Ownership(Ownership),
    Pending {
        ok: bool,
        entries: Vec<PendingEntry>,
    },
    Claim {
        ok: bool,
        entry_id: String,
        token: String,
        descriptor: Box<Descriptor>,
        control: Control,
    },
    Control(Control),
    Event {
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        budget_action: Option<BudgetAction>,
    },
    Tool {
        ok: bool,
        output: Value,
        receipt: Option<Receipt>,
    },
    Ack {
        ok: bool,
    },
    Refused {
        ok: bool,
        refusal: Refusal,
        #[serde(skip_serializing_if = "Option::is_none")]
        outcome: Option<String>,
    },
    Error(RpcError),
}
impl Response {
    /// The vectors record an ERROR frame as `{"error":code}`; every other
    /// response is its JSON body.
    pub fn normalized(&self) -> Value {
        match self {
            Self::Error(error) => json!({"error":error.code}),
            other => serde_json::to_value(other).expect("response object"),
        }
    }
}

fn strict<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, crate::Error> {
    Ok(serde_json::from_value(value)?)
}

pub fn decode(method: &str, error: bool, bytes: &[u8]) -> Result<Response, crate::Error> {
    if error {
        return Ok(Response::Error(serde_json::from_slice(bytes)?));
    }
    let value: Value = serde_json::from_slice(bytes)?;
    let object = value.as_object().ok_or("dreamer_response_invalid")?;
    match value["ok"].as_bool() {
        Some(false) => {
            if object
                .keys()
                .any(|k| !["ok", "refusal", "outcome"].contains(&k.as_str()))
            {
                return Err("dreamer_response_invalid".into());
            }
            Ok(Response::Refused {
                ok: false,
                refusal: strict(value["refusal"].clone())?,
                outcome: value
                    .get("outcome")
                    .map(|o| strict(o.clone()))
                    .transpose()?,
            })
        }
        Some(true) => {
            let fields = |allowed: &[&str]| {
                if object.keys().all(|k| allowed.contains(&k.as_str())) {
                    Ok(())
                } else {
                    Err::<(), crate::Error>("dreamer_response_invalid".into())
                }
            };
            match method {
                OWNERSHIP_METHOD => Ok(Response::Ownership(strict(value)?)),
                "dream.child.pending" => {
                    fields(&["ok", "entries"])?;
                    Ok(Response::Pending {
                        ok: true,
                        entries: strict(value["entries"].clone())?,
                    })
                }
                "dream.child.claim" => {
                    fields(&["ok", "entry_id", "token", "descriptor", "control"])?;
                    Ok(Response::Claim {
                        ok: true,
                        entry_id: strict(value["entry_id"].clone())?,
                        token: strict(value["token"].clone())?,
                        descriptor: strict(value["descriptor"].clone())?,
                        control: strict(value["control"].clone())?,
                    })
                }
                "dream.child.opened" | "dream.child.heartbeat" => {
                    Ok(Response::Control(strict(value)?))
                }
                "dream.child.event" => {
                    fields(&["ok", "budget_action"])?;
                    Ok(Response::Event {
                        ok: true,
                        budget_action: value
                            .get("budget_action")
                            .map(|a| strict(a.clone()))
                            .transpose()?,
                    })
                }
                "dream.child.tool" => {
                    fields(&["ok", "output", "receipt"])?;
                    Ok(Response::Tool {
                        ok: true,
                        output: value
                            .get("output")
                            .cloned()
                            .ok_or("dreamer_output_missing")?,
                        receipt: strict(value.get("receipt").cloned().unwrap_or(Value::Null))?,
                    })
                }
                "dream.child.cleanup" | "dream.child.unavailable" => {
                    fields(&["ok"])?;
                    Ok(Response::Ack { ok: true })
                }
                _ => Err("dreamer_method_invalid".into()),
            }
        }
        None => Err("dreamer_response_invalid".into()),
    }
}
