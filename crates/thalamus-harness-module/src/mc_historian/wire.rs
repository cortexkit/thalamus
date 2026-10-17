//! Magic Context's historian v1 boundary, frozen by its upstream protocol and
//! compatibility vectors at commit 22e0df5c in the Magic Context repository.
//! ERROR frames remain distinct from refusal RESPONSE bodies. Tokens are opaque
//! attempt credentials, never diagnostic identifiers.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const VERSION: u64 = 1;
pub const MAX_BYTES: usize = 50_331_648;
pub fn identity_valid(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 512
}
pub fn request(method: &str) -> Value {
    json!({"method":format!("historian.{method}"),"v":VERSION})
}
pub fn claim(run_id: &str, claimant: &str) -> Value {
    let mut value = request("claim");
    value["run_id"] = json!(run_id);
    value["claimant_instance_id"] = json!(claimant);
    value
}
pub fn owned(method: &str, run_id: &str, token: &str) -> Value {
    let mut value = request(method);
    value["run_id"] = json!(run_id);
    value["token"] = json!(token);
    value
}
pub fn complete(run_id: &str, token: &str, report: &Report) -> Result<Value, crate::Error> {
    if !report.valid() {
        return Err("historian_report_invalid".into());
    }
    let mut value = owned("complete", run_id, token);
    value.as_object_mut().expect("request object").extend(
        serde_json::to_value(report)?
            .as_object()
            .expect("report object")
            .clone(),
    );
    Ok(value)
}
pub fn encode(value: &Value) -> Result<Vec<u8>, crate::Error> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > MAX_BYTES {
        return Err("historian_body_too_large".into());
    }
    Ok(bytes)
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    UnknownRun,
    NotPending,
    AlreadyClaimed,
    NotClaimed,
    SupersededToken,
    AlreadyReported,
    RunExpired,
    StageIdentityMismatch,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    HostLaneRequiresHarnessModule,
    HostLaneScopeMissing,
    RouteUnbound,
    BadRequest,
    InvalidParams,
    StoreLoadFailed,
    StoreWriteFailed,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RpcError {
    pub code: ErrorCode,
    pub message: String,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PendingRun {
    pub run_id: String,
    pub session_id: String,
    pub chunk_fingerprint: String,
    pub prompt_bytes_len: u64,
    pub deadline_ms: u64,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Heartbeat {
    pub claim_deadline_ms: u64,
    pub heartbeat_interval_ms: u64,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Publish {
    Immediate,
    Deferred,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Accepted {
    pub accepted: bool,
    pub publish: Publish,
}
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum Response {
    Pending {
        ok: bool,
        runs: Vec<PendingRun>,
    },
    Claim {
        ok: bool,
        #[serde(flatten)]
        attempt: Attempt,
    },
    Heartbeat {
        ok: bool,
        #[serde(flatten)]
        renewal: Heartbeat,
    },
    Complete {
        ok: bool,
        #[serde(flatten)]
        report: Accepted,
    },
    Refused {
        ok: bool,
        refusal: Refusal,
    },
    Error(RpcError),
}
pub fn decode(method: &str, error: bool, bytes: &[u8]) -> Result<Response, crate::Error> {
    if error {
        return Ok(Response::Error(serde_json::from_slice(bytes)?));
    }
    let value: Value = serde_json::from_slice(bytes)?;
    match value["ok"].as_bool() {
        Some(false) => Ok(Response::Refused {
            ok: false,
            refusal: serde_json::from_value(value["refusal"].clone())?,
        }),
        Some(true) => match method {
            "historian.pending" => Ok(Response::Pending {
                ok: true,
                runs: serde_json::from_value(value["runs"].clone())?,
            }),
            "historian.claim" => Ok(Response::Claim {
                ok: true,
                attempt: serde_json::from_value(value)?,
            }),
            "historian.heartbeat" => Ok(Response::Heartbeat {
                ok: true,
                renewal: serde_json::from_value(value)?,
            }),
            "historian.complete" => {
                let report: Accepted = serde_json::from_value(value)?;
                if !report.accepted {
                    return Err("historian_report_not_accepted".into());
                }
                Ok(Response::Complete { ok: true, report })
            }
            _ => Err("historian_method_invalid".into()),
        },
        None => Err("historian_response_invalid".into()),
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Attempt {
    pub run_id: String,
    pub session_id: String,
    pub attempt: u64,
    pub token: String,
    pub prompt: Prompt,
    pub model_chain: Vec<String>,
    pub await_budget_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub historian_timeout_ms: Option<u64>,
    pub claim_deadline_ms: u64,
    pub heartbeat_interval_ms: u64,
}
impl std::fmt::Debug for Attempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Attempt")
            .field("attempt", &self.attempt)
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Prompt {
    pub system: String,
    pub user: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Output {
    pub text: String,
    #[serde(default)]
    pub length_capped: bool,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct Failure {
    #[serde(default = "default_error_code")]
    pub code: String,
    #[serde(default = "default_error_message")]
    pub message: String,
}
fn default_error_code() -> String {
    "host_runner_error".into()
}
fn default_error_message() -> String {
    "host runner reported a failure with no message".into()
}
#[derive(Clone, Deserialize, Serialize)]
pub struct Invocation {
    pub provider_id: Option<String>,
    pub model_id: Option<String>,
    pub started_at: u64,
    pub ended_at: u64,
    pub status: InvocationStatus,
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cache_read_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
    pub error: Option<String>,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InvocationStatus {
    Completed,
    Failed,
    Aborted,
    TimedOut,
    Empty,
}
fn telemetry<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Invocation>, D::Error> {
    let value = Value::deserialize(d)?;
    Ok(value
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .take(64)
                .filter_map(|entry| serde_json::from_value(entry.clone()).ok())
                .collect()
        })
        .unwrap_or_default())
}
#[derive(Clone, Deserialize, Serialize)]
pub struct Report {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<Output>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Failure>,
    #[serde(default, deserialize_with = "telemetry")]
    pub invocations: Vec<Invocation>,
}
impl Report {
    pub fn valid(&self) -> bool {
        self.output.is_some() != self.error.is_some()
            && self.invocations.len() <= 64
            && self
                .output
                .as_ref()
                .is_none_or(|o| o.text.len() <= MAX_BYTES)
    }
}
