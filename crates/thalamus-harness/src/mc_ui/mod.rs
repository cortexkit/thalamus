//! Inert, versioned Magic Context (MC) UI contract. No transport, host registration,
//! or MC imports.
//!
//! Operation names and read payloads are provisional until MC advertises them.
pub mod grammar;
pub mod inventory;

#[cfg(any(test, feature = "test-support"))]
pub mod fake;
#[cfg(test)]
mod tests;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;

/// Only version 1 is accepted; an unknown version must negotiate, not guess.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Version {
    #[serde(rename = "1")]
    V1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    UiCapabilities,
    ReadSidebar,
    ReadStatus,
    ReadEmbed,
    ReadCompartmentCount,
    ReadTodos,
    RecompPreview,
    RecompStart,
    Rescore,
    Wrapup,
    Flush,
    FlushHandoff,
    Dream,
    Embed,
    JobRead,
    JobCancel,
    UiEvents,
    NoticeCurrentness,
}

/// The single operation-name table: replace placeholders here with the names
/// agreed with the ck-mc provider during UI protocol negotiation.
pub const OPERATIONS: &[(Operation, &str)] = &[
    (Operation::UiCapabilities, "mc.ui_capabilities"),
    (Operation::ReadSidebar, "mc.read_sidebar"),
    (Operation::ReadStatus, "mc.read_status"),
    (Operation::ReadEmbed, "mc.read_embed"),
    (Operation::ReadCompartmentCount, "mc.read_compartment_count"),
    (Operation::ReadTodos, "mc.read_todos"),
    (Operation::RecompPreview, "mc.recomp_preview"),
    (Operation::RecompStart, "mc.recomp_start"),
    (Operation::Rescore, "mc.rescore"),
    (Operation::Wrapup, "mc.wrapup"),
    (Operation::Flush, "mc.flush"),
    (Operation::FlushHandoff, "mc.flush_handoff"),
    (Operation::Dream, "mc.dream"),
    (Operation::Embed, "mc.embed"),
    (Operation::JobRead, "mc.job_read"),
    (Operation::JobCancel, "mc.job_cancel"),
    (Operation::UiEvents, "mc.ui_events"),
    (Operation::NoticeCurrentness, "mc.notice_currentness"),
];

impl Serialize for Operation {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(OPERATIONS.iter().find(|(op, _)| op == self).unwrap().1)
    }
}

impl<'de> Deserialize<'de> for Operation {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        OPERATIONS
            .iter()
            .find(|(_, wire)| *wire == name)
            .map(|(op, _)| *op)
            .ok_or_else(|| serde::de::Error::custom("unnegotiated MC UI operation"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "support", rename_all = "snake_case", deny_unknown_fields)]
pub enum Support {
    Supported,
    Unsupported { reason: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    pub schema_version: Version,
    /// Keys are inventory surface IDs, including host-local and unsupported entries.
    pub ui_capabilities: BTreeMap<String, Support>,
    pub manual_tasks: Vec<grammar::DreamTask>,
    pub full_recomp: Support,
    pub partial_recomp: Support,
    pub wrapup: Support,
    pub release: Release,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub version: String,
    pub features: Vec<String>,
    pub footer: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Authority {
    Mc,
    Host,
    HostMirror,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provenance {
    pub authority: Authority,
    pub source: String,
    pub model_generation: Option<u64>,
    pub config_generation: Option<u64>,
    pub project_generation: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ReadState<T> {
    Available {
        value: T,
    },
    Disabled {
        reason: String,
    },
    Paused {
        reason: String,
        last_known: Option<T>,
    },
    Unknown {
        reason: String,
        last_known: Option<T>,
    },
    Error {
        error: UiError,
        last_known: Option<T>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReadEnvelope<T> {
    pub schema_version: Version,
    pub provenance: Provenance,
    pub generation: u64,
    pub as_of_ms: u64,
    #[serde(flatten)]
    pub state: ReadState<T>,
}

/// MC has not published canonical sidebar/status/embed field schemas. Keep their
/// projections opaque rather than deriving counts or treating null, false, zero,
/// and TTL -1 as equivalent values.
pub type Projection = BTreeMap<String, Value>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "model", content = "read", rename_all = "snake_case")]
pub enum ReadModel {
    Sidebar(ReadEnvelope<Projection>),
    Status(ReadEnvelope<Projection>),
    Embed(ReadEnvelope<Projection>),
    CompartmentCount(ReadEnvelope<CompartmentCount>),
    Todos(ReadEnvelope<TodoSnapshot>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompartmentCount {
    pub count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TodoState {
    Pending,
    InProgress,
    Completed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TodoPriority {
    High,
    Medium,
    Low,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Todo {
    pub id: String,
    pub text: String,
    pub state: TodoState,
    pub priority: TodoPriority,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TodoSnapshot {
    pub items: Vec<Todo>,
}

/// RelayCode accepts only these values in schema v1. Domain error codes from
/// ck-mc use the separate Module variant and are not restricted to a fixed set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelayCode {
    InvalidArguments,
    NotAdmitted,
    SessionGone,
    ScopeMissing,
    ScopeStale,
    ProviderUnavailable,
    UnsupportedUiCapability,
    UiNoticeUnsupported,
    MalformedReply,
    CorrelationMismatch,
    DeadlineBeforeSend,
    Cancelled,
    OutcomeUnknown,
    CapacityExceeded,
    OutboxFull,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum ErrorOrigin {
    Module { code: String },
    Relay { code: RelayCode },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiError {
    #[serde(flatten)]
    pub origin: ErrorOrigin,
    pub retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub command_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub job_id: Option<String>,
    pub message: Box<str>,
}

impl UiError {
    pub fn relay(code: RelayCode, message: impl Into<String>) -> Self {
        Self {
            origin: ErrorOrigin::Relay { code },
            retryable: false,
            request_id: None,
            command_id: None,
            job_id: None,
            message: message.into().into_boxed_str(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum Admission {
    Completed { value: Value },
    NoOp { reason: String },
    Refusal { error: UiError },
    Accepted { command_id: String, job_id: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum JobState {
    Armed,
    Drained { count: u64 },
    Superseded,
    Queued,
    Running { progress: Option<Value> },
    PauseRequested,
    Paused,
    CancelRequested,
    Cancelled,
    Completed { value: Value },
    Failed { error: UiError },
    OutcomeUnknown { reason: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub schema_version: Version,
    pub session: String,
    pub command_id: String,
    pub job_id: String,
    pub operation: Operation,
    pub state: JobState,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum CancelResult {
    Pending,
    Cancelled,
    TooLate,
    NotFound,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub session: String,
    pub scope_epoch: u64,
    pub project_generation: u64,
    pub lineage_generation: u64,
}

/// Issued by MC, not an authorization created by a command parser. Changing the
/// session's scope/project/lineage binding or the preview's history source
/// invalidates the entire token, including repeat confirmations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfirmationToken {
    pub token: String,
    pub target: Target,
    pub source_generation: u64,
    pub compartment_ids: Vec<String>,
    pub protected_tail_id: String,
    pub effective_range: Option<grammar::MessageRange>,
    pub expires_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub schema_version: Version,
    pub request_id: String,
    pub command_id: Option<String>,
    pub target: Target,
    pub deadline_ms: u64,
    pub operation: Operation,
    pub params: Value,
}

/// Provisional scoped Magic Context response. Correlation is checked before
/// returning data to a bridge, so another request's reply cannot be displayed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Response {
    Capabilities(Capabilities),
    Read(ReadModel),
    Admission(Admission),
    Job(Option<Job>),
    Cancel(CancelResult),
    Events(EventBatch),
    Currentness(NoticeCurrentness),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseEnvelope {
    pub schema_version: Version,
    pub request_id: String,
    pub command_id: Option<String>,
    pub response: Response,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    ReadInvalidated,
    Progress,
    Terminal,
    Withdrawn,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    Info,
    Warning,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "snake_case")]
pub enum Currentness {
    CheckSender { notice_id: String },
    CurrentUntilWithdrawn { notice_id: String },
    SupersededByRebuild { generation: u64 },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub schema_version: Version,
    pub event_id: String,
    pub sequence: u64,
    pub command_id: Option<String>,
    pub job_id: Option<String>,
    pub target: Target,
    pub kind: EventKind,
    pub title: String,
    pub text: String,
    pub level: Level,
    #[serde(
        rename = "rpcDisplay",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub rpc_display: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub details: Option<Value>,
    pub read_model_generation: u64,
    pub currentness: Currentness,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoticeCurrentness {
    Current,
    Withdrawn,
    Superseded,
    Unknown,
}

/// Resume events strictly after the bridge's last acknowledged sequence. On a
/// gap, fetch canonical read models and job outcomes from MC; do not treat the
/// missing events as proof that a job completed successfully.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventBatch {
    pub after_sequence: u64,
    pub gap: bool,
    pub events: Vec<Event>,
}
