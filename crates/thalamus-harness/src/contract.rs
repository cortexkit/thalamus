//! A shared interface for driving harness conversations. Capabilities describe which host
//! primitives are available; session facts qualify behavior that depends on launch settings
//! or the session's current model.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, pin::Pin};
use tokio_stream::Stream;

macro_rules! id {
    ($($name:ident),+ $(,)?) => {$ (
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);
    )+};
}
id!(
    HostId,
    SessionId,
    NativeSessionId,
    DeliveryId,
    MessageId,
    TurnId,
    ProviderId,
    ScopeId,
    RequestId
);

/// Keep the harness names providers already use to namespace tasks and undo history.
/// MCP (Model Context Protocol) is only a tool transport; an `mcp:*` identity would
/// orphan work previously stored under the harness's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HarnessIdentity {
    Opencode,
    Opencode2,
    Pi,
    Omp,
    ClaudeCode,
    Codex,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostHandle {
    pub id: HostId,
    pub harness: HarnessIdentity,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionHandle {
    pub id: SessionId,
    pub host: HostHandle,
    pub native_id: NativeSessionId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryClass {
    Steer,
    Queue,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOrigin {
    Person,
    SystemNotice,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LandedVia {
    Native,
    Emulated,
    InterruptRestart,
}
pub type SteerMode = LandedVia;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueMode {
    Native,
    Emulated,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    None,
    Weak,
    Strong,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactSource {
    Protocol,
    Hook,
    Wire,
    Heuristic,
}

/// A value can be measured for a session, rather than claimed for all launches of a host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "basis", rename_all = "snake_case")]
pub enum Capability<T> {
    Host {
        value: T,
    },
    SessionFact {
        value: T,
        session: SessionId,
        fact: String,
        sequence: u64,
    },
}
impl<T> Capability<T> {
    pub fn value(&self) -> &T {
        match self {
            Self::Host { value } | Self::SessionFact { value, .. } => value,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookKind {
    Observe,
    Gate,
    Transform,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookCapability {
    pub name: String,
    pub kind: HookKind,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolEntry {
    Native,
    Mcp,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum BuiltinReplacement {
    Unchanged,
    SameName { module_tool: String },
    Disabled { replacement: String },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlwaysLoaded {
    Native,
    ToolSearchDisabled,
    MarkedAlwaysLoaded,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolLoading {
    pub can_defer_definitions: bool,
    pub module_tools: AlwaysLoaded,
    pub mid_session_changes: bool,
}
/// Notices must reach the model without counting as user input or creating a person's
/// history turn, whether the host offers a native notice primitive or the bridge emulates it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemNoticeMode {
    Native,
    Emulated,
    Unsupported,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireOnly {
    CacheMarkers,
    HistoryTransform,
    OutboundValidation,
}
/// Storing an injected message may change how the host renders it on the next model request.
/// Measure that rendering against the injected bytes before claiming prompt-cache stability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmulatedHistory {
    ByteIdentical,
    CacheMiss,
    NoPersistence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capabilities {
    pub runner: Capability<bool>,
    pub bridge: Capability<bool>,
    pub steer: Capability<Option<SteerMode>>,
    pub steer_interrupts_tools: Capability<bool>,
    pub queue: Capability<Option<QueueMode>>,
    pub start_turn_idle: Capability<bool>,
    pub interrupt: Capability<bool>,
    pub transcript_pages: Capability<bool>,
    pub turn_end_quality: Capability<Quality>,
    pub hooks: Capability<Vec<HookCapability>>,
    pub tools: Capability<ToolEntry>,
    pub replaces_builtins: Capability<BTreeMap<String, BuiltinReplacement>>,
    pub tool_loading: Capability<ToolLoading>,
    pub system_notice: Capability<SystemNoticeMode>,
    pub ui_notice: Capability<bool>,
    pub wire_only: Capability<Vec<WireOnly>>,
    pub emulated_history: Capability<EmulatedHistory>,
}

/// Workers identify their own scope and its parent head (the supervising agent's scope),
/// not an agent id. Ephemeral runs identify both the agent whose policy applies and the
/// run whose temporary authority is being used.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScopeKind {
    Head { agent_id: String },
    Worker { parent: ScopeId },
    Ephemeral { agent_id: String, run_id: String },
}
/// Attribution supplied by the authenticated CortexKit daemon. A provider transport must
/// verify that provenance; these fields alone do not turn a host's claim into credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeFacts {
    pub scope: ScopeId,
    pub authority_owner: String,
    pub owner_authorized: bool,
    pub kind: ScopeKind,
}
impl ScopeFacts {
    pub fn is_first_party(&self) -> bool {
        self.authority_owner == "reserved:prefrontal-core" && self.owner_authorized
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderBind {
    pub provider: ProviderId,
    pub session: SessionId,
    pub harness: HarnessIdentity,
    pub scope: ScopeFacts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchPlan {
    pub arguments: Vec<String>,
    pub permission_rules: Vec<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptCursor(pub String);
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptMessage {
    pub id: MessageId,
    pub origin: DeliveryOrigin,
    pub bytes: Vec<u8>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptPage {
    pub messages: Vec<TranscriptMessage>,
    pub next: Option<TranscriptCursor>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostFacts {
    pub capabilities: Capabilities,
    pub scope: ScopeFacts,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Accepted;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shown;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Done;

// Separate enums prevent an operation from returning a refusal that has no meaning for it.
macro_rules! errors {
    ($name:ident { $($variant:ident),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $($variant),+ }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
        }
        impl std::error::Error for $name {}
    };
}
errors!(OpenSessionError {
    RunnerUnsupported,
    HostBusy,
    HostGone,
    NotAdmitted,
    InvalidLaunchPlan,
    ProjectRootNotApplied,
    TransportUnavailable
});
errors!(ResumeSessionError {
    RunnerUnsupported,
    HostBusy,
    HostGone,
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});
errors!(CompactError {
    CompactUnsupported,
    HostBusy,
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});
errors!(DeliverError {
    SteerUnsupported,
    QueueUnsupported,
    StartTurnIdleUnsupported,
    SystemNoticeUnsupported,
    HostBusy,
    SessionGone,
    NotAdmitted,
    DeliveryIdReuse,
    TransportUnavailable,
    OutcomeUnknown,
    NoAdapter
});
errors!(NotifyUiError {
    UiNoticeUnsupported,
    HostBusy,
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});
errors!(InterruptError {
    InterruptUnsupported,
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});
errors!(ReadTranscriptError {
    TranscriptPagesUnsupported,
    InvalidCursor,
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});
errors!(HostFactsError {
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});
errors!(CloseSessionError {
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});
errors!(EventsError {
    SessionGone,
    NotAdmitted,
    TransportUnavailable
});

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOutcome {
    Succeeded,
    Interrupted,
    Failed,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AdapterEventKind {
    TurnStarted {
        turn_id: TurnId,
    },
    TurnEnded {
        turn_id: TurnId,
        outcome: TurnOutcome,
    },
    MessageAppended {
        message_id: MessageId,
        usage: Option<ProviderUsage>,
    },
    ToolStarted {
        call_id: String,
        tool: String,
    },
    ToolEnded {
        call_id: String,
        succeeded: bool,
    },
    DeliveryLanded {
        delivery_id: DeliveryId,
    },
    Idle,
    HostExited {
        reason: ExitReason,
    },
}

/// The known causes of a host exit, also used by session-events v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    /// The harness module stopped the host on purpose.
    Stopped,
    /// A signal from outside the harness module ended the host.
    Killed,
    /// The host exited by itself with any exit code.
    Exited,
    /// The connection to a still-running host was lost.
    TransportLost,
    /// The harness module failed to attach to the host.
    AttachFailed,
    /// The adapter could not determine the exit reason.
    Unknown,
}

impl ExitReason {
    /// Classify an observed child status without interpreting a diagnostic message.
    pub fn from_exit_status(code: Option<i32>, signal: Option<i32>) -> Self {
        if signal.is_some() {
            Self::Killed
        } else if code.is_some() {
            Self::Exited
        } else {
            Self::Unknown
        }
    }
}
/// The ingest sequence is monotonic within one session, across all source kinds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdapterEvent {
    pub session: SessionId,
    pub sequence: u64,
    pub quality: Quality,
    pub source: FactSource,
    pub kind: AdapterEventKind,
}
pub type EventStream = Pin<Box<dyn Stream<Item = Result<AdapterEvent, EventsError>> + Send>>;

#[async_trait]
pub trait Adapter: Send + Sync {
    async fn open_session(
        &self,
        host: &HostHandle,
        launch_plan: &LaunchPlan,
    ) -> Result<SessionHandle, OpenSessionError>;
    async fn compact(
        &self,
        session: &SessionHandle,
        reason: &str,
    ) -> Result<Accepted, CompactError>;
    async fn resume_session(
        &self,
        host: &HostHandle,
        native_id: &NativeSessionId,
    ) -> Result<SessionHandle, ResumeSessionError>;
    /// Acceptance is not proof of landing. A system notice must reach the model without
    /// becoming a person's turn, counting as user input, or starting title generation.
    async fn deliver(
        &self,
        session: &SessionHandle,
        delivery_id: &DeliveryId,
        class: DeliveryClass,
        text: &str,
        origin: DeliveryOrigin,
    ) -> Result<Accepted, DeliverError>;
    async fn notify_ui(
        &self,
        session: &SessionHandle,
        notice: &str,
    ) -> Result<Shown, NotifyUiError>;
    async fn interrupt(
        &self,
        session: &SessionHandle,
        reason: &str,
    ) -> Result<Done, InterruptError>;
    async fn read_transcript(
        &self,
        session: &SessionHandle,
        cursor: Option<&TranscriptCursor>,
    ) -> Result<TranscriptPage, ReadTranscriptError>;
    async fn host_facts(&self, session: &SessionHandle) -> Result<HostFacts, HostFactsError>;
    async fn read_history(
        &self,
        _session: &SessionHandle,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<crate::read_surface::Page, crate::read_surface::ReadError> {
        Err(crate::read_surface::ReadError::Unsupported)
    }
    async fn status_snapshot(
        &self,
        _session: &SessionHandle,
    ) -> Result<crate::read_surface::Status, crate::read_surface::ReadError> {
        Err(crate::read_surface::ReadError::Unsupported)
    }
    async fn close_session(&self, session: &SessionHandle) -> Result<Done, CloseSessionError>;
    async fn events(&self, session: &SessionHandle) -> Result<EventStream, EventsError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn harness_names_are_closed_and_keep_provider_namespaces() {
        for name in ["opencode", "pi", "omp", "claude-code", "codex"] {
            let identity: HarnessIdentity = serde_json::from_str(&format!("\"{name}\"")).unwrap();
            assert_eq!(
                serde_json::to_string(&identity).unwrap(),
                format!("\"{name}\"")
            );
        }
        assert!(serde_json::from_str::<HarnessIdentity>("\"mcp:opencode\"").is_err());
        for name in ["oh-my-pi", "mcp:omp"] {
            assert!(serde_json::from_str::<HarnessIdentity>(&format!("\"{name}\"")).is_err());
        }
        assert_eq!(
            crate::session_events::Harness::for_identity(HarnessIdentity::Omp),
            None
        );
        assert_eq!(crate::agent_data::ref_kind(HarnessIdentity::Omp), None);
    }
    #[test]
    fn host_exit_reason_is_closed_and_uses_only_observed_status() {
        assert_eq!(
            ExitReason::from_exit_status(Some(1), None),
            ExitReason::Exited
        );
        assert_eq!(
            ExitReason::from_exit_status(None, Some(9)),
            ExitReason::Killed
        );
        assert_eq!(
            ExitReason::from_exit_status(None, None),
            ExitReason::Unknown
        );
        for reason in [
            ExitReason::Stopped,
            ExitReason::Killed,
            ExitReason::Exited,
            ExitReason::TransportLost,
            ExitReason::AttachFailed,
            ExitReason::Unknown,
        ] {
            let bytes = serde_json::to_vec(&reason).unwrap();
            assert_eq!(
                serde_json::from_slice::<ExitReason>(&bytes).unwrap(),
                reason
            );
        }
        assert!(serde_json::from_str::<ExitReason>("\"other\"").is_err());
    }
    #[test]
    fn measured_session_capabilities_and_worker_attribution_round_trip() {
        let capability = Capability::SessionFact {
            value: SteerMode::Emulated,
            session: SessionId("s".into()),
            fact: "launch disabled user settings".into(),
            sequence: 4,
        };
        assert_eq!(*capability.value(), SteerMode::Emulated);
        let bytes = serde_json::to_vec(&capability).unwrap();
        assert_eq!(
            serde_json::from_slice::<Capability<SteerMode>>(&bytes).unwrap(),
            capability
        );
        let scope = ScopeFacts {
            scope: ScopeId("worker".into()),
            authority_owner: "reserved:prefrontal-core".into(),
            owner_authorized: true,
            kind: ScopeKind::Worker {
                parent: ScopeId("head".into()),
            },
        };
        assert!(scope.is_first_party());
        assert!(!serde_json::to_string(&scope).unwrap().contains("agent_id"));
        assert!(!ScopeFacts {
            owner_authorized: false,
            ..scope.clone()
        }
        .is_first_party());
        assert!(!ScopeFacts {
            authority_owner: "mcp:client".into(),
            ..scope
        }
        .is_first_party());
    }
    #[test]
    fn canonical_turn_events_keep_identity_quality_source_and_sequence() {
        for kind in [
            AdapterEventKind::TurnStarted {
                turn_id: TurnId("t".into()),
            },
            AdapterEventKind::TurnEnded {
                turn_id: TurnId("t".into()),
                outcome: TurnOutcome::Succeeded,
            },
        ] {
            let event = AdapterEvent {
                session: SessionId("s".into()),
                sequence: 8,
                quality: Quality::Strong,
                source: FactSource::Wire,
                kind,
            };
            assert_eq!(
                serde_json::from_slice::<AdapterEvent>(&serde_json::to_vec(&event).unwrap())
                    .unwrap(),
                event
            );
        }
        assert_eq!(
            serde_json::to_string(&NotifyUiError::UiNoticeUnsupported).unwrap(),
            "\"ui_notice_unsupported\""
        );
    }
}
