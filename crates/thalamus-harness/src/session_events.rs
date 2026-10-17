//! Agentic session events, contract `v1`: the one set of turn, idle and host-exit events
//! the harness module publishes for every CortexKit module and flow. The public contract is
//! `docs/harness-session-events.md`; the pinned vectors are
//! `crates/thalamus-harness/tests/vectors/session-events-v1.json`.
//!
//! Every payload is decoded strictly: unknown fields, unknown enum values, and malformed
//! identifiers are refused, so a consumer never acts on a value this version does not define.
//! Payloads never carry message text, tool arguments, credentials, or any path; the session's
//! project root reaches the wire only inside the `session_ref` hash.
use crate::contract::{
    AdapterEvent, AdapterEventKind, FactSource, HarnessIdentity, Quality as AdapterQuality,
    TurnOutcome,
};
use serde::{Deserialize, Deserializer, Serialize};

/// The module id that appears in every subject.
pub const MODULE_ID: &str = "thalamus-harness";
/// The contract version that ends every subject.
pub const VERSION: &str = "v1";
/// The longest `detail` accepted. Details are machine codes, not messages.
pub const DETAIL_MAX_LEN: usize = 64;

/// The four event kinds, each a past-tense fact about one session. The kind travels in the
/// subject, not in the payload. Errors ride the failed turn (`turn_ended`) or the host exit
/// (`host_exited`); there is no separate error event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    TurnStarted,
    TurnEnded,
    Idle,
    HostExited,
}
impl EventKind {
    pub const ALL: [Self; 4] = [
        Self::TurnStarted,
        Self::TurnEnded,
        Self::Idle,
        Self::HostExited,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TurnStarted => "turn_started",
            Self::TurnEnded => "turn_ended",
            Self::Idle => "idle",
            Self::HostExited => "host_exited",
        }
    }
}

/// An account name that cannot be one token of a subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidAccount;
impl std::fmt::Display for InvalidAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "account must be one non-empty subject token without '.', '*', '>' or whitespace",
        )
    }
}
impl std::error::Error for InvalidAccount {}

/// The subject an event of `event` kind is published on for account `acct`:
/// `ck.{acct}.event.thalamus-harness.{event}.v1`. Such subjects land on the account's
/// `CK_{ACCT}_EVENT` stream.
///
/// The account must be a single subject token, so a name containing a separator or a
/// wildcard is refused rather than producing a subject that matches other publishers.
pub fn subject(acct: &str, event: EventKind) -> Result<String, InvalidAccount> {
    let token_ok = !acct.is_empty()
        && !acct
            .chars()
            .any(|c| c == '.' || c == '*' || c == '>' || c.is_whitespace() || c.is_control());
    if !token_ok {
        return Err(InvalidAccount);
    }
    Ok(format!(
        "ck.{acct}.event.{MODULE_ID}.{}.{VERSION}",
        event.as_str()
    ))
}

/// The harness running the session. Kept separate from the internal harness identity so an
/// internal addition never silently becomes a wire value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Harness {
    Opencode,
    Pi,
    ClaudeCode,
    Codex,
}
impl Harness {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Opencode => "opencode",
            Self::Pi => "pi",
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
        }
    }
}
impl From<HarnessIdentity> for Harness {
    fn from(value: HarnessIdentity) -> Self {
        match value {
            HarnessIdentity::Opencode => Self::Opencode,
            HarnessIdentity::Pi => Self::Pi,
            HarnessIdentity::ClaudeCode => Self::ClaudeCode,
            HarnessIdentity::Codex => Self::Codex,
        }
    }
}

/// The session's correlation key: 32 lowercase hex characters, the same value every module
/// derives from the session's bind tuple. Building one goes only through
/// `cortexkit_role_llm_runner::session_ref`, so this crate can never drift from the runner's
/// definition. Decoding checks the shape only; a reference is a correlation key, not proof
/// of identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SessionRef(String);
impl SessionRef {
    /// Pass the bind tuple's fields exactly as bound; in particular `project_root` is not
    /// canonicalised, because a resolved or trimmed path names a different session.
    pub fn of(harness: Harness, project_root: &str, session: &str) -> Self {
        Self(cortexkit_role_llm_runner::session_ref(
            harness.as_str(),
            project_root,
            session,
        ))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl TryFrom<String> for SessionRef {
    type Error = String;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() == 32
            && value
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            Ok(Self(value))
        } else {
            Err("session_ref must be 32 lowercase hex characters".into())
        }
    }
}
impl From<SessionRef> for String {
    fn from(value: SessionRef) -> Self {
        value.0
    }
}

/// The scope a session runs under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub owner: String,
    pub r#ref: String,
    pub epoch: u64,
}

/// How a turn ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Completed,
    Stopped,
    Failed,
}
impl From<TurnOutcome> for Outcome {
    fn from(value: TurnOutcome) -> Self {
        match value {
            TurnOutcome::Succeeded => Self::Completed,
            TurnOutcome::Interrupted => Self::Stopped,
            TurnOutcome::Failed => Self::Failed,
        }
    }
}

/// How trustworthy the host's signal is: `strong` is the host's own definite report,
/// `weak` is an indirect sign, `none` means the host gives no such signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    Strong,
    Weak,
    None,
}
impl From<AdapterQuality> for Quality {
    fn from(value: AdapterQuality) -> Self {
        match value {
            AdapterQuality::Strong => Self::Strong,
            AdapterQuality::Weak => Self::Weak,
            AdapterQuality::None => Self::None,
        }
    }
}

/// Where the signal came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    ProtocolEvent,
    Hook,
    Wire,
    Heuristic,
}
impl From<FactSource> for Source {
    fn from(value: FactSource) -> Self {
        match value {
            FactSource::Protocol => Self::ProtocolEvent,
            FactSource::Hook => Self::Hook,
            FactSource::Wire => Self::Wire,
            FactSource::Heuristic => Self::Heuristic,
        }
    }
}

/// Why a session or turn failed, as a closed class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorClass {
    ProviderCapacity,
    ProviderQuota,
    Auth,
    Transport,
    Harness,
    Unknown,
}

/// Why the host process went away. `stopped`: the module stopped it on purpose.
/// `killed`: a signal from elsewhere ended it. `exited`: it exited on its own, with any
/// exit code. `transport_lost`: the connection to it broke, so its fate is not observed.
/// `attach_failed`: the module could not attach to the host. `unknown`: none of these could
/// be established.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    Exited,
    Killed,
    Stopped,
    TransportLost,
    AttachFailed,
    Unknown,
}

/// A machine code refining an error class, matching `^[a-z0-9_]{1,64}$`. The narrow
/// alphabet keeps prose (messages, paths, credentials) out of the field; anything else is
/// refused on decode and on construction.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Detail(String);
impl Detail {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl TryFrom<String> for Detail {
    type Error = String;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        let ok = (1..=DETAIL_MAX_LEN).contains(&value.len())
            && value
                .bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_'));
        if ok {
            Ok(Self(value))
        } else {
            Err("detail must match ^[a-z0-9_]{1,64}$".into())
        }
    }
}
impl TryFrom<&str> for Detail {
    type Error = String;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_from(value.to_owned())
    }
}
impl From<Detail> for String {
    fn from(value: Detail) -> Self {
        value.0
    }
}

/// `scope` is required on the wire and may be `null`. A plain `Option` field would also
/// accept a payload that leaves the key out, which hides a publisher that forgot it.
fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

/// A turn started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnStarted {
    pub session_ref: SessionRef,
    #[serde(deserialize_with = "required_nullable")]
    pub scope: Option<Scope>,
    pub harness: Harness,
    pub seq: u64,
    pub at_ms: u64,
    pub turn_id: String,
    pub quality: Quality,
    pub source: Source,
}

/// A turn ended. When `outcome` is `failed`, `error_class` is required and `detail` may
/// refine it; on any other outcome both are absent. Decoding refuses any other combination.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "TurnEndedFields")]
pub struct TurnEnded {
    pub session_ref: SessionRef,
    pub scope: Option<Scope>,
    pub harness: Harness,
    pub seq: u64,
    pub at_ms: u64,
    pub turn_id: String,
    pub quality: Quality,
    pub source: Source,
    pub outcome: Outcome,
    pub ended_at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_class: Option<ErrorClass>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<Detail>,
}
/// The decoded shape of `TurnEnded` before the cross-field check.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnEndedFields {
    session_ref: SessionRef,
    #[serde(deserialize_with = "required_nullable")]
    scope: Option<Scope>,
    harness: Harness,
    seq: u64,
    at_ms: u64,
    turn_id: String,
    quality: Quality,
    source: Source,
    outcome: Outcome,
    ended_at_ms: u64,
    #[serde(default)]
    error_class: Option<ErrorClass>,
    #[serde(default)]
    detail: Option<Detail>,
}
impl TryFrom<TurnEndedFields> for TurnEnded {
    type Error = &'static str;
    fn try_from(f: TurnEndedFields) -> Result<Self, Self::Error> {
        if f.outcome == Outcome::Failed {
            if f.error_class.is_none() {
                return Err("a failed turn must carry error_class");
            }
        } else if f.error_class.is_some() || f.detail.is_some() {
            return Err("error_class and detail are allowed only when outcome is failed");
        }
        Ok(Self {
            session_ref: f.session_ref,
            scope: f.scope,
            harness: f.harness,
            seq: f.seq,
            at_ms: f.at_ms,
            turn_id: f.turn_id,
            quality: f.quality,
            source: f.source,
            outcome: f.outcome,
            ended_at_ms: f.ended_at_ms,
            error_class: f.error_class,
            detail: f.detail,
        })
    }
}

/// The session went idle: no turn is running and nothing is queued.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Idle {
    pub session_ref: SessionRef,
    #[serde(deserialize_with = "required_nullable")]
    pub scope: Option<Scope>,
    pub harness: Harness,
    pub seq: u64,
    pub at_ms: u64,
    pub quality: Quality,
    pub source: Source,
}

/// The host process went away. An error outside any turn, such as a failed attach or a
/// crash, rides here as an optional `error_class` and `detail`; error messages never do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostExited {
    pub session_ref: SessionRef,
    #[serde(deserialize_with = "required_nullable")]
    pub scope: Option<Scope>,
    pub harness: Harness,
    pub seq: u64,
    pub at_ms: u64,
    pub reason: ExitReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_class: Option<ErrorClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Detail>,
}

/// One event of any kind. The payload carries no kind tag: the subject names the kind, so
/// decoding takes the kind from the subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionEvent {
    TurnStarted(TurnStarted),
    TurnEnded(TurnEnded),
    Idle(Idle),
    HostExited(HostExited),
}
impl SessionEvent {
    pub fn kind(&self) -> EventKind {
        match self {
            Self::TurnStarted(_) => EventKind::TurnStarted,
            Self::TurnEnded(_) => EventKind::TurnEnded,
            Self::Idle(_) => EventKind::Idle,
            Self::HostExited(_) => EventKind::HostExited,
        }
    }
    /// The subject this event is published on for account `acct`.
    pub fn subject(&self, acct: &str) -> Result<String, InvalidAccount> {
        subject(acct, self.kind())
    }
    /// The exact payload bytes: compact JSON, fields in declaration order, absent optional
    /// fields left out.
    pub fn to_bytes(&self) -> Vec<u8> {
        let bytes = match self {
            Self::TurnStarted(e) => serde_json::to_vec(e),
            Self::TurnEnded(e) => serde_json::to_vec(e),
            Self::Idle(e) => serde_json::to_vec(e),
            Self::HostExited(e) => serde_json::to_vec(e),
        };
        bytes.expect("session events hold only strings, integers and closed enums")
    }
    /// Decodes a payload of the kind named by its subject, refusing anything this version
    /// does not define.
    pub fn decode(kind: EventKind, bytes: &[u8]) -> Result<Self, serde_json::Error> {
        Ok(match kind {
            EventKind::TurnStarted => Self::TurnStarted(serde_json::from_slice(bytes)?),
            EventKind::TurnEnded => Self::TurnEnded(serde_json::from_slice(bytes)?),
            EventKind::Idle => Self::Idle(serde_json::from_slice(bytes)?),
            EventKind::HostExited => Self::HostExited(serde_json::from_slice(bytes)?),
        })
    }
}

/// The fields every event of one session shares, fixed when the session is bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionBinding {
    pub session_ref: SessionRef,
    pub scope: Option<Scope>,
    pub harness: Harness,
}
impl SessionBinding {
    /// `project_root` and `session` are the bind tuple's fields exactly as bound; only their
    /// hash leaves this function.
    pub fn new(
        harness: HarnessIdentity,
        project_root: &str,
        session: &str,
        scope: Option<Scope>,
    ) -> Self {
        let harness = Harness::from(harness);
        Self {
            session_ref: SessionRef::of(harness, project_root, session),
            scope,
            harness,
        }
    }
}

/// What the adapter knows about an event beyond the event itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Observation {
    /// When the event is published, in Unix milliseconds.
    pub at_ms: u64,
    /// When the turn ended, if that differs from `at_ms` (for example, when its outcome was
    /// reconciled later). Defaults to `at_ms`.
    pub ended_at_ms: Option<u64>,
    /// The turn's outcome as the adapter reconciled it from a definite source, such as the
    /// transcript. Required before a weak or absent turn-end signal can be published.
    pub reconciled_outcome: Option<TurnOutcome>,
    /// Why a failed turn failed, or the error behind a host exit. Ignored on a turn that did
    /// not fail. A failed turn without one is published as `unknown`.
    pub error_class: Option<ErrorClass>,
    /// A machine code refining `error_class`, under the same rule.
    pub detail: Option<Detail>,
    /// Why the host went away, when the adapter has a typed reason. The adapter's free-text
    /// reason is never parsed; without a typed reason the event says `unknown`.
    pub exit_reason: Option<ExitReason>,
}

/// Maps one internal adapter event to the session event it publishes, or `None` when it
/// publishes nothing. Pure: no clock, no I/O.
///
/// Only turn starts, turn ends, idles and host exits publish. Message, tool and delivery
/// events never do, so their text, tool names and arguments cannot reach the wire.
///
/// Turn outcome rule: a weak signal never decides an outcome. When the turn end's quality
/// is `strong`, the outcome is the one the host reported. When it is `weak` or `none`, the
/// outcome must be the adapter's reconciled value (`Observation::reconciled_outcome`); with
/// no reconciled value, no `turn_ended` is published at all, even though the adapter event
/// carries an outcome field, because that value is only a guess.
pub fn from_adapter_event(
    binding: &SessionBinding,
    event: &AdapterEvent,
    observed: &Observation,
) -> Option<SessionEvent> {
    let quality = Quality::from(event.quality);
    let source = Source::from(event.source);
    let (session_ref, scope, harness, seq, at_ms) = (
        binding.session_ref.clone(),
        binding.scope.clone(),
        binding.harness,
        event.sequence,
        observed.at_ms,
    );
    match &event.kind {
        AdapterEventKind::TurnStarted { turn_id } => Some(SessionEvent::TurnStarted(TurnStarted {
            session_ref,
            scope,
            harness,
            seq,
            at_ms,
            turn_id: turn_id.0.clone(),
            quality,
            source,
        })),
        AdapterEventKind::TurnEnded { turn_id, outcome } => {
            let outcome = Outcome::from(match quality {
                Quality::Strong => *outcome,
                Quality::Weak | Quality::None => observed.reconciled_outcome?,
            });
            let failed = outcome == Outcome::Failed;
            Some(SessionEvent::TurnEnded(TurnEnded {
                session_ref,
                scope,
                harness,
                seq,
                at_ms,
                turn_id: turn_id.0.clone(),
                quality,
                source,
                outcome,
                ended_at_ms: observed.ended_at_ms.unwrap_or(at_ms),
                error_class: failed.then(|| observed.error_class.unwrap_or(ErrorClass::Unknown)),
                detail: observed.detail.clone().filter(|_| failed),
            }))
        }
        AdapterEventKind::Idle => Some(SessionEvent::Idle(Idle {
            session_ref,
            scope,
            harness,
            seq,
            at_ms,
            quality,
            source,
        })),
        AdapterEventKind::HostExited { .. } => Some(SessionEvent::HostExited(HostExited {
            session_ref,
            scope,
            harness,
            seq,
            at_ms,
            reason: observed.exit_reason.unwrap_or(ExitReason::Unknown),
            error_class: observed.error_class,
            detail: observed.detail.clone(),
        })),
        AdapterEventKind::MessageAppended { .. }
        | AdapterEventKind::ToolStarted { .. }
        | AdapterEventKind::ToolEnded { .. }
        | AdapterEventKind::DeliveryLanded { .. } => None,
    }
}
