//! Harness session events, contract `v1`. The harness module publishes four kinds of event
//! about each agent session it runs (a turn started, a turn ended, the session went idle,
//! the host process went away), so other CortexKit modules and flows can follow sessions
//! without watching harness hosts themselves. The public contract is
//! `docs/harness-session-events.md`; the test vectors are
//! `crates/thalamus-harness/tests/vectors/session-events-v1.json`.
//!
//! The guarantees are carried by the types, not by convention:
//! - every string on the wire is a validated token (`SessionRef`, `TurnToken`, `ScopeOwner`,
//!   `ScopeRef`, `Detail`), refused on decode and impossible to construct with any other
//!   value, so no message text, tool argument, credential or path fits in a payload;
//! - a turn's ending is one enum (`Ending`), so a failed turn without an error class, or an
//!   error class on a turn that did not fail, cannot be built, encoded or decoded;
//! - decoding refuses unknown fields and unknown enum values, so a consumer never acts on a
//!   value this version does not define.
//!
//! The host's session id reaches the wire only inside the `session_ref` hash, and the
//! host's turn id only inside the `turn_id` hash; the project root does not reach it at all.
pub use crate::contract::ExitReason;
use crate::contract::{
    AdapterEvent, AdapterEventKind, FactSource, HarnessIdentity, Quality as AdapterQuality,
    TurnOutcome,
};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};

/// The module id that appears in every subject.
pub const MODULE_ID: &str = "thalamus-harness";
/// The contract version that ends every subject.
pub const VERSION: &str = "v1";
/// The longest `detail` accepted. Details are machine codes, not messages.
pub const DETAIL_MAX_LEN: usize = 64;
/// The longest scope `ref` accepted.
pub const SCOPE_REF_MAX_LEN: usize = 128;

/// A value outside the closed shape its field allows. The message names the field and the
/// shape, never the refused value, so logging the error cannot leak it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidValue(&'static str);
impl std::fmt::Display for InvalidValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for InvalidValue {}

/// The four event kinds, each a past-tense fact about one session. The kind is named by the
/// subject, not repeated in the payload. A turn's error is part of the `turn_ended` of the
/// turn that failed, and an error outside any turn is part of `host_exited`; there is no
/// separate error event.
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

/// Checks an account token against the CortexKit bus naming rule `[a-z0-9][a-z0-9_]{0,62}`,
/// the rule the bus uses when it derives an account's subjects and stream names.
fn valid_account(acct: &str) -> bool {
    let bytes = acct.as_bytes();
    (1..=63).contains(&bytes.len())
        && matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9')
        && bytes[1..]
            .iter()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

const INVALID_ACCOUNT: InvalidValue = InvalidValue("account must match [a-z0-9][a-z0-9_]{0,62}");

/// The subject an event of `event` kind is published on for account `acct`:
/// `ck.{acct}.event.thalamus-harness.{event}.v1`.
///
/// The account must match `[a-z0-9][a-z0-9_]{0,62}`. Anything else (empty, uppercase, a dot,
/// a wildcard, whitespace, a control character) is refused rather than producing a subject
/// that lands somewhere else.
pub fn subject(acct: &str, event: EventKind) -> Result<String, InvalidValue> {
    if !valid_account(acct) {
        return Err(INVALID_ACCOUNT);
    }
    Ok(format!(
        "ck.{acct}.event.{MODULE_ID}.{}.{VERSION}",
        event.as_str()
    ))
}

/// The stream the account's event subjects land on: `CK_{ACCT}_EVENT`, with the account
/// token in ASCII uppercase (account `acme` gives `CK_ACME_EVENT`).
pub fn stream(acct: &str) -> Result<String, InvalidValue> {
    if !valid_account(acct) {
        return Err(INVALID_ACCOUNT);
    }
    Ok(format!("CK_{}_EVENT", acct.to_ascii_uppercase()))
}

/// The harness running the session. Kept separate from the internal harness identity so an
/// internal addition never silently becomes a wire value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Harness {
    Opencode,
    /// OpenCode 2, as the harness module's OpenCode 2 runner hosts it.
    Opencode2,
    Pi,
    ClaudeCode,
    Codex,
}
impl Harness {
    /// The wire name, which is also the `harness` input to `session_ref`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Opencode => "opencode",
            Self::Opencode2 => "opencode2",
            Self::Pi => "pi",
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
        }
    }
}
impl Harness {
    /// Returns the published v1 value, or `None` for an internal-only identity.
    pub fn for_identity(value: HarnessIdentity) -> Option<Self> {
        match value {
            HarnessIdentity::Opencode => Some(Self::Opencode),
            HarnessIdentity::Opencode2 => Some(Self::Opencode2),
            HarnessIdentity::Pi => Some(Self::Pi),
            HarnessIdentity::ClaudeCode => Some(Self::ClaudeCode),
            HarnessIdentity::Codex => Some(Self::Codex),
            // OMP has no v1 wire value. Its events wait until the readers of v1 events
            // agree to accept one.
            HarnessIdentity::Omp => None,
        }
    }
}

fn is_lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Defines a string newtype that only holds values passing `$valid`, refused with `$why`
/// both when constructed (`TryFrom`) and when decoded.
macro_rules! token {
    ($(#[$doc:meta])* $name:ident, $valid:expr, $why:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);
        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl TryFrom<String> for $name {
            type Error = InvalidValue;
            fn try_from(value: String) -> Result<Self, Self::Error> {
                let valid: fn(&str) -> bool = $valid;
                if valid(&value) {
                    Ok(Self(value))
                } else {
                    Err(InvalidValue($why))
                }
            }
        }
        impl TryFrom<&str> for $name {
            type Error = InvalidValue;
            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::try_from(value.to_owned())
            }
        }
        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }
    };
}

token!(
    /// The session's correlation key: 32 lowercase hex characters.
    ///
    /// A publisher builds one only with `SessionRef::of`, which calls
    /// `cortexkit_role_llm_runner::session_ref` with the runner that hosts the session, so
    /// every module that hashes the same session inputs gets the same value. Decoding (`TryFrom<String>`)
    /// accepts any well-shaped value: it cannot tell whether the hash came from real
    /// inputs. A reference is a correlation key, not proof of identity.
    SessionRef,
    |v| is_lower_hex(v, 32),
    "session_ref must be 32 lowercase hex characters"
);
impl SessionRef {
    /// The llm-runner session reference (llm-runner contract §14.1) over `runner`, the
    /// module id of the runner that hosts the session (the same one every other module
    /// uses to name that session, `thalamus-harness`), `harness`'s wire
    /// name and `session`, the session id the runner is bound to (the one its caller named,
    /// which every llm-runner op uses). The project folder is not an input, so every
    /// spelling of one folder names the same session.
    pub fn of(runner: &str, harness: Harness, session: &str) -> Self {
        Self(cortexkit_role_llm_runner::session_ref(
            &cortexkit_role_llm_runner::SessionIdentity {
                runner,
                harness: harness.as_str(),
                session,
            },
        ))
    }
}

token!(
    /// An opaque key that pairs a turn's `turn_started` with its `turn_ended`: 32 lowercase
    /// hex characters, stable for one turn of one session. Consumers compare it and never
    /// parse it.
    ///
    /// A publisher builds one only with `TurnToken::derive`, so the host's own turn id (which
    /// can embed the native session id or the host's name) never reaches the wire. Decoding
    /// accepts any well-shaped value.
    TurnToken,
    |v| is_lower_hex(v, 32),
    "turn_id must be 32 lowercase hex characters"
);
impl TurnToken {
    /// The first 16 bytes of SHA-256 over the session reference and the adapter's turn id,
    /// each preceded by its byte length as a big-endian u64. The length prefixes keep two
    /// different pairs from hashing the same bytes by concatenation.
    pub fn derive(session_ref: &SessionRef, adapter_turn_id: &str) -> Self {
        let mut hasher = Sha256::new();
        for part in [session_ref.as_str(), adapter_turn_id] {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        Self(
            hasher.finalize()[..16]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        )
    }
}

/// `[a-z0-9][a-z0-9_-]{0,62}`: the CortexKit module id shape.
fn valid_module_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=63).contains(&bytes.len())
        && matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9')
        && bytes[1..]
            .iter()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}

token!(
    /// The module that owns a scope, written `reserved:{module_id}` (for example
    /// `reserved:prefrontal-core`). Scopes are owned by daemon-launched modules; the daemon
    /// refuses any other owner when a session is bound to a scope.
    ScopeOwner,
    |v| v.strip_prefix("reserved:").is_some_and(valid_module_id),
    "scope owner must be reserved:{module id}, module id matching [a-z0-9][a-z0-9_-]{0,62}"
);

token!(
    /// The scope's name within its owner, matching `^[A-Za-z0-9_.:-]{1,128}$`.
    ScopeRef,
    |v| {
        let allowed = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-');
        (1..=SCOPE_REF_MAX_LEN).contains(&v.len()) && v.bytes().all(allowed)
    },
    "scope ref must match ^[A-Za-z0-9_.:-]{1,128}$"
);

token!(
    /// A machine code refining an error class, matching `^[a-z0-9_]{1,64}$`. The narrow
    /// alphabet keeps prose (messages, paths, credentials) out of the field.
    Detail,
    |v| {
        let allowed = |b: u8| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_');
        (1..=DETAIL_MAX_LEN).contains(&v.len()) && v.bytes().all(allowed)
    },
    "detail must match ^[a-z0-9_]{1,64}$"
);

/// The scope a session runs under: the owning module, the scope's name, and its epoch (a
/// counter the owner raises each time it re-creates the scope under the same name, so an old
/// scope and a new one with the same name stay distinct).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub owner: ScopeOwner,
    pub r#ref: ScopeRef,
    pub epoch: u64,
}
impl Scope {
    pub fn new(owner: &str, r#ref: &str, epoch: u64) -> Result<Self, InvalidValue> {
        Ok(Self {
            owner: ScopeOwner::try_from(owner)?,
            r#ref: ScopeRef::try_from(r#ref)?,
            epoch,
        })
    }
}

/// How a turn ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// The turn ran to its end.
    Completed,
    /// The turn was interrupted before its end. The event does not say by whom: the person,
    /// the harness module acting on a caller's request, and the host can all interrupt one.
    Stopped,
    /// The turn ended with an error.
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

/// How trustworthy the signal behind the event is. It describes the signal (for a turn end,
/// the sign that the turn ended), not the outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    /// The host's own definite report.
    Strong,
    /// An indirect sign that can be early, late or wrong.
    Weak,
    /// The host gives no such signal; the event was inferred entirely by the module.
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
    /// A lifecycle event in the host's own control protocol.
    ProtocolEvent,
    /// A hook or plugin callback the host runs.
    Hook,
    /// Traffic observed between the host and its model provider.
    Wire,
    /// The module's inference from indirect evidence, such as reading the transcript.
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

/// Why a turn failed or a host went away, as a closed class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorClass {
    /// The model provider was overloaded or unavailable.
    ProviderCapacity,
    /// A usage limit or rate limit of the account at the provider was reached.
    ProviderQuota,
    /// Credentials were missing, expired or refused.
    Auth,
    /// A connection on the way to the provider or the host failed.
    Transport,
    /// The harness host itself failed.
    Harness,
    /// The cause is not known.
    Unknown,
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
    pub turn_id: TurnToken,
    pub quality: Quality,
    pub source: Source,
}

/// How a turn ended, with the error a failed turn requires. On the wire this is the flat
/// `outcome`, `error_class` and `detail` fields; holding it as one enum makes an error class
/// on a completed turn, or a failed turn without one, impossible to build or encode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ending {
    Completed,
    Stopped,
    Failed {
        error_class: ErrorClass,
        detail: Option<Detail>,
    },
}
impl Ending {
    pub fn outcome(&self) -> Outcome {
        match self {
            Self::Completed => Outcome::Completed,
            Self::Stopped => Outcome::Stopped,
            Self::Failed { .. } => Outcome::Failed,
        }
    }
}

/// A turn ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "TurnEndedFields", into = "TurnEndedFields")]
pub struct TurnEnded {
    pub session_ref: SessionRef,
    pub scope: Option<Scope>,
    pub harness: Harness,
    pub seq: u64,
    pub at_ms: u64,
    pub turn_id: TurnToken,
    pub quality: Quality,
    pub source: Source,
    pub ending: Ending,
    pub ended_at_ms: u64,
}
/// The wire shape of `TurnEnded`: field order and names as published.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnEndedFields {
    session_ref: SessionRef,
    #[serde(deserialize_with = "required_nullable")]
    scope: Option<Scope>,
    harness: Harness,
    seq: u64,
    at_ms: u64,
    turn_id: TurnToken,
    quality: Quality,
    source: Source,
    outcome: Outcome,
    ended_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error_class: Option<ErrorClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detail: Option<Detail>,
}
impl TryFrom<TurnEndedFields> for TurnEnded {
    type Error = InvalidValue;
    fn try_from(f: TurnEndedFields) -> Result<Self, Self::Error> {
        let ending = match (f.outcome, f.error_class, f.detail) {
            (Outcome::Completed, None, None) => Ending::Completed,
            (Outcome::Stopped, None, None) => Ending::Stopped,
            (Outcome::Failed, Some(error_class), detail) => Ending::Failed {
                error_class,
                detail,
            },
            (Outcome::Failed, None, _) => {
                return Err(InvalidValue("a failed turn must carry error_class"))
            }
            _ => {
                return Err(InvalidValue(
                    "error_class and detail are allowed only when outcome is failed",
                ))
            }
        };
        Ok(Self {
            session_ref: f.session_ref,
            scope: f.scope,
            harness: f.harness,
            seq: f.seq,
            at_ms: f.at_ms,
            turn_id: f.turn_id,
            quality: f.quality,
            source: f.source,
            ending,
            ended_at_ms: f.ended_at_ms,
        })
    }
}
impl From<TurnEnded> for TurnEndedFields {
    fn from(e: TurnEnded) -> Self {
        let outcome = e.ending.outcome();
        let (error_class, detail) = match e.ending {
            Ending::Failed {
                error_class,
                detail,
            } => (Some(error_class), detail),
            Ending::Completed | Ending::Stopped => (None, None),
        };
        Self {
            session_ref: e.session_ref,
            scope: e.scope,
            harness: e.harness,
            seq: e.seq,
            at_ms: e.at_ms,
            turn_id: e.turn_id,
            quality: e.quality,
            source: e.source,
            outcome,
            ended_at_ms: e.ended_at_ms,
            error_class,
            detail,
        }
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
/// crash, is carried here as an optional `error_class` and an optional `detail`, which are
/// independent of each other. The error's message text is never carried.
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
    pub fn subject(&self, acct: &str) -> Result<String, InvalidValue> {
        subject(acct, self.kind())
    }
    /// The exact payload bytes: compact JSON, fields in wire order, absent optional fields
    /// left out. Every value an event can hold is valid by construction, so whatever this
    /// encodes, `decode` accepts.
    pub fn to_bytes(&self) -> Vec<u8> {
        let bytes = match self {
            Self::TurnStarted(e) => serde_json::to_vec(e),
            Self::TurnEnded(e) => serde_json::to_vec(e),
            Self::Idle(e) => serde_json::to_vec(e),
            Self::HostExited(e) => serde_json::to_vec(e),
        };
        bytes.expect("session events hold only validated strings, integers and closed enums")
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
    /// `runner` is the module id of the runner hosting the session ([`SessionRef::of`]);
    /// `session` is the session id the runner is bound to, the one its caller named; only
    /// its hash leaves this function.
    /// Identities without a v1 wire value cannot bind and return `None`.
    pub fn new(
        runner: &str,
        harness: HarnessIdentity,
        session: &str,
        scope: Option<Scope>,
    ) -> Option<Self> {
        let harness = Harness::for_identity(harness)?;
        Some(Self {
            session_ref: SessionRef::of(runner, harness, session),
            scope,
            harness,
        })
    }
}

/// What the adapter knows about an event beyond the event itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Observation {
    /// When the event is published, in Unix milliseconds.
    pub at_ms: u64,
    /// When the turn ended, if the host reports a separate time (for example, when the
    /// outcome was reconciled later). Defaults to `at_ms`.
    pub ended_at_ms: Option<u64>,
    /// The turn's outcome as the adapter reconciled it from a definite source, such as the
    /// transcript. Required before a weak or absent turn-end signal can be published.
    pub reconciled_outcome: Option<TurnOutcome>,
    /// Why a failed turn failed, or the error behind a host exit. Ignored on a turn that did
    /// not fail. A failed turn without one is published as `unknown`.
    pub error_class: Option<ErrorClass>,
    /// A machine code refining `error_class`. Ignored on a turn that did not fail.
    pub detail: Option<Detail>,
}

/// Maps one internal adapter event to the session event it publishes, or `None` when it
/// publishes nothing. Pure: no clock, no I/O.
///
/// Only turn starts, turn ends, idles and host exits publish. Message, tool and delivery
/// events never do, so their text, tool names and arguments cannot reach the wire. The
/// adapter's turn id reaches the wire only as `TurnToken::derive` of it.
///
/// Turn outcome rule: a weak signal never decides an outcome. When the turn end's quality
/// is `strong`, the outcome is the one the host reported. When it is `weak` or `none`, the
/// outcome must be the adapter's reconciled value (`Observation::reconciled_outcome`); with
/// no reconciled value, no `turn_ended` is published at all, even though the adapter event
/// carries an outcome field, because that value is only a guess. Such a turn has a
/// `turn_started` and no `turn_ended`.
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
            turn_id: TurnToken::derive(&session_ref, &turn_id.0),
            session_ref,
            scope,
            harness,
            seq,
            at_ms,
            quality,
            source,
        })),
        AdapterEventKind::TurnEnded { turn_id, outcome } => {
            let outcome = match quality {
                Quality::Strong => *outcome,
                Quality::Weak | Quality::None => observed.reconciled_outcome?,
            };
            let ending = match Outcome::from(outcome) {
                Outcome::Completed => Ending::Completed,
                Outcome::Stopped => Ending::Stopped,
                Outcome::Failed => Ending::Failed {
                    error_class: observed.error_class.unwrap_or(ErrorClass::Unknown),
                    detail: observed.detail.clone(),
                },
            };
            Some(SessionEvent::TurnEnded(TurnEnded {
                turn_id: TurnToken::derive(&session_ref, &turn_id.0),
                session_ref,
                scope,
                harness,
                seq,
                at_ms,
                quality,
                source,
                ending,
                ended_at_ms: observed.ended_at_ms.unwrap_or(at_ms),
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
        AdapterEventKind::HostExited { reason } => Some(SessionEvent::HostExited(HostExited {
            session_ref,
            scope,
            harness,
            seq,
            at_ms,
            reason: *reason,
            error_class: observed.error_class,
            detail: observed.detail.clone(),
        })),
        AdapterEventKind::MessageAppended { .. }
        | AdapterEventKind::ToolStarted { .. }
        | AdapterEventKind::ToolEnded { .. }
        | AdapterEventKind::DeliveryLanded { .. } => None,
    }
}
