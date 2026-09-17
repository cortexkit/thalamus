//! Transport-neutral D5 lineage protocol and exact version-1 wire algebra.
//!
//! Core owns these DTOs so the module transport adapter cannot reinterpret
//! preservation authority or flatten operation-local refusals.

use async_trait::async_trait;
use bytes::Bytes;
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest as _, Sha256};
use std::{cmp::Ordering, fmt, ops::Deref};

fn deserialize_version_one<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let version = u64::deserialize(deserializer)?;
    if version == 1 {
        Ok(version)
    } else {
        Err(de::Error::custom("schema_version must be 1"))
    }
}

fn serialize_version_one<S>(version: &u64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if *version == 1 {
        serializer.serialize_u64(1)
    } else {
        Err(serde::ser::Error::custom("schema_version must be 1"))
    }
}

fn deserialize_present_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn valid_utc_rfc3339(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 24
        || bytes.get(4) != Some(&b'-')
        || bytes.get(7) != Some(&b'-')
        || bytes.get(10) != Some(&b'T')
        || bytes.get(13) != Some(&b':')
        || bytes.get(16) != Some(&b':')
        || bytes.get(19) != Some(&b'.')
        || bytes.get(23) != Some(&b'Z')
    {
        return false;
    }
    let parse = |range: std::ops::Range<usize>| {
        let field = bytes.get(range)?;
        field
            .iter()
            .all(u8::is_ascii_digit)
            .then(|| std::str::from_utf8(field).ok()?.parse::<u32>().ok())?
    };
    let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second), Some(_millis)) = (
        parse(0..4),
        parse(5..7),
        parse(8..10),
        parse(11..13),
        parse(14..16),
        parse(17..19),
        parse(20..23),
    ) else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    day != 0 && day <= max_day && hour <= 23 && minute <= 59 && second <= 59
}

fn serialize_timestamp<S>(value: &str, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if valid_utc_rfc3339(value) {
        serializer.serialize_str(value)
    } else {
        Err(serde::ser::Error::custom(
            "timestamp must be canonical UTC RFC3339",
        ))
    }
}

fn deserialize_timestamp<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if valid_utc_rfc3339(&value) {
        Ok(value)
    } else {
        Err(de::Error::custom("timestamp must be canonical UTC RFC3339"))
    }
}

fn serialize_option_timestamp<S>(value: &Option<String>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if value.as_deref().is_none_or(valid_utc_rfc3339) {
        value.serialize(serializer)
    } else {
        Err(serde::ser::Error::custom(
            "timestamp must be canonical UTC RFC3339",
        ))
    }
}

fn deserialize_option_timestamp<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    if value.as_deref().is_none_or(valid_utc_rfc3339) {
        Ok(value)
    } else {
        Err(de::Error::custom("timestamp must be canonical UTC RFC3339"))
    }
}

pub type Incarnation = u64;
pub type FenceGeneration = u64;
pub type ResolveGeneration = u64;
pub type RowVersion = u64;
pub type Ordinal = u64;
pub type MessagePosition = u64;
pub type BlockIndex = u64;
pub type IngressSequence = u64;
pub type TimestampMillis = u64;
pub type TokenCount = u64;
pub type ByteCount = u64;
pub type ChunkSeq = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct D5IdentityError {
    kind: &'static str,
    value: String,
}

impl fmt::Display for D5IdentityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid {}: {}", self.kind, self.value)
    }
}

impl std::error::Error for D5IdentityError {}

macro_rules! opaque_id {
    ($name:ident, $kind:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, D5IdentityError> {
                let value = value.into();
                if value.is_empty() {
                    return Err(D5IdentityError { kind: $kind, value });
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl Deref for $name {
            type Target = str;
            fn deref(&self) -> &Self::Target {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl PartialEq<&str> for $name {
            fn eq(&self, other: &&str) -> bool {
                self.as_str() == *other
            }
        }

        impl PartialEq<String> for $name {
            fn eq(&self, other: &String) -> bool {
                self.as_str() == other
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                Self::new(value).map_err(de::Error::custom)
            }
        }

        impl rusqlite::types::ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                rusqlite::types::ToSql::to_sql(self.as_str())
            }
        }

        impl rusqlite::types::FromSql for $name {
            fn column_result(
                value: rusqlite::types::ValueRef<'_>,
            ) -> rusqlite::types::FromSqlResult<Self> {
                let value = value.as_str()?.to_owned();
                Self::new(value)
                    .map_err(|error| rusqlite::types::FromSqlError::Other(Box::new(error)))
            }
        }
    };
}

opaque_id!(SessionKey, "session key");
opaque_id!(SessionId, "session id");
opaque_id!(AgentId, "agent id");
opaque_id!(AttemptId, "attempt id");
opaque_id!(BootId, "boot id");
opaque_id!(OwnershipId, "ownership id");
opaque_id!(Mid, "mid");
opaque_id!(EdgeId, "edge id");
opaque_id!(LineageId, "lineage id");
opaque_id!(ArchiveId, "archive id");
opaque_id!(ModelId, "model id");
opaque_id!(ProfileId, "profile id");
opaque_id!(CommandId, "command id");
opaque_id!(UnitKey, "unit key");
opaque_id!(EnvelopeId, "envelope id");
opaque_id!(RequestId, "request id");
opaque_id!(UploadId, "upload id");
opaque_id!(ReleaseAttemptId, "release attempt id");
opaque_id!(RetryIdentity, "retry identity");
opaque_id!(ProjectionKey, "projection key");
opaque_id!(FiringId, "firing id");

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Digest(String);

impl Digest {
    pub fn new(value: impl Into<String>) -> Result<Self, D5IdentityError> {
        let value = value.into();
        if value.len() != 64
            || !value
                .as_bytes()
                .iter()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            return Err(D5IdentityError {
                kind: "SHA-256 digest",
                value,
            });
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn from_hash(bytes: &[u8]) -> Self {
        Self(hex(bytes))
    }
}

impl Deref for Digest {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl PartialEq<&str> for Digest {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for Digest {
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other
    }
}

impl Serialize for Digest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::new(String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReceiptId(String);

impl ReceiptId {
    pub fn new(value: impl Into<String>) -> Result<Self, D5IdentityError> {
        let value = value.into();
        let bytes = value.as_bytes();
        let valid = bytes.len() == 36
            && bytes.iter().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => *byte == b'-',
                _ => byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'),
            });
        if !valid {
            return Err(D5IdentityError {
                kind: "lowercase UUID36 receipt id",
                value,
            });
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Deref for ReceiptId {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl fmt::Display for ReceiptId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl Serialize for ReceiptId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ReceiptId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::new(String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RecognitionToken(String);

impl RecognitionToken {
    pub fn new(value: impl Into<String>) -> Result<Self, D5IdentityError> {
        let value = value.into();
        let bytes = value.as_bytes();
        let final_value = bytes.last().and_then(|byte| match byte {
            b'a'..=b'z' => Some(byte - b'a'),
            b'2'..=b'7' => Some(byte - b'2' + 26),
            _ => None,
        });
        if bytes.len() != 20
            || !bytes
                .iter()
                .all(|byte| matches!(byte, b'a'..=b'z' | b'2'..=b'7'))
            || final_value.is_none_or(|value| value & 0x0f != 0)
        {
            return Err(D5IdentityError {
                kind: "canonical 96-bit recognition token",
                value,
            });
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Deref for RecognitionToken {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl fmt::Display for RecognitionToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl Serialize for RecognitionToken {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for RecognitionToken {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::new(String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterialFingerprint {
    pub digest: Digest,
    pub normalization_version: u64,
    pub excluded_additions: Vec<ProvenanceTag>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptKey {
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    #[serde(rename = "F")]
    pub material_fingerprint: MaterialFingerprint,
    pub attempt_id: AttemptId,
    pub incarnation: Incarnation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionTicket {
    pub resolve_generation: ResolveGeneration,
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngressEvidence {
    pub boot_id: BootId,
    pub watermark: IngressSequence,
    pub sequence_seen: IngressSequence,
    pub ownership_id: OwnershipId,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockIdentity {
    pub mid: Mid,
    pub index: BlockIndex,
    pub ordinal: Ordinal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    User,
    Assistant,
    System,
    Tool,
    Other { wire_role: String },
}

impl Role {
    pub fn from_wire(role: &str) -> Self {
        match role {
            "user" => Self::User,
            "assistant" => Self::Assistant,
            "system" => Self::System,
            "tool" => Self::Tool,
            other => Self::Other {
                wire_role: other.to_owned(),
            },
        }
    }
}

impl Serialize for Role {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::User => serializer.serialize_str("user"),
            Self::Assistant => serializer.serialize_str("assistant"),
            Self::System => serializer.serialize_str("system"),
            Self::Tool => serializer.serialize_str("tool"),
            Self::Other { wire_role } => {
                #[derive(Serialize)]
                struct Other<'a> {
                    kind: &'static str,
                    wire_role: &'a str,
                }
                Other {
                    kind: "other",
                    wire_role,
                }
                .serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for Role {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged, deny_unknown_fields)]
        enum Wire {
            Known(String),
            Other { kind: String, wire_role: String },
        }
        match Wire::deserialize(deserializer)? {
            Wire::Known(value) => match value.as_str() {
                "user" => Ok(Self::User),
                "assistant" => Ok(Self::Assistant),
                "system" => Ok(Self::System),
                "tool" => Ok(Self::Tool),
                _ => Err(de::Error::custom("unknown Role string")),
            },
            Wire::Other { kind, wire_role } if kind == "other" && !wire_role.is_empty() => {
                Ok(Self::Other { wire_role })
            }
            Wire::Other { .. } => Err(de::Error::custom("unknown Role kind")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockKind {
    Text,
    Reasoning,
    RedactedReasoning,
    ToolUse,
    ToolResult,
    Image,
    Document,
    Other { wire_kind: String },
}

impl Serialize for BlockKind {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let known = match self {
            Self::Text => Some("text"),
            Self::Reasoning => Some("reasoning"),
            Self::RedactedReasoning => Some("redacted_reasoning"),
            Self::ToolUse => Some("tool_use"),
            Self::ToolResult => Some("tool_result"),
            Self::Image => Some("image"),
            Self::Document => Some("document"),
            Self::Other { .. } => None,
        };
        if let Some(known) = known {
            return serializer.serialize_str(known);
        }
        let Self::Other { wire_kind } = self else {
            unreachable!()
        };
        #[derive(Serialize)]
        struct Other<'a> {
            kind: &'static str,
            wire_kind: &'a str,
        }
        Other {
            kind: "other",
            wire_kind,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for BlockKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged, deny_unknown_fields)]
        enum Wire {
            Known(String),
            Other { kind: String, wire_kind: String },
        }
        match Wire::deserialize(deserializer)? {
            Wire::Known(value) => match value.as_str() {
                "text" => Ok(Self::Text),
                "reasoning" => Ok(Self::Reasoning),
                "redacted_reasoning" => Ok(Self::RedactedReasoning),
                "tool_use" => Ok(Self::ToolUse),
                "tool_result" => Ok(Self::ToolResult),
                "image" => Ok(Self::Image),
                "document" => Ok(Self::Document),
                _ => Err(de::Error::custom("unknown BlockKind string")),
            },
            Wire::Other { kind, wire_kind } if kind == "other" && !wire_kind.is_empty() => {
                Ok(Self::Other { wire_kind })
            }
            Wire::Other { .. } => Err(de::Error::custom("unknown BlockKind kind")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProvenanceTag {
    Native,
    RecognizedCompaction {
        addition_kind: String,
    },
    Inherited {
        receipt_id: ReceiptId,
        origin_identity: BlockIdentity,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedEndpoint {
    pub position: MessagePosition,
    pub ordinal: Ordinal,
    pub index: BlockIndex,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedToolArc {
    pub tool_use_id: String,
    pub use_source: Option<NormalizedEndpoint>,
    pub result_source: Option<NormalizedEndpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedBlock {
    pub index: BlockIndex,
    pub kind: BlockKind,
    #[serde(with = "base64_bytes")]
    pub bytes: Vec<u8>,
    pub provenance: ProvenanceTag,
    pub tool_links: Vec<NormalizedToolArc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedMessage {
    pub position: MessagePosition,
    pub ordinal: Ordinal,
    pub role: Role,
    pub blocks: Vec<NormalizedBlock>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeToolArc {
    pub tool_use_id: String,
    pub use_identity: Option<BlockIdentity>,
    pub result_identity: Option<BlockIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeBlock {
    pub index: BlockIndex,
    pub kind: BlockKind,
    #[serde(with = "base64_bytes")]
    pub bytes: Vec<u8>,
    pub provenance: ProvenanceTag,
    pub tool_links: Vec<NativeToolArc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeMessage {
    pub position: MessagePosition,
    pub ordinal: Ordinal,
    pub mid: Mid,
    pub role: Role,
    pub blocks: Vec<NativeBlock>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSegment {
    pub normalization_version: u64,
    pub messages: Vec<NativeMessage>,
    pub excluded_additions: Vec<ProvenanceTag>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecognitionIdentity {
    pub receipt_id: ReceiptId,
    pub recognition_token: RecognitionToken,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScanSource {
    DirectScalar,
    TextBlock,
    ToolResult,
    NoCandidateBlock,
    Other { source: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ObservedMarker {
    Valid { identity: RecognitionIdentity },
    Malformed { token_prefix: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecognitionObservation {
    pub scanned_identity: Option<BlockIdentity>,
    pub scanned_bytes_sha256: Option<Digest>,
    pub scanned_role: Option<Role>,
    pub scanned_kind: Option<BlockKind>,
    pub native_user_index: Option<u64>,
    pub scan_source: ScanSource,
    pub observed_markers: Vec<ObservedMarker>,
    pub may_have_replied: bool,
    pub ack: Option<OwnershipId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuccessorCandidate {
    pub successor_key: SessionKey,
    pub native_continuation_identity: BlockIdentity,
    pub continuation_identity: RecognitionIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LineageEdge {
    pub edge_id: EdgeId,
    pub predecessor_key: SessionKey,
    pub successor_key: SessionKey,
    pub agent: AgentId,
    #[serde(rename = "F")]
    pub material_fingerprint: MaterialFingerprint,
    pub lineage_id: LineageId,
    pub continuation_identity: RecognitionIdentity,
    pub native_continuation_identity: BlockIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalReason {
    InvalidArguments,
    TicketInvalid,
    StaleIncarnation,
    BudgetUnknown,
    BudgetModelMismatch,
    BudgetEvidenceMismatch,
    TokenCap,
    ByteCap,
    PAlreadySealed,
    SealMaterialMismatch,
    ResolvedAbsent,
    SealAfterTombstone,
    SealAfterResolve,
    AttemptQuota,
    SealedUnredeemed,
    LineageCorrupt,
    SuccessorOverflow,
    AlreadyRedeemed,
    InvalidTerminalState,
    UploadDeclarationConflict,
    UploadConflict,
    ChunkConflict,
    UploadDigestMismatch,
    UploadIncomplete,
    UploadQuota,
    D5ReceiptRequired,
    D5DowngradeRefused,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RefusalDetails {
    None,
    Field {
        field: String,
        reason: String,
    },
    Cap {
        cap: String,
        actual: u64,
        limit: u64,
        units: String,
    },
    Winner {
        receipt_id: ReceiptId,
    },
    Live {
        upload_id: UploadId,
        digest: Digest,
    },
    ResolvedAbsent {
        attempt_id: AttemptId,
        incarnation: Incarnation,
    },
    Upload {
        upload_id: Option<UploadId>,
        seq: Option<ChunkSeq>,
        declared_digest: Option<Digest>,
        actual_digest: Option<Digest>,
    },
    SuccessorCapacity {
        estimated: TokenCount,
        actual: TokenCount,
        actual_source: ActualSource,
        usable_hard: TokenCount,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    pub reason: RefusalReason,
    pub receipt_id: Option<ReceiptId>,
    pub details: RefusalDetails,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum PFence {
    #[serde(rename = "none")]
    None,
    #[serde(rename = "SEALED")]
    Sealed { receipt_id: ReceiptId },
    #[serde(rename = "REDEEMED")]
    Redeemed { successor_key: SessionKey },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppliedStateSnapshot {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    #[serde(with = "base64_bytes")]
    pub canonical_payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalProjectionIdentities {
    pub model: ModelId,
    pub profile: ProfileId,
    pub tool_surface: Digest,
    pub guidance_surface: Digest,
    pub system_surface: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum KnownBytes {
    Present {
        #[serde(with = "base64_bytes")]
        bytes: Vec<u8>,
        sha256: Digest,
    },
    Unknown {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReserveAccounting {
    OnceCarved,
    NoneDeclared,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeometryV1 {
    pub usable_soft: TokenCount,
    pub usable_hard: TokenCount,
    pub absolute_wall: Option<TokenCount>,
    pub derivation: String,
    pub reserve_accounting: ReserveAccounting,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeRecordV1 {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub envelope_id: EnvelopeId,
    pub request_id: RequestId,
    pub request_sha256: Digest,
    #[serde(
        deserialize_with = "deserialize_timestamp",
        serialize_with = "serialize_timestamp"
    )]
    pub captured_at: String,
    pub model: ModelId,
    pub system_bytes: KnownBytes,
    pub tools_bytes: KnownBytes,
    pub geometry: GeometryV1,
    pub profile: ProfileId,
    pub guidance_surface: Digest,
    pub tool_surface: Digest,
    pub system_surface: Digest,
    pub session_id: SessionId,
    pub agent: AgentId,
    pub lineage_id: LineageId,
    pub predecessor_key: SessionKey,
    pub incarnation: Incarnation,
    pub gateway_boot_id: BootId,
    pub ingress_sequence: IngressSequence,
    pub reserve_accounting: ReserveAccounting,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EnvelopeSlot {
    Available {
        record: Box<EnvelopeRecordV1>,
    },
    Absent {
        reason: String,
    },
    NewerUnusable {
        boot_id: BootId,
        sequence: IngressSequence,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EnvelopePending {
    Pending { sequence: IngressSequence },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareBudgetEvidence {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub geometry: GeometryV1,
    pub envelope: EnvelopeSlot,
    pub intended_normal_projection: NormalProjectionIdentities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PrepareSource {
    Inline { segment: SourceSegment },
    Ref { upload: UploadRef },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NegativeProof {
    TombstoneRow {
        attempt_id: AttemptId,
        incarnation: Incarnation,
    },
    GenerationFence {
        incarnation: Incarnation,
        invalidated_ticket_generation: ResolveGeneration,
        fenced_by: ResolveGeneration,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptState {
    #[serde(rename = "SEALED")]
    Sealed,
    #[serde(rename = "REFUSED")]
    Refused,
    #[serde(rename = "REDEEMED")]
    Redeemed,
    #[serde(rename = "RELEASED")]
    Released,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActualSource {
    McEstimate,
    Provider,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuccessorFrontiers {
    pub folded_frontier: Option<Ordinal>,
    pub first_inherited_ordinal: Option<Ordinal>,
    pub source_frontier: Option<Ordinal>,
    pub lineage_anchor: Ordinal,
    pub rebase_base: Ordinal,
    pub coverage_identity: Option<BlockIdentity>,
    pub native_continuation_identity: BlockIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptAlias {
    pub attempt_id: AttemptId,
    pub ticket: AdmissionTicket,
}

fn ce1_text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u64).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn text_set_key(value: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + value.len());
    ce1_text(value, &mut key);
    key
}

fn receipt_alias_key(alias: &ReceiptAlias) -> Vec<u8> {
    let mut key = Vec::new();
    ce1_text(alias.attempt_id.as_str(), &mut key);
    key.extend_from_slice(&alias.ticket.resolve_generation.to_be_bytes());
    ce1_text(alias.ticket.predecessor_key.as_str(), &mut key);
    ce1_text(alias.ticket.agent.as_str(), &mut key);
    key.extend_from_slice(&alias.ticket.incarnation.to_be_bytes());
    key
}

fn validate_ordered_set<T>(values: &[T], key: impl Fn(&T) -> Vec<u8>) -> bool {
    values
        .windows(2)
        .all(|pair| key(&pair[0]).cmp(&key(&pair[1])) == Ordering::Less)
}

fn deserialize_receipt_aliases<'de, D>(deserializer: D) -> Result<Vec<ReceiptAlias>, D::Error>
where
    D: Deserializer<'de>,
{
    let values = Vec::<ReceiptAlias>::deserialize(deserializer)?;
    if validate_ordered_set(&values, receipt_alias_key) {
        Ok(values)
    } else {
        Err(de::Error::custom(
            "receipt aliases must be a canonical ordered set",
        ))
    }
}

fn serialize_receipt_aliases<S>(
    values: &Vec<ReceiptAlias>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if !validate_ordered_set(values, receipt_alias_key) {
        return Err(serde::ser::Error::custom(
            "receipt aliases must be a canonical ordered set",
        ));
    }
    values.serialize(serializer)
}

fn deserialize_attempt_set<'de, D>(deserializer: D) -> Result<Vec<AttemptId>, D::Error>
where
    D: Deserializer<'de>,
{
    let values = Vec::<AttemptId>::deserialize(deserializer)?;
    if validate_ordered_set(&values, |value| text_set_key(value.as_str())) {
        Ok(values)
    } else {
        Err(de::Error::custom(
            "attempt ids must be a canonical ordered set",
        ))
    }
}

fn serialize_attempt_set<S>(values: &Vec<AttemptId>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if !validate_ordered_set(values, |value| text_set_key(value.as_str())) {
        return Err(serde::ser::Error::custom(
            "attempt ids must be a canonical ordered set",
        ));
    }
    values.serialize(serializer)
}

fn deserialize_retry_set<'de, D>(deserializer: D) -> Result<Vec<RetryIdentity>, D::Error>
where
    D: Deserializer<'de>,
{
    let values = Vec::<RetryIdentity>::deserialize(deserializer)?;
    if validate_ordered_set(&values, |value| text_set_key(value.as_str())) {
        Ok(values)
    } else {
        Err(de::Error::custom(
            "retry ids must be a canonical ordered set",
        ))
    }
}

fn serialize_retry_set<S>(values: &Vec<RetryIdentity>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if !validate_ordered_set(values, |value| text_set_key(value.as_str())) {
        return Err(serde::ser::Error::custom(
            "retry ids must be a canonical ordered set",
        ));
    }
    values.serialize(serializer)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedState {
    #[serde(rename = "P_state_version")]
    pub p_state_version: u64,
    pub projection_key: ProjectionKey,
    pub applied_state_hash: Digest,
    pub epoch_before: u64,
    pub epoch_after: u64,
    pub fence_generation: FenceGeneration,
    pub resolve_generation: ResolveGeneration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Representation {
    Carry,
    Refused,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Known<T> {
    Known { value: T },
    Unknown { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReserveRecord {
    pub model: ModelId,
    pub tokens: TokenCount,
    pub source: ReserveSource,
    pub units: TokenUnits,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReserveSource {
    WindowGeometry,
    Config,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenUnits {
    Tokens,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ratio {
    pub numerator: u64,
    pub denominator: u64,
}

impl Serialize for Ratio {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if self.denominator == 0 || gcd(self.numerator, self.denominator) != 1 {
            return Err(serde::ser::Error::custom(
                "ratio must be reduced with a nonzero denominator",
            ));
        }
        #[derive(Serialize)]
        struct Wire {
            numerator: u64,
            denominator: u64,
        }
        Wire {
            numerator: self.numerator,
            denominator: self.denominator,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Ratio {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            numerator: u64,
            denominator: u64,
        }
        let wire = Wire::deserialize(deserializer)?;
        if wire.denominator == 0 || gcd(wire.numerator, wire.denominator) != 1 {
            return Err(de::Error::custom(
                "ratio must be reduced with a nonzero denominator",
            ));
        }
        Ok(Self {
            numerator: wire.numerator,
            denominator: wire.denominator,
        })
    }
}

fn gcd(mut left: u64, mut right: u64) -> u64 {
    while right != 0 {
        (left, right) = (right, left % right);
    }
    left
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedEstimator {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DynamicFieldLimit {
    pub field: String,
    pub limit: ByteCount,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyReserveRecord {
    pub tokens_estimate: TokenCount,
    pub reminder_tokens: TokenCount,
    pub recognition_suffix_tokens: TokenCount,
    pub recognition_suffix_bytes: ByteCount,
    pub recognition_suffix_sha256: Digest,
    pub estimator: NamedEstimator,
    pub model: ModelId,
    pub profile: ProfileId,
    pub fixture_manifest_sha256: Digest,
    pub margin: Ratio,
    pub supported_profiles: Vec<ProfileId>,
    pub dynamic_field_limits: Vec<DynamicFieldLimit>,
    pub source: PolicyReserveSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyReserveSource {
    Fixtures,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EstimatorRecord {
    pub identity: String,
    pub version: String,
    pub model: ModelId,
    pub units: TokenUnits,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BudgetEvidenceState {
    Fresh,
    Aged { n: u64 },
    Mismatch { field: String },
    Unknown { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetEstimates {
    pub system: Known<TokenCount>,
    pub tools: Known<TokenCount>,
    pub m0: Known<TokenCount>,
    pub m1: Known<TokenCount>,
    pub carry: Known<TokenCount>,
    pub policy: Known<TokenCount>,
    #[serde(rename = "total_input_X")]
    pub total_input_x: Known<TokenCount>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncodedByteCaps {
    pub archive: ByteCount,
    pub carry_frame: ByteCount,
    pub gateway_limit: ByteCount,
    pub mc_frame_page_limit: ByteCount,
    pub configured_archive_limit: ByteCount,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapResult {
    pub cap: String,
    pub actual: u64,
    pub limit: u64,
    pub units: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnknownInput {
    pub field: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetRecord {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub geometry_wire: GeometryV1,
    pub reserve_accounting: ReserveAccounting,
    pub output_reserve_mc: Known<ReserveRecord>,
    pub policy_reserve: Known<PolicyReserveRecord>,
    pub estimator: Known<EstimatorRecord>,
    pub envelope_id: Option<EnvelopeId>,
    pub request_sha256: Option<Digest>,
    pub budget_evidence: BudgetEvidenceState,
    pub estimates: BudgetEstimates,
    pub soft_declared: Known<TokenCount>,
    pub hard_declared: Known<TokenCount>,
    pub soft_bounded: Known<TokenCount>,
    pub fit_soft: Known<TokenCount>,
    pub hard_required: Known<TokenCount>,
    pub clamp_applied: Known<bool>,
    pub soft_ok: Known<bool>,
    pub hard_ok: Known<bool>,
    pub encoded_bytes: Known<EncodedByteCaps>,
    pub failed_caps: Vec<CapResult>,
    pub unknown_inputs: Vec<UnknownInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandState {
    Queued,
    Pending,
    Partial,
    Covered,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CommandProvenance {
    AgentCtxReduce { command_id: CommandId },
    AgeReclaim {},
    Supersession {},
    Emergency { band: EmergencyBand },
    HistorianFold {},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmergencyBand {
    Force,
    Backstop95,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProtectionWindow {
    None {},
    TokenWindow { floor_snapshot_epoch: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProtectionExempt {
    None {},
    MutationExempt {},
    LineageAnchor {},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProtectionExemplar {
    None {},
    NewestCtxReduceK3 {},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableProtectionState {
    pub window: ProtectionWindow,
    pub exempt: ProtectionExempt,
    pub exemplar: ProtectionExemplar,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandTarget {
    pub command_id: CommandId,
    pub target: BlockIdentity,
    pub state: CommandState,
    pub provenance: CommandProvenance,
    pub protection: DurableProtectionState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestBlockSource {
    pub len: ByteCount,
    pub sha256: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ManifestProvenance {
    Native {
        attempt_id: AttemptId,
        predecessor_key: SessionKey,
        message_position: MessagePosition,
    },
    InheritedFrom {
        receipt_id: ReceiptId,
        origin_identity: BlockIdentity,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestBlockV1 {
    pub index: BlockIndex,
    pub kind: BlockKind,
    pub predecessor_identity: BlockIdentity,
    pub provenance: ManifestProvenance,
    pub source: ManifestBlockSource,
    pub served: ManifestBlockSource,
    pub applied_unit: Option<UnitKey>,
    pub tool_links: Vec<NativeToolArc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestMessageV1 {
    pub ordinal: Ordinal,
    pub native_mid: Mid,
    pub native_position: Option<MessagePosition>,
    pub role: Role,
    pub blocks: Vec<ManifestBlockV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestV1 {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub normalization_version: u64,
    pub encoding_version: u64,
    pub messages: Vec<ManifestMessageV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveV1 {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub archive_id: ArchiveId,
    pub encoding_version: u64,
    pub manifest: ManifestV1,
    #[serde(rename = "V")]
    pub projected_messages: Vec<WireBytes>,
    #[serde(rename = "A")]
    pub applied_state: AppliedStateSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireBytes(pub Vec<u8>);

impl Serialize for WireBytes {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        base64_bytes::serialize(&self.0, serializer)
    }
}

impl<'de> Deserialize<'de> for WireBytes {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        base64_bytes::deserialize(deserializer).map(Self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferRefs {
    pub archive_id: ArchiveId,
    pub manifest_digest: Digest,
    pub applied_state_hash: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelAssertion {
    CancelledBeforeDelivery,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptV1 {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub receipt_id: ReceiptId,
    pub attempt_id: AttemptId,
    pub predecessor_key: SessionKey,
    pub successor_key: Option<SessionKey>,
    pub lineage_id: LineageId,
    pub owner_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
    #[serde(
        deserialize_with = "deserialize_receipt_aliases",
        serialize_with = "serialize_receipt_aliases"
    )]
    pub aliases: Vec<ReceiptAlias>,
    #[serde(rename = "F")]
    pub material_fingerprint: MaterialFingerprint,
    pub recognition_token: RecognitionToken,
    pub admission_ticket: AdmissionTicket,
    pub sealed_state: Option<SealedState>,
    pub ingress: IngressEvidence,
    pub frontiers: Option<SuccessorFrontiers>,
    pub representation: Representation,
    pub budget: BudgetRecord,
    pub manifest: Option<ManifestV1>,
    pub refs: Option<TransferRefs>,
    pub pending_drops: Vec<CommandTarget>,
    pub post_seal_drops: Vec<CommandTarget>,
    pub post_redeem: Option<PostRedeemRecord>,
    pub state: ReceiptState,
    pub refusal: Option<Refusal>,
    pub negative: Option<NegativeProof>,
    pub edge: Option<LineageEdge>,
    #[serde(
        default,
        deserialize_with = "deserialize_option_timestamp",
        serialize_with = "serialize_option_timestamp"
    )]
    pub sealed_at: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_option_timestamp",
        serialize_with = "serialize_option_timestamp"
    )]
    pub released_at: Option<String>,
    pub cancelled_before_delivery: Option<CancelAssertion>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum AttemptOutcome {
    #[serde(rename = "SEALED")]
    Sealed { receipt: Box<ReceiptV1> },
    #[serde(rename = "REFUSED")]
    Refused {
        refusal: Refusal,
        negative: NegativeProof,
    },
    #[serde(rename = "REDEEMED")]
    Redeemed {
        receipt_id: ReceiptId,
        successor_key: SessionKey,
    },
    #[serde(rename = "RELEASED")]
    Released { receipt_id: ReceiptId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareResult {
    pub attempt_outcome: AttemptOutcome,
    pub p_fence: PFence,
    pub fence_generation: FenceGeneration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ResolveResult {
    #[serde(rename = "RESOLVED")]
    Resolved {
        attempt_outcome: Option<AttemptOutcome>,
        p_fence: PFence,
        fence_generation: FenceGeneration,
        resolve_generation: ResolveGeneration,
    },
    #[serde(rename = "REFUSED")]
    Refused {
        refusal: Refusal,
        p_fence: PFence,
        fence_generation: FenceGeneration,
        resolve_generation: ResolveGeneration,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum RedeemResult {
    #[serde(rename = "REDEEMED")]
    Redeemed {
        receipt_id: ReceiptId,
        edge: Box<LineageEdge>,
        existing: bool,
        fence_generation: FenceGeneration,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_present_option"
        )]
        lineage_adopted_from: Option<LineageId>,
    },
    #[serde(rename = "UNRECOGNIZED")]
    Unrecognized {
        receipt_id: ReceiptId,
        cause: UnrecognizedCause,
    },
    #[serde(rename = "REFUSED")]
    Refused { refusal: Refusal },
    #[serde(rename = "lineage_corrupt")]
    LineageCorrupt { receipt_id: ReceiptId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnrecognizedCause {
    NoCandidateBlock,
    NoMarker,
    MalformedMarker,
    DuplicateMarker,
    ForeignMarker,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NeverSendProof {
    pub receipt_id: ReceiptId,
    pub incarnation: Incarnation,
    #[serde(
        deserialize_with = "deserialize_attempt_set",
        serialize_with = "serialize_attempt_set"
    )]
    pub aliases: Vec<AttemptId>,
    #[serde(
        deserialize_with = "deserialize_retry_set",
        serialize_with = "serialize_retry_set"
    )]
    pub retries: Vec<RetryIdentity>,
    pub revocation_id: OwnershipId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostRedeemRecord {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub overflow_refusals: u64,
    pub last_diagnosis: Option<CapacityDiagnosis>,
    pub preserved_but_blocked: bool,
    pub relief: SuccessorReliefState,
    pub overflow_probe: OverflowProbe,
    pub last_overflow: Option<OverflowRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityDiagnosis {
    pub system_tools_tokens: TokenCount,
    pub carry_tokens: TokenCount,
    pub m0_tokens: TokenCount,
    pub m1_tokens: TokenCount,
    pub usable_hard: TokenCount,
    pub reason: CapacityReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapacityReason {
    SystemToolsExceedHard,
    NoOutstandingCarry,
    PendingRelief,
    BelowMinChunk,
    ProducerUnavailable,
    StillOverCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrdinalRange {
    pub first: Ordinal,
    pub last: Ordinal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SuccessorReliefState {
    None,
    Armed {
        range: OrdinalRange,
        refusal_seq: u64,
        #[serde(
            deserialize_with = "deserialize_timestamp",
            serialize_with = "serialize_timestamp"
        )]
        armed_at: String,
    },
    Assembled {
        firing_id: FiringId,
        range: OrdinalRange,
    },
    Published {
        compartment_seq: u64,
        #[serde(
            deserialize_with = "deserialize_timestamp",
            serialize_with = "serialize_timestamp"
        )]
        published_at: String,
    },
    Unavailable {
        reason: ReliefUnavailableReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReliefUnavailableReason {
    NoOutstandingCarry,
    BelowMinChunk,
    SystemToolsExceedHard,
    ProducerUnavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverflowProbe {
    pub attempts: u64,
    #[serde(
        deserialize_with = "deserialize_timestamp",
        serialize_with = "serialize_timestamp"
    )]
    pub next_probe_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverflowRecord {
    pub estimated: TokenCount,
    pub actual: TokenCount,
    pub actual_source: ActualSource,
    pub usable_hard: TokenCount,
    #[serde(
        deserialize_with = "deserialize_timestamp",
        serialize_with = "serialize_timestamp"
    )]
    pub at: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CarryProjectionV1 {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub receipt_id: ReceiptId,
    pub archive_id: ArchiveId,
    pub manifest_digest: Digest,
    pub row_version: RowVersion,
    pub coverage_identity: Option<BlockIdentity>,
    pub native_continuation_identity: BlockIdentity,
    pub members: Vec<CarryMemberV1>,
    pub projection_digest: ProjectionDigestV1,
    pub coverage_proof: Vec<CoverageProofV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CarryMemberV1 {
    pub identity: BlockIdentity,
    pub validation: CarryMemberValidationV1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CarryMemberValidationV1 {
    Frozen {
        served_sha256: Digest,
    },
    /// Contract clause 2 names this wire variant `projection_digest`; the Rust
    /// name describes the member state while serde retains that exact tag.
    #[serde(rename = "projection_digest")]
    Projected {
        sha256: Digest,
        unit: UnitKey,
        row_version: RowVersion,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionDigestV1 {
    pub sha256: Digest,
    pub row_version: RowVersion,
    pub units: Vec<UnitRecordV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitRecordV1 {
    pub unit: UnitKey,
    pub kind: UnitKindV1,
    pub coverage: UnitCoverageV1,
    pub locator: Option<UnitLocatorV1>,
    pub sha256: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum UnitKindV1 {
    Compartment { compartment_sequence: u64 },
    Reduction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitCoverageV1 {
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitLocatorV1 {
    pub mid: Mid,
    pub index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CoverageProofV1 {
    ReceiptBacked {
        covered: Vec<BlockIdentity>,
    },
    RealCompartment {
        covered: Vec<BlockIdentity>,
        unit: UnitKey,
    },
    Discharged {
        by: DischargeByV1,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DischargeByV1 {
    Fold {
        units: Vec<UnitKey>,
    },
    Reduction {
        units: Vec<UnitKey>,
    },
    CustodyTransfer {
        transferee_receipt_id: ReceiptId,
        edge_id: EdgeId,
        origin: TransferOriginV1,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferOriginV1 {
    pub receipt_id: ReceiptId,
    pub predecessor_key: SessionKey,
    pub lineage_id: LineageId,
    pub manifest_digest: Digest,
}

/// Decoded unit bytes used by the aggregate CE1 codec. `bytes` are the actual
/// bytes selected by the locator; they are not taken from fixture bookkeeping.
pub struct AggregateUnit<'a> {
    pub unit: &'a str,
    pub kind: &'a UnitKindV1,
    pub coverage: &'a UnitCoverageV1,
    pub bytes: &'a [u8],
}

pub fn unit_projection_digest(unit: &str, row_version: u64, bytes: &[u8]) -> Digest {
    let mut payload = Vec::new();
    push_text(&mut payload, unit);
    push_u64(&mut payload, row_version);
    push_bytes(&mut payload, bytes);
    domain_digest("mc.d5.unit-projection.v1", &payload)
}

pub fn aggregate_projection_preimage(row_version: u64, units: &[AggregateUnit<'_>]) -> Vec<u8> {
    let mut payload = Vec::new();
    push_u64(&mut payload, row_version);
    push_u64(&mut payload, units.len() as u64);
    for unit in units {
        push_text(&mut payload, unit.unit);
        match unit.kind {
            UnitKindV1::Compartment {
                compartment_sequence,
            } => {
                push_u32(&mut payload, 0);
                push_u64(&mut payload, *compartment_sequence);
            }
            UnitKindV1::Reduction => push_u32(&mut payload, 1),
        }
        push_u64(&mut payload, unit.coverage.start);
        push_u64(&mut payload, unit.coverage.end);
        push_bytes(&mut payload, unit.bytes);
    }
    payload
}

pub fn aggregate_projection_digest(row_version: u64, units: &[AggregateUnit<'_>]) -> Digest {
    domain_digest(
        "mc.d5.projection.v1",
        &aggregate_projection_preimage(row_version, units),
    )
}

pub fn domain_preimage(tag: &str, version: u32, payload: &[u8]) -> Vec<u8> {
    let mut preimage = Vec::with_capacity(8 + tag.len() + payload.len());
    push_u32(&mut preimage, tag.len() as u32);
    preimage.extend_from_slice(tag.as_bytes());
    push_u32(&mut preimage, version);
    preimage.extend_from_slice(payload);
    preimage
}

fn domain_digest(tag: &str, payload: &[u8]) -> Digest {
    Digest::from_hash(&Sha256::digest(domain_preimage(tag, 1, payload)))
}

pub(crate) fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn push_text(out: &mut Vec<u8>, value: &str) {
    push_bytes(out, value.as_bytes());
}

pub(crate) fn push_bytes(out: &mut Vec<u8>, value: &[u8]) {
    push_u64(out, value.len() as u64);
    out.extend_from_slice(value);
}

pub(crate) fn push_option<T>(
    out: &mut Vec<u8>,
    value: Option<&T>,
    encode: impl FnOnce(&mut Vec<u8>, &T),
) {
    match value {
        Some(value) => {
            out.push(1);
            encode(out, value);
        }
        None => out.push(0),
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

mod base64_bytes {
    use bytes::Bytes;
    use serde::{de, Deserialize, Deserializer, Serializer};
    use std::fmt::{self, Display};

    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    const INPUT_CHUNK_BYTES: usize = 768;
    const OUTPUT_CHUNK_BYTES: usize = INPUT_CHUNK_BYTES / 3 * 4;

    struct Encoded<'a>(&'a [u8]);

    impl Display for Encoded<'_> {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            let mut output = [0; OUTPUT_CHUNK_BYTES];
            for input in self.0.chunks(INPUT_CHUNK_BYTES) {
                let output_len = encode_chunk(input, &mut output);
                let encoded = std::str::from_utf8(&output[..output_len]).map_err(|_| fmt::Error)?;
                formatter.write_str(encoded)?;
            }
            Ok(())
        }
    }

    pub fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(&Encoded(bytes))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        decode(&encoded).map_err(de::Error::custom)
    }

    pub fn deserialize_bytes<'de, D>(deserializer: D) -> Result<Bytes, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserialize(deserializer).map(Bytes::from)
    }

    fn encode(bytes: &[u8]) -> String {
        Encoded(bytes).to_string()
    }

    fn encode_chunk(input: &[u8], output: &mut [u8; OUTPUT_CHUNK_BYTES]) -> usize {
        let mut output_len = 0;
        for chunk in input.chunks(3) {
            let a = chunk[0];
            let b = chunk.get(1).copied().unwrap_or(0);
            let c = chunk.get(2).copied().unwrap_or(0);
            output[output_len] = ALPHABET[(a >> 2) as usize];
            output[output_len + 1] = ALPHABET[(((a & 3) << 4) | (b >> 4)) as usize];
            output[output_len + 2] = if chunk.len() > 1 {
                ALPHABET[(((b & 15) << 2) | (c >> 6)) as usize]
            } else {
                b'='
            };
            output[output_len + 3] = if chunk.len() > 2 {
                ALPHABET[(c & 63) as usize]
            } else {
                b'='
            };
            output_len += 4;
        }
        output_len
    }

    fn decode(encoded: &str) -> Result<Vec<u8>, &'static str> {
        let bytes = encoded.as_bytes();
        if !bytes.len().is_multiple_of(4) {
            return Err("base64 length is not a multiple of four");
        }
        let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
        let (chunks, remainder) = bytes.as_chunks::<4>();
        debug_assert!(remainder.is_empty());
        for (chunk_index, chunk) in chunks.iter().enumerate() {
            let last = chunk_index + 1 == bytes.len() / 4;
            let a = value(chunk[0]).ok_or("invalid base64 character")?;
            let b = value(chunk[1]).ok_or("invalid base64 character")?;
            let c = if chunk[2] == b'=' {
                if !last || chunk[3] != b'=' || b & 0x0f != 0 {
                    return Err("non-canonical base64 padding");
                }
                0
            } else {
                value(chunk[2]).ok_or("invalid base64 character")?
            };
            let d = if chunk[3] == b'=' {
                if !last || chunk[2] == b'=' && c != 0 || chunk[2] != b'=' && c & 3 != 0 {
                    return Err("non-canonical base64 padding");
                }
                0
            } else {
                value(chunk[3]).ok_or("invalid base64 character")?
            };
            out.push((a << 2) | (b >> 4));
            if chunk[2] != b'=' {
                out.push((b << 4) | (c >> 2));
            }
            if chunk[3] != b'=' {
                out.push((c << 6) | d);
            }
        }
        if encode(&out) != encoded {
            return Err("non-canonical base64");
        }
        Ok(out)
    }

    fn value(byte: u8) -> Option<u8> {
        match byte {
            b'A'..=b'Z' => Some(byte - b'A'),
            b'a'..=b'z' => Some(byte - b'a' + 26),
            b'0'..=b'9' => Some(byte - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub enum D5ClientError {
    Transport(String),
    Protocol(String),
    Unavailable(String),
    Timeout,
}

impl fmt::Display for D5ClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(message) => write!(formatter, "D5 transport failed: {message}"),
            Self::Protocol(message) => write!(formatter, "D5 protocol mismatch: {message}"),
            Self::Unavailable(message) => write!(formatter, "D5 service unavailable: {message}"),
            Self::Timeout => formatter.write_str("D5 operation timed out with an unknown outcome"),
        }
    }
}

impl std::error::Error for D5ClientError {}

/// Request MC-owned scope facts without supplying lifecycle authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeRequest {
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TicketRequest {
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareRequest {
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    #[serde(rename = "F")]
    pub material_fingerprint: MaterialFingerprint,
    pub source_segment: PrepareSource,
    pub attempt_id: AttemptId,
    pub incarnation: Incarnation,
    pub admission_ticket: AdmissionTicket,
    pub ingress: IngressEvidence,
    pub budget: PrepareBudgetEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveRequest {
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_option"
    )]
    pub attempt_id: Option<AttemptId>,
    #[serde(
        default,
        rename = "F",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_option"
    )]
    pub material_fingerprint: Option<MaterialFingerprint>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_option"
    )]
    pub admission_ticket: Option<AdmissionTicket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedeemRequest {
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
    pub observation: RecognitionObservation,
    pub candidate: Option<SuccessorCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRequest {
    pub receipt_id: ReceiptId,
    pub release_attempt_id: ReleaseAttemptId,
    pub incarnation: Incarnation,
    pub never_send_proof: NeverSendProof,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelRequest {
    pub receipt_id: ReceiptId,
    pub incarnation: Incarnation,
    pub assertion: CancelAssertion,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadKind {
    SourceSegment,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeginRequest {
    pub attempt: AttemptKey,
    pub ticket: AdmissionTicket,
    pub kind: UploadKind,
    pub total_bytes: ByteCount,
    pub total_chunks: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    pub upload_id: UploadId,
    pub seq: ChunkSeq,
    #[serde(with = "base64_bytes")]
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinishRequest {
    pub upload_id: UploadId,
    pub digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadRef {
    pub upload_id: UploadId,
    pub digest: Digest,
    pub total_bytes: ByteCount,
}

/// Authenticated scope facts. `created` is diagnostic, never admission authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ScopeResult {
    #[serde(rename = "OPENED")]
    Opened {
        incarnation: Incarnation,
        lineage_id: LineageId,
        resolve_generation: ResolveGeneration,
        created: bool,
    },
    #[serde(rename = "REFUSED")]
    Refused {
        #[serde(
            deserialize_with = "deserialize_scope_refusal",
            serialize_with = "serialize_scope_refusal"
        )]
        refusal: Refusal,
    },
}

fn deserialize_scope_refusal<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Refusal, D::Error> {
    let refusal = Refusal::deserialize(deserializer)?;
    if refusal.reason != RefusalReason::InvalidArguments {
        return Err(serde::de::Error::custom(
            "scope.open refusal must be invalid_arguments",
        ));
    }
    Ok(refusal)
}

fn serialize_scope_refusal<S: serde::Serializer>(
    refusal: &Refusal,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    if refusal.reason != RefusalReason::InvalidArguments {
        return Err(serde::ser::Error::custom(
            "scope.open refusal must be invalid_arguments",
        ));
    }
    refusal.serialize(serializer)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum TicketResult {
    #[serde(rename = "ISSUED")]
    Issued { ticket: AdmissionTicket },
    #[serde(rename = "REFUSED")]
    Refused { refusal: Refusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum BeginResult {
    #[serde(rename = "BEGUN")]
    Begun { upload_id: UploadId },
    #[serde(rename = "REFUSED")]
    Refused { refusal: Refusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum PutResult {
    #[serde(rename = "STORED")]
    Stored { seq: ChunkSeq, chunk_digest: Digest },
    #[serde(rename = "REFUSED")]
    Refused { refusal: Refusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum FinishResult {
    #[serde(rename = "FINISHED")]
    Finished { upload: UploadRef },
    #[serde(rename = "REFUSED")]
    Refused { refusal: Refusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ReleaseResult {
    #[serde(rename = "RELEASED")]
    Released {
        receipt_id: ReceiptId,
        already_released: bool,
        fence_generation: FenceGeneration,
    },
    #[serde(rename = "REFUSED")]
    Refused { refusal: Refusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum CancelResult {
    #[serde(rename = "RECORDED")]
    Recorded {
        receipt_id: ReceiptId,
        receipt_state: ReceiptState,
    },
    #[serde(rename = "REFUSED")]
    Refused { refusal: Refusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
pub enum LineageRequest {
    #[serde(rename = "capacity.begin")]
    CapacityBegin {
        #[serde(flatten)]
        request: CapacityBeginRequest,
    },
    #[serde(rename = "capacity.put")]
    CapacityPut {
        #[serde(flatten)]
        request: PutRequest,
    },
    #[serde(rename = "capacity.finish")]
    CapacityFinish {
        #[serde(flatten)]
        request: FinishRequest,
    },
    #[serde(rename = "capacity.check")]
    CapacityCheck {
        #[serde(flatten)]
        request: CapacityCheckRequest,
    },
    #[serde(rename = "scope.open")]
    ScopeOpen {
        #[serde(flatten)]
        request: ScopeRequest,
    },
    Ticket {
        #[serde(flatten)]
        request: TicketRequest,
    },
    Prepare {
        #[serde(flatten)]
        request: Box<PrepareRequest>,
    },
    Resolve {
        #[serde(flatten)]
        request: ResolveRequest,
    },
    Redeem {
        #[serde(flatten)]
        request: RedeemRequest,
    },
    Release {
        #[serde(flatten)]
        request: ReleaseRequest,
    },
    Cancel {
        #[serde(flatten)]
        request: CancelRequest,
    },
    Begin {
        #[serde(flatten)]
        request: BeginRequest,
    },
    Put {
        #[serde(flatten)]
        request: PutRequest,
    },
    Finish {
        #[serde(flatten)]
        request: FinishRequest,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
pub enum LineageResponse {
    #[serde(rename = "capacity.begin")]
    CapacityBegin {
        result: BeginResult,
    },
    #[serde(rename = "capacity.put")]
    CapacityPut {
        result: PutResult,
    },
    #[serde(rename = "capacity.finish")]
    CapacityFinish {
        result: FinishResult,
    },
    #[serde(rename = "capacity.check")]
    CapacityCheck {
        result: CapacityResult,
    },
    #[serde(rename = "scope.open")]
    ScopeOpen {
        result: ScopeResult,
    },
    Ticket {
        result: TicketResult,
    },
    Prepare {
        result: PrepareResult,
    },
    Resolve {
        result: ResolveResult,
    },
    Redeem {
        result: RedeemResult,
    },
    Release {
        result: ReleaseResult,
    },
    Cancel {
        result: CancelResult,
    },
    Begin {
        result: BeginResult,
    },
    Put {
        result: PutResult,
    },
    Finish {
        result: FinishResult,
    },
}

/// Production dependency boundary for scope bootstrap, lifecycle and capacity operations.
#[async_trait]
pub trait D5LineageClient: Send + Sync {
    async fn capacity_begin(
        &self,
        request: CapacityBeginRequest,
    ) -> Result<BeginResult, D5ClientError>;
    async fn capacity_put(&self, request: PutRequest) -> Result<PutResult, D5ClientError>;
    async fn capacity_finish(&self, request: FinishRequest) -> Result<FinishResult, D5ClientError>;
    async fn capacity_check(
        &self,
        request: CapacityCheckRequest,
    ) -> Result<CapacityResult, D5ClientError>;
    async fn scope_open(&self, request: ScopeRequest) -> Result<ScopeResult, D5ClientError>;
    async fn ticket(&self, request: TicketRequest) -> Result<TicketResult, D5ClientError>;
    async fn prepare(&self, request: PrepareRequest) -> Result<PrepareResult, D5ClientError>;
    async fn resolve(&self, request: ResolveRequest) -> Result<ResolveResult, D5ClientError>;
    async fn redeem(&self, request: RedeemRequest) -> Result<RedeemResult, D5ClientError>;
    async fn release(&self, request: ReleaseRequest) -> Result<ReleaseResult, D5ClientError>;
    async fn cancel(&self, request: CancelRequest) -> Result<CancelResult, D5ClientError>;
    async fn begin(&self, request: BeginRequest) -> Result<BeginResult, D5ClientError>;
    async fn put(&self, request: PutRequest) -> Result<PutResult, D5ClientError>;
    async fn finish(&self, request: FinishRequest) -> Result<FinishResult, D5ClientError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    struct RefusingClient;

    fn unavailable<T>() -> Result<T, D5ClientError> {
        Err(D5ClientError::Unavailable("test refusal".to_owned()))
    }

    #[async_trait]
    impl D5LineageClient for RefusingClient {
        async fn capacity_begin(
            &self,
            _: CapacityBeginRequest,
        ) -> Result<BeginResult, D5ClientError> {
            unavailable()
        }
        async fn capacity_put(&self, _: PutRequest) -> Result<PutResult, D5ClientError> {
            unavailable()
        }
        async fn capacity_finish(&self, _: FinishRequest) -> Result<FinishResult, D5ClientError> {
            unavailable()
        }
        async fn capacity_check(
            &self,
            _: CapacityCheckRequest,
        ) -> Result<CapacityResult, D5ClientError> {
            unavailable()
        }
        async fn scope_open(&self, _: ScopeRequest) -> Result<ScopeResult, D5ClientError> {
            unavailable()
        }
        async fn ticket(&self, _: TicketRequest) -> Result<TicketResult, D5ClientError> {
            unavailable()
        }
        async fn prepare(&self, _: PrepareRequest) -> Result<PrepareResult, D5ClientError> {
            unavailable()
        }
        async fn resolve(&self, _: ResolveRequest) -> Result<ResolveResult, D5ClientError> {
            unavailable()
        }
        async fn redeem(&self, _: RedeemRequest) -> Result<RedeemResult, D5ClientError> {
            unavailable()
        }
        async fn release(&self, _: ReleaseRequest) -> Result<ReleaseResult, D5ClientError> {
            unavailable()
        }
        async fn cancel(&self, _: CancelRequest) -> Result<CancelResult, D5ClientError> {
            unavailable()
        }
        async fn begin(&self, _: BeginRequest) -> Result<BeginResult, D5ClientError> {
            unavailable()
        }
        async fn put(&self, _: PutRequest) -> Result<PutResult, D5ClientError> {
            unavailable()
        }
        async fn finish(&self, _: FinishRequest) -> Result<FinishResult, D5ClientError> {
            unavailable()
        }
    }

    #[test]
    fn d5_lineage_client_is_consumer_usable() {
        fn install(_: std::sync::Arc<dyn D5LineageClient>) {}
        install(std::sync::Arc::new(RefusingClient));
    }

    #[test]
    fn d5_normative_role_and_block_kind_are_strings() {
        assert_eq!(serde_json::to_string(&Role::User).unwrap(), r#""user""#);
        assert_eq!(
            serde_json::to_string(&BlockKind::Text).unwrap(),
            r#""text""#
        );
        assert_eq!(
            serde_json::from_str::<Role>(r#""user""#).unwrap(),
            Role::User
        );
        assert_eq!(
            serde_json::from_str::<BlockKind>(r#""text""#).unwrap(),
            BlockKind::Text
        );
        assert!(serde_json::from_str::<Role>(r#""future""#).is_err());
    }

    #[derive(Deserialize)]
    struct RedeemFixture {
        vectors: Vec<RedeemVector>,
    }

    #[derive(Deserialize)]
    struct RedeemVector {
        request: Value,
        expected: Value,
    }

    #[test]
    fn d5_redeem_wire_matches_all_selected_independent_vectors() {
        let fixture: RedeemFixture = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/a17c7743/redeem-vectors-v1.json"
        ))
        .unwrap();
        assert!(!fixture.vectors.is_empty());
        for vector in fixture.vectors {
            let request: LineageRequest = serde_json::from_value(vector.request.clone()).unwrap();
            assert_eq!(serde_json::to_value(request).unwrap(), vector.request);
            let response: LineageResponse =
                serde_json::from_value(vector.expected.clone()).unwrap();
            assert_eq!(serde_json::to_value(response).unwrap(), vector.expected);
        }
    }

    #[test]
    fn d5_nine_operation_envelopes_and_base64_are_exact() {
        let digest = "00".repeat(32);
        let receipt = "0f5c2d7e-1234-4abc-8def-0123456789ab";
        let requests = vec![
            serde_json::json!({"op":"ticket","P":"p","agent":"a","incarnation":1}),
            serde_json::json!({
                "op":"prepare","P":"p","agent":"a",
                "F":{"digest":digest,"normalization_version":1,"excluded_additions":[]},
                "source_segment":{"kind":"inline","segment":{"normalization_version":1,"messages":[],"excluded_additions":[]}},
                "attempt_id":"attempt","incarnation":1,
                "admission_ticket":{"resolve_generation":2,"P":"p","agent":"a","incarnation":1},
                "ingress":{"boot_id":"boot","watermark":4,"sequence_seen":4,"ownership_id":"owner"},
                "budget":{"schema_version":1,"geometry":{"usable_soft":10,"usable_hard":20,"absolute_wall":null,"derivation":"fixture","reserve_accounting":"once_carved"},"envelope":{"kind":"absent","reason":"first"},"intended_normal_projection":{"model":"m","profile":"p","tool_surface":digest,"guidance_surface":digest,"system_surface":digest}}
            }),
            serde_json::json!({"op":"resolve","P":"p","agent":"a","incarnation":1}),
            serde_json::json!({"op":"redeem","P":"p","agent":"a","incarnation":1,"observation":{"scanned_identity":null,"scanned_bytes_sha256":null,"scanned_role":null,"scanned_kind":null,"native_user_index":null,"scan_source":{"kind":"no_candidate_block"},"observed_markers":[],"may_have_replied":true,"ack":null},"candidate":null}),
            serde_json::json!({"op":"release","receipt_id":receipt,"release_attempt_id":"release","incarnation":1,"never_send_proof":{"receipt_id":receipt,"incarnation":1,"aliases":["attempt"],"retries":[],"revocation_id":"revoke"}}),
            serde_json::json!({"op":"cancel","receipt_id":receipt,"incarnation":1,"assertion":"cancelled_before_delivery"}),
            serde_json::json!({"op":"begin","attempt":{"predecessor_key":"p","agent":"a","F":{"digest":digest,"normalization_version":1,"excluded_additions":[]},"attempt_id":"attempt","incarnation":1},"ticket":{"resolve_generation":2,"P":"p","agent":"a","incarnation":1},"kind":"source_segment","total_bytes":2,"total_chunks":1,"digest":digest}),
            serde_json::json!({"op":"put","upload_id":"upload","seq":0,"bytes":"AAE="}),
            serde_json::json!({"op":"finish","upload_id":"upload","digest":digest}),
        ];
        assert_eq!(requests.len(), 9);
        for expected in requests {
            let decoded: LineageRequest = serde_json::from_value(expected.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
        }
        assert!(serde_json::from_value::<LineageRequest>(
            serde_json::json!({"op":"put","upload_id":"upload","seq":0,"bytes":[0,1]})
        )
        .is_err());
    }

    #[test]
    fn d5_operation_response_tags_are_exact_and_closed() {
        let digest = "00".repeat(32);
        let receipt = "0f5c2d7e-1234-4abc-8def-0123456789ab";
        let responses = vec![
            serde_json::json!({"ticket":{"result":{"kind":"ISSUED","ticket":{"resolve_generation":2,"P":"p","agent":"a","incarnation":1}}}}),
            serde_json::json!({"prepare":{"result":{"attempt_outcome":{"kind":"REFUSED","refusal":{"reason":"invalid_arguments","receipt_id":null,"details":{"kind":"none"}},"negative":{"kind":"tombstone_row","attempt_id":"attempt","incarnation":1}},"p_fence":{"kind":"none"},"fence_generation":0}}}),
            serde_json::json!({"resolve":{"result":{"kind":"RESOLVED","attempt_outcome":null,"p_fence":{"kind":"none"},"fence_generation":0,"resolve_generation":2}}}),
            serde_json::json!({"redeem":{"result":{"kind":"UNRECOGNIZED","receipt_id":receipt,"cause":"no_marker"}}}),
            serde_json::json!({"release":{"result":{"kind":"RELEASED","receipt_id":receipt,"already_released":false,"fence_generation":3}}}),
            serde_json::json!({"cancel":{"result":{"kind":"RECORDED","receipt_id":receipt,"receipt_state":"SEALED"}}}),
            serde_json::json!({"begin":{"result":{"kind":"BEGUN","upload_id":"upload"}}}),
            serde_json::json!({"put":{"result":{"kind":"STORED","seq":0,"chunk_digest":digest}}}),
            serde_json::json!({"finish":{"result":{"kind":"FINISHED","upload":{"upload_id":"upload","digest":digest,"total_bytes":2}}}}),
        ];
        assert_eq!(responses.len(), 9);
        for expected in responses {
            let decoded: LineageResponse = serde_json::from_value(expected.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
        }
        assert!(serde_json::from_value::<LineageResponse>(
            serde_json::json!({"redeem":{"result":{"kind":"redeemed"}}})
        )
        .is_err());
    }

    #[test]
    fn d5_all_operation_refusals_remain_inside_matching_envelopes() {
        let receipt = "0f5c2d7e-1234-4abc-8def-0123456789ab";
        let refusal = serde_json::json!({
            "reason":"invalid_arguments","receipt_id":receipt,
            "details":{"kind":"field","field":"fixture","reason":"rejected"}
        });
        let responses = vec![
            serde_json::json!({"ticket":{"result":{"kind":"REFUSED","refusal":refusal}}}),
            serde_json::json!({"resolve":{"result":{"kind":"REFUSED","refusal":refusal,"p_fence":{"kind":"none"},"fence_generation":0,"resolve_generation":1}}}),
            serde_json::json!({"redeem":{"result":{"kind":"REFUSED","refusal":refusal}}}),
            serde_json::json!({"release":{"result":{"kind":"REFUSED","refusal":refusal}}}),
            serde_json::json!({"cancel":{"result":{"kind":"REFUSED","refusal":refusal}}}),
            serde_json::json!({"begin":{"result":{"kind":"REFUSED","refusal":refusal}}}),
            serde_json::json!({"put":{"result":{"kind":"REFUSED","refusal":refusal}}}),
            serde_json::json!({"finish":{"result":{"kind":"REFUSED","refusal":refusal}}}),
        ];
        for expected in responses {
            let decoded: LineageResponse = serde_json::from_value(expected.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
        }
        let prepare = serde_json::json!({"prepare":{"result":{
            "attempt_outcome":{"kind":"REFUSED","refusal":refusal,
                "negative":{"kind":"tombstone_row","attempt_id":"attempt","incarnation":1}},
            "p_fence":{"kind":"none"},"fence_generation":0}}});
        let decoded: LineageResponse = serde_json::from_value(prepare.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), prepare);
    }

    #[test]
    fn d5_identity_domains_reject_malformed_wire_values() {
        assert!(serde_json::from_str::<Digest>(r#""abcd""#).is_err());
        assert!(
            serde_json::from_str::<ReceiptId>(r#""0F5C2D7E-1234-4ABC-8DEF-0123456789AB""#).is_err()
        );
        assert!(serde_json::from_str::<RecognitionToken>(r#""aaisem2ekvthpcezvk5b""#).is_err());
        assert!(serde_json::from_str::<AttemptId>(r#""""#).is_err());
        assert!(serde_json::from_value::<Role>(
            serde_json::json!({"kind":"other","wire_role":"vendor","extra":1})
        )
        .is_err());
        assert!(serde_json::from_value::<BlockKind>(
            serde_json::json!({"kind":"other","wire_kind":""})
        )
        .is_err());
        assert!(SessionKey::new("opaque-not-a-uuid").is_ok());
    }

    #[test]
    fn d5_resolve_options_omit_none_and_reject_present_null() {
        let omitted = serde_json::json!({"op":"resolve","P":"p","agent":"a","incarnation":1});
        let decoded: LineageRequest = serde_json::from_value(omitted.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), omitted);
        for field in ["attempt_id", "F", "admission_ticket"] {
            let mut malformed = omitted.clone();
            malformed
                .as_object_mut()
                .unwrap()
                .insert(field.to_owned(), Value::Null);
            assert!(
                serde_json::from_value::<LineageRequest>(malformed).is_err(),
                "{field} accepted null"
            );
        }
    }

    #[test]
    fn d5_typed_dto_options_accept_omission_and_emit_null() {
        let omitted = serde_json::json!({"op":"redeem","P":"p","agent":"a","incarnation":1,
            "observation":{"scan_source":{"kind":"no_candidate_block"},"observed_markers":[],"may_have_replied":false}});
        let decoded: LineageRequest = serde_json::from_value(omitted).unwrap();
        let encoded = serde_json::to_value(decoded).unwrap();
        let observation = &encoded["observation"];
        for field in [
            "scanned_identity",
            "scanned_bytes_sha256",
            "scanned_role",
            "scanned_kind",
            "native_user_index",
            "ack",
        ] {
            assert_eq!(observation[field], Value::Null, "{field}");
        }
        assert_eq!(encoded["candidate"], Value::Null);
    }

    #[test]
    fn d5_literal_versions_ratios_timestamps_and_ordered_sets_are_closed() {
        assert!(serde_json::from_str::<AppliedStateSnapshot>(
            r#"{"schema_version":2,"canonical_payload":""}"#
        )
        .is_err());
        assert!(serde_json::to_value(AppliedStateSnapshot {
            schema_version: 2,
            canonical_payload: vec![]
        })
        .is_err());
        assert!(serde_json::from_str::<Ratio>(r#"{"numerator":1,"denominator":0}"#).is_err());
        assert!(serde_json::from_str::<Ratio>(r#"{"numerator":2,"denominator":4}"#).is_err());
        assert!(serde_json::to_value(Ratio {
            numerator: 2,
            denominator: 4
        })
        .is_err());
        assert_eq!(
            serde_json::from_str::<Ratio>(r#"{"numerator":3,"denominator":4}"#).unwrap(),
            Ratio {
                numerator: 3,
                denominator: 4
            }
        );
        assert!(serde_json::from_str::<OverflowProbe>(
            r#"{"attempts":1,"next_probe_at":"2026-09-14T12:00:00.000+03:00"}"#
        )
        .is_err());
        assert!(serde_json::from_str::<OverflowProbe>(
            r#"{"attempts":1,"next_probe_at":"2026-02-30T12:00:00.000Z"}"#
        )
        .is_err());
        assert!(serde_json::from_str::<OverflowProbe>(
            r#"{"attempts":1,"next_probe_at":"2026-09-14T12:00:00.123Z"}"#
        )
        .is_ok());

        let base = serde_json::json!({"receipt_id":"0f5c2d7e-1234-4abc-8def-0123456789ab","incarnation":1,
            "aliases":["a","a"],"retries":[],"revocation_id":"rev"});
        assert!(serde_json::from_value::<NeverSendProof>(base.clone()).is_err());
        let mut out_of_order = base.clone();
        out_of_order["aliases"] = serde_json::json!(["aa", "z"]);
        assert!(serde_json::from_value::<NeverSendProof>(out_of_order).is_err());
        let mut duplicate_retries = base;
        duplicate_retries["aliases"] = serde_json::json!(["a"]);
        duplicate_retries["retries"] = serde_json::json!(["retry", "retry"]);
        assert!(serde_json::from_value::<NeverSendProof>(duplicate_retries).is_err());

        #[derive(Deserialize)]
        struct AliasSet {
            #[serde(deserialize_with = "deserialize_receipt_aliases")]
            aliases: Vec<ReceiptAlias>,
        }
        let ticket =
            serde_json::json!({"resolve_generation":1,"P":"p","agent":"a","incarnation":1});
        let duplicate = serde_json::json!({"aliases":[{"attempt_id":"a","ticket":ticket},{"attempt_id":"a","ticket":ticket}]});
        assert!(serde_json::from_value::<AliasSet>(duplicate).is_err());
        let canonical = serde_json::json!({"aliases":[{"attempt_id":"z","ticket":ticket},{"attempt_id":"aa","ticket":ticket}]});
        assert_eq!(
            serde_json::from_value::<AliasSet>(canonical)
                .unwrap()
                .aliases
                .len(),
            2
        );
    }

    #[test]
    fn d5_r17_identity_leaves_reject_empty_values() {
        assert!(serde_json::from_str::<UnitLocatorV1>(r#"{"mid":"","index":0}"#).is_err());
        let custody = serde_json::json!({"kind":"discharged","by":{"kind":"custody_transfer",
            "transferee_receipt_id":"66666666-7777-4888-8999-aaaaaaaaaaaa","edge_id":"edge",
            "origin":{"receipt_id":"33333333-4444-4555-8666-777777777777","predecessor_key":"p",
                "lineage_id":"lineage","manifest_digest":"1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f"}}});
        let mut empty_edge = custody.clone();
        empty_edge["by"]["edge_id"] = Value::String(String::new());
        assert!(serde_json::from_value::<CoverageProofV1>(empty_edge).is_err());
        let mut empty_lineage = custody;
        empty_lineage["by"]["origin"]["lineage_id"] = Value::String(String::new());
        assert!(serde_json::from_value::<CoverageProofV1>(empty_lineage).is_err());

        let fixture: Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/d9eb98de/coverage-proof-vectors-v1.json"
        ))
        .unwrap();
        let mut carry = fixture["vectors"][2]["d5_carry"].clone();
        for unit in carry["projection_digest"]["units"].as_array_mut().unwrap() {
            unit.as_object_mut().unwrap().remove("source_text");
        }
        carry["archive_id"] = Value::String(String::new());
        assert!(serde_json::from_value::<CarryProjectionV1>(carry).is_err());
    }

    #[test]
    fn d5_command_target_leaves_match_pinned_r20_specimens() {
        let bytes = include_bytes!(
            "../../../docs/contracts/d5-preservation/83a9e6076/command-target-leaves-v1.json"
        );
        assert_eq!(
            hex(&Sha256::digest(bytes)),
            "d1ac664ca317b600597fc044335d2447b0ac23df117b4246cd2b6abb4a3bfd8c"
        );
        let fixture: Value = serde_json::from_slice(bytes).unwrap();
        for specimen in fixture["provenance_variants"].as_array().unwrap() {
            let decoded: CommandProvenance = serde_json::from_value(specimen.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), *specimen);
        }
        for specimen in fixture["protection_specimens"].as_array().unwrap() {
            let decoded: DurableProtectionState = serde_json::from_value(specimen.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), *specimen);
        }
        assert!(
            serde_json::from_value::<CommandProvenance>(serde_json::json!({"kind":"future"}))
                .is_err()
        );
        assert!(serde_json::from_value::<ProtectionWindow>(
            serde_json::json!({"kind":"none","extra":1})
        )
        .is_err());
    }

    #[test]
    fn d5_coverage_types_match_r17_4_algebra() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/d9eb98de/coverage-proof-vectors-v1.json"
        ))
        .unwrap();
        let vectors = fixture["vectors"].as_array().unwrap();
        let expected = [
            ("V01", false),
            ("V02", false),
            ("V03", true),
            ("V04", true),
            ("V05", true),
            ("V06", true),
            ("V07", true),
            ("V08", true),
            ("V09", true),
            ("V10", true),
            ("V11", true),
            ("V12", true),
            ("V13", true),
            ("V14", true),
            ("V15", true),
            ("V16", true),
            ("V17", true),
            ("V18", true),
            ("V19", true),
            ("V20", true),
            ("V21", true),
            ("V22", true),
            ("V23", true),
            ("V24", true),
            ("V25", true),
            ("V26", true),
            ("V27", true),
            ("V28", true),
            ("V29", true),
            ("V30", true),
            ("V31", true),
            ("V32", true),
            ("V33", true),
            ("V34", true),
            ("V35", true),
            ("V36", true),
            ("V37", true),
            ("V38", true),
            ("V39", true),
            ("V40", true),
            ("V41", true),
            ("V42", true),
            ("V43", true),
            ("V44", true),
            ("V45", true),
            ("V46", true),
            ("V47", true),
            ("V48", true),
            ("V49", true),
            ("V50", true),
            ("V51", true),
            ("V52", true),
            ("V53", true),
            ("V54", true),
            ("V55", true),
            ("V56", true),
            ("V57", true),
            ("V58", true),
        ];
        assert_eq!(vectors.len(), expected.len());

        for (vector, (expected_id, expected_ok)) in vectors.iter().zip(expected) {
            assert_eq!(vector["id"], expected_id);
            let carry = vector
                .get("d5_carry")
                .expect("every selected vector carries the field");
            let mut wire = carry.clone();
            if let Some(units) = wire["projection_digest"]["units"].as_array_mut() {
                for unit in units {
                    unit.as_object_mut().unwrap().remove("source_text");
                }
            }
            let decoded = serde_json::from_value::<CarryProjectionV1>(wire.clone());
            assert_eq!(
                decoded.is_ok(),
                expected_ok,
                "unexpected disposition for {expected_id}: {decoded:?}"
            );
            if let Ok(decoded) = decoded {
                assert_eq!(
                    serde_json::to_value(decoded).unwrap(),
                    wire,
                    "wire changed for {expected_id}"
                );
            }
        }

        let raw_unit = &vectors[0]["d5_carry"]["projection_digest"]["units"][0];
        assert!(serde_json::from_value::<UnitRecordV1>(raw_unit.clone()).is_err());
        assert!(serde_json::from_str::<CoverageProofV1>(
            r#"{"kind":"future_coverage","covered":[]}"#
        )
        .is_err());
        assert!(serde_json::from_str::<CoverageProofV1>(
            r#"{"kind":"discharged","by":{"kind":"future","units":[]}}"#
        )
        .is_err());
    }

    #[test]
    fn d5_unit_projection_sentinel_is_unchanged() {
        assert_eq!(
            unit_projection_digest("u1", 7, b"red"),
            "3dc9079367264990f8614660b3f0a1f5ab3b133c4ed3e841bff793f38a84f90a"
        );
    }

    #[derive(Deserialize)]
    struct AggregateFixture {
        vectors: Vec<AggregateVector>,
    }

    #[derive(Deserialize)]
    struct AggregateVector {
        row_version: u64,
        units: Vec<AggregateFixtureUnit>,
        preimage_hex: String,
        sha256: String,
    }

    #[derive(Deserialize)]
    struct AggregateFixtureUnit {
        unit: String,
        kind: Value,
        coverage: UnitCoverageV1,
        bytes_utf8: String,
    }

    #[test]
    fn d5_aggregate_projection_preimages_match_all_independent_vectors() {
        let fixture: AggregateFixture = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/049fb1c22/aggregate-preimages-v1.json"
        ))
        .unwrap();
        assert_eq!(fixture.vectors.len(), 6);
        for vector in fixture.vectors {
            let kinds = vector
                .units
                .iter()
                .map(|unit| match &unit.kind {
                    Value::String(value) if value == "reduction" => UnitKindV1::Reduction,
                    Value::Object(value) => UnitKindV1::Compartment {
                        compartment_sequence: value["compartment"]["compartment_sequence"]
                            .as_u64()
                            .unwrap(),
                    },
                    other => panic!("unknown independent fixture kind: {other}"),
                })
                .collect::<Vec<_>>();
            let inputs = vector
                .units
                .iter()
                .zip(&kinds)
                .map(|(unit, kind)| AggregateUnit {
                    unit: &unit.unit,
                    kind,
                    coverage: &unit.coverage,
                    bytes: unit.bytes_utf8.as_bytes(),
                })
                .collect::<Vec<_>>();
            let preimage = aggregate_projection_preimage(vector.row_version, &inputs);
            assert_eq!(hex(&preimage), vector.preimage_hex);
            assert!(!preimage.windows(11).any(|bytes| bytes == b"compartment"));
            assert!(!preimage.windows(9).any(|bytes| bytes == b"reduction"));
            assert_eq!(
                aggregate_projection_digest(vector.row_version, &inputs),
                vector.sha256
            );
            assert_eq!(
                &domain_preimage("mc.d5.projection.v1", 1, &preimage)[..27],
                b"\0\0\0\x13mc.d5.projection.v1\0\0\0\x01"
            );
        }
    }
}

#[cfg(test)]
mod timestamp_digit_tests {
    use super::SuccessorReliefState;

    #[test]
    fn timestamp_numeric_fields_require_decimal_digits() {
        let valid = serde_json::json!({"kind":"published","compartment_seq":1,"published_at":"2026-09-14T01:00:00.000Z"});
        assert!(serde_json::from_value::<SuccessorReliefState>(valid).is_ok());
        for timestamp in [
            "+026-09-14T00:00:00.000Z",
            "2026-+9-14T00:00:00.000Z",
            "2026-09-14T+1:00:00.000Z",
        ] {
            let value = serde_json::json!({"kind":"published","compartment_seq":1,"published_at":timestamp});
            assert!(serde_json::from_value::<SuccessorReliefState>(value).is_err());
            let value = SuccessorReliefState::Published {
                compartment_seq: 1,
                published_at: timestamp.to_owned(),
            };
            assert!(serde_json::to_value(value).is_err());
        }
    }

    #[test]
    fn canonical_timestamp_matches_independent_r23_literal_matrix() {
        for timestamp in [
            "2026-09-14T03:07:11.000Z",
            "2026-09-14T03:07:11.999Z",
            "0000-01-01T00:00:00.000Z",
            "9999-12-31T23:59:59.999Z",
        ] {
            let value = serde_json::json!({"kind":"published","compartment_seq":1,"published_at":timestamp});
            assert!(
                serde_json::from_value::<SuccessorReliefState>(value).is_ok(),
                "refused {timestamp}"
            );
            let value = SuccessorReliefState::Published {
                compartment_seq: 1,
                published_at: timestamp.to_owned(),
            };
            assert!(
                serde_json::to_value(value).is_ok(),
                "failed to emit {timestamp}"
            );
        }
        for timestamp in [
            "2026-09-14T03:07:11Z",
            "2026-09-14T03:07:11.1Z",
            "2026-09-14T03:07:11.123456Z",
            "2026-09-14T03:07:11.1234567890Z",
            "2026-09-14T03:07:11.000+00:00",
            "2026-09-14t03:07:11.000z",
            "2026-09-14T03:07:11.000",
            "2026-12-31T23:59:60.000Z",
            "+026-09-14T03:07:11.000Z",
            "02026-09-14T03:07:11.000Z",
            "2026-02-30T00:00:00.000Z",
        ] {
            let value = serde_json::json!({"kind":"published","compartment_seq":1,"published_at":timestamp});
            assert!(
                serde_json::from_value::<SuccessorReliefState>(value).is_err(),
                "accepted {timestamp}"
            );
            let value = SuccessorReliefState::Published {
                compartment_seq: 1,
                published_at: timestamp.to_owned(),
            };
            assert!(serde_json::to_value(value).is_err(), "emitted {timestamp}");
        }
    }
}

#[cfg(test)]
mod scope_bootstrap_tests {
    use super::*;

    #[test]
    fn scope_open_matches_all_independently_authored_wire_payloads() {
        let fixtures: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/9959204b6/scope-open-wire-v1.json"
        ))
        .unwrap();
        let exact = fixtures["exact"].as_array().unwrap();
        let refusals = fixtures["refusals"].as_array().unwrap();
        assert_eq!(exact.len(), 4);
        assert_eq!(refusals.len(), 18);
        for item in exact {
            let wire = item["wire"].as_str().unwrap();
            let encoded = if item["kind"] == "request" {
                serde_json::to_string(&serde_json::from_str::<LineageRequest>(wire).unwrap())
                    .unwrap()
            } else {
                serde_json::to_string(&serde_json::from_str::<LineageResponse>(wire).unwrap())
                    .unwrap()
            };
            assert_eq!(encoded, wire, "{}", item["id"]);
        }
        for item in refusals {
            assert!(
                serde_json::from_str::<LineageRequest>(item["request"].as_str().unwrap()).is_err(),
                "{}",
                item["id"]
            );
            let wire = item["response"].as_str().unwrap();
            let response = serde_json::from_str::<LineageResponse>(wire).unwrap();
            assert_eq!(
                serde_json::to_string(&response).unwrap(),
                wire,
                "{}",
                item["id"]
            );
        }
    }

    #[test]
    fn scope_wire_view_preserves_original_payload_bytes() {
        let original = include_bytes!(
            "../../../docs/contracts/d5-preservation/9959204b6/scope-open-vectors-v1.json"
        );
        let view: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/9959204b6/scope-open-wire-v1.json"
        ))
        .unwrap();
        assert_eq!(
            view["source_sha256"].as_str().unwrap(),
            format!("{:x}", Sha256::digest(original))
        );
        let source: serde_json::Value = serde_json::from_slice(original).unwrap();
        assert_eq!(
            source["exact_encodings"].as_array().unwrap().len(),
            view["exact"].as_array().unwrap().len()
        );
        assert_eq!(
            source["refusal_vectors"].as_array().unwrap().len(),
            view["refusals"].as_array().unwrap().len()
        );
        for (source, view) in source["exact_encodings"]
            .as_array()
            .unwrap()
            .iter()
            .zip(view["exact"].as_array().unwrap())
        {
            assert_eq!(source["id"], view["id"]);
            let bytes: WireBytes = serde_json::from_value(source["bytes_base64"].clone()).unwrap();
            assert_eq!(bytes.0, view["wire"].as_str().unwrap().as_bytes());
        }
        for (source, view) in source["refusal_vectors"]
            .as_array()
            .unwrap()
            .iter()
            .zip(view["refusals"].as_array().unwrap())
        {
            assert_eq!(source["id"], view["id"]);
            for (encoded, decoded) in [
                ("request_bytes_base64", "request"),
                ("expected_bytes_base64", "response"),
            ] {
                let bytes: WireBytes = serde_json::from_value(source[encoded].clone()).unwrap();
                assert_eq!(bytes.0, view[decoded].as_str().unwrap().as_bytes());
            }
        }
    }

    #[test]
    fn scope_open_request_and_opened_results_match_owner_literals() {
        let request = br#"{"op":"scope.open","P":"session-fresh-0001","agent":"agent-main"}"#;
        let decoded: LineageRequest = serde_json::from_slice(request).unwrap();
        assert!(
            matches!(&decoded, LineageRequest::ScopeOpen { request } if request.predecessor_key.as_str() == "session-fresh-0001")
        );
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), request);
        for literal in [
            r#"{"scope.open":{"result":{"kind":"OPENED","incarnation":1,"lineage_id":"30000000-0000-4000-8000-000000000001","resolve_generation":0,"created":true}}}"#,
            r#"{"scope.open":{"result":{"kind":"OPENED","incarnation":1,"lineage_id":"30000000-0000-4000-8000-000000000001","resolve_generation":0,"created":false}}}"#,
        ] {
            let response: LineageResponse = serde_json::from_str(literal).unwrap();
            assert_eq!(serde_json::to_string(&response).unwrap(), literal);
        }
    }

    #[test]
    fn scope_open_does_not_accept_caller_supplied_authority_or_unknown_fields() {
        for extra in [
            "incarnation",
            "lineage_id",
            "resolve_generation",
            "created",
            "args",
        ] {
            let mut value = serde_json::json!({"op":"scope.open","P":"session-fresh-0001","agent":"agent-main"});
            value[extra] = serde_json::json!(1);
            assert!(
                serde_json::from_value::<LineageRequest>(value).is_err(),
                "accepted {extra}"
            );
        }
        for field in ["P", "agent"] {
            for invalid in [
                serde_json::Value::Null,
                serde_json::json!(""),
                serde_json::json!(false),
                serde_json::json!(1),
                serde_json::json!([]),
                serde_json::json!({}),
            ] {
                let mut value = serde_json::json!({"op":"scope.open","P":"session-fresh-0001","agent":"agent-main"});
                value[field] = invalid;
                assert!(serde_json::from_value::<LineageRequest>(value).is_err());
            }
            let mut value = serde_json::json!({"op":"scope.open","P":"session-fresh-0001","agent":"agent-main"});
            value.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<LineageRequest>(value).is_err());
        }
    }

    #[test]
    fn scope_refusal_retains_shared_dto_null_and_rejects_other_reasons() {
        let literal = r#"{"scope.open":{"result":{"kind":"REFUSED","refusal":{"reason":"invalid_arguments","receipt_id":null,"details":{"kind":"field","field":"P","reason":"required field is missing"}}}}}"#;
        let mut response: LineageResponse = serde_json::from_str(literal).unwrap();
        assert_eq!(serde_json::to_string(&response).unwrap(), literal);
        let LineageResponse::ScopeOpen {
            result: ScopeResult::Refused { refusal },
        } = &mut response
        else {
            panic!("wrong result");
        };
        refusal.reason = RefusalReason::StaleIncarnation;
        assert!(serde_json::to_string(&response).is_err());
        let wrong = literal.replace("invalid_arguments", "stale_incarnation");
        assert!(serde_json::from_str::<LineageResponse>(&wrong).is_err());
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityBeginRequest {
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
    pub total_bytes: ByteCount,
    pub total_chunks: u64,
    pub digest: Digest,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_option"
    )]
    pub expected_open: Option<UploadId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityCheckRequest {
    #[serde(rename = "P")]
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
    pub body: CapacityBody,
    pub model: ModelId,
    pub geometry: GeometryV1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CapacityBody {
    Inline {
        #[serde(
            serialize_with = "base64_bytes::serialize",
            deserialize_with = "base64_bytes::deserialize_bytes"
        )]
        bytes: Bytes,
    },
    Upload {
        #[serde(rename = "ref")]
        upload_ref: UploadRef,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityEstimatorIdentity {
    pub identity: String,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityEstimateV1 {
    #[serde(
        deserialize_with = "deserialize_version_one",
        serialize_with = "serialize_version_one"
    )]
    pub schema_version: u64,
    pub body_sha256: Digest,
    pub body_bytes: ByteCount,
    pub model: ModelId,
    pub geometry_wire: GeometryV1,
    pub reserve_accounting: ReserveAccounting,
    pub estimator: CapacityEstimatorIdentity,
    #[serde(rename = "X")]
    pub x: TokenCount,
    #[serde(rename = "R")]
    pub reserve: Known<ReserveRecord>,
    pub soft_bounded: TokenCount,
    pub fit: CapacityFit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CapacityFit {
    Fits,
    Overflow { hard_required: TokenCount },
    Unknown { reason: CapacityUnknownReason },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapacityUnknownReason {
    ReserveUnknown,
    EstimatorUnavailable,
    GeometryMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum CapacityResult {
    #[serde(rename = "CHECKED")]
    Checked { estimate: CapacityEstimateV1 },
    #[serde(rename = "REFUSED")]
    Refused {
        #[serde(
            deserialize_with = "deserialize_capacity_refusal",
            serialize_with = "serialize_capacity_refusal"
        )]
        refusal: Refusal,
    },
}

fn deserialize_capacity_refusal<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Refusal, D::Error> {
    let refusal = Refusal::deserialize(deserializer)?;
    if !matches!(
        refusal.reason,
        RefusalReason::InvalidArguments | RefusalReason::ByteCap
    ) {
        return Err(de::Error::custom(
            "capacity.check refusal must be invalid_arguments or byte_cap",
        ));
    }
    Ok(refusal)
}

fn serialize_capacity_refusal<S: Serializer>(
    refusal: &Refusal,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    if !matches!(
        refusal.reason,
        RefusalReason::InvalidArguments | RefusalReason::ByteCap
    ) {
        return Err(serde::ser::Error::custom(
            "capacity.check refusal must be invalid_arguments or byte_cap",
        ));
    }
    refusal.serialize(serializer)
}

#[cfg(test)]
mod capacity_wire_tests {
    use super::*;
    use serde_json::{json, Value};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/55f7a8771/capacity-estimate-vectors-v1.json"
        ))
        .unwrap()
    }

    fn visit_wire(value: &Value, visit: &mut impl FnMut(Value, Vec<u8>)) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    if key.ends_with("_bytes_base64") && value.is_string() {
                        let bytes: WireBytes = serde_json::from_value(value.clone()).unwrap();
                        if let Ok(wire) = serde_json::from_slice::<Value>(&bytes.0) {
                            visit(wire, bytes.0);
                        }
                    } else {
                        visit_wire(value, visit);
                    }
                }
            }
            Value::Array(values) => {
                for value in values {
                    visit_wire(value, visit);
                }
            }
            _ => {}
        }
    }

    #[test]
    fn capacity_independent_four_operation_envelopes_roundtrip() {
        let mut counts = std::collections::BTreeMap::<String, usize>::new();
        visit_wire(&fixture(), &mut |wire, original| {
            if let Some(op) = wire["op"].as_str() {
                if [
                    "capacity.begin",
                    "capacity.put",
                    "capacity.finish",
                    "capacity.check",
                ]
                .contains(&op)
                {
                    if op == "capacity.check" && wire["model"] == "" {
                        // The invalid-model specimen is rejected by the shared ModelId
                        // constructor, before a typed request can reach the client.
                        assert!(serde_json::from_value::<LineageRequest>(wire).is_err());
                        *counts.entry("invalid-model".to_owned()).or_default() += 1;
                        return;
                    }
                    let decoded: LineageRequest = serde_json::from_value(wire.clone()).unwrap();
                    assert_eq!(
                        serde_json::to_vec(&decoded).unwrap(),
                        original,
                        "exact bytes for {op}"
                    );
                    assert_eq!(serde_json::to_value(decoded).unwrap(), wire, "{op}");
                    *counts.entry(format!("request:{op}")).or_default() += 1;
                }
            } else if let Some(op) = wire.as_object().and_then(|fields| fields.keys().next()) {
                if [
                    "capacity.begin",
                    "capacity.put",
                    "capacity.finish",
                    "capacity.check",
                ]
                .contains(&op.as_str())
                {
                    let decoded: LineageResponse = serde_json::from_value(wire.clone()).unwrap();
                    assert_eq!(
                        serde_json::to_vec(&decoded).unwrap(),
                        original,
                        "exact bytes for {op}"
                    );
                    assert_eq!(serde_json::to_value(decoded).unwrap(), wire, "{op}");
                    *counts.entry(format!("response:{op}")).or_default() += 1;
                }
            }
        });
        for op in [
            "capacity.begin",
            "capacity.put",
            "capacity.finish",
            "capacity.check",
        ] {
            for direction in ["request", "response"] {
                assert!(
                    counts[&format!("{direction}:{op}")] > 0,
                    "no independent {direction} for {op}"
                );
            }
        }
    }

    fn begin_request_wire() -> Value {
        let fixture = fixture();
        let encoded = &fixture["capacity_begin_vectors"][0]["request_bytes_base64"];
        let bytes: WireBytes = serde_json::from_value(encoded.clone()).unwrap();
        serde_json::from_slice(&bytes.0).unwrap()
    }

    #[test]
    fn capacity_begin_none_is_omitted() {
        let wire = begin_request_wire();
        assert!(wire.get("expected_open").is_none());
        let decoded: LineageRequest = serde_json::from_value(wire.clone()).unwrap();
        let LineageRequest::CapacityBegin { request } = &decoded else {
            panic!("wrong operation");
        };
        assert_eq!(request.expected_open, None);
        assert_eq!(serde_json::to_value(decoded).unwrap(), wire);
    }

    #[test]
    fn capacity_begin_present_null_is_rejected() {
        let mut wire = begin_request_wire();
        wire["expected_open"] = Value::Null;
        assert!(serde_json::from_value::<LineageRequest>(wire.clone()).is_err());
        wire.as_object_mut().unwrap().remove("op");
        assert!(serde_json::from_value::<CapacityBeginRequest>(wire).is_err());
    }

    #[test]
    fn capacity_upload_results_reuse_full_shared_refusals() {
        let digest = "ab".repeat(32);
        for wire in [
            json!({"capacity.put":{"result":{"kind":"STORED","seq":1,"chunk_digest":digest}}}),
            json!({"capacity.finish":{"result":{"kind":"FINISHED","upload":{"upload_id":"u","digest":digest,"total_bytes":4}}}}),
        ] {
            assert_eq!(
                serde_json::to_value(
                    serde_json::from_value::<LineageResponse>(wire.clone()).unwrap()
                )
                .unwrap(),
                wire
            );
        }
        let reasons = [
            "invalid_arguments",
            "ticket_invalid",
            "stale_incarnation",
            "budget_unknown",
            "budget_model_mismatch",
            "budget_evidence_mismatch",
            "token_cap",
            "byte_cap",
            "p_already_sealed",
            "seal_material_mismatch",
            "resolved_absent",
            "seal_after_tombstone",
            "seal_after_resolve",
            "attempt_quota",
            "sealed_unredeemed",
            "lineage_corrupt",
            "successor_overflow",
            "already_redeemed",
            "invalid_terminal_state",
            "upload_declaration_conflict",
            "upload_conflict",
            "chunk_conflict",
            "upload_digest_mismatch",
            "upload_incomplete",
            "upload_quota",
            "d5_receipt_required",
            "d5_downgrade_refused",
        ];
        for op in ["capacity.begin", "capacity.put", "capacity.finish"] {
            for reason in reasons {
                let wire = json!({op:{"result":{"kind":"REFUSED","refusal":{"reason":reason,"receipt_id":null,"details":{"kind":"none"}}}}});
                assert_eq!(
                    serde_json::to_value(
                        serde_json::from_value::<LineageResponse>(wire.clone()).unwrap()
                    )
                    .unwrap(),
                    wire
                );
            }
        }
        for reason in ["invalid_arguments", "byte_cap"] {
            let wire = json!({"capacity.check":{"result":{"kind":"REFUSED","refusal":{"reason":reason,"receipt_id":null,"details":{"kind":"none"}}}}});
            assert_eq!(
                serde_json::to_value(
                    serde_json::from_value::<LineageResponse>(wire.clone()).unwrap()
                )
                .unwrap(),
                wire
            );
        }
    }

    #[test]
    fn capacity_shared_refusals_and_contextual_nulls_are_preserved() {
        let refusal = json!({"reason":"upload_conflict","receipt_id":null,"details":{"kind":"live","upload_id":"live-upload","digest":"ab".repeat(32)}});
        assert_eq!(
            serde_json::to_value(serde_json::from_value::<Refusal>(refusal.clone()).unwrap())
                .unwrap(),
            refusal
        );
        for op in ["capacity.begin", "capacity.put", "capacity.finish"] {
            let response = json!({op:{"result":{"kind":"REFUSED","refusal":refusal}}});
            assert_eq!(
                serde_json::to_value(
                    serde_json::from_value::<LineageResponse>(response.clone()).unwrap()
                )
                .unwrap(),
                response
            );
        }
        let mut details = json!({"kind":"upload"});
        let parsed: RefusalDetails = serde_json::from_value(details.clone()).unwrap();
        for field in ["upload_id", "seq", "declared_digest", "actual_digest"] {
            details[field] = Value::Null;
        }
        assert_eq!(serde_json::to_value(parsed).unwrap(), details);
        let invalid_check =
            json!({"capacity.check":{"result":{"kind":"REFUSED","refusal":refusal}}});
        assert!(serde_json::from_value::<LineageResponse>(invalid_check).is_err());
        let invalid_check = CapacityResult::Refused {
            refusal: serde_json::from_value(refusal).unwrap(),
        };
        assert!(serde_json::to_value(invalid_check).is_err());
    }

    #[test]
    fn capacity_closed_types_reject_unpinned_fields_literals_and_versions() {
        let mut checked = None;
        visit_wire(&fixture(), &mut |wire, _| {
            if wire["capacity.check"]["result"]["kind"] == "CHECKED" && checked.is_none() {
                checked = Some(wire);
            }
        });
        let checked = checked.unwrap();
        let mut unknown = checked.clone();
        unknown["capacity.check"]["result"]["estimate"]["unexpected"] = json!(true);
        assert!(serde_json::from_value::<LineageResponse>(unknown).is_err());
        let mut version = checked.clone();
        version["capacity.check"]["result"]["estimate"]["schema_version"] = json!(2);
        assert!(serde_json::from_value::<LineageResponse>(version).is_err());
        let mut fit = checked;
        fit["capacity.check"]["result"]["estimate"]["fit"] =
            json!({"kind":"unknown","reason":"guessed"});
        assert!(serde_json::from_value::<LineageResponse>(fit).is_err());
        for wire in [
            json!({"op":"capacity.put","upload_id":"u","seq":0,"bytes":"YQ"}),
            json!({"op":"capacity.put","upload_id":"u","seq":0,"bytes":"YQ==","extra":true}),
            json!({"op":"capacity.finish","upload_id":"u","digest":"bad"}),
        ] {
            assert!(serde_json::from_value::<LineageRequest>(wire).is_err());
        }
    }
}

/// Encoding or fingerprinting failed because the stored digest does not match
/// the bytes, or their length cannot be represented by CE1's u64 length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnownBytesError {
    DigestMismatch,
    LengthOverflow,
}

impl std::fmt::Display for KnownBytesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::DigestMismatch => "KnownBytes content digest does not match its bytes",
            Self::LengthOverflow => "KnownBytes length exceeds the CE1 range",
        })
    }
}
impl std::error::Error for KnownBytesError {}

impl KnownBytes {
    /// Own captured bytes and compute their plain content digest. The outer
    /// domain-separated fingerprint is not stored in the `sha256` field.
    pub fn present(bytes: Vec<u8>) -> Self {
        let sha256 = Digest::from_hash(&Sha256::digest(&bytes));
        Self::Present { bytes, sha256 }
    }

    fn emit_ce1_checked(&self, mut write: impl FnMut(&[u8])) -> Result<(), KnownBytesError> {
        match self {
            Self::Present { bytes, sha256 } => {
                let digest = Sha256::digest(bytes);
                if *sha256 != Digest::from_hash(&digest) {
                    return Err(KnownBytesError::DigestMismatch);
                }
                let len =
                    u64::try_from(bytes.len()).map_err(|_| KnownBytesError::LengthOverflow)?;
                write(&0_u32.to_be_bytes());
                write(&len.to_be_bytes());
                write(bytes);
                write(&digest);
            }
            Self::Unknown { reason } => {
                let len =
                    u64::try_from(reason.len()).map_err(|_| KnownBytesError::LengthOverflow)?;
                write(&1_u32.to_be_bytes());
                write(&len.to_be_bytes());
                write(reason.as_bytes());
            }
        }
        Ok(())
    }

    pub fn encode_ce1_checked(&self) -> Result<Vec<u8>, KnownBytesError> {
        let mut bytes = Vec::new();
        self.emit_ce1_checked(|part| bytes.extend_from_slice(part))?;
        Ok(bytes)
    }

    /// Hash the complete union without building a second copy of its payload.
    pub fn fingerprint_checked(&self) -> Result<Digest, KnownBytesError> {
        let tag = b"mc.d5.known-bytes.v1";
        let mut hash = Sha256::new();
        hash.update((tag.len() as u32).to_be_bytes());
        hash.update(tag);
        hash.update(1_u32.to_be_bytes());
        self.emit_ce1_checked(|part| hash.update(part))?;
        Ok(Digest::from_hash(&hash.finalize()))
    }
}

#[cfg(test)]
mod known_bytes_tests {
    use super::*;

    #[test]
    fn known_bytes_pinned_preimages_and_fingerprints() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/c40fa48f4/known-bytes-vectors.json"
        ))
        .unwrap();
        assert_eq!(vectors.as_array().unwrap().len(), 3);
        for vector in vectors.as_array().unwrap() {
            let value = match vector["case"].as_str().unwrap() {
                "system" => KnownBytes::present(b"system".to_vec()),
                "empty" => KnownBytes::present(Vec::new()),
                "unknown" => KnownBytes::Unknown {
                    reason: "not_captured".to_owned(),
                },
                _ => unreachable!(),
            };
            let ce1 = value.encode_ce1_checked().unwrap();
            let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
            assert_eq!(hex(&ce1), vector["ce1_hex"].as_str().unwrap());
            assert_eq!(
                hex(&domain_preimage("mc.d5.known-bytes.v1", 1, &ce1)),
                vector["preimage_hex"].as_str().unwrap()
            );
            assert_eq!(
                value.fingerprint_checked().unwrap().as_str(),
                vector["outer_fingerprint"].as_str().unwrap()
            );
            if let KnownBytes::Present { sha256, .. } = value {
                assert_eq!(
                    sha256.as_str(),
                    vector["inner_plain_sha256"].as_str().unwrap()
                );
            }
        }
    }

    #[test]
    fn wrong_inner_digest_cannot_be_encoded_or_fingerprinted() {
        let good = KnownBytes::present(b"system".to_vec());
        let bad = KnownBytes::Present {
            bytes: b"system".to_vec(),
            sha256: good.fingerprint_checked().unwrap(),
        };
        assert_eq!(
            bad.encode_ce1_checked(),
            Err(KnownBytesError::DigestMismatch)
        );
        assert_eq!(
            bad.fingerprint_checked(),
            Err(KnownBytesError::DigestMismatch)
        );
    }

    #[test]
    fn captured_buffer_is_owned_without_reconstruction() {
        let bytes = b" { non-json evidence } \n".to_vec();
        let pointer = bytes.as_ptr();
        let value = KnownBytes::present(bytes);
        let KnownBytes::Present { bytes, .. } = value else {
            unreachable!()
        };
        assert_eq!(bytes.as_ptr(), pointer);
        assert_eq!(bytes, b" { non-json evidence } \n");
    }
}
