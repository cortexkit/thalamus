//! Transport-neutral D5 lineage protocol types.
//!
//! The module crate owns the daemon transport. Core owns the values exchanged at
//! that boundary so preservation policy can be tested without importing the module
//! crate or constructing a pretend successful peer.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest as _, Sha256};
use std::fmt;

pub type Digest = String;
pub type SessionKey = String;
pub type AgentId = String;
pub type AttemptId = String;
pub type ReceiptId = String;
pub type Incarnation = u64;
pub type FenceGeneration = u64;
pub type ResolveGeneration = u64;
pub type RetryIdentity = String;
pub type UnitKey = String;
pub type RowVersion = u64;

/// Material identity sent to every operation that addresses an attempt.
///
/// Declaration order is wire-significant and matches Contract clause 2. The
/// digest authenticates the CE1 tuple; it does not replace the two sibling fields.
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
    pub boot_id: String,
    pub watermark: u64,
    pub sequence_seen: u64,
    pub ownership_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockIdentity {
    pub mid: String,
    pub index: u64,
    pub ordinal: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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
    pub position: u64,
    pub ordinal: u64,
    pub index: u64,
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
    pub index: u64,
    pub kind: BlockKind,
    pub bytes: Vec<u8>,
    pub provenance: ProvenanceTag,
    pub tool_links: Vec<NormalizedToolArc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedMessage {
    pub position: u64,
    pub ordinal: u64,
    pub role: Role,
    pub blocks: Vec<NormalizedBlock>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecognitionIdentity {
    pub receipt_id: ReceiptId,
    pub recognition_token: String,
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

/// Truthful facts observed by the gateway. Delivery evidence is deliberately
/// separate from marker presence because a marker cannot prove bytes were sent.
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
    pub ack: Option<String>,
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
    pub edge_id: String,
    pub predecessor_key: SessionKey,
    pub successor_key: SessionKey,
    pub agent: AgentId,
    #[serde(rename = "F")]
    pub material_fingerprint: MaterialFingerprint,
    pub lineage_id: String,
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
    ChunkConflict,
    UploadDigestMismatch,
    UploadIncomplete,
    UploadQuota,
    D5ReceiptRequired,
    D5DowngradeRefused,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    pub reason: RefusalReason,
    pub receipt_id: Option<ReceiptId>,
    pub details: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PFence {
    None,
    Sealed { receipt_id: ReceiptId },
    Redeemed { successor_key: SessionKey },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedReceipt {
    pub receipt_id: ReceiptId,
    pub predecessor_key: SessionKey,
    pub recognition_token: String,
    pub archive_id: String,
    pub manifest_digest: Digest,
    pub fence_generation: FenceGeneration,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AttemptOutcome {
    Sealed {
        receipt: SealedReceipt,
    },
    Refused {
        refusal: Refusal,
    },
    Redeemed {
        receipt_id: ReceiptId,
        successor_key: SessionKey,
    },
    Released {
        receipt_id: ReceiptId,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareResult {
    pub attempt_outcome: AttemptOutcome,
    pub p_fence: PFence,
    pub fence_generation: FenceGeneration,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResolveResult {
    Resolved {
        attempt_outcome: Option<AttemptOutcome>,
        p_fence: PFence,
        fence_generation: FenceGeneration,
        resolve_generation: ResolveGeneration,
    },
    Refused {
        refusal: Refusal,
        p_fence: PFence,
        fence_generation: FenceGeneration,
        resolve_generation: ResolveGeneration,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RedeemResult {
    Redeemed {
        receipt_id: ReceiptId,
        edge: Box<LineageEdge>,
        existing: bool,
        fence_generation: FenceGeneration,
    },
    Unrecognized {
        receipt_id: ReceiptId,
        cause: UnrecognizedCause,
    },
    Refused {
        refusal: Refusal,
    },
    LineageCorrupt {
        receipt_id: ReceiptId,
    },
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

/// Proof persisted before the peer is asked to release custody.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NeverSendProof {
    pub receipt_id: ReceiptId,
    pub incarnation: Incarnation,
    pub aliases: Vec<AttemptId>,
    pub retries: Vec<RetryIdentity>,
    pub revocation_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CarryProjectionV1 {
    pub schema_version: u64,
    pub receipt_id: ReceiptId,
    pub archive_id: String,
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
    pub mid: String,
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
        edge_id: String,
        origin: TransferOriginV1,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferOriginV1 {
    pub receipt_id: ReceiptId,
    pub predecessor_key: SessionKey,
    pub lineage_id: String,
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
    hex(&Sha256::digest(domain_preimage(tag, 1, payload)))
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

#[derive(Debug, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareRequest {
    pub attempt: AttemptKey,
    pub admission_ticket: AdmissionTicket,
    pub ingress: IngressEvidence,
    /// Exact version-1 SourceSegment JSON. Keeping the captured value raw lets the
    /// adapter choose inline or uploaded transport without another serialization.
    pub source_segment: Box<RawValue>,
    /// Exact version-1 PrepareBudgetEvidence JSON. Core produces this evidence;
    /// the adapter transports it without reinterpreting gateway-owned provenance.
    pub budget: Box<RawValue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveRequest {
    pub predecessor_key: SessionKey,
    pub agent: AgentId,
    pub incarnation: Incarnation,
    pub attempt_id: Option<AttemptId>,
    #[serde(rename = "F")]
    pub material_fingerprint: Option<MaterialFingerprint>,
    pub admission_ticket: Option<AdmissionTicket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeginUploadRequest {
    pub attempt: AttemptKey,
    pub ticket: AdmissionTicket,
    pub total_bytes: u64,
    pub total_chunks: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadHandle {
    pub upload_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutChunkRequest {
    pub upload_id: String,
    pub seq: u64,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutChunkResult {
    pub seq: u64,
    pub chunk_digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinishUploadRequest {
    pub upload_id: String,
    pub digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadRef {
    pub upload_id: String,
    pub digest: Digest,
    pub total_bytes: u64,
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
pub struct ReleaseIntentRequest {
    pub receipt_id: ReceiptId,
    pub release_attempt_id: String,
    pub incarnation: Incarnation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseIntentResult {
    pub release_attempt_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NeverSendRequest {
    pub receipt_id: ReceiptId,
    pub release_attempt_id: String,
    pub incarnation: Incarnation,
    pub never_send_proof: NeverSendProof,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReleaseResult {
    Released {
        receipt_id: ReceiptId,
        already_released: bool,
        fence_generation: FenceGeneration,
    },
    Refused {
        refusal: Refusal,
    },
}

/// Production dependency boundary used by core policy and implemented by the
/// module crate's `mc.lineage` adapter. No successful fallback implementation is
/// provided: absence of an implementation remains a fail-closed runtime state.
#[async_trait]
pub trait D5LineageClient: Send + Sync {
    async fn prepare(&self, request: PrepareRequest) -> Result<PrepareResult, D5ClientError>;
    async fn resolve(&self, request: ResolveRequest) -> Result<ResolveResult, D5ClientError>;
    async fn begin_upload(
        &self,
        request: BeginUploadRequest,
    ) -> Result<UploadHandle, D5ClientError>;
    async fn put_chunk(&self, request: PutChunkRequest) -> Result<PutChunkResult, D5ClientError>;
    async fn finish_upload(&self, request: FinishUploadRequest)
        -> Result<UploadRef, D5ClientError>;
    async fn redeem(&self, request: RedeemRequest) -> Result<RedeemResult, D5ClientError>;
    async fn release_intent(
        &self,
        request: ReleaseIntentRequest,
    ) -> Result<ReleaseIntentResult, D5ClientError>;
    async fn never_send(&self, request: NeverSendRequest) -> Result<ReleaseResult, D5ClientError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    struct RefusingClient;

    #[async_trait]
    impl D5LineageClient for RefusingClient {
        async fn prepare(&self, _: PrepareRequest) -> Result<PrepareResult, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }

        async fn resolve(&self, _: ResolveRequest) -> Result<ResolveResult, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }

        async fn begin_upload(&self, _: BeginUploadRequest) -> Result<UploadHandle, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }

        async fn put_chunk(&self, _: PutChunkRequest) -> Result<PutChunkResult, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }

        async fn finish_upload(&self, _: FinishUploadRequest) -> Result<UploadRef, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }

        async fn redeem(&self, _: RedeemRequest) -> Result<RedeemResult, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }

        async fn release_intent(
            &self,
            _: ReleaseIntentRequest,
        ) -> Result<ReleaseIntentResult, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }

        async fn never_send(&self, _: NeverSendRequest) -> Result<ReleaseResult, D5ClientError> {
            Err(D5ClientError::Unavailable("test refusal".to_owned()))
        }
    }

    #[test]
    fn d5_lineage_client_is_consumer_usable() {
        fn install(_: std::sync::Arc<dyn D5LineageClient>) {}
        install(std::sync::Arc::new(RefusingClient));
    }

    #[test]
    fn d5_coverage_types_match_r17_4_algebra() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/d9eb98de/coverage-proof-vectors-v1.json"
        ))
        .unwrap();
        let vectors = fixture["vectors"].as_array().unwrap();
        assert_eq!(vectors.len(), 58);

        let raw_unit = &vectors[0]["d5_carry"]["projection_digest"]["units"][0];
        assert!(serde_json::from_value::<UnitRecordV1>(raw_unit.clone()).is_err());

        let mut decoded_known = 0;
        let mut rejected_unknown = 0;
        for vector in vectors {
            let Some(carry) = vector.get("d5_carry").filter(|value| !value.is_null()) else {
                continue;
            };
            let mut wire = carry.clone();
            if let Some(units) = wire["projection_digest"]["units"].as_array_mut() {
                for unit in units {
                    unit.as_object_mut().unwrap().remove("source_text");
                }
            }
            match serde_json::from_value::<CarryProjectionV1>(wire) {
                Ok(_) => decoded_known += 1,
                Err(error) => {
                    assert!(
                        error.to_string().contains("future_coverage")
                            || carry.get("coverage_proof").is_none()
                            || carry["coverage_proof"].is_null(),
                        "unexpected strict-codec error: {error}"
                    );
                    rejected_unknown += 1;
                }
            }
        }
        assert!(decoded_known > 40);
        assert!(rejected_unknown >= 1);

        let unknown = r#"{"kind":"future_coverage","covered":[]}"#;
        assert!(serde_json::from_str::<CoverageProofV1>(unknown).is_err());
        let unknown_by = r#"{"kind":"discharged","by":{"kind":"future","units":[]}}"#;
        assert!(serde_json::from_str::<CoverageProofV1>(unknown_by).is_err());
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
