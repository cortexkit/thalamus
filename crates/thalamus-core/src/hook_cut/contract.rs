//! Wire types for immutable raw replacements and exact native endpoints, defined by
//! cortexkit-role-compaction-provider 0.2.0 CONTRACT §19.2. Callers can serialize the
//! published types into these structs without coupling core logic to RPC transport.

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Endpoint {
    pub message_id: String,
    pub part_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewRef {
    pub view_id: String,
    pub version: u64,
    pub byte_length: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RawPayload {
    Inline { bytes: String },
    Reference { view: ViewRef },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedPart {
    pub endpoint: Endpoint,
    pub engine_handle: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenView {
    #[serde(flatten)]
    pub view: ViewRef,
    pub profile: String,
    pub profile_generation: String,
    pub provider_generation: String,
    pub lineage_id: String,
    pub endpoint: Endpoint,
    pub payload: RawPayload,
    pub cut_replacement_ref: Option<ViewRef>,
    pub retained_tail: Option<Vec<RetainedPart>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Coverage {
    pub end_mid: String,
    pub ordinal: u64,
    pub endpoint: Option<Endpoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Range {
    pub from: u64,
    pub to: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Compaction {
    pub compaction_id: String,
    pub version: u64,
    pub range: Range,
    pub replacement: Vec<Value>,
    pub raw_view: Option<FrozenView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
pub enum StepAnswer {
    Noop {
        request_id: String,
    },
    CompactionMessage {
        request_id: String,
        compaction: Box<Compaction>,
        coverage: Option<Coverage>,
    },
    Wait {
        request_id: String,
        reason: String,
        bound_ms: u64,
    },
    Refuse {
        request_id: String,
        code: String,
        reason: String,
    },
}

pub fn parse_answer(bytes: &[u8], request: &str) -> Result<StepAnswer, String> {
    let answer: StepAnswer = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let id = match &answer {
        StepAnswer::Noop { request_id }
        | StepAnswer::CompactionMessage { request_id, .. }
        | StepAnswer::Wait { request_id, .. }
        | StepAnswer::Refuse { request_id, .. } => request_id,
    };
    if id != request {
        return Err("compaction request fence mismatch".into());
    }
    if let StepAnswer::CompactionMessage { compaction, .. } = &answer {
        if compaction.range.from > compaction.range.to || compaction.compaction_id.is_empty() {
            return Err("invalid compaction range/id".into());
        }
    }
    Ok(answer)
}

pub fn validate_ref(view: &ViewRef) -> Result<(), String> {
    if view.view_id.is_empty()
        || view.sha256.len() != 64
        || !view
            .sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("invalid immutable view reference".into());
    }
    Ok(())
}

pub fn check_bytes(view: &ViewRef, bytes: &[u8]) -> Result<(), String> {
    validate_ref(view)?;
    if view.byte_length != bytes.len() as u64 || view.sha256 != digest(bytes) {
        return Err("replacement digest mismatch".into());
    }
    Ok(())
}

pub fn validate_view(
    view: &FrozenView,
    version: &u64,
    coverage: &Option<Coverage>,
    snapshot: &Snapshot,
) -> Result<(), String> {
    validate_ref(&view.view)?;
    let covered = coverage.as_ref().ok_or("missing exact coverage")?;
    if view.view.version != *version
        || view.lineage_id != snapshot.lineage_id
        || view.profile != snapshot.profile
        || view.profile_generation != snapshot.profile_generation
        || view.provider_generation != snapshot.provider_generation
        || view.profile.is_empty()
        || view.profile_generation.is_empty()
        || view.provider_generation.is_empty()
        || covered.endpoint.as_ref() != Some(&view.endpoint)
        || covered.end_mid != view.endpoint.message_id
        || !snapshot
            .messages
            .iter()
            .any(|m| m.mid == covered.end_mid && m.ordinal == covered.ordinal)
        || view.cut_replacement_ref.is_none()
        || view.retained_tail.is_none()
    {
        return Err("frozen view fence mismatch".into());
    }
    if let Some(head) = &view.cut_replacement_ref {
        validate_ref(head)?;
    }
    Ok(())
}
