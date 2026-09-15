//! D5-local source normalization and canonical JSON.
//!
//! Ordinary forwarding continues to use the existing Broca/serde path. D5 keeps
//! raw JSON at each block boundary so integer syntax, floating-point syntax and
//! decoder-opaque bytes cannot be silently changed before material is sealed.

use crate::d5_protocol::{
    push_bytes, push_option, push_text, push_u32, push_u64, BlockIdentity, BlockKind, Digest,
    MaterialFingerprint, NormalizedBlock, NormalizedEndpoint, NormalizedMessage, NormalizedToolArc,
    ProvenanceTag, Role,
};
use serde_json::{value::RawValue, Value};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug)]
pub enum D5NormalizeError {
    MalformedJson(String),
    InvalidMessage(String),
    MissingRaw(String),
    NonFiniteNumber(String),
    NestingTooDeep { limit: usize },
}

impl fmt::Display for D5NormalizeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MalformedJson(message) => write!(formatter, "malformed D5 JSON: {message}"),
            Self::InvalidMessage(message) => write!(formatter, "invalid D5 message: {message}"),
            Self::MissingRaw(message) => write!(formatter, "missing raw D5 boundary: {message}"),
            Self::NonFiniteNumber(number) => {
                write!(formatter, "D5 number is not finite binary64: {number}")
            }
            Self::NestingTooDeep { limit } => {
                write!(
                    formatter,
                    "known D5 JSON exceeds safe nesting depth {limit}"
                )
            }
        }
    }
}

impl std::error::Error for D5NormalizeError {}

/// Decoded message coordinates plus content whose block boundaries retain their
/// exact provider bytes. `position` is the source-array position, not an allocated MID.
pub struct SourceMessage {
    pub position: u64,
    pub ordinal: u64,
    pub role: String,
    pub content: SourceContent,
}

pub enum SourceContent {
    Scalar(String),
    Blocks(Vec<SourceBlock>),
}

/// A block boundary hint and the exact raw provider value from which it came.
///
/// `decoded` contains only fields needed to classify the boundary when built by
/// [`SourceBlock::from_raw`]; payload interiors remain raw. `raw` is optional only
/// so callers can represent a decoder boundary that lost provenance. Normalization
/// refuses such a boundary instead of reserializing it.
pub struct SourceBlock {
    pub decoded: Value,
    pub raw: Option<Box<RawValue>>,
    pub provenance: ProvenanceTag,
}

impl SourceBlock {
    pub fn from_raw(raw: Box<RawValue>) -> Result<Self, D5NormalizeError> {
        // Decode only boundary fields here. Parsing the complete value would reject
        // syntactically valid arbitrary integers and materialize decoder-opaque trees.
        let decoded = boundary_hint(raw.get())?;
        Ok(Self {
            decoded,
            raw: Some(raw),
            provenance: ProvenanceTag::Native,
        })
    }

    pub fn without_raw(decoded: Value) -> Self {
        Self {
            decoded,
            raw: None,
            provenance: ProvenanceTag::Native,
        }
    }
}

impl SourceMessage {
    /// Decode one complete raw provider message while retaining each block's raw
    /// value. This is the normal constructor for a captured Anthropic message array.
    pub fn from_raw(position: u64, ordinal: u64, raw: &RawValue) -> Result<Self, D5NormalizeError> {
        let object = raw_object_members(raw.get())?;
        let role = raw_member_string(&object, "role")?.ok_or_else(|| {
            D5NormalizeError::InvalidMessage("message role must be a string".to_owned())
        })?;
        let content = raw_member(&object, "content")
            .ok_or_else(|| D5NormalizeError::InvalidMessage("message has no content".to_owned()))?;
        let content = match first_non_whitespace(content) {
            Some(b'"') => SourceContent::Scalar(parse_json_string(content)?),
            Some(b'[') => SourceContent::Blocks(
                raw_array_values(content)?
                    .into_iter()
                    .map(|block| {
                        let raw = RawValue::from_string(block.to_owned())
                            .map_err(|error| D5NormalizeError::MalformedJson(error.to_string()))?;
                        SourceBlock::from_raw(raw)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            _ => {
                return Err(D5NormalizeError::InvalidMessage(
                    "message content must be a string or block array".to_owned(),
                ))
            }
        };
        Ok(Self {
            position,
            ordinal,
            role,
            content,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BlockContext {
    TopLevel,
    ToolResultChild,
}

#[derive(Debug)]
struct PendingBlock {
    block: NormalizedBlock,
    tool_use_id: Option<String>,
    is_tool_use: bool,
}

/// Normalize an ordered source-message list at the decoded role/context/payload
/// boundary pinned by the D5 vectors.
pub fn normalize_messages(
    messages: &[SourceMessage],
) -> Result<Vec<NormalizedMessage>, D5NormalizeError> {
    let mut pending_messages = Vec::with_capacity(messages.len());
    for message in messages {
        let role = Role::from_wire(&message.role);
        let pending = match &message.content {
            SourceContent::Scalar(text) => vec![PendingBlock {
                block: NormalizedBlock {
                    index: 0,
                    kind: BlockKind::Text,
                    bytes: canonical_scalar_text(text),
                    provenance: ProvenanceTag::Native,
                    tool_links: Vec::new(),
                },
                tool_use_id: None,
                is_tool_use: false,
            }],
            SourceContent::Blocks(blocks) => blocks
                .iter()
                .enumerate()
                .map(|(index, block)| normalize_source_block(index as u64, &message.role, block))
                .collect::<Result<Vec<_>, _>>()?,
        };
        pending_messages.push((message, role, pending));
    }

    let mut uses: BTreeMap<String, Vec<NormalizedEndpoint>> = BTreeMap::new();
    let mut results: BTreeMap<String, Vec<NormalizedEndpoint>> = BTreeMap::new();
    for (message, _, blocks) in &pending_messages {
        for pending in blocks {
            let Some(tool_use_id) = &pending.tool_use_id else {
                continue;
            };
            let endpoint = NormalizedEndpoint {
                position: message.position,
                ordinal: message.ordinal,
                index: pending.block.index,
            };
            if pending.is_tool_use {
                uses.entry(tool_use_id.clone()).or_default().push(endpoint);
            } else {
                results
                    .entry(tool_use_id.clone())
                    .or_default()
                    .push(endpoint);
            }
        }
    }

    Ok(pending_messages
        .into_iter()
        .map(|(message, role, pending)| NormalizedMessage {
            position: message.position,
            ordinal: message.ordinal,
            role,
            blocks: pending
                .into_iter()
                .map(|mut pending| {
                    if let Some(tool_use_id) = pending.tool_use_id {
                        pending.block.tool_links.push(NormalizedToolArc {
                            use_source: unique_endpoint(uses.get(&tool_use_id)),
                            result_source: unique_endpoint(results.get(&tool_use_id)),
                            tool_use_id,
                        });
                    }
                    pending.block
                })
                .collect(),
        })
        .collect())
}

fn unique_endpoint(endpoints: Option<&Vec<NormalizedEndpoint>>) -> Option<NormalizedEndpoint> {
    endpoints
        .filter(|endpoints| endpoints.len() == 1)
        .and_then(|endpoints| endpoints.first().cloned())
}

/// Canonical block payload without source or serving coordinates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalBlock {
    pub kind: BlockKind,
    pub bytes: Vec<u8>,
}

/// Normalize one top-level provider content block using the shared D5 boundary
/// rules. Nested opaque bytes retain their original representation. This function
/// assigns no message ordinal, block index, MID, provenance, or tool-arc endpoints.
pub fn normalize_provider_block(
    role: &str,
    raw: &RawValue,
) -> Result<CanonicalBlock, D5NormalizeError> {
    let normalized = normalize_boundary(
        BlockContext::TopLevel,
        role,
        &Value::Null,
        Some(raw.get()),
        "top-level",
    )?;
    Ok(CanonicalBlock {
        kind: normalized.kind,
        bytes: normalized.bytes,
    })
}

/// Normalize scalar message content as text, without confusing a scalar content
/// carrier with an opaque scalar value inside a provider block array.
pub fn normalize_scalar_content(text: &str) -> CanonicalBlock {
    CanonicalBlock {
        kind: BlockKind::Text,
        bytes: canonical_scalar_text(text),
    }
}

fn normalize_source_block(
    index: u64,
    role: &str,
    source: &SourceBlock,
) -> Result<PendingBlock, D5NormalizeError> {
    let normalized = normalize_boundary(
        BlockContext::TopLevel,
        role,
        &source.decoded,
        source.raw.as_deref().map(RawValue::get),
        "top-level",
    )?;
    Ok(PendingBlock {
        block: NormalizedBlock {
            index,
            kind: normalized.kind,
            bytes: normalized.bytes,
            provenance: source.provenance.clone(),
            tool_links: Vec::new(),
        },
        tool_use_id: normalized.tool_use_id,
        is_tool_use: normalized.is_tool_use,
    })
}

#[derive(Debug)]
struct NormalizedPayload {
    kind: BlockKind,
    bytes: Vec<u8>,
    tool_use_id: Option<String>,
    is_tool_use: bool,
}

fn normalize_boundary(
    context: BlockContext,
    role: &str,
    decoded: &Value,
    raw: Option<&str>,
    label: &str,
) -> Result<NormalizedPayload, D5NormalizeError> {
    let raw = raw.ok_or_else(|| {
        let wire_kind = decoded
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        D5NormalizeError::MissingRaw(format!("{label} {wire_kind}"))
    })?;
    let object = if first_non_whitespace(raw) == Some(b'{') {
        raw_object_members(raw)?
    } else {
        return Ok(NormalizedPayload {
            kind: BlockKind::Other {
                wire_kind: "unknown".to_owned(),
            },
            bytes: raw.as_bytes().to_vec(),
            tool_use_id: None,
            is_tool_use: false,
        });
    };
    let wire_kind = raw_member_string(&object, "type")?;
    let classification = classify_raw_block(context, role, &object, wire_kind.as_deref())?;

    if classification == BlockClass::Opaque {
        return Ok(NormalizedPayload {
            kind: BlockKind::Other {
                wire_kind: wire_kind.unwrap_or_else(|| "unknown".to_owned()),
            },
            bytes: raw.as_bytes().to_vec(),
            tool_use_id: None,
            is_tool_use: false,
        });
    }

    let text_omitted: &[&str] = if context == BlockContext::TopLevel {
        &["type"]
    } else {
        &[]
    };
    let (kind, omitted, tool_use_id, is_tool_use) = match classification {
        BlockClass::Text => (BlockKind::Text, text_omitted, None, false),
        BlockClass::Reasoning => (BlockKind::Reasoning, &["type"][..], None, false),
        BlockClass::RedactedReasoning => (BlockKind::RedactedReasoning, &["type"][..], None, false),
        BlockClass::ToolUse => (
            BlockKind::ToolUse,
            &["type", "id"][..],
            raw_member_string(&object, "id")?,
            true,
        ),
        BlockClass::ToolResult => (
            BlockKind::ToolResult,
            &["type", "tool_use_id"][..],
            raw_member_string(&object, "tool_use_id")?,
            false,
        ),
        BlockClass::Opaque => unreachable!(),
    };
    let bytes = if classification == BlockClass::ToolResult {
        canonical_tool_result_raw(&object, omitted, role)?
    } else {
        canonical_raw_object(&object, omitted)?
    };
    Ok(NormalizedPayload {
        kind,
        bytes,
        tool_use_id,
        is_tool_use,
    })
}

fn canonical_raw_object_with(
    object: &[RawMember<'_>],
    omitted: &[&str],
    mut write_value: impl FnMut(&mut Vec<u8>, &str, &str) -> Result<(), D5NormalizeError>,
) -> Result<Vec<u8>, D5NormalizeError> {
    let mut entries = object
        .iter()
        .filter(|member| !omitted.contains(&member.key.as_str()))
        .collect::<Vec<_>>();
    entries.sort_by(|left, right| left.key.cmp(&right.key));
    if entries.windows(2).any(|pair| pair[0].key == pair[1].key) {
        return Err(D5NormalizeError::MalformedJson(
            "duplicate object key".to_owned(),
        ));
    }
    let mut out = Vec::new();
    out.push(b'{');
    for (index, member) in entries.into_iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_json_string(&mut out, &member.key);
        out.push(b':');
        write_value(&mut out, &member.key, member.raw)?;
    }
    out.push(b'}');
    Ok(out)
}

const MAX_KNOWN_JSON_DEPTH: usize = 128;

#[cfg(test)]
std::thread_local! {
    static KNOWN_PARSE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn write_canonical_raw(out: &mut Vec<u8>, raw: &str) -> Result<(), D5NormalizeError> {
    let node = JsonParser::parse(raw)?;
    write_canonical(out, &node)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BlockClass {
    Text,
    Reasoning,
    RedactedReasoning,
    ToolUse,
    ToolResult,
    Opaque,
}

fn classify_raw_block(
    context: BlockContext,
    role: &str,
    object: &[RawMember<'_>],
    wire_kind: Option<&str>,
) -> Result<BlockClass, D5NormalizeError> {
    let string_field = |key| raw_member_string(object, key).map(|value| value.is_some());
    if context == BlockContext::ToolResultChild {
        return Ok(if wire_kind == Some("text") && string_field("text")? {
            BlockClass::Text
        } else {
            BlockClass::Opaque
        });
    }
    Ok(match wire_kind {
        Some("text") if string_field("text")? => BlockClass::Text,
        Some("thinking") if string_field("thinking")? && string_field("signature")? => {
            BlockClass::Reasoning
        }
        Some("redacted_thinking") if string_field("data")? => BlockClass::RedactedReasoning,
        Some("tool_use")
            if role == "assistant"
                && string_field("id")?
                && string_field("name")?
                && raw_member(object, "input").is_some() =>
        {
            BlockClass::ToolUse
        }
        Some("tool_result")
            if role == "user"
                && string_field("tool_use_id")?
                && raw_member(object, "content").is_some() =>
        {
            BlockClass::ToolResult
        }
        _ => BlockClass::Opaque,
    })
}

fn canonical_tool_result_raw(
    object: &[RawMember<'_>],
    omitted: &[&str],
    role: &str,
) -> Result<Vec<u8>, D5NormalizeError> {
    canonical_raw_object_with(object, omitted, |out, key, value| {
        if key != "content" || first_non_whitespace(value) != Some(b'[') {
            return write_canonical_raw(out, value);
        }
        out.push(b'[');
        for (index, child) in raw_array_values(value)?.into_iter().enumerate() {
            if index > 0 {
                out.push(b',');
            }
            let decoded = boundary_hint(child)?;
            let normalized = normalize_boundary(
                BlockContext::ToolResultChild,
                role,
                &decoded,
                Some(child),
                &format!("tool_result content[{index}]"),
            )?;
            out.extend_from_slice(&normalized.bytes);
        }
        out.push(b']');
        Ok(())
    })
}

fn canonical_raw_object(
    object: &[RawMember<'_>],
    omitted: &[&str],
) -> Result<Vec<u8>, D5NormalizeError> {
    canonical_raw_object_with(object, omitted, |out, _, value| {
        write_canonical_raw(out, value)
    })
}

fn write_object_entries(
    out: &mut Vec<u8>,
    object: &[(String, JsonNode)],
    omitted: &[&str],
    mut write_value: impl FnMut(&mut Vec<u8>, &str, &JsonNode) -> Result<(), D5NormalizeError>,
) -> Result<(), D5NormalizeError> {
    let mut entries = object
        .iter()
        .filter(|(key, _)| !omitted.contains(&key.as_str()))
        .collect::<Vec<_>>();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    if entries.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(D5NormalizeError::MalformedJson(
            "duplicate object key".to_owned(),
        ));
    }
    out.push(b'{');
    for (index, (key, value)) in entries.into_iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_json_string(out, key);
        out.push(b':');
        write_value(out, key, value)?;
    }
    out.push(b'}');
    Ok(())
}

fn canonical_scalar_text(text: &str) -> Vec<u8> {
    let mut output = br#"{"text":"#.to_vec();
    write_json_string(&mut output, text);
    output.push(b'}');
    output
}

fn write_canonical(out: &mut Vec<u8>, node: &JsonNode) -> Result<(), D5NormalizeError> {
    match &node.value {
        JsonValue::Null => out.extend_from_slice(b"null"),
        JsonValue::Bool(true) => out.extend_from_slice(b"true"),
        JsonValue::Bool(false) => out.extend_from_slice(b"false"),
        JsonValue::String(value) => write_json_string(out, value),
        JsonValue::Number(number) => write_canonical_number(out, number)?,
        JsonValue::Array(values) => {
            out.push(b'[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_canonical(out, value)?;
            }
            out.push(b']');
        }
        JsonValue::Object(entries) => {
            write_object_entries(out, entries, &[], |out, _, value| {
                write_canonical(out, value)
            })?;
        }
    }
    Ok(())
}

fn write_canonical_number(out: &mut Vec<u8>, lexeme: &str) -> Result<(), D5NormalizeError> {
    if !lexeme
        .bytes()
        .any(|byte| matches!(byte, b'.' | b'e' | b'E'))
    {
        if lexeme == "-0" {
            out.push(b'0');
        } else {
            out.extend_from_slice(lexeme.as_bytes());
        }
        return Ok(());
    }
    let value = lexeme
        .parse::<f64>()
        .map_err(|_| D5NormalizeError::NonFiniteNumber(lexeme.to_owned()))?;
    if !value.is_finite() {
        return Err(D5NormalizeError::NonFiniteNumber(lexeme.to_owned()));
    }
    let mut buffer = ryu_js::Buffer::new();
    out.extend_from_slice(buffer.format_finite(value).as_bytes());
    Ok(())
}

fn write_json_string(out: &mut Vec<u8>, value: &str) {
    out.push(b'"');
    for character in value.chars() {
        match character {
            '"' => out.extend_from_slice(br#"\""#),
            '\\' => out.extend_from_slice(br#"\\"#),
            '\n' => out.extend_from_slice(br#"\n"#),
            '\r' => out.extend_from_slice(br#"\r"#),
            '\t' => out.extend_from_slice(br#"\t"#),
            '\u{0008}' => out.extend_from_slice(br#"\b"#),
            '\u{000c}' => out.extend_from_slice(br#"\f"#),
            '\u{0000}'..='\u{001f}' => {
                let code = character as u32;
                out.extend_from_slice(b"\\u");
                for shift in [12, 8, 4, 0] {
                    out.push(b"0123456789abcdef"[((code >> shift) & 0x0f) as usize]);
                }
            }
            other => {
                let mut encoded = [0; 4];
                out.extend_from_slice(other.encode_utf8(&mut encoded).as_bytes());
            }
        }
    }
    out.push(b'"');
}

/// Contract 2a CE1 payload shared by fingerprint computation and independent tests.
pub fn material_fingerprint_ce1(
    normalization_version: u64,
    excluded_additions: &[ProvenanceTag],
    messages: &[NormalizedMessage],
) -> Vec<u8> {
    let mut output = Vec::new();
    push_u64(&mut output, normalization_version);
    push_u64(&mut output, excluded_additions.len() as u64);
    for provenance in excluded_additions {
        encode_provenance(&mut output, provenance);
    }
    push_u64(&mut output, messages.len() as u64);
    for message in messages {
        push_u64(&mut output, message.position);
        push_u64(&mut output, message.ordinal);
        encode_role(&mut output, &message.role);
        push_u64(&mut output, message.blocks.len() as u64);
        for block in &message.blocks {
            push_u64(&mut output, block.index);
            encode_block_kind(&mut output, &block.kind);
            push_bytes(&mut output, &block.bytes);
            encode_provenance(&mut output, &block.provenance);
            push_u64(&mut output, block.tool_links.len() as u64);
            for tool_link in &block.tool_links {
                push_text(&mut output, &tool_link.tool_use_id);
                push_option(&mut output, tool_link.use_source.as_ref(), encode_endpoint);
                push_option(
                    &mut output,
                    tool_link.result_source.as_ref(),
                    encode_endpoint,
                );
            }
        }
    }
    output
}

/// Compute the digest field of the complete MaterialFingerprint wire struct.
pub fn compute_material_fingerprint(
    normalization_version: u64,
    excluded_additions: &[ProvenanceTag],
    messages: &[NormalizedMessage],
) -> MaterialFingerprint {
    let payload = material_fingerprint_ce1(normalization_version, excluded_additions, messages);
    let preimage = crate::d5_protocol::domain_preimage("mc.d5.F.v1", 1, &payload);
    MaterialFingerprint {
        digest: Digest::from_hash(&Sha256::digest(preimage)),
        normalization_version,
        excluded_additions: excluded_additions.to_vec(),
    }
}

fn encode_role(out: &mut Vec<u8>, role: &Role) {
    match role {
        Role::User => push_u32(out, 0),
        Role::Assistant => push_u32(out, 1),
        Role::System => push_u32(out, 2),
        Role::Tool => push_u32(out, 3),
        Role::Other { wire_role } => {
            push_u32(out, 4);
            push_text(out, wire_role);
        }
    }
}

fn encode_block_kind(out: &mut Vec<u8>, kind: &BlockKind) {
    match kind {
        BlockKind::Text => push_u32(out, 0),
        BlockKind::Reasoning => push_u32(out, 1),
        BlockKind::RedactedReasoning => push_u32(out, 2),
        BlockKind::ToolUse => push_u32(out, 3),
        BlockKind::ToolResult => push_u32(out, 4),
        BlockKind::Image => push_u32(out, 5),
        BlockKind::Document => push_u32(out, 6),
        BlockKind::Other { wire_kind } => {
            push_u32(out, 7);
            push_text(out, wire_kind);
        }
    }
}

fn encode_provenance(out: &mut Vec<u8>, provenance: &ProvenanceTag) {
    match provenance {
        ProvenanceTag::Native => push_u32(out, 0),
        ProvenanceTag::RecognizedCompaction { addition_kind } => {
            push_u32(out, 1);
            push_text(out, addition_kind);
        }
        ProvenanceTag::Inherited {
            receipt_id,
            origin_identity,
        } => {
            push_u32(out, 2);
            push_text(out, receipt_id);
            encode_block_identity(out, origin_identity);
        }
    }
}

fn encode_endpoint(out: &mut Vec<u8>, endpoint: &NormalizedEndpoint) {
    push_u64(out, endpoint.position);
    push_u64(out, endpoint.ordinal);
    push_u64(out, endpoint.index);
}

fn encode_block_identity(out: &mut Vec<u8>, identity: &BlockIdentity) {
    push_text(out, &identity.mid);
    push_u64(out, identity.index);
    push_u64(out, identity.ordinal);
}

#[derive(Debug)]
struct RawMember<'a> {
    key: String,
    raw: &'a str,
}

fn first_non_whitespace(raw: &str) -> Option<u8> {
    raw.as_bytes()
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
}

fn boundary_hint(raw: &str) -> Result<Value, D5NormalizeError> {
    if first_non_whitespace(raw) != Some(b'{') {
        return Ok(Value::Null);
    }
    let members = raw_object_members(raw)?;
    let mut hint = serde_json::Map::new();
    if let Some(wire_kind) = raw_member_string(&members, "type")? {
        hint.insert("type".to_owned(), Value::String(wire_kind));
    }
    Ok(Value::Object(hint))
}

fn raw_member<'a>(object: &'a [RawMember<'a>], key: &str) -> Option<&'a str> {
    let mut values = object
        .iter()
        .filter(|member| member.key == key)
        .map(|member| member.raw);
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

fn raw_member_string(
    object: &[RawMember<'_>],
    key: &str,
) -> Result<Option<String>, D5NormalizeError> {
    let Some(raw) = raw_member(object, key) else {
        return Ok(None);
    };
    if first_non_whitespace(raw) != Some(b'"') {
        return Ok(None);
    }
    parse_json_string(raw).map(Some)
}

fn parse_json_string(raw: &str) -> Result<String, D5NormalizeError> {
    serde_json::from_str(raw).map_err(|error| D5NormalizeError::MalformedJson(error.to_string()))
}

fn raw_object_members(source: &str) -> Result<Vec<RawMember<'_>>, D5NormalizeError> {
    let bytes = source.as_bytes();
    let mut cursor = skip_raw_whitespace(bytes, 0);
    if bytes.get(cursor) != Some(&b'{') {
        return Err(D5NormalizeError::MalformedJson(
            "expected JSON object boundary".to_owned(),
        ));
    }
    cursor += 1;
    let mut members = Vec::new();
    loop {
        cursor = skip_raw_whitespace(bytes, cursor);
        if bytes.get(cursor) == Some(&b'}') {
            cursor += 1;
            break;
        }
        if bytes.get(cursor) != Some(&b'"') {
            return Err(D5NormalizeError::MalformedJson(
                "expected object key".to_owned(),
            ));
        }
        let key_end = scan_raw_string(bytes, cursor)?;
        let key = parse_json_string(&source[cursor..key_end])?;
        cursor = skip_raw_whitespace(bytes, key_end);
        if bytes.get(cursor) != Some(&b':') {
            return Err(D5NormalizeError::MalformedJson(
                "expected colon after object key".to_owned(),
            ));
        }
        cursor = skip_raw_whitespace(bytes, cursor + 1);
        let value_start = cursor;
        cursor = skip_raw_value(bytes, cursor)?;
        members.push(RawMember {
            key,
            raw: &source[value_start..cursor],
        });
        cursor = skip_raw_whitespace(bytes, cursor);
        match bytes.get(cursor) {
            Some(b',') => cursor += 1,
            Some(b'}') => {
                cursor += 1;
                break;
            }
            _ => {
                return Err(D5NormalizeError::MalformedJson(
                    "expected comma or object end".to_owned(),
                ))
            }
        }
    }
    if skip_raw_whitespace(bytes, cursor) != bytes.len() {
        return Err(D5NormalizeError::MalformedJson(
            "trailing bytes after object".to_owned(),
        ));
    }
    Ok(members)
}

fn raw_array_values(source: &str) -> Result<Vec<&str>, D5NormalizeError> {
    let bytes = source.as_bytes();
    let mut cursor = skip_raw_whitespace(bytes, 0);
    if bytes.get(cursor) != Some(&b'[') {
        return Err(D5NormalizeError::MalformedJson(
            "expected JSON array boundary".to_owned(),
        ));
    }
    cursor += 1;
    let mut values = Vec::new();
    loop {
        cursor = skip_raw_whitespace(bytes, cursor);
        if bytes.get(cursor) == Some(&b']') {
            cursor += 1;
            break;
        }
        let start = cursor;
        cursor = skip_raw_value(bytes, cursor)?;
        values.push(&source[start..cursor]);
        cursor = skip_raw_whitespace(bytes, cursor);
        match bytes.get(cursor) {
            Some(b',') => cursor += 1,
            Some(b']') => {
                cursor += 1;
                break;
            }
            _ => {
                return Err(D5NormalizeError::MalformedJson(
                    "expected comma or array end".to_owned(),
                ))
            }
        }
    }
    if skip_raw_whitespace(bytes, cursor) != bytes.len() {
        return Err(D5NormalizeError::MalformedJson(
            "trailing bytes after array".to_owned(),
        ));
    }
    Ok(values)
}

fn skip_raw_value(bytes: &[u8], cursor: usize) -> Result<usize, D5NormalizeError> {
    let cursor = skip_raw_whitespace(bytes, cursor);
    match bytes.get(cursor).copied() {
        Some(b'"') => scan_raw_string(bytes, cursor),
        Some(b'{') | Some(b'[') => {
            let mut index = cursor;
            let mut depth = 0_usize;
            while let Some(byte) = bytes.get(index).copied() {
                match byte {
                    b'"' => index = scan_raw_string(bytes, index)?,
                    b'{' | b'[' => {
                        depth = depth.checked_add(1).ok_or_else(|| {
                            D5NormalizeError::MalformedJson("nesting overflow".to_owned())
                        })?;
                        index += 1;
                    }
                    b'}' | b']' => {
                        depth = depth.checked_sub(1).ok_or_else(|| {
                            D5NormalizeError::MalformedJson("unbalanced JSON".to_owned())
                        })?;
                        index += 1;
                        if depth == 0 {
                            return Ok(index);
                        }
                    }
                    _ => index += 1,
                }
            }
            Err(D5NormalizeError::MalformedJson(
                "unterminated container".to_owned(),
            ))
        }
        Some(_) => {
            let mut index = cursor;
            while let Some(byte) = bytes.get(index) {
                if byte.is_ascii_whitespace() || matches!(byte, b',' | b']' | b'}') {
                    break;
                }
                index += 1;
            }
            if index == cursor {
                Err(D5NormalizeError::MalformedJson(
                    "missing JSON value".to_owned(),
                ))
            } else {
                Ok(index)
            }
        }
        None => Err(D5NormalizeError::MalformedJson(
            "missing JSON value".to_owned(),
        )),
    }
}

fn scan_raw_string(bytes: &[u8], start: usize) -> Result<usize, D5NormalizeError> {
    let mut cursor = start + 1;
    while let Some(byte) = bytes.get(cursor).copied() {
        match byte {
            b'"' => return Ok(cursor + 1),
            b'\\' => {
                cursor += 2;
            }
            _ => cursor += 1,
        }
    }
    Err(D5NormalizeError::MalformedJson(
        "unterminated string".to_owned(),
    ))
}

fn skip_raw_whitespace(bytes: &[u8], mut cursor: usize) -> usize {
    while bytes
        .get(cursor)
        .is_some_and(|byte| byte.is_ascii_whitespace())
    {
        cursor += 1;
    }
    cursor
}

#[derive(Debug, Clone)]
struct JsonNode {
    value: JsonValue,
}

#[derive(Debug, Clone)]
enum JsonValue {
    Null,
    Bool(bool),
    String(String),
    Number(String),
    Array(Vec<JsonNode>),
    Object(Vec<(String, JsonNode)>),
}

struct JsonParser<'a> {
    source: &'a str,
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> JsonParser<'a> {
    fn parse(source: &'a str) -> Result<JsonNode, D5NormalizeError> {
        #[cfg(test)]
        KNOWN_PARSE_CALLS.with(|calls| calls.set(calls.get() + 1));
        let mut parser = Self {
            source,
            bytes: source.as_bytes(),
            cursor: 0,
        };
        parser.skip_whitespace();
        let value = parser.value(0)?;
        parser.skip_whitespace();
        if parser.cursor != parser.bytes.len() {
            return Err(parser.error("trailing bytes"));
        }
        Ok(value)
    }

    fn value(&mut self, depth: usize) -> Result<JsonNode, D5NormalizeError> {
        if depth > MAX_KNOWN_JSON_DEPTH {
            return Err(D5NormalizeError::NestingTooDeep {
                limit: MAX_KNOWN_JSON_DEPTH,
            });
        }
        self.skip_whitespace();
        let value = match self.peek() {
            Some(b'n') => {
                self.literal(b"null")?;
                JsonValue::Null
            }
            Some(b't') => {
                self.literal(b"true")?;
                JsonValue::Bool(true)
            }
            Some(b'f') => {
                self.literal(b"false")?;
                JsonValue::Bool(false)
            }
            Some(b'"') => JsonValue::String(self.string()?),
            Some(b'[') => JsonValue::Array(self.array(depth)?),
            Some(b'{') => JsonValue::Object(self.object(depth)?),
            Some(b'-' | b'0'..=b'9') => JsonValue::Number(self.number()?),
            _ => return Err(self.error("expected JSON value")),
        };
        Ok(JsonNode { value })
    }

    fn array(&mut self, depth: usize) -> Result<Vec<JsonNode>, D5NormalizeError> {
        self.expect(b'[')?;
        self.skip_whitespace();
        let mut values = Vec::new();
        if self.peek() == Some(b']') {
            self.cursor += 1;
            return Ok(values);
        }
        loop {
            values.push(self.value(depth + 1)?);
            self.skip_whitespace();
            match self.peek() {
                Some(b',') => self.cursor += 1,
                Some(b']') => {
                    self.cursor += 1;
                    return Ok(values);
                }
                _ => return Err(self.error("expected array separator")),
            }
        }
    }

    fn object(&mut self, depth: usize) -> Result<Vec<(String, JsonNode)>, D5NormalizeError> {
        self.expect(b'{')?;
        self.skip_whitespace();
        let mut values = Vec::new();
        if self.peek() == Some(b'}') {
            self.cursor += 1;
            return Ok(values);
        }
        loop {
            self.skip_whitespace();
            let key = self.string()?;
            self.skip_whitespace();
            self.expect(b':')?;
            let value = self.value(depth + 1)?;
            values.push((key, value));
            self.skip_whitespace();
            match self.peek() {
                Some(b',') => self.cursor += 1,
                Some(b'}') => {
                    self.cursor += 1;
                    return Ok(values);
                }
                _ => return Err(self.error("expected object separator")),
            }
        }
    }

    fn string(&mut self) -> Result<String, D5NormalizeError> {
        let start = self.cursor;
        self.expect(b'"')?;
        let mut escaped = false;
        while let Some(byte) = self.peek() {
            self.cursor += 1;
            if escaped {
                escaped = false;
                continue;
            }
            match byte {
                b'\\' => escaped = true,
                b'"' => {
                    return serde_json::from_str(&self.source[start..self.cursor])
                        .map_err(|error| self.error(&error.to_string()))
                }
                0x00..=0x1f => return Err(self.error("unescaped control in string")),
                _ => {}
            }
        }
        Err(self.error("unterminated string"))
    }

    fn number(&mut self) -> Result<String, D5NormalizeError> {
        let start = self.cursor;
        while self
            .peek()
            .is_some_and(|byte| !matches!(byte, b' ' | b'\n' | b'\r' | b'\t' | b',' | b']' | b'}'))
        {
            self.cursor += 1;
        }
        let number = &self.source[start..self.cursor];
        Ok(number.to_owned())
    }

    fn literal(&mut self, expected: &[u8]) -> Result<(), D5NormalizeError> {
        if self.bytes.get(self.cursor..self.cursor + expected.len()) == Some(expected) {
            self.cursor += expected.len();
            Ok(())
        } else {
            Err(self.error("invalid literal"))
        }
    }

    fn expect(&mut self, expected: u8) -> Result<(), D5NormalizeError> {
        if self.peek() == Some(expected) {
            self.cursor += 1;
            Ok(())
        } else {
            Err(self.error("unexpected byte"))
        }
    }

    fn skip_whitespace(&mut self) {
        while self
            .peek()
            .is_some_and(|byte| matches!(byte, b' ' | b'\n' | b'\r' | b'\t'))
        {
            self.cursor += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.cursor).copied()
    }

    fn error(&self, message: &str) -> D5NormalizeError {
        D5NormalizeError::MalformedJson(format!("{message} at byte {}", self.cursor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct VectorFixture {
        vectors: Vec<CanonicalVector>,
        block_aware_vectors: Vec<BlockVector>,
    }

    #[derive(Deserialize)]
    struct CanonicalVector {
        input: Box<RawValue>,
        expected_utf8: String,
    }

    #[derive(Deserialize)]
    struct BlockVector {
        name: String,
        input_json: String,
        expected_kind: String,
        expected_utf8: String,
        context: String,
        role: String,
    }

    fn fixture() -> VectorFixture {
        serde_json::from_str(include_str!(
            "../../../docs/contracts/d5-preservation/855193ccd/canonical-json-vectors-compact-v1.json"
        ))
        .unwrap()
    }

    fn normalize_public_message(
        raw_message: String,
    ) -> Result<Vec<NormalizedMessage>, D5NormalizeError> {
        let raw = RawValue::from_string(raw_message)
            .map_err(|error| D5NormalizeError::MalformedJson(error.to_string()))?;
        let source = SourceMessage::from_raw(0, 0, &raw)?;
        normalize_messages(&[source])
    }

    fn normalized_vector(vector: &BlockVector) -> Result<(BlockKind, Vec<u8>), D5NormalizeError> {
        let role = serde_json::to_string(&vector.role).unwrap();
        let raw_message = if vector.context == "top_level" {
            format!("{{\"role\":{role},\"content\":[{}]}}", vector.input_json)
        } else {
            format!(
                "{{\"role\":\"user\",\"content\":[{{\"type\":\"tool_result\",\"tool_use_id\":\"outer\",\"content\":[{}]}}]}}",
                vector.input_json
            )
        };
        let mut normalized = normalize_public_message(raw_message)?;
        let block = normalized.remove(0).blocks.remove(0);
        Ok((block.kind, block.bytes))
    }

    fn kind_name(kind: &BlockKind) -> &str {
        match kind {
            BlockKind::Text => "text",
            BlockKind::Reasoning => "reasoning",
            BlockKind::RedactedReasoning => "redacted_reasoning",
            BlockKind::ToolUse => "tool_use",
            BlockKind::ToolResult => "tool_result",
            BlockKind::Other { .. } => "opaque",
            BlockKind::Image => "image",
            BlockKind::Document => "document",
        }
    }

    #[test]
    fn d5_normalization_matches_vectors() {
        let fixture = fixture();
        assert_eq!(fixture.vectors.len(), 31);
        for vector in fixture.vectors {
            let raw_message = format!(
                "{{\"role\":\"assistant\",\"content\":[{{\"type\":\"tool_use\",\"id\":\"u\",\"name\":\"n\",\"input\":{}}}]}}",
                vector.input.get()
            );
            let normalized = normalize_public_message(raw_message).unwrap();
            let expected = format!("{{\"input\":{},\"name\":\"n\"}}", vector.expected_utf8);
            assert_eq!(normalized[0].blocks[0].bytes, expected.as_bytes());
        }

        assert_eq!(fixture.block_aware_vectors.len(), 18);
        for vector in fixture.block_aware_vectors {
            let (kind, bytes) = normalized_vector(&vector).unwrap();
            if vector.context == "top_level" {
                assert_eq!(kind_name(&kind), vector.expected_kind, "{}", vector.name);
                assert_eq!(bytes, vector.expected_utf8.as_bytes(), "{}", vector.name);
            } else {
                assert_eq!(vector.expected_kind, "opaque", "{}", vector.name);
                assert_eq!(kind, BlockKind::ToolResult, "{}", vector.name);
                let expected = format!("{{\"content\":[{}]}}", vector.expected_utf8);
                assert_eq!(bytes, expected.as_bytes(), "{}", vector.name);
            }
        }
    }

    #[test]
    fn d5_opaque_boundaries_without_raw_refuse() {
        let fixture = fixture();
        let mut controls = 0;
        for vector in &fixture.block_aware_vectors {
            let context = if vector.context == "top_level" {
                BlockContext::TopLevel
            } else {
                BlockContext::ToolResultChild
            };
            if vector.expected_kind == "opaque" {
                let decoded = boundary_hint(&vector.input_json).unwrap();
                let error = normalize_boundary(context, &vector.role, &decoded, None, &vector.name)
                    .unwrap_err();
                assert!(matches!(error, D5NormalizeError::MissingRaw(_)));
                controls += 1;
            }

            if vector.expected_kind == "tool_result" {
                let parent = raw_object_members(&vector.input_json).unwrap();
                if let Some(content) = raw_member(&parent, "content") {
                    if first_non_whitespace(content) == Some(b'[') {
                        for child in raw_array_values(content).unwrap() {
                            let object = raw_object_members(child).unwrap();
                            let kind = raw_member_string(&object, "type").unwrap();
                            if classify_raw_block(
                                BlockContext::ToolResultChild,
                                &vector.role,
                                &object,
                                kind.as_deref(),
                            )
                            .unwrap()
                                == BlockClass::Opaque
                            {
                                let decoded = boundary_hint(child).unwrap();
                                let error = normalize_boundary(
                                    BlockContext::ToolResultChild,
                                    &vector.role,
                                    &decoded,
                                    None,
                                    &format!("tool_result[{}] child", vector.name),
                                )
                                .unwrap_err();
                                assert!(matches!(error, D5NormalizeError::MissingRaw(_)));
                                controls += 1;
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(controls, 11);
    }

    #[test]
    fn d5_ce1_independent_preimages() {
        let payload = material_fingerprint_ce1(1, &[], &[]);
        assert_eq!(
            payload,
            [
                1_u64.to_be_bytes(),
                0_u64.to_be_bytes(),
                0_u64.to_be_bytes()
            ]
            .concat()
        );
        let fingerprint = compute_material_fingerprint(1, &[], &[]);
        assert_eq!(
            fingerprint.digest,
            "8273dd5001275e071997f82a4d46744d643b5ae58748b5852d3d05e204189103"
        );
        assert_eq!(
            serde_json::to_string(&fingerprint).unwrap(),
            r#"{"digest":"8273dd5001275e071997f82a4d46744d643b5ae58748b5852d3d05e204189103","normalization_version":1,"excluded_additions":[]}"#
        );
        assert_ne!(
            compute_material_fingerprint(2, &[], &[]).digest,
            fingerprint.digest
        );
        assert_ne!(
            compute_material_fingerprint(
                1,
                &[ProvenanceTag::RecognizedCompaction {
                    addition_kind: "summary_request".to_owned()
                }],
                &[]
            )
            .digest,
            fingerprint.digest
        );
    }

    #[test]
    fn d5_f_ignores_allocated_mid_not_source_coordinate() {
        let message = NormalizedMessage {
            position: 4,
            ordinal: 9,
            role: Role::User,
            blocks: vec![NormalizedBlock {
                index: 0,
                kind: BlockKind::Text,
                bytes: br#"{"text":"same"}"#.to_vec(),
                provenance: ProvenanceTag::Native,
                tool_links: vec![],
            }],
        };
        let first = compute_material_fingerprint(1, &[], std::slice::from_ref(&message));
        let allocated_mid_a = "ccm-9";
        let allocated_mid_b = "ccm-999";
        assert_ne!(allocated_mid_a, allocated_mid_b);
        assert_eq!(
            compute_material_fingerprint(1, &[], std::slice::from_ref(&message)),
            first
        );
        let mut moved = message;
        moved.position += 1;
        assert_ne!(
            compute_material_fingerprint(1, &[], &[moved]).digest,
            first.digest
        );
    }

    #[test]
    fn d5_numeric_lexemes_are_raw_retained_then_canonicalized() {
        let normalized = normalize_public_message(
            r#"{"role":"assistant","content":[{"type":"tool_use","id":"u","name":"n","input":{"n":1e-5,"big":18446744073709551617}}]}"#
                .to_owned(),
        )
        .unwrap();
        assert_eq!(
            normalized[0].blocks[0].bytes,
            br#"{"input":{"big":18446744073709551617,"n":0.00001},"name":"n"}"#
        );
    }

    #[test]
    fn d5_arbitrary_integral_lexeme_survives_public_normalizer() {
        let integer = "9".repeat(401);
        let message = format!(
            "{{\"role\":\"assistant\",\"content\":[{{\"type\":\"tool_use\",\"id\":\"u\",\"name\":\"n\",\"input\":{integer}}}]}}"
        );
        let normalized = normalize_public_message(message).unwrap();
        assert_eq!(
            normalized[0].blocks[0].bytes,
            format!("{{\"input\":{integer},\"name\":\"n\"}}").as_bytes()
        );
    }

    #[test]
    fn d5_opaque_extreme_number_is_preserved_byte_for_byte() {
        let block = r#"{"type":"future_vendor","n":1e400}"#;
        let message = format!("{{\"role\":\"user\",\"content\":[{block}]}}");
        let normalized = normalize_public_message(message).unwrap();
        assert_eq!(normalized[0].blocks[0].bytes, block.as_bytes());
    }

    fn padded_opaque(depth: usize, target_bytes: usize) -> String {
        let nested = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        let fixed = format!("{{\"type\":\"future_vendor\",\"payload\":{nested},\"padding\":\"\"}}");
        assert!(fixed.len() <= target_bytes);
        let padding = "x".repeat(target_bytes - fixed.len());
        format!("{{\"type\":\"future_vendor\",\"payload\":{nested},\"padding\":\"{padding}\"}}")
    }

    fn normalize_opaque(block: &str) -> Vec<u8> {
        let message = format!("{{\"role\":\"user\",\"content\":[{block}]}}");
        normalize_public_message(message).unwrap()[0].blocks[0]
            .bytes
            .clone()
    }

    #[test]
    fn d5_opaque_depth_does_not_materialize_interior_subtrees() {
        let shallow = padded_opaque(4, 65_536);
        let deep = padded_opaque(32, 65_536);
        KNOWN_PARSE_CALLS.with(|calls| calls.set(0));
        assert_eq!(normalize_opaque(&shallow), shallow.as_bytes());
        assert_eq!(normalize_opaque(&deep), deep.as_bytes());
        assert_eq!(
            KNOWN_PARSE_CALLS.with(std::cell::Cell::get),
            0,
            "opaque boundaries must bypass the recursive known-data parser"
        );
    }

    fn deep_opaque_block(depth: usize) -> String {
        format!(
            "{{\"type\":\"future_vendor\",\"payload\":{}0{}}}",
            "[".repeat(depth),
            "]".repeat(depth)
        )
    }

    #[test]
    fn d5_deep_opaque_boundary_is_stack_safe() {
        const CHILD_ENV: &str = "THALAMUS_D5_DEEP_OPAQUE_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            let block = deep_opaque_block(4096);
            assert_eq!(normalize_opaque(&block), block.as_bytes());
            let child =
                format!("{{\"type\":\"tool_result\",\"tool_use_id\":\"u\",\"content\":[{block}]}}");
            let message = format!("{{\"role\":\"user\",\"content\":[{child}]}}");
            let normalized = normalize_public_message(message).unwrap();
            assert_eq!(
                normalized[0].blocks[0].bytes,
                format!("{{\"content\":[{block}]}}").as_bytes()
            );
            return;
        }

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "d5_normalize::tests::d5_deep_opaque_boundary_is_stack_safe",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "isolated deep-opaque control failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn d5_known_data_depth_is_bounded_without_touching_opaque_content() {
        let nested = format!("{}0{}", "[".repeat(256), "]".repeat(256));
        let message = format!(
            "{{\"role\":\"assistant\",\"content\":[{{\"type\":\"tool_use\",\"id\":\"u\",\"name\":\"n\",\"input\":{nested}}}]}}"
        );
        assert!(matches!(
            normalize_public_message(message),
            Err(D5NormalizeError::NestingTooDeep {
                limit: MAX_KNOWN_JSON_DEPTH
            })
        ));
    }
}

#[cfg(test)]
mod coordinate_free_tests {
    use super::*;

    #[test]
    fn provider_payload_matches_source_path_without_coordinates() {
        let large_integer = "1".to_owned() + &"0".repeat(400);
        let cases = vec![
            ("user", r#"{"text":"hello","type":"text"}"#.to_owned()),
            ("assistant", r#"{"signature":"sig","thinking":"reason","type":"thinking"}"#.to_owned()),
            ("assistant", format!(r#"{{"type":"tool_use","id":"call","name":"f","input":{{"n":{large_integer}}}}}"#)),
            ("user", r#"{"type":"tool_result","tool_use_id":"call","content":[{"type":"future", "n":1e400}] }"#.to_owned()),
            ("user", r#"{ "type":"future", "n":1e400, "s":"\u0061" }"#.to_owned()),
        ];
        for (role, raw) in cases {
            let provider = RawValue::from_string(raw.clone()).unwrap();
            let actual = normalize_provider_block(role, &provider).unwrap();
            for (position, ordinal) in [(0, 0), (17, 400)] {
                let message = SourceMessage {
                    position,
                    ordinal,
                    role: role.to_owned(),
                    content: SourceContent::Blocks(vec![SourceBlock::from_raw(
                        RawValue::from_string(raw.clone()).unwrap(),
                    )
                    .unwrap()]),
                };
                let normalized = normalize_messages(&[message]).unwrap();
                assert_eq!(actual.kind, normalized[0].blocks[0].kind);
                assert_eq!(actual.bytes, normalized[0].blocks[0].bytes);
            }
        }
    }

    #[test]
    fn opaque_provider_payload_is_byte_exact() {
        let original = r#"{ "type":"future", "n":1e400, "s":"\u0061" }"#;
        let raw = RawValue::from_string(original.to_owned()).unwrap();
        let actual = normalize_provider_block("user", &raw).unwrap();
        assert_eq!(
            actual.kind,
            BlockKind::Other {
                wire_kind: "future".to_owned()
            }
        );
        assert_eq!(actual.bytes, original.as_bytes());
    }

    #[test]
    fn scalar_content_is_text_but_scalar_array_block_stays_opaque() {
        let actual = normalize_scalar_content("hello");
        assert_eq!(actual.kind, BlockKind::Text);
        assert_eq!(actual.bytes, br#"{"text":"hello"}"#);
        let raw = RawValue::from_string(r#""hello""#.to_owned()).unwrap();
        let block = normalize_provider_block("user", &raw).unwrap();
        assert_eq!(
            block.kind,
            BlockKind::Other {
                wire_kind: "unknown".to_owned()
            }
        );
        assert_eq!(block.bytes, raw.get().as_bytes());
    }
}
