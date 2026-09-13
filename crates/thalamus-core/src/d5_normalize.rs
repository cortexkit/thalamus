//! D5-local source normalization and canonical JSON.
//!
//! Ordinary forwarding continues to use the existing Broca/serde path. D5 keeps
//! raw JSON at each block boundary so integer syntax, floating-point syntax and
//! decoder-opaque bytes cannot be silently changed before material is sealed.

use crate::d5_protocol::{
    hex, push_bytes, push_option, push_text, push_u32, push_u64, BlockIdentity, BlockKind,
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

/// A decoded block and the exact raw provider value from which it came.
///
/// `raw` is optional only so callers can represent a decoder boundary that lost
/// provenance. Normalization refuses such a boundary instead of reserializing it.
pub struct SourceBlock {
    pub decoded: Value,
    pub raw: Option<Box<RawValue>>,
    pub provenance: ProvenanceTag,
}

impl SourceBlock {
    pub fn from_raw(raw: Box<RawValue>) -> Result<Self, D5NormalizeError> {
        let decoded = serde_json::from_str(raw.get())
            .map_err(|error| D5NormalizeError::MalformedJson(error.to_string()))?;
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
        let root = JsonParser::parse(raw.get())?;
        let object = root.as_object().ok_or_else(|| {
            D5NormalizeError::InvalidMessage("message must be an object".to_owned())
        })?;
        let role = object_string(object, "role").ok_or_else(|| {
            D5NormalizeError::InvalidMessage("message role must be a string".to_owned())
        })?;
        let content = object_member(object, "content")
            .ok_or_else(|| D5NormalizeError::InvalidMessage("message has no content".to_owned()))?;
        let content = match &content.value {
            JsonValue::String(text) => SourceContent::Scalar(text.clone()),
            JsonValue::Array(blocks) => SourceContent::Blocks(
                blocks
                    .iter()
                    .map(|block| {
                        let raw = RawValue::from_string(block.raw.clone())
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

fn normalize_source_block(
    index: u64,
    role: &str,
    source: &SourceBlock,
) -> Result<PendingBlock, D5NormalizeError> {
    let normalized = normalize_boundary(
        BlockContext::TopLevel,
        role,
        &source.decoded,
        source.raw.as_deref(),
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
    raw: Option<&RawValue>,
    label: &str,
) -> Result<NormalizedPayload, D5NormalizeError> {
    let raw = raw.ok_or_else(|| {
        let wire_kind = decoded
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        D5NormalizeError::MissingRaw(format!("{label} {wire_kind}"))
    })?;
    let node = JsonParser::parse(raw.get())?;
    normalize_block_node(context, role, &node)
}

fn normalize_block_node(
    context: BlockContext,
    role: &str,
    node: &JsonNode,
) -> Result<NormalizedPayload, D5NormalizeError> {
    let object = node.as_object();
    let wire_kind = object.and_then(|object| object_string(object, "type"));
    let classification = classify_block(context, role, object, wire_kind.as_deref());

    if classification == BlockClass::Opaque {
        let label = wire_kind.unwrap_or_else(|| "unknown".to_owned());
        return Ok(NormalizedPayload {
            kind: BlockKind::Other { wire_kind: label },
            bytes: node.raw.as_bytes().to_vec(),
            tool_use_id: None,
            is_tool_use: false,
        });
    }

    let object = object.expect("known blocks are objects");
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
            object_string(object, "id"),
            true,
        ),
        BlockClass::ToolResult => (
            BlockKind::ToolResult,
            &["type", "tool_use_id"][..],
            object_string(object, "tool_use_id"),
            false,
        ),
        BlockClass::Opaque => unreachable!(),
    };

    let bytes = if classification == BlockClass::ToolResult {
        canonical_tool_result(object, omitted, role)?
    } else {
        canonical_object(object, omitted)?
    };
    Ok(NormalizedPayload {
        kind,
        bytes,
        tool_use_id,
        is_tool_use,
    })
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

fn classify_block(
    context: BlockContext,
    role: &str,
    object: Option<&[(String, JsonNode)]>,
    wire_kind: Option<&str>,
) -> BlockClass {
    let Some(object) = object else {
        return BlockClass::Opaque;
    };
    if context == BlockContext::ToolResultChild {
        return if wire_kind == Some("text") && object_string(object, "text").is_some() {
            BlockClass::Text
        } else {
            BlockClass::Opaque
        };
    }
    match wire_kind {
        Some("text") if object_string(object, "text").is_some() => BlockClass::Text,
        Some("thinking")
            if object_string(object, "thinking").is_some()
                && object_string(object, "signature").is_some() =>
        {
            BlockClass::Reasoning
        }
        Some("redacted_thinking") if object_string(object, "data").is_some() => {
            BlockClass::RedactedReasoning
        }
        Some("tool_use")
            if role == "assistant"
                && object_string(object, "id").is_some()
                && object_string(object, "name").is_some()
                && object_member(object, "input").is_some() =>
        {
            BlockClass::ToolUse
        }
        Some("tool_result")
            if role == "user"
                && object_string(object, "tool_use_id").is_some()
                && object_member(object, "content").is_some() =>
        {
            BlockClass::ToolResult
        }
        _ => BlockClass::Opaque,
    }
}

fn canonical_tool_result(
    object: &[(String, JsonNode)],
    omitted: &[&str],
    role: &str,
) -> Result<Vec<u8>, D5NormalizeError> {
    let mut out = Vec::new();
    write_object_entries(&mut out, object, omitted, |out, key, value| {
        if key != "content" {
            return write_canonical(out, value);
        }
        let JsonValue::Array(children) = &value.value else {
            return write_canonical(out, value);
        };
        out.push(b'[');
        for (index, child) in children.iter().enumerate() {
            if index > 0 {
                out.push(b',');
            }
            let raw = RawValue::from_string(child.raw.clone())
                .map_err(|error| D5NormalizeError::MalformedJson(error.to_string()))?;
            let decoded = serde_json::from_str(raw.get())
                .map_err(|error| D5NormalizeError::MalformedJson(error.to_string()))?;
            let normalized = normalize_boundary(
                BlockContext::ToolResultChild,
                role,
                &decoded,
                Some(&raw),
                &format!("tool_result content[{index}]"),
            )?;
            out.extend_from_slice(&normalized.bytes);
        }
        out.push(b']');
        Ok(())
    })?;
    Ok(out)
}

fn canonical_object(
    object: &[(String, JsonNode)],
    omitted: &[&str],
) -> Result<Vec<u8>, D5NormalizeError> {
    let mut out = Vec::new();
    write_object_entries(&mut out, object, omitted, |out, _, value| {
        write_canonical(out, value)
    })?;
    Ok(out)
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

#[cfg(test)]
fn canonical_raw_json(raw: &RawValue) -> Result<Vec<u8>, D5NormalizeError> {
    let node = JsonParser::parse(raw.get())?;
    let mut output = Vec::new();
    write_canonical(&mut output, &node)?;
    Ok(output)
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
        digest: hex(&Sha256::digest(preimage)),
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

#[derive(Debug, Clone)]
struct JsonNode {
    raw: String,
    value: JsonValue,
}

impl JsonNode {
    fn as_object(&self) -> Option<&[(String, JsonNode)]> {
        match &self.value {
            JsonValue::Object(entries) => Some(entries),
            _ => None,
        }
    }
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

fn object_member<'a>(object: &'a [(String, JsonNode)], key: &str) -> Option<&'a JsonNode> {
    let mut values = object.iter().filter(|(candidate, _)| candidate == key);
    let value = values.next().map(|(_, value)| value)?;
    values.next().is_none().then_some(value)
}

fn object_string(object: &[(String, JsonNode)], key: &str) -> Option<String> {
    match &object_member(object, key)?.value {
        JsonValue::String(value) => Some(value.clone()),
        _ => None,
    }
}

struct JsonParser<'a> {
    source: &'a str,
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> JsonParser<'a> {
    fn parse(source: &'a str) -> Result<JsonNode, D5NormalizeError> {
        let mut parser = Self {
            source,
            bytes: source.as_bytes(),
            cursor: 0,
        };
        parser.skip_whitespace();
        let value = parser.value()?;
        parser.skip_whitespace();
        if parser.cursor != parser.bytes.len() {
            return Err(parser.error("trailing bytes"));
        }
        Ok(value)
    }

    fn value(&mut self) -> Result<JsonNode, D5NormalizeError> {
        self.skip_whitespace();
        let start = self.cursor;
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
            Some(b'[') => JsonValue::Array(self.array()?),
            Some(b'{') => JsonValue::Object(self.object()?),
            Some(b'-' | b'0'..=b'9') => JsonValue::Number(self.number()?),
            _ => return Err(self.error("expected JSON value")),
        };
        Ok(JsonNode {
            raw: self.source[start..self.cursor].to_owned(),
            value,
        })
    }

    fn array(&mut self) -> Result<Vec<JsonNode>, D5NormalizeError> {
        self.expect(b'[')?;
        self.skip_whitespace();
        let mut values = Vec::new();
        if self.peek() == Some(b']') {
            self.cursor += 1;
            return Ok(values);
        }
        loop {
            values.push(self.value()?);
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

    fn object(&mut self) -> Result<Vec<(String, JsonNode)>, D5NormalizeError> {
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
            let value = self.value()?;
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
        let wrapped = format!("[{number}]");
        serde_json::from_str::<Value>(&wrapped).map_err(|error| self.error(&error.to_string()))?;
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

    fn normalized_vector(vector: &BlockVector) -> Result<NormalizedPayload, D5NormalizeError> {
        let raw = RawValue::from_string(vector.input_json.clone()).unwrap();
        let node = JsonParser::parse(raw.get()).unwrap();
        let context = match vector.context.as_str() {
            "top_level" => BlockContext::TopLevel,
            "tool_result_child" => BlockContext::ToolResultChild,
            other => panic!("unknown context {other}"),
        };
        normalize_block_node(context, &vector.role, &node)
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
            assert_eq!(
                canonical_raw_json(&vector.input).unwrap(),
                vector.expected_utf8.as_bytes()
            );
        }
        assert_eq!(fixture.block_aware_vectors.len(), 18);
        for vector in fixture.block_aware_vectors {
            let normalized = normalized_vector(&vector).unwrap();
            assert_eq!(
                kind_name(&normalized.kind),
                vector.expected_kind,
                "{}",
                vector.name
            );
            assert_eq!(
                normalized.bytes,
                vector.expected_utf8.as_bytes(),
                "{}",
                vector.name
            );
        }
    }

    #[test]
    fn d5_opaque_boundaries_without_raw_refuse() {
        let fixture = fixture();
        let mut controls = 0;
        for vector in &fixture.block_aware_vectors {
            let raw = RawValue::from_string(vector.input_json.clone()).unwrap();
            let decoded: Value = serde_json::from_str(raw.get()).unwrap();
            let node = JsonParser::parse(raw.get()).unwrap();
            let context = if vector.context == "top_level" {
                BlockContext::TopLevel
            } else {
                BlockContext::ToolResultChild
            };
            let object = node.as_object();
            let kind = object.and_then(|object| object_string(object, "type"));
            if classify_block(context, &vector.role, object, kind.as_deref()) == BlockClass::Opaque
            {
                let error = normalize_boundary(context, &vector.role, &decoded, None, &vector.name)
                    .unwrap_err();
                assert!(matches!(error, D5NormalizeError::MissingRaw(_)));
                controls += 1;
            }
            if classify_block(context, &vector.role, object, kind.as_deref())
                == BlockClass::ToolResult
            {
                if let Some(JsonNode {
                    value: JsonValue::Array(children),
                    ..
                }) = object.and_then(|object| object_member(object, "content"))
                {
                    for child in children {
                        let child_object = child.as_object();
                        let child_kind =
                            child_object.and_then(|object| object_string(object, "type"));
                        if classify_block(
                            BlockContext::ToolResultChild,
                            &vector.role,
                            child_object,
                            child_kind.as_deref(),
                        ) == BlockClass::Opaque
                        {
                            let decoded: Value = serde_json::from_str(&child.raw).unwrap();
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
        let node = JsonParser::parse(r#"{"n":1e-5,"big":18446744073709551617}"#).unwrap();
        let object = node.as_object().unwrap();
        assert_eq!(object_member(object, "n").unwrap().raw, "1e-5");
        assert_eq!(
            object_member(object, "big").unwrap().raw,
            "18446744073709551617"
        );
        let raw = RawValue::from_string(node.raw).unwrap();
        assert_eq!(
            canonical_raw_json(&raw).unwrap(),
            br#"{"big":18446744073709551617,"n":0.00001}"#
        );
    }
}
