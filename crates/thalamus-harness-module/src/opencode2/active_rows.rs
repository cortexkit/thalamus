//! In-memory OpenCode 2 import messages for portable conversation entries.

use super::{message_id, DEFAULT_AGENT};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::{
    content_digest::sha256_hex,
    harness_move::{Entry, FilePart, OutputFormat, Part, Role, Seal, ToolPart, ToolStatus},
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};

pub type Origin = (u64, String, bool);
pub type Row = (Value, Vec<Origin>);

/// Build full v2 import messages, with one origin per native content slot.
/// OpenCode stores each tool result inside its call, so no origin is result-only.
pub fn encode(
    entries: &[Entry],
    session_id: &str,
    provider: &str,
    model: &str,
    _cwd: &str,
    media: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<Row>, String> {
    let mut previous = None;
    for entry in entries {
        if previous.is_some_and(|ordinal| entry.source_entry <= ordinal) {
            return Err(format!(
                "entry {} is not in source order",
                entry.source_entry
            ));
        }
        if entry.source_mid.is_empty() {
            return Err(format!(
                "entry {} has no source message ID",
                entry.source_entry
            ));
        }
        previous = Some(entry.source_entry);
    }

    let mut rows = Vec::with_capacity(entries.len());
    let mut entries = entries.iter().peekable();
    while let Some(entry) = entries.next() {
        match entry.role {
            Role::User | Role::Assistant => (),
            Role::Tool => {
                return Err(format!(
                    "orphan tool carrier at entry {}",
                    entry.source_entry
                ))
            }
            _ => return Err(format!("unsupported role at entry {}", entry.source_entry)),
        }
        let created = native_time(entry)?;
        let origins = origins(entry)?;
        let row = if entry.role == Role::User {
            user_row(entry, session_id, created, media)?
        } else {
            let result_time = match indexed_result_time(entry, entries.peek().copied())? {
                Some(time) => {
                    entries.next();
                    time
                }
                None => created,
            };
            assistant_row(entry, session_id, provider, model, created, result_time)?
        };
        rows.push((row, origins));
    }
    Ok(rows)
}

fn origins(entry: &Entry) -> Result<Vec<Origin>, String> {
    if entry.parts.is_empty() {
        return Err(format!("entry {} has no parts", entry.source_entry));
    }
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(entry.parts.len());
    for part in &entry.parts {
        let (seal, omitted, signed) = match part {
            Part::Text(p) if !p.text.is_empty() => (p.seal, p.omitted, p.signature.is_some()),
            Part::File(p) if !p.reasoning => (p.seal, p.omitted, p.signature.is_some()),
            Part::Tool(p) => (p.seal, p.omitted, p.signature.is_some()),
            _ => return Err(format!("unsupported part in entry {}", entry.source_entry)),
        };
        let id = part.id();
        if seal != Seal::None || omitted || signed {
            return Err(format!(
                "part {id} in entry {} is sealed, signed or omitted",
                entry.source_entry
            ));
        }
        if !seen.insert(id) {
            return Err(format!(
                "duplicate part {id} in entry {}",
                entry.source_entry
            ));
        }
        out.push((entry.source_entry, id.to_owned(), false));
    }
    Ok(out)
}

fn user_row(
    entry: &Entry,
    session_id: &str,
    created: i64,
    media: &BTreeMap<String, Vec<u8>>,
) -> Result<Value, String> {
    let mut text = "";
    let mut files = Vec::new();
    for (index, part) in entry.parts.iter().enumerate() {
        match part {
            Part::Text(p) if index == 0 => text = &p.text,
            Part::File(p) => files.push(inline_png(media, p)?),
            _ => {
                return Err(format!(
                    "user entry {} needs at most one leading text part followed by files",
                    entry.source_entry
                ))
            }
        }
    }
    Ok(json!({
        "type": "user", "id": message_id(), "sessionID": session_id,
        "time": {"created": created}, "text": text, "files": files,
    }))
}

fn native_time(entry: &Entry) -> Result<i64, String> {
    let Some(ms) = entry.at_ms else {
        return Err(format!("entry {} has no timestamp", entry.source_entry));
    };
    // OpenCode numbers are doubles. Widen before comparing so rounding i64::MAX up
    // to 2^63 cannot appear exact through a saturating cast back to i64.
    if ms < 0 || (ms as f64) as i128 != i128::from(ms) {
        return Err(format!(
            "entry {} timestamp is not an exact OpenCode millisecond",
            entry.source_entry
        ));
    }
    Ok(ms)
}

fn inline_png(media: &BTreeMap<String, Vec<u8>>, file: &FilePart) -> Result<Value, String> {
    let media_ref = &file.media_ref;
    let bytes = media
        .get(media_ref)
        .ok_or_else(|| format!("missing inline media {media_ref}"))?;
    if file.mime != "image/png"
        || usize::try_from(file.bytes).ok() != Some(bytes.len())
        || bytes.len() < 24
        || !bytes.starts_with(b"\x89PNG\r\n\x1a\n")
        || &bytes[12..16] != b"IHDR"
        || sha256_hex(bytes) != file.sha256
    {
        return Err(format!("invalid inline PNG {media_ref}"));
    }
    Ok(json!({"mime": file.mime, "data": STANDARD.encode(bytes), "source": {"type": "inline"}}))
}

fn indexed_result_time(entry: &Entry, next: Option<&Entry>) -> Result<Option<i64>, String> {
    let calls = entry.parts.iter().filter_map(|part| match part {
        Part::Tool(call) => Some(call),
        _ => None,
    });
    let count = calls.clone().count();
    let mut slots = HashSet::new();
    let mut carrier = None;
    for call in calls {
        let slot = call.result_slot().map_err(|_| {
            format!(
                "partial result coordinates for part {} in entry {}",
                call.id, entry.source_entry
            )
        })?;
        let Some(slot) = slot else { continue };
        carrier = Some(
            next.filter(|next| {
                next.source_entry == slot.source_entry
                    && next.role == Role::Tool
                    && next.parts.is_empty()
            })
            .ok_or_else(|| {
                format!(
                    "entry {} does not name its next empty tool carrier",
                    entry.source_entry
                )
            })?,
        );
        if !usize::try_from(slot.index).is_ok_and(|index| index < count)
            || !slots.insert(slot.index)
        {
            return Err(format!(
                "invalid result slot {} for entry {}",
                slot.index, entry.source_entry
            ));
        }
    }
    // Distinct in-range slots form a permutation only when every call has a slot.
    if carrier.is_some() && slots.len() != count {
        return Err(format!(
            "entry {} mixes inline and indexed results",
            entry.source_entry
        ));
    }
    carrier.map(native_time).transpose()
}

fn assistant_row(
    entry: &Entry,
    session_id: &str,
    provider: &str,
    model: &str,
    created: i64,
    result_time: i64,
) -> Result<Value, String> {
    let mut content = Vec::with_capacity(entry.parts.len());
    let mut finish = "stop";
    for (index, part) in entry.parts.iter().enumerate() {
        let block = match part {
            Part::Text(p) => json!({"type": "text", "text": p.text}),
            Part::Tool(p) => {
                finish = "tool-calls";
                json!({
                    "type": "tool", "id": format!("call_{}_{index}", entry.source_entry),
                    "name": p.name, "executed": false, "state": tool_state(p)?,
                    "time": {"created": created, "ran": result_time, "completed": result_time},
                })
            }
            _ => {
                return Err(format!(
                    "unsupported assistant part in entry {}",
                    entry.source_entry
                ))
            }
        };
        content.push(block);
    }
    Ok(json!({
        "type": "assistant", "id": message_id(), "sessionID": session_id,
        "time": {"created": created, "completed": created}, "content": content,
        "model": {"providerID": provider, "id": model}, "agent": DEFAULT_AGENT,
        "finish": finish, "cost": 0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
    }))
}

fn tool_state(call: &ToolPart) -> Result<Value, String> {
    if call.provider_executed
        || call.approval.is_some()
        || !call.delivered.is_empty()
        || call.output_parts.is_some()
        || call.attachments.is_some()
        || call.output_format != Some(OutputFormat::Text)
    {
        return Err(format!("unsupported tool result for part {}", call.id));
    }
    let output = call
        .output
        .as_deref()
        .ok_or_else(|| format!("part {} has no scalar tool output", call.id))?;
    if call
        .output_bytes
        .is_some_and(|bytes| usize::try_from(bytes).ok() != Some(output.len()))
    {
        return Err(format!(
            "part {} has an inconsistent tool output size",
            call.id
        ));
    }
    match call.status {
        ToolStatus::Completed => Ok(json!({
            "status": "completed", "input": call.input,
            "content": [{"type": "text", "text": output}],
        })),
        ToolStatus::Error => Ok(json!({
            "status": "error", "input": call.input,
            "error": {"type": "tool.error", "message": output},
        })),
        _ => Err(format!("unsupported tool status for part {}", call.id)),
    }
}

#[cfg(test)]
mod tests;
