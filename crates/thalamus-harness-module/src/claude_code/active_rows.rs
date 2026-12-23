//! Encode portable history as Claude Code conversation rows, without touching a journal.

use std::collections::{BTreeMap, HashSet};
use std::slice::Iter;

use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::harness_move::{
    Entry, FilePart, OutputFormat, Part, ResultSlot, Role, Seal, TextPart, ToolPart, ToolStatus,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::process::PINNED_VERSION;

/// A native slot's source ordinal, part ID, and whether it is a separate tool result.
pub type Origin = (u64, String, bool);
pub type Row = (Value, Vec<Origin>);

/// Return conversation rows and their origins in native block order. Claude Code
/// records the target model, but has no provider field in these rows.
pub fn encode(
    entries: &[Entry],
    session_id: &str,
    _provider: &str,
    model: &str,
    cwd: &str,
    media: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<Row>, String> {
    if entries
        .windows(2)
        .any(|pair| pair[0].source_entry >= pair[1].source_entry)
    {
        return Err("source entries must be strictly increasing".into());
    }

    let mut encoder = Encoder {
        session_id,
        model,
        cwd,
        parent: None,
        rows: Vec::new(),
    };
    let mut entries = entries.iter();
    while let Some(entry) = entries.next() {
        encoder
            .entry(entry, &mut entries, media)
            .map_err(|why| format!("source entry {}: {why}", entry.source_entry))?;
    }
    Ok(encoder.rows)
}

struct Encoder<'a> {
    session_id: &'a str,
    model: &'a str,
    cwd: &'a str,
    parent: Option<Uuid>,
    rows: Vec<Row>,
}

impl Encoder<'_> {
    fn entry(
        &mut self,
        entry: &Entry,
        following: &mut Iter<'_, Entry>,
        media: &BTreeMap<String, Vec<u8>>,
    ) -> Result<(), String> {
        let timestamp = timestamp(entry)?;
        match entry.role {
            Role::User | Role::Assistant => {}
            Role::Tool => return Err("orphan tool result carrier".into()),
            _ => return Err("unsupported entry role".into()),
        }
        if entry.parts.is_empty() {
            return Err("empty conversation entry".into());
        }
        let mut ids = HashSet::new();
        if entry.parts.iter().any(|part| !ids.insert(part.id())) {
            return Err("duplicate part ID".into());
        }

        if entry.role == Role::User {
            let mut blocks = Vec::new();
            let mut origins = Vec::new();
            for part in &entry.parts {
                blocks.push(match part {
                    Part::Text(text) => text_block(text)?,
                    Part::File(file) => image_block(file, media)?,
                    _ => return Err("unsupported user part".into()),
                });
                origins.push((entry.source_entry, part.id().to_owned(), false));
            }
            let row = self.user_row(&timestamp, blocks);
            self.rows.push((row, origins));
            Ok(())
        } else {
            self.assistant(entry, &timestamp, following)
        }
    }

    fn base_row(&mut self, kind: &str, timestamp: &str) -> Value {
        let uuid = Uuid::new_v4();
        let parent = self.parent.replace(uuid);
        json!({
            "type": kind, "uuid": uuid, "parentUuid": parent, "sessionId": self.session_id,
            "cwd": self.cwd, "version": PINNED_VERSION, "timestamp": timestamp,
            "isSidechain": false,
        })
    }

    fn user_row(&mut self, timestamp: &str, blocks: Vec<Value>) -> Value {
        let mut row = self.base_row("user", timestamp);
        row["promptId"] = json!(Uuid::new_v4());
        row["message"] = json!({"role": "user", "content": blocks});
        row
    }

    fn assistant(
        &mut self,
        entry: &Entry,
        at: &str,
        following: &mut Iter<'_, Entry>,
    ) -> Result<(), String> {
        let group = format!("move_{}", Uuid::new_v4());
        let stop = if entry.parts.iter().any(|part| matches!(part, Part::Tool(_))) {
            "tool_use"
        } else {
            "end_turn"
        };
        let mut results = Vec::new();
        let mut last_tool_row = None;
        for (index, part) in entry.parts.iter().enumerate() {
            let mut row = self.base_row("assistant", at);
            let block = match part {
                Part::Text(text) => text_block(text)?,
                Part::Tool(tool) => {
                    let alias = format!("call_{}_{index}", entry.source_entry);
                    results.push(CallResult::new(entry.source_entry, tool, &alias)?);
                    last_tool_row = self.parent;
                    json!({"type": "tool_use", "id": alias, "name": tool.name, "input": tool.input})
                }
                _ => return Err("unsupported assistant part".into()),
            };
            row["apiBlockIndex"] = json!(index);
            row["message"] = json!({
                "id": group, "model": self.model, "type": "message", "role": "assistant",
                "content": [block], "stop_reason": stop, "stop_sequence": null, "stop_details": null,
            });
            self.rows
                .push((row, vec![(entry.source_entry, part.id().to_owned(), false)]));
        }

        if let Some(last_tool_row) = last_tool_row {
            let result_at = result_timestamp(&mut results, following)?;
            let (blocks, origins) = results.into_iter().map(|r| (r.block, r.origin)).unzip();
            let mut row = self.user_row(result_at.as_deref().unwrap_or(at), blocks);
            row["sourceToolAssistantUUID"] = json!(last_tool_row);
            self.rows.push((row, origins));
        }
        Ok(())
    }
}

fn timestamp(entry: &Entry) -> Result<String, String> {
    if entry.source_mid.is_empty() {
        return Err("empty source message ID".into());
    }
    let ms = entry
        .at_ms
        .filter(|&ms| ms >= 0)
        .ok_or("missing or negative source timestamp")?;
    // UTC has no offset to account for, so use the full four-digit year range
    // the journal reader supports rather than reserving room for offset conversion.
    jiff::civil::date(1970, 1, 1)
        .at(0, 0, 0, 0)
        .checked_add(jiff::SignedDuration::from_millis(ms))
        .map(|at| format!("{at}Z"))
        .map_err(|why| format!("unrepresentable source timestamp: {why}"))
}

fn check_part(seal: Seal, omitted: bool, signed: bool) -> Result<(), String> {
    if seal != Seal::None || omitted || signed {
        return Err("sealed, omitted or signed part".into());
    }
    Ok(())
}

fn text_block(part: &TextPart) -> Result<Value, String> {
    check_part(part.seal, part.omitted, part.signature.is_some())?;
    if part.text.is_empty() {
        return Err("empty text part".into());
    }
    Ok(json!({"type": "text", "text": part.text}))
}

fn image_block(part: &FilePart, media: &BTreeMap<String, Vec<u8>>) -> Result<Value, String> {
    check_part(part.seal, part.omitted, part.signature.is_some())?;
    if part.mime != "image/png" || part.reasoning {
        return Err("only non-reasoning PNG images are supported".into());
    }
    let bytes = media.get(&part.media_ref).ok_or("missing PNG media")?;
    if bytes.len() as u64 != part.bytes || format!("{:x}", Sha256::digest(bytes)) != part.sha256 {
        return Err("PNG media size or digest does not match".into());
    }
    if bytes.len() < 24
        || !bytes.starts_with(b"\x89PNG\r\n\x1a\n")
        || bytes.get(12..16) != Some(b"IHDR")
    {
        return Err("invalid PNG header".into());
    }
    Ok(json!({
        "type": "image",
        "source": {"type": "base64", "media_type": "image/png", "data": STANDARD.encode(bytes)},
    }))
}

struct CallResult {
    slot: Option<ResultSlot>,
    block: Value,
    origin: Origin,
}

impl CallResult {
    fn new(source_entry: u64, tool: &ToolPart, alias: &str) -> Result<Self, String> {
        check_part(tool.seal, tool.omitted, tool.signature.is_some())?;
        let is_error = match tool.status {
            ToolStatus::Completed => false,
            ToolStatus::Error => true,
            _ => return Err("unsupported tool status".into()),
        };
        if tool.provider_executed || tool.approval.is_some() || !tool.delivered.is_empty() {
            return Err("provider execution, approval or delivered sends are not portable".into());
        }
        if tool.output_format != Some(OutputFormat::Text)
            || tool.output_parts.is_some()
            || tool.attachments.is_some()
        {
            return Err("tool output must be scalar text without attachments".into());
        }
        let output = tool.output.as_deref().ok_or("missing scalar tool output")?;
        if tool
            .output_bytes
            .is_some_and(|bytes| bytes != output.len() as u64)
        {
            return Err("tool output byte count does not match".into());
        }
        let slot = tool
            .result_slot()
            .map_err(|_| "partial result coordinates")?;
        let mut block = json!({"type": "tool_result", "tool_use_id": alias, "content": output});
        if is_error {
            block["is_error"] = json!(true);
        }
        Ok(Self {
            slot,
            block,
            origin: (source_entry, tool.id.clone(), true),
        })
    }
}

fn result_timestamp(
    results: &mut [CallResult],
    following: &mut Iter<'_, Entry>,
) -> Result<Option<String>, String> {
    if results.iter().all(|result| result.slot.is_none()) {
        return Ok(None);
    }

    let carrier = following
        .next()
        .filter(|entry| entry.role == Role::Tool && entry.parts.is_empty())
        .ok_or("indexed results require an immediately following empty tool carrier")?;
    // Sorting only the result blocks leaves calls in their original assistant positions.
    results.sort_unstable_by_key(|result| result.slot.as_ref().map(|slot| slot.index));
    for (index, result) in results.iter().enumerate() {
        let slot = result
            .slot
            .as_ref()
            .ok_or("mixed inline and indexed results")?;
        if slot.source_entry != carrier.source_entry || slot.index != index as u64 {
            return Err(
                "results must name the next carrier and fill its slots exactly once".into(),
            );
        }
    }
    timestamp(carrier)
        .map(Some)
        .map_err(|why| format!("tool carrier {}: {why}", carrier.source_entry))
}

#[cfg(test)]
mod tests;
