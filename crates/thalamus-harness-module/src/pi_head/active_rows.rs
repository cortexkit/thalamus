//! Encode selected history as Pi appendMessage values and their block origins.

use std::collections::{BTreeMap, HashSet};
use std::slice::Iter;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::harness_move::{
    Entry, FilePart, OutputFormat, Part, ResultSlot, Role, Seal, Signature, ToolPart, ToolStatus,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

type Origin = (u64, String, bool);
type Row = (Value, Vec<Origin>);

/// Return messages for an existing Pi session without constructing journal rows.
/// Each origin identifies the owning source part and whether this is its result block.
pub fn encode(
    entries: &[Entry],
    _session_id: &str,
    provider: &str,
    model: &str,
    _cwd: &str,
    media: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<Row>, String> {
    let api = match provider {
        "anthropic" => "anthropic-messages",
        "openai" => "openai-responses",
        _ => return Err("unsupported Pi provider".into()),
    };
    if entries
        .windows(2)
        .any(|w| w[0].source_entry >= w[1].source_entry)
    {
        return Err("source entries are not strictly increasing".into());
    }

    let mut next = entries.iter();
    let mut rows = Vec::new();
    while let Some(entry) = next.next() {
        let at_ms = entry_timestamp(entry)?;
        let assistant = match entry.role {
            Role::User => false,
            Role::Assistant => true,
            Role::Tool => return Err("orphan tool result carrier".into()),
            _ => return Err("unsupported Pi message role".into()),
        };
        if entry.parts.is_empty() {
            return Err("empty Pi message".into());
        }

        let owner = entry.source_entry;
        let mut content = Vec::with_capacity(entry.parts.len());
        let mut origins = Vec::with_capacity(entry.parts.len());
        let mut part_ids = HashSet::new();
        let mut calls = Vec::new();
        for (index, part) in entry.parts.iter().enumerate() {
            if !part_ids.insert(part.id()) {
                return Err("duplicate part ID in Pi message".into());
            }
            let block = match part {
                Part::Text(text) => {
                    check_part(text.seal, text.omitted, &text.signature)?;
                    if text.text.is_empty() {
                        return Err("empty text block in Pi message".into());
                    }
                    text_block(&text.text)
                }
                Part::File(file) if !assistant => {
                    check_part(file.seal, file.omitted, &file.signature)?;
                    image_block(file, media)?
                }
                Part::Tool(tool) if assistant => {
                    check_part(tool.seal, tool.omitted, &tool.signature)?;
                    let call = Call::new(tool, format!("call_{owner}_{index}"))?;
                    let block = json!({
                        "type": "toolCall", "id": call.alias,
                        "name": tool.name, "arguments": tool.input,
                    });
                    calls.push(call);
                    block
                }
                _ => return Err("unsupported Pi content for message role".into()),
            };
            content.push(block);
            origins.push((owner, part.id().to_owned(), false));
        }

        let message = if assistant {
            json!({
                "role": "assistant", "content": content, "timestamp": at_ms,
                "api": api, "provider": provider, "model": model,
                "stopReason": if calls.is_empty() { "stop" } else { "toolUse" },
                "usage": {
                    "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                    "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0},
                },
            })
        } else {
            json!({"role": "user", "content": content, "timestamp": at_ms})
        };

        let result_at = result_timestamp(&mut calls, &mut next, at_ms)?;
        rows.push((message, origins));
        rows.extend(calls.into_iter().map(|call| call.result(owner, result_at)));
    }
    Ok(rows)
}

fn entry_timestamp(entry: &Entry) -> Result<i64, String> {
    if entry.source_mid.is_empty() {
        return Err("source message ID is empty".into());
    }
    // Pi stores a JavaScript number, which must survive a JSON round trip.
    const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
    entry
        .at_ms
        .filter(|ms| (0..=MAX_SAFE_INTEGER).contains(ms))
        .ok_or_else(|| {
            format!(
                "invalid Pi timestamp at source entry {}",
                entry.source_entry
            )
        })
}

fn check_part(seal: Seal, omitted: bool, signature: &Option<Signature>) -> Result<(), String> {
    if seal != Seal::None || omitted || signature.is_some() {
        return Err("sealed, signed or omitted source part".into());
    }
    Ok(())
}

fn text_block(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

fn image_block(file: &FilePart, media: &BTreeMap<String, Vec<u8>>) -> Result<Value, String> {
    if file.mime != "image/png" || file.reasoning {
        return Err("unsupported Pi image part".into());
    }
    let bytes = media.get(&file.media_ref).ok_or("missing Pi image bytes")?;
    if bytes.len() as u64 != file.bytes || format!("{:x}", Sha256::digest(bytes)) != file.sha256 {
        return Err("Pi image bytes do not match their source metadata".into());
    }
    if bytes.len() < 24
        || !bytes.starts_with(b"\x89PNG\r\n\x1a\n")
        || bytes.get(12..16) != Some(b"IHDR")
    {
        return Err("invalid Pi PNG header".into());
    }
    Ok(json!({"type": "image", "mimeType": file.mime, "data": STANDARD.encode(bytes)}))
}

struct Call<'a> {
    tool: &'a ToolPart,
    alias: String,
    output: &'a str,
    is_error: bool,
    slot: Option<ResultSlot>,
}

impl<'a> Call<'a> {
    fn new(tool: &'a ToolPart, alias: String) -> Result<Self, String> {
        let is_error = match tool.status {
            ToolStatus::Completed => false,
            ToolStatus::Error => true,
            _ => return Err("unsupported Pi tool status".into()),
        };
        if tool.provider_executed || tool.approval.is_some() || !tool.delivered.is_empty() {
            return Err("unsupported Pi tool execution metadata".into());
        }
        if tool.output_format != Some(OutputFormat::Text)
            || tool.output_parts.is_some()
            || tool.attachments.is_some()
        {
            return Err("Pi requires a scalar text tool result".into());
        }
        let output = tool
            .output
            .as_deref()
            .ok_or("missing Pi tool result text")?;
        if tool
            .output_bytes
            .is_some_and(|bytes| bytes != output.len() as u64)
        {
            return Err("Pi tool result byte count does not match output".into());
        }
        let slot = tool.result_slot().map_err(|why| why.as_str().to_owned())?;
        Ok(Self {
            tool,
            alias,
            output,
            is_error,
            slot,
        })
    }

    fn result(self, owner: u64, timestamp: i64) -> Row {
        (
            json!({
                "role": "toolResult", "toolCallId": self.alias, "toolName": self.tool.name,
                "content": [text_block(self.output)], "isError": self.is_error, "timestamp": timestamp,
            }),
            vec![(owner, self.tool.id.clone(), true)],
        )
    }
}

fn result_timestamp(
    calls: &mut [Call<'_>],
    next: &mut Iter<'_, Entry>,
    assistant_at: i64,
) -> Result<i64, String> {
    if calls.iter().all(|call| call.slot.is_none()) {
        return Ok(assistant_at);
    }
    if calls.iter().any(|call| call.slot.is_none()) {
        return Err("mixed inline and indexed Pi tool results".into());
    }
    let carrier = next
        .next()
        .filter(|entry| entry.role == Role::Tool && entry.parts.is_empty())
        .ok_or("indexed Pi tool results require an adjacent empty tool carrier")?;

    // The call blocks are already in source order. Only sort the separate results.
    calls.sort_unstable_by_key(|call| call.slot.as_ref().map(|slot| slot.index));
    if !calls.iter().enumerate().all(|(index, call)| {
        call.slot.as_ref().is_some_and(|slot| {
            slot.source_entry == carrier.source_entry && slot.index == index as u64
        })
    }) {
        return Err("indexed Pi tool results must fill consecutive slots of their carrier".into());
    }
    entry_timestamp(carrier)
}

#[cfg(test)]
mod tests;
