//! Pi's journal rows as contract entries (W4.2).
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! The rows are served rows, already carrying any `context_edit` on the active path
//! (llm-runner's `pi_served_body`), in active-path order. Every `message` row is an
//! entry, and so are an extension message (`custom_message`) and a branch summary, which
//! Pi sends the model as user text. A `compaction` row is Pi's marker, and control rows
//! (model and thinking-level changes, context edits, labels) are not entries.
//!
//! Pi stores a tool's result in its own `toolResult` row after the assistant row that
//! called it. That row is an entry with no parts: its result is folded into the call's
//! tool part (contract P3), which stays `running` until the result row is stored.
//! Content blocks come from llm-runner's Pi projection, so a shell run and a branch
//! summary carry the text Pi sends for them.

use std::collections::HashMap;

use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, Opaque, OutputFormat, Part, PartBody, Seal, ToolPart,
    ToolStatus,
};
use cortexkit_role_compaction::read::{Entry, Role, StepUsage};
use serde_json::Value;

use super::session::mapped::{tool_parts, InputsRef};
use super::{Known, Unreadable};
use crate::compaction::pi as journal;

/// Map `rows`, a session's served rows on Pi's active path in order, to entries. The
/// first entry takes ordinal `first_ordinal`. Parts carry no numbers yet (see
/// [`super::number`]).
pub fn entries<R: std::borrow::Borrow<Value>>(
    rows: &[R],
    first_ordinal: u64,
    known: &Known,
) -> Result<Vec<Entry>, Unreadable> {
    let results = results(rows);
    let mut out = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        if let Some(entry) = entry(
            index,
            row.borrow(),
            first_ordinal + out.len() as u64,
            known,
            &results,
        )? {
            out.push(entry);
        }
    }
    Ok(out)
}

/// The `toolResult` rows of `rows`, by the id of the call each answers: where a call's
/// tool part takes its result from.
pub fn results<R: std::borrow::Borrow<Value>>(rows: &[R]) -> HashMap<&str, &Value> {
    rows.iter()
        .map(std::borrow::Borrow::borrow)
        .filter(|row: &&Value| journal::role(row) == Some("toolResult"))
        .filter_map(|row| Some((row["message"]["toolCallId"].as_str()?, &row["message"])))
        .collect()
}

/// Map `row`, the row at `index` of the rows being mapped, to the entry that takes
/// ordinal `ordinal`; `None` for a row that is no entry. `results` are those rows'
/// results ([`results`]). What it reads besides the row is what [`inputs`] lists, so an
/// entry kept from an earlier mapping is reused only while those are unchanged
/// (`super::session::mapped`): a fact read here must be listed there too.
pub fn entry(
    index: usize,
    row: &Value,
    ordinal: u64,
    known: &Known,
    results: &HashMap<&str, &Value>,
) -> Result<Option<Entry>, Unreadable> {
    let Some(host_role) = journal::role(row) else {
        return Ok(None);
    };
    let mid = row["id"].as_str().ok_or_else(|| Unreadable {
        message: format!("#{index}"),
        reason: "row has no id",
    })?;
    let unreadable = |reason| Unreadable {
        message: mid.to_owned(),
        reason,
    };
    let role = match host_role {
        "assistant" => Role::Assistant,
        "system" => Role::System,
        "user" | "toolResult" | "custom" | "branchSummary" | "bashExecution" => Role::User,
        _ => return Err(unreadable("row has a role Pi doesn't send")),
    };
    let written_at = row["timestamp"]
        .as_str()
        .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
        .and_then(|stamp| u64::try_from(stamp.unix_timestamp_nanos().div_euclid(1_000_000)).ok())
        .ok_or_else(|| unreadable("row has no readable timestamp"))?;
    let parts = if host_role == "toolResult" {
        Vec::new()
    } else {
        let blocks = journal::parts(row).map_err(|_| unreadable("row content is malformed"))?;
        blocks
            .iter()
            .filter_map(|(key, block)| part(role.clone(), key, block, results, known))
            .collect()
    };
    let notice = match role {
        Role::User => known.notices.get(mid).cloned(),
        _ => None,
    };
    let speaks_for = match role {
        Role::User => known.speaks_for.get(mid).cloned(),
        _ => None,
    };
    let (usage, generated_under) = match role {
        Role::Assistant => (
            usage(&row["message"]),
            known.generated_under.get(mid).cloned(),
        ),
        _ => (None, None),
    };
    let mut entry = Entry::new(ordinal, mid, role, written_at, parts);
    if let Some(notice) = notice {
        entry = entry.with_notice(notice);
    }
    entry.speaks_for = speaks_for;
    if let Some(usage) = usage {
        entry = entry.with_usage(usage);
    }
    if let Some(view) = generated_under {
        entry = entry.with_generated_under(view);
    }
    Ok(Some(entry))
}

/// What mapping row `mid` to `entry` read besides the row: its notice origin, the agent
/// it speaks for and the view its reply was written under from `known`, and for each
/// tool call, the sends delivered with its result and the result itself from `results`,
/// under the ids [`part`] and [`tool`] read them by: a tool part's id is the call's
/// result id, and its call id the key of its delivered sends.
pub fn inputs<'a>(
    mid: &str,
    entry: Option<&Entry>,
    known: &'a Known,
    results: &HashMap<&str, &'a Value>,
) -> InputsRef<'a> {
    InputsRef {
        notice: known.notices.get(mid),
        speaks_for: known.speaks_for.get(mid),
        generated_under: known.generated_under.get(mid),
        calls: tool_parts(entry)
            .map(|(id, call_id)| (known.delivered.get(call_id), results.get(id).copied()))
            .collect(),
    }
}

/// The part a content block is, or `None` for a text block stored empty: it carries
/// nothing, so it is not a part and takes no number.
fn part(
    role: Role,
    key: &str,
    block: &Value,
    results: &HashMap<&str, &Value>,
    known: &Known,
) -> Option<Part> {
    let text = |text: &str| {
        (!text.is_empty()).then(|| PartBody::Text {
            text: if role == Role::Assistant {
                cortexkit_compaction_view::clean::clean_reply(text).text
            } else {
                text.to_owned()
            },
        })
    };
    if let Some(string) = block.as_str() {
        return Some(Part::new(key, text(string)?));
    }
    let (id, seal, body) = match block["type"].as_str().unwrap_or_default() {
        "text" => (
            key.to_owned(),
            Seal::None,
            text(block["text"].as_str().unwrap_or_default())?,
        ),
        "image" => (key.to_owned(), Seal::None, PartBody::File(image(block))),
        "thinking" => {
            let visible = block["thinking"].as_str().unwrap_or_default();
            let signed = block["thinkingSignature"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
                || block["redacted"] == true;
            (
                key.to_owned(),
                if signed { Seal::Signed } else { Seal::None },
                PartBody::Reasoning {
                    text: (!visible.is_empty()).then(|| visible.to_owned()),
                    text_bytes: Some(visible.len() as u64),
                },
            )
        }
        "toolCall" => {
            let call_id = block["id"].as_str().unwrap_or(key).to_owned();
            let tool = tool(block, results.get(call_id.as_str()).copied(), known);
            (call_id, Seal::None, PartBody::Tool(tool))
        }
        other => (
            key.to_owned(),
            Seal::None,
            PartBody::Opaque(Opaque::new(format!("pi.{other}"))),
        ),
    };
    Some(Part::new(id, body).with_seal(seal))
}

/// A tool call with its result, from the `toolResult` row Pi stored for it, when there
/// is one yet. Pi sends the result's text blocks and images; the text blocks are joined
/// into the output with a newline between them.
fn tool(call: &Value, result: Option<&Value>, known: &Known) -> ToolPart {
    let call_id = call["id"].as_str().unwrap_or_default().to_owned();
    let (status, output, attachments) = match result {
        None => (ToolStatus::Running, None, Vec::new()),
        Some(result) => {
            let blocks = result["content"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let output = match &result["content"] {
                Value::String(text) => text.clone(),
                _ => blocks
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .filter_map(|block| block["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n"),
            };
            let attachments = blocks
                .iter()
                .enumerate()
                .filter(|(_, block)| block["type"] == "image")
                .map(|(index, block)| {
                    Attachment::new(index.to_string(), AttachmentItem::File(image(block)))
                })
                .collect();
            let status = if result["isError"] == true {
                ToolStatus::Error
            } else {
                ToolStatus::Completed
            };
            (status, Some(output), attachments)
        }
    };
    let delivered = known.delivered.get(&call_id).cloned().unwrap_or_default();
    let mut tool = ToolPart::new(
        call_id,
        call["name"].as_str().unwrap_or_default(),
        call["arguments"].clone(),
        status,
    )
    .with_output_format(OutputFormat::Text)
    .with_attachments(attachments)
    .with_delivered(delivered);
    if let Some(output) = output {
        tool = tool
            .with_output_bytes(output.len() as u64)
            .with_output(output);
    }
    tool
}

/// An image block, which Pi carries as base64 bytes.
fn image(block: &Value) -> FileMedia {
    let data = block["data"].as_str().unwrap_or_default();
    let padding = data.bytes().rev().take_while(|&b| b == b'=').count() as u64;
    let size = (data.len() as u64 / 4 * 3).checked_sub(padding);
    FileMedia::inline(block["mimeType"].as_str().unwrap_or_default(), size)
}

/// The counts Pi stored for an assistant step. Pi stores all four as 0 when the provider
/// reported none, so all-zero counts are unknown (contract W3.7).
fn usage(message: &Value) -> Option<StepUsage> {
    let counts = &message["usage"];
    let read = |key: &str| counts[key].as_u64().unwrap_or(0);
    let (input, cache_read, cache_write, output) = (
        read("input"),
        read("cacheRead"),
        read("cacheWrite"),
        read("output"),
    );
    if input + cache_read + cache_write + output == 0 {
        return None;
    }
    let known = |n: u64| Some(n).filter(|&n| n > 0);
    let mut usage = StepUsage::new();
    usage.prompt_tokens = known(input + cache_read + cache_write);
    usage.cache_read_tokens = known(cache_read);
    usage.cache_write_tokens = known(cache_write);
    usage.output_tokens = known(output);
    usage.reasoning_tokens = known(read("reasoning"));
    Some(usage)
}

#[cfg(test)]
mod tests;
