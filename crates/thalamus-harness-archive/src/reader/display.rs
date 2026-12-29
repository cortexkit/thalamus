//! A closed row as an app shows it: the one form that `session.history` has for every runner.

use cortexkit_role_compaction::part::PartBody;
use cortexkit_role_llm_runner::attribution::HostFrame;
use cortexkit_role_llm_runner::display::{DisplayPart, DisplayRow, Limits, TextPart};
use cortexkit_role_llm_runner::read::{HostPart, ToolTime};
use cortexkit_role_llm_runner::run::join_text_parts;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use super::ClosedRow;
use crate::{unsupported, ArchiveError};

/// The display row of `row`, its texts cut to `limits`. Model Runner's library shows the stored
/// message and names its parts; what is recorded beside it is added here.
///
/// The model that wrote a reply isn't stored, so the row leaves it out: absent means unknown.
pub fn display_row(row: &ClosedRow, limits: Option<&Limits>) -> Result<DisplayRow, ArchiveError> {
    let entry = &row.closed.entry;
    let invalid = |what: &str| unsupported(entry.ordinal, format!("invalid {what} fact"));
    let facts = &row.app_facts()?;
    let mut shown = broca_protocol::display::row(&row.app_message()?, entry.ordinal, None, limits);

    let times: Vec<ToolTime> = fact(row, facts, "tool_times")?.unwrap_or_default();
    let mut times = times.into_iter();
    // Up to the frames below, the row has one part for each block.
    for (block, part) in shown.parts.iter_mut().enumerate() {
        match part {
            // The facts have one item for each call, in order.
            DisplayPart::ToolCall(call) => {
                let Some(time) = times.next() else { continue };
                if time.tool_call_id != call.tool_call_id {
                    return Err(invalid("tool_times"));
                }
                // The name that the harness's runner gives readers, where the stored one differs.
                if let Some(name) = time.name {
                    call.name = name;
                }
                call.call_key = time.call_key;
                call.call_carrier = time.call_carrier;
                call.schema_pin = time.schema_pin;
                call.started_at = time.started_at;
                call.finished_at = time.finished_at;
                call.outcome = time.outcome;
                call.output_bytes = time.output_bytes;
                call.unanswered = time.unanswered;
                call.provider_executed = time.provider_executed;
            }
            DisplayPart::File(file) => {
                let part = entry.parts.iter().find(|part| part.id == block.to_string());
                if let Some(PartBody::File(stored)) = part.map(|part| &part.body) {
                    file.filename.clone_from(&stored.name);
                }
            }
            _ => {}
        }
    }
    for part in &mut shown.parts {
        // A result stands on its own block and has the mark of its call.
        if let DisplayPart::ToolResult(result) = part {
            result.provider_executed = entry.parts.iter().any(|part| {
                matches!(&part.body, PartBody::Tool(tool)
                    if tool.provider_executed && tool.call_id == result.tool_call_id)
            });
        }
    }
    let host_parts: Vec<HostPart> = fact(row, facts, "host_parts")?.unwrap_or_default();
    for part in &mut shown.parts {
        let Some(mark) = host_parts.iter().find(|mark| mark.part == part.part()) else {
            continue;
        };
        *part = match &mark.host_code {
            Some(code) => part.clone().with_host_code(code),
            None => part.clone().with_host(true),
        };
    }
    if let Some(frames) = fact::<Vec<HostFrame>>(row, facts, "host_frames")? {
        frame(&mut shown, frames);
    }
    shown.notices = fact(row, facts, "notices")?.unwrap_or_default();
    shown.sender = fact(row, facts, "sender")?;
    shown.client_message_id = fact(row, facts, "client_message_id")?;
    shown.speaks_for = fact(row, facts, "speaks_for")?;
    shown.notice = fact(row, facts, "notice")?.unwrap_or(false);
    shown.keep = fact(row, facts, "keep")?.unwrap_or(false);
    shown.changed_by = fact(row, facts, "changed_by")?.unwrap_or_default();
    shown.rich_ui = fact(row, facts, "rich_ui")?;
    shown.reply_method = fact(row, facts, "reply_method")?;
    shown.turn_end_word = fact(row, facts, "turn_end_word")?;
    shown.model_fallback = fact(row, facts, "model_fallback")?;
    shown.runner_entry = fact(row, facts, "runner_entry")?;
    Ok(shown)
}

fn fact<T: DeserializeOwned>(
    row: &ClosedRow,
    facts: &Map<String, Value>,
    name: &str,
) -> Result<Option<T>, ArchiveError> {
    let stored = facts.get(name).cloned();
    let read = stored.map(serde_json::from_value).transpose();
    read.map_err(|_| unsupported(row.closed.entry.ordinal, format!("invalid {name} fact")))
}

/// Show the host's fixed text around a person's words as parts of its own. The row's text is
/// then the person's words alone. A frame that doesn't fit its text is left out.
fn frame(shown: &mut DisplayRow, frames: Vec<HostFrame>) {
    let mut verified = Vec::new();
    let mut words = Vec::new();
    let mut parts = Vec::with_capacity(shown.parts.len());
    for (block, part) in std::mem::take(&mut shown.parts).into_iter().enumerate() {
        let framed = match &part {
            DisplayPart::Text(text) => frames
                .iter()
                .find(|frame| frame.part as usize == block)
                .and_then(|frame| {
                    let (head, rest) = text.text.split_at_checked(frame.head_bytes as usize)?;
                    let end = rest.len().checked_sub(frame.tail_bytes as usize)?;
                    let (own, tail) = rest.split_at_checked(end)?;
                    Some((frame, text.part.as_str(), head, own, tail))
                }),
            _ => None,
        };
        let Some((frame, key, head, own, tail)) = framed else {
            parts.push(part);
            continue;
        };
        let edge = |name: &str, text: &str| {
            let key = format!("{key}#host_frame:{name}");
            DisplayPart::Text(TextPart::new(key, text)).with_host_code(&frame.code)
        };
        words.push(own.to_owned());
        verified.push(frame.clone());
        parts.extend([
            edge("head", head),
            DisplayPart::Text(TextPart::new(key, own)),
            edge("tail", tail),
        ]);
    }
    shown.parts = parts;
    if !verified.is_empty() {
        shown.text = join_text_parts(words.iter().map(String::as_str));
        shown.host_frames = Some(verified);
    }
}
