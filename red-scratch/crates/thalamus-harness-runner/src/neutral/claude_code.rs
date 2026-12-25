//! Claude Code's history as contract entries (W4.2), under the `anthropic-messages`
//! profile.
//!
//! Rule ids such as W4.6 name rules of the compaction contract; the `neutral` module's doc
//! says where they are defined.
//!
//! The rows are the session's history as the host reads it from Claude Code's session
//! file (`claude_code::journal::Journal::transcript`), in order: a `message` row for each
//! message Claude Code sent the model, its Messages API message in the form the runner
//! serves it, and a `compaction` row for each marker the runner had Claude Code write.
//! Every message row is an entry. A compaction row is the host's marker and no entry: the
//! marker and the `/compact` command's records Claude Code merged into the next message
//! are already out of that message's row, so the entries after a marker are the messages
//! they would have been without it, numbered on from the ones before.
//!
//! - A `tool_use` block and the `tool_result` block answering it in the next message are
//!   one tool part at the call's position, which the runner keys by the call key
//!   `<answer id>/<tool_use id>` ([`call_key`]). The result's block is no part of its own
//!   message, which is still an entry.
//! - Text blocks are text parts (an answer's cleaned of tag notation, W4.6); a text block
//!   stored empty carries nothing and is no part. Image and document blocks are file
//!   parts, thinking is reasoning (signed when it carries a signature), and any other
//!   block is opaque.
//! - A steer Claude Code merged into a tool result's message is a text part of that
//!   message: the entry the runner recorded the steer's landing in.
//! - Claude Code's own `system` message, empty once the module's Claude Code plugin
//!   (`claude-code-plugin/thalamus`) has taken out the text Claude Code adds there on
//!   its own, is an entry with no parts.
//!
//! Part ids are each block's position in its message as served (string content is one
//! block, at 0), and a tool part's is its `tool_use` id ([`part_ids`]).

use std::collections::HashMap;

use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, Opaque, OutputFormat, Part, PartBody, Seal, ToolPart,
    ToolStatus, Transport,
};
use cortexkit_role_compaction::read::{Entry, HostFrame, Role, StepUsage};
use serde_json::Value;

use super::session::mapped::{tool_parts, InputsRef};
use super::{Known, Unreadable};

/// Map `rows`, a session's history in order, to entries. The first entry takes ordinal
/// `first_ordinal`. Parts carry no numbers yet (see [`super::number`]).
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

/// The key the runner keeps a call's delivered sends under: the id of the answer that
/// made the call, then its `tool_use` id, as the host keys the call's run.
pub fn call_key(mid: &str, call_id: &str) -> String {
    format!("{mid}/{call_id}")
}

/// The `tool_result` blocks of `rows`, by the call key of the call each answers: a
/// message's results answer the calls of the answer right before it.
pub fn results<R: std::borrow::Borrow<Value>>(rows: &[R]) -> HashMap<String, &Value> {
    let mut out = HashMap::new();
    for pair in rows.windows(2) {
        let (call, answer) = (pair[0].borrow(), pair[1].borrow());
        if !is_message(call, "assistant") || !is_message(answer, "user") {
            continue;
        }
        let Some(mid) = call["id"].as_str() else {
            continue;
        };
        let calls: Vec<&str> = blocks(&call["message"])
            .iter()
            .filter(|block| block["type"] == "tool_use")
            .filter_map(|block| block["id"].as_str())
            .collect();
        for block in blocks(&answer["message"]) {
            let Some(id) = block["tool_use_id"].as_str() else {
                continue;
            };
            if block["type"] == "tool_result" && calls.contains(&id) {
                out.insert(call_key(mid, id), block);
            }
        }
    }
    out
}

/// Whether `row` is a message row of `role`.
fn is_message(row: &Value, role: &str) -> bool {
    row["type"] == "message" && row["role"] == role
}

/// `message`'s content as blocks: string content is one text block.
fn blocks(message: &Value) -> &[Value] {
    message["content"].as_array().map_or(&[], Vec::as_slice)
}

/// The id of the part each block of `message` (a Messages API message in its served form)
/// is, in order: its position, a `tool_use` block's id, and `None` for a block that is no
/// part of the message (a `tool_result`, which is part of its call's tool part, and a
/// text block stored empty). String content is one block, at position 0.
pub fn part_ids(message: &Value) -> Vec<Option<String>> {
    match &message["content"] {
        Value::String(text) => vec![(!text.is_empty()).then(|| "0".to_owned())],
        Value::Array(blocks) => blocks
            .iter()
            .enumerate()
            .map(|(at, block)| part_id(at, block))
            .collect(),
        _ => Vec::new(),
    }
}

/// The id of the part block `block`, at position `at` of its message, is ([`part_ids`]).
fn part_id(at: usize, block: &Value) -> Option<String> {
    match block["type"].as_str().unwrap_or_default() {
        "tool_result" => None,
        "tool_use" => Some(block["id"].as_str().unwrap_or_default().to_owned()),
        "text" if block["text"].as_str().unwrap_or_default().is_empty() => None,
        _ => Some(at.to_string()),
    }
}

/// Map `row`, the row at `index` of the rows being mapped, to the entry that takes
/// ordinal `ordinal`; `None` for a row that is no entry. `results` are those rows' tool
/// results ([`results`]). What it reads besides the row is what [`inputs`] lists, so an
/// entry kept from an earlier mapping is reused only while those are unchanged
/// (`super::session::mapped`): a fact read here must be listed there too.
pub fn entry(
    index: usize,
    row: &Value,
    ordinal: u64,
    known: &Known,
    results: &HashMap<String, &Value>,
) -> Result<Option<Entry>, Unreadable> {
    if row["type"] == "compaction" {
        return Ok(None);
    }
    let mid = row["id"].as_str().ok_or_else(|| Unreadable {
        message: format!("#{index}"),
        reason: "row has no id",
    })?;
    let unreadable = |reason| Unreadable {
        message: mid.to_owned(),
        reason,
    };
    if row["type"] != "message" {
        return Err(unreadable("row of a kind this runner doesn't know"));
    }
    let role = match row["role"].as_str() {
        Some("user") => Role::User,
        Some("assistant") => Role::Assistant,
        Some("system") => Role::System,
        _ => return Err(unreadable("message has a role Claude Code doesn't send")),
    };
    let written_at = row["time"]["created"]
        .as_u64()
        .ok_or_else(|| unreadable("message has no time"))?;
    let message = &row["message"];
    let parts = match &message["content"] {
        Value::String(text) => text_part("0", text, &role).into_iter().collect(),
        Value::Array(blocks) => blocks
            .iter()
            .enumerate()
            .filter_map(|(at, block)| part(mid, &role, at, block, results, known))
            .collect(),
        Value::Null => Vec::new(),
        _ => return Err(unreadable("message content is malformed")),
    };
    let mut entry = Entry::new(
        ordinal,
        mid,
        role.clone(),
        known.written_at(mid, written_at),
        parts,
    );
    if let Some(facts) = known.host_frames.get(mid) {
        let verified = |fact: &cortexkit_role_llm_runner::attribution::HostFrame| {
            let frame = HostFrame::new(
                fact.part.to_string(),
                &fact.code,
                fact.head_bytes,
                fact.tail_bytes,
            );
            frame.words(&entry).is_some().then_some(frame)
        };
        match facts {
            super::FrameFacts::Single(fact) => {
                if let Some(frame) = verified(fact) {
                    entry = entry.with_host_frame(frame, true).map_err(unreadable)?;
                }
            }
            super::FrameFacts::List(facts) => {
                let frames = facts.iter().filter_map(verified).collect();
                entry = entry.with_host_frames(frames, true).map_err(unreadable)?;
            }
        }
    }
    match role {
        Role::User => {
            // A frame marks the person's own words. Do not classify the entire carrier,
            // including the tool results, as another sender's notice.
            if entry.host_frames().is_empty() {
                if let Some(notice) = known.notices.get(mid) {
                    entry = entry.with_notice(notice.clone());
                }
            }
            entry.speaks_for = known.speaks_for.get(mid).cloned();
            entry.host_parts = known
                .host_parts
                .get(mid)
                .map(|parts| {
                    interrupt_parts(parts.clone())
                        .into_iter()
                        .filter_map(|part| {
                            Some(
                                cortexkit_role_compaction::read::HostPart::new(part.part)
                                    .with_host_code(part.host_code?),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
        }
        Role::Assistant => {
            if let Some(usage) = usage(&row["usage"]) {
                entry = entry.with_usage(usage);
            }
            if let Some(view) = known.generated_under.get(mid) {
                entry = entry.with_generated_under(view.clone());
            }
        }
        _ => {}
    }
    Ok(Some(entry))
}

/// What mapping message `mid` to `entry` read besides the row: its notice origin, the agent
/// it speaks for and the view its reply was written under from `known`, and for each tool
/// call, the sends delivered with its result and the result itself from `results`, both by
/// the call's key ([`call_key`]).
pub fn inputs<'a>(
    mid: &str,
    entry: Option<&Entry>,
    known: &'a Known,
    results: &HashMap<String, &'a Value>,
) -> InputsRef<'a> {
    InputsRef {
        written_at: known.written_at.get(mid).copied(),
        media_sizes: known.media_sizes.contains(mid),
        pi_encrypted: false,
        omitted: None,
        host_parts: known.host_parts.get(mid),
        host_frames: known.host_frames.get(mid),
        sent: false,
        notice: known.notices.get(mid),
        speaks_for: known.speaks_for.get(mid),
        generated_under: known.generated_under.get(mid),
        calls: tool_parts(entry)
            .map(|(_, call_id)| {
                let key = call_key(mid, call_id);
                (known.delivered.get(&key), results.get(&key).copied())
            })
            .collect(),
    }
}

/// Keep only whole-block interrupt facts identified by the journal, exactly as reads
/// identify them. Image notes stand for a person's attachment: summaries must keep
/// them, and a message holding only an image must still count as a turn.
pub fn interrupt_parts(
    parts: Vec<cortexkit_role_llm_runner::read::HostPart>,
) -> Vec<cortexkit_role_llm_runner::read::HostPart> {
    use cortexkit_role_llm_runner::display::host_codes::{INTERRUPTED, INTERRUPTED_FOR_TOOL_USE};
    parts
        .into_iter()
        .filter(|part| {
            matches!(
                part.host_code.as_deref(),
                Some(INTERRUPTED | INTERRUPTED_FOR_TOOL_USE)
            )
        })
        .collect()
}

/// A text part with id `id`, or none for an empty text: it carries nothing.
fn text_part(id: &str, text: &str, role: &Role) -> Option<Part> {
    (!text.is_empty()).then(|| {
        Part::new(
            id,
            PartBody::Text {
                text: if *role == Role::Assistant {
                    cortexkit_compaction_view::clean::clean_reply(text)
                        .text
                        .into()
                } else {
                    text.into()
                },
            },
        )
    })
}

/// The part block `block`, at position `at` of message `mid`, is ([`part_id`]).
fn part(
    mid: &str,
    role: &Role,
    at: usize,
    block: &Value,
    results: &HashMap<String, &Value>,
    known: &Known,
) -> Option<Part> {
    let id = part_id(at, block)?;
    let (seal, body) = match block["type"].as_str().unwrap_or_default() {
        "text" => return text_part(&id, block["text"].as_str().unwrap_or_default(), role),
        "image" | "document" => (
            Seal::None,
            PartBody::File(media(block, known.media_sizes.contains(mid))),
        ),
        "thinking" => {
            let visible = block["thinking"].as_str().unwrap_or_default();
            let signed = block["signature"].as_str().is_some_and(|s| !s.is_empty());
            (
                if signed { Seal::Signed } else { Seal::None },
                PartBody::Reasoning {
                    text: (!visible.is_empty()).then(|| visible.into()),
                    text_bytes: Some(visible.len() as u64),
                },
            )
        }
        "redacted_thinking" => (
            Seal::Signed,
            PartBody::Reasoning {
                text: None,
                text_bytes: None,
            },
        ),
        "tool_use" => {
            let key = call_key(mid, &id);
            (
                Seal::None,
                PartBody::Tool(tool(
                    block,
                    results.get(&key).copied(),
                    known,
                    &key,
                    known.media_sizes.contains(mid),
                )),
            )
        }
        other => (
            Seal::None,
            PartBody::Opaque(Opaque::new(format!("anthropic.{other}"))),
        ),
    };
    Some(Part::new(id, body).with_seal(seal))
}

/// A `tool_use` block with its `tool_result`, when the history holds it yet. Claude Code
/// sends the result's text blocks and images; the text blocks are joined into the output
/// with a newline between them.
fn tool(
    call: &Value,
    result: Option<&Value>,
    known: &Known,
    key: &str,
    media_sizes: bool,
) -> ToolPart {
    let (status, output, attachments) = match result {
        None => (ToolStatus::Running, None, Vec::new()),
        Some(result) => {
            let content = &result["content"];
            let blocks = content.as_array().map_or(&[][..], Vec::as_slice);
            let output = match content {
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
                .filter(|(_, block)| matches!(block["type"].as_str(), Some("image" | "document")))
                .map(|(index, block)| {
                    Attachment::new(
                        index.to_string(),
                        AttachmentItem::File(media(block, media_sizes)),
                    )
                })
                .collect();
            let status = if result["is_error"] == true {
                ToolStatus::Error
            } else {
                ToolStatus::Completed
            };
            (status, Some(output), attachments)
        }
    };
    let mut tool = ToolPart::new(
        call["id"].as_str().unwrap_or_default(),
        call["name"].as_str().unwrap_or_default(),
        call["input"].clone(),
        status,
    )
    .with_output_format(OutputFormat::Text)
    .with_attachments(attachments)
    .with_delivered(known.delivered.get(key).cloned().unwrap_or_default());
    if let Some(output) = output {
        tool = tool
            .with_output_bytes(output.len() as u64)
            .with_output(output);
    }
    tool
}

/// An image or document block: inline base64 bytes, or a reference (a URL or a file id).
fn media(block: &Value, media_sizes: bool) -> FileMedia {
    let source = &block["source"];
    let mime = source["media_type"]
        .as_str()
        .unwrap_or(match block["type"].as_str() {
            Some("document") => "application/pdf",
            _ => "",
        });
    match source["type"].as_str() {
        Some("base64") => {
            let data = source["data"].as_str().unwrap_or_default();
            let padding = data.bytes().rev().take_while(|&b| b == b'=').count() as u64;
            let mut media =
                FileMedia::inline(mime, (data.len() as u64 / 4 * 3).checked_sub(padding));
            if media_sizes {
                super::media::describe(&mut media, Some(data));
            }
            media
        }
        Some("text") => FileMedia::inline(
            mime,
            Some(source["data"].as_str().unwrap_or_default().len() as u64),
        ),
        _ => {
            let mut media = FileMedia::inline(mime, None);
            media.transport = Transport::Reference;
            media
        }
    }
}

/// The counts Claude Code recorded for an answer's response, as the provider reported
/// them. A count of 0 is unknown, as is a response reporting none: the contract treats a
/// count no step reported as absent, never as zero.
fn usage(usage: &Value) -> Option<StepUsage> {
    let read = |key: &str| usage[key].as_u64().unwrap_or(0);
    let (input, cache_read, cache_write, output) = (
        read("input_tokens"),
        read("cache_read_input_tokens"),
        read("cache_creation_input_tokens"),
        read("output_tokens"),
    );
    let known = |n: u64| Some(n).filter(|&n| n > 0);
    let mut counts = StepUsage::new();
    counts.prompt_tokens = known(input + cache_read + cache_write);
    counts.cache_read_tokens = known(cache_read);
    counts.cache_write_tokens = known(cache_write);
    counts.output_tokens = known(output);
    counts.reasoning_tokens = known(
        usage["output_tokens_details"]["thinking_tokens"]
            .as_u64()
            .unwrap_or(0),
    );
    (counts != StepUsage::default()).then_some(counts)
}

#[cfg(test)]
mod tests;
