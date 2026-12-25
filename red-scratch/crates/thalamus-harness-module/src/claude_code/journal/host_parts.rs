//! The blocks of a Claude Code 2.1.318 user message that Claude Code wrote, not the
//! person: what the runner marks as host-written (llm-runner `host_parts`) while its
//! switch is on (`runner::HOST_PARTS`). Only exact knowledge marks a block, never a guess
//! from its text.
//!
//! The reader recognizes these kinds:
//!
//! - The interrupt markers [`INTERRUPTED_MARKER`] and [`INTERRUPTED_FOR_TOOL_USE_MARKER`].
//!   When a turn is stopped, Claude Code writes a conversation row of its own: a `user`
//!   row whose content is a list of one text block holding the marker, and which carries
//!   no `promptSource`, the member every prompt row has ([`host_row`]). A block is a
//!   marker only when it comes from such a row. The person's own prompt, even one of
//!   exactly the same text, reaches Claude Code as string content
//!   (`claude_code::stream::prompt_line`) on a row with `promptSource`, so it is never
//!   marked.
//! - Image notes ([`super::image_note`]), the text block Claude Code adds after a prompt's
//!   images naming its saved copy. Every note a reader keeps is marked: on a session that
//!   keeps the notes, each note whole; on one whose reader takes them out, the size
//!   sentence a shrunk image's note keeps.
//! - The words [`NO_VISIBLE_OUTPUT`], with which Claude Code asks the model again after an
//!   answer of reasoning alone. It writes them as a `user` row of its own marked `isMeta`,
//!   with no `promptSource`, whose content is exactly those words ([`host_row`]), and
//!   leaves the answer of reasoning alone out of every later request, so its words merge
//!   into the user message before that answer. Since 2.1.331 the row is still bare, but
//!   Claude Code marks it `ownNote` and wraps the text in a system reminder on the wire.
//! - The safety-stop note Claude Code writes after a refusal, whose four texts the
//!   contract pins (`host_codes::SAFETY_STOP_NOTE_TEXTS`, llm-runner §4.7). Its row must
//!   carry `isMeta`, `turnCompanion` and a `refusedMessageId` naming the refused answer
//!   just before it in the same session, so a person's prompt of the same words is
//!   never mistaken for the note.
//!
//! Claude Code sends consecutive user messages as one message, merged as [`merged`]
//! describes: a text block followed by the next message's text gets a line feed, and tool
//! results move to the front. A marker merged with later text therefore reads
//! `[Request interrupted by user]\n`, and is the marker in either form when it comes from
//! the marker's row. A merged message is stored as a blob (`api-request-blob`), which
//! names no row, so a blob's blocks are traced to rows by merging the rows around each
//! row holding a marker's text the same way and comparing the result's hash with the
//! blob's. A blob is traced only when every merge that reproduces it traces its blocks
//! alike.
//!
//! The session file keys messages by their content's hash, so two messages of the same
//! content are one to its reader. When a user message's content is also another one's (a
//! person's prompt of the marker's text and Claude Code's interrupt row standing alone,
//! say), the reader can't tell which of them an entry is, and its row-derived facts are
//! not marked.
use super::image_note::{self, Block};
use cortexkit_role_llm_runner::display::host_codes;
use serde_json::Value;

/// The text block Claude Code 2.1.318 writes when a person stops a turn, in exactly these
/// bytes: no line feed follows it. Read from the 2.1.318 binary (`var nT="[Request
/// interrupted by user]"`) and from its session files.
pub const INTERRUPTED_MARKER: &str = "[Request interrupted by user]";

/// The text block Claude Code 2.1.318 writes when a person stops a turn while a tool call
/// runs, in exactly these bytes: no line feed follows it. Read from the 2.1.318 binary
/// (`du="[Request interrupted by user for tool use]"`).
pub const INTERRUPTED_FOR_TOOL_USE_MARKER: &str = "[Request interrupted by user for tool use]";

/// The words Claude Code 2.1.318 writes, as a meta `user` row of its own, when an answer
/// held reasoning alone: it leaves that answer out of its next request and asks the model
/// again with them. Read from its session files and requests
/// (`real_claude_code_marks_its_ask_for_visible_output_as_host_text` proves them again on
/// the real binary).
pub const NO_VISIBLE_OUTPUT: &str = "[Your previous response had no visible output. Please continue and produce a user-visible response.]";

/// The host code of a block holding [`NO_VISIBLE_OUTPUT`]: the contract leaves the
/// vocabulary open, and names only the interrupt markers' codes.
pub const NO_VISIBLE_OUTPUT_CODE: &str = "no_visible_output";

fn reminder_text(text: &str) -> Option<&str> {
    text.strip_prefix("<system-reminder>\n")?
        .strip_suffix("\n</system-reminder>")
}

/// A wrapped safety note occupies its own user message in the retry request. The text
/// identifies a candidate only; the journal still checks which row produced the block.
pub(super) fn is_wrapped_safety_note(content: &Value) -> bool {
    matches!(content.as_array().map(Vec::as_slice), Some([block])
        if matches!(image_note::block_of(block), Block::Text(text)
            if reminder_text(text).is_some_and(|bare| host_codes::SAFETY_STOP_NOTE_TEXTS.contains(&bare))))
}

/// The request rendering of one of the native notes Claude Code stores bare, when its
/// row says `ownNote`. Take the host code from the journal, never from a person's text.
pub(super) fn wrapped_note(entry: &Value, origin: Option<&str>) -> Option<Value> {
    if entry["ownNote"] != true
        || !matches!(
            origin,
            Some(NO_VISIBLE_OUTPUT_CODE | host_codes::SAFETY_STOP_NOTE)
        )
    {
        return None;
    }
    let text = entry["message"]["content"].as_str()?;
    Some(
        serde_json::json!({"type": "text", "text": format!("<system-reminder>\n{text}\n</system-reminder>")}),
    )
}

/// One block a reader keeps that the host wrote: its position in the message as it is
/// served, and the contract's code for it (`display::host_codes`) when it has one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostBlock {
    pub index: usize,
    pub code: Option<&'static str>,
}

/// The host code of the marker `text` holds, character for character; with `merged`, a
/// marker followed by the one line feed a merge adds is a marker too.
fn marker_code(text: &str, merged: bool) -> Option<&'static str> {
    let text = if merged {
        text.strip_suffix('\n').unwrap_or(text)
    } else {
        text
    };
    match text {
        INTERRUPTED_MARKER => Some(host_codes::INTERRUPTED),
        INTERRUPTED_FOR_TOOL_USE_MARKER => Some(host_codes::INTERRUPTED_FOR_TOOL_USE),
        NO_VISIBLE_OUTPUT => Some(NO_VISIBLE_OUTPUT_CODE),
        text if host_codes::SAFETY_STOP_NOTE_TEXTS.contains(&text) => {
            Some(host_codes::SAFETY_STOP_NOTE)
        }
        text => match reminder_text(text) {
            Some(NO_VISIBLE_OUTPUT) => Some(NO_VISIBLE_OUTPUT_CODE),
            Some(bare) if host_codes::SAFETY_STOP_NOTE_TEXTS.contains(&bare) => {
                Some(host_codes::SAFETY_STOP_NOTE)
            }
            _ => None,
        },
    }
}

/// The host code of `block` when it is a whole text block ([`image_note::TEXT_MEMBERS`])
/// holding a marker, alone or with the line feed a merge adds after it.
pub(super) fn marker_block(block: &Value) -> Option<&'static str> {
    match image_note::block_of(block) {
        Block::Text(text) => marker_code(text, true),
        _ => None,
    }
}

/// Whether `content`, a row's message content, holds a marker's text as a whole block
/// (or as its whole string), whoever wrote it: the rows a merged message's marker-like
/// block can have come from.
pub(super) fn holds_marker(content: &Value) -> bool {
    match content {
        Value::String(text) => marker_code(text, true).is_some(),
        Value::Array(blocks) => blocks.iter().any(|block| marker_block(block).is_some()),
        _ => false,
    }
}

/// The host code of `entry`, a line of the session file, when it is a row of host text
/// Claude Code wrote: a `user` row with no `promptSource` or tool result that is either an
/// interrupt row, not meta, whose content is a list of exactly one whole text block
/// holding an interrupt marker exactly, a meta row whose content is exactly
/// [`NO_VISIBLE_OUTPUT`], or a safety companion whose entire text is a pinned note.
pub fn host_row(entry: &Value) -> Option<&'static str> {
    if entry["type"] != "user"
        || entry.get("promptSource").is_some()
        || entry.get("toolUseResult").is_some()
        || entry["message"]["role"] != "user"
    {
        return None;
    }
    let content = &entry["message"]["content"];
    let whole_text = match content {
        Value::String(text) => Some(text.as_str()),
        Value::Array(blocks) => match blocks.as_slice() {
            [block] => match image_note::block_of(block) {
                Block::Text(text) => Some(text),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    };
    // The journal also requires `refusedMessageId` to name the refused answer just
    // before this row (llm-runner §4.7); a row alone can't show that.
    if entry["isMeta"] == true
        && entry["turnCompanion"] == true
        && entry["refusedMessageId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
        && whole_text.is_some_and(|text| host_codes::SAFETY_STOP_NOTE_TEXTS.contains(&text))
    {
        return Some(host_codes::SAFETY_STOP_NOTE);
    }
    if entry["isMeta"] == true {
        return (content.as_str() == Some(NO_VISIBLE_OUTPUT)).then_some(NO_VISIBLE_OUTPUT_CODE);
    }
    let [block] = content.as_array()?.as_slice() else {
        return None;
    };
    match image_note::block_of(block) {
        Block::Text(INTERRUPTED_MARKER) => Some(host_codes::INTERRUPTED),
        Block::Text(INTERRUPTED_FOR_TOOL_USE_MARKER) => Some(host_codes::INTERRUPTED_FOR_TOOL_USE),
        _ => None,
    }
}

/// The content Claude Code 2.1.318 sends for consecutive user messages `messages` (each
/// one's blocks in order, tagged with where it came from), with each block's tag: as its
/// function merging two user messages does, read from the binary. The first message
/// stands as it is. Each next one is added after it: when the blocks so far end in a text
/// block and the next message starts with one, that last text gets a line feed; then the
/// tool results move to the front, each group keeping its order.
pub(super) fn merged<T: Copy>(messages: Vec<(T, Vec<Value>)>) -> Vec<(T, Value)> {
    let mut messages = messages.into_iter();
    let Some((tag, first)) = messages.next() else {
        return Vec::new();
    };
    let mut blocks: Vec<(T, Value)> = first.into_iter().map(|block| (tag, block)).collect();
    for (tag, next) in messages {
        if let (Some((_, last)), Some(head)) = (blocks.last_mut(), next.first()) {
            if last["type"] == "text" && head["type"] == "text" {
                if let Some(text) = last["text"].as_str() {
                    last["text"] = Value::String(format!("{text}\n"));
                }
            }
        }
        blocks.extend(next.into_iter().map(|block| (tag, block)));
        let (results, rest): (Vec<_>, Vec<_>) = blocks
            .into_iter()
            .partition(|(_, block)| block["type"] == "tool_result");
        blocks = results;
        blocks.extend(rest);
    }
    blocks
}

/// The host blocks of `blocks`, a user message's content as the file holds it with the
/// person's text restored (before any image note is taken out), given `origins`, the
/// host code of the row each block came from ([`host_row`]) (`None` for a block from any other row,
/// and for every block when its rows are unknown). `notes` finds the session's image
/// notes; `strips` says whether its reader takes them out, as the served message then
/// lacks those blocks. Positions are the served message's.
pub(super) fn host_blocks(
    blocks: &[Value],
    origins: &[Option<&'static str>],
    notes: Option<&image_note::Notes>,
    strips: bool,
) -> Vec<HostBlock> {
    let mut found: Vec<HostBlock> = blocks
        .iter()
        .zip(origins)
        .enumerate()
        .filter_map(|(index, (block, origin))| {
            let code = (*origin)?;
            (marker_block(block) == Some(code)).then_some(HostBlock {
                index,
                code: Some(code),
            })
        })
        .collect();
    let mut removed = Vec::new();
    if let Some(notes) = notes {
        let kinds: Vec<Block<'_>> = blocks.iter().map(image_note::block_of).collect();
        for (index, change) in notes.plan(&kinds) {
            if strips && change == image_note::Change::Remove {
                removed.push(index);
            } else {
                found.push(HostBlock { index, code: None });
            }
        }
    }
    found.sort_by_key(|block| block.index);
    for block in &mut found {
        block.index -= removed.iter().filter(|gone| **gone < block.index).count();
    }
    found
}

#[cfg(test)]
mod tests;
