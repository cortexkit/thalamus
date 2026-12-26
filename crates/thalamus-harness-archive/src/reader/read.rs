//! A closed row as an app reads it with `session.read` and raw `session.history`, and the names
//! that its parts have there.
//!
//! In the sealed file and for the compaction provider a part's id is its block's position, `0`.
//! An app gets Model Runner's name for the same part, `m7#0`, whichever runner answers: the app
//! keeps the name, and the chat can change its runner at any time. The names are given here
//! only, when a row leaves for an app.

use broca_protocol::caller_message::{served, Identified, ServedMedia};
use broca_protocol::content::Message;
use broca_protocol::tags::part_key;
use cortexkit_role_compaction::part::PartBody;
use cortexkit_role_llm_runner::read::MediaMode;
use serde_json::{json, Map, Value};

use super::ClosedRow;
use crate::{unsupported, ArchiveError};

/// The name that apps have for block `block` of message `ordinal`.
pub fn part_name(ordinal: u64, block: usize) -> String {
    part_key(ordinal.saturating_sub(1), block)
}

/// The app's name for the part that a stored fact calls `stored`: a position, or one with an edge
/// of the host's frame after it, such as `0#host_frame:head`.
fn renamed(ordinal: u64, stored: &str) -> Option<String> {
    let (block, edge) = match stored.split_once('#') {
        Some((block, edge)) => (block, Some(edge)),
        None => (stored, None),
    };
    let name = part_name(ordinal, block.parse().ok()?);
    Some(match edge {
        Some(edge) => format!("{name}#{edge}"),
        None => name,
    })
}

impl ClosedRow {
    /// The facts beside the message, where every member that names a part by its id has the app's
    /// name for it. The other members that point at a block give its position as a number, and
    /// they stay.
    pub(super) fn app_facts(&self) -> Result<Map<String, Value>, ArchiveError> {
        let ordinal = self.closed.entry.ordinal;
        let mut facts = self.closed.facts.clone();
        for (member, id) in [
            ("part_keys", None),
            ("part_orders", Some("part")),
            ("host_parts", Some("part")),
        ] {
            let Some(items) = facts.get_mut(member) else {
                continue;
            };
            let invalid = || unsupported(ordinal, format!("invalid {member} fact"));
            for item in items.as_array_mut().ok_or_else(invalid)? {
                let named = match id {
                    Some(id) => item.get_mut(id).ok_or_else(invalid)?,
                    None => item,
                };
                let name = named.as_str().and_then(|stored| renamed(ordinal, stored));
                *named = Value::String(name.ok_or_else(invalid)?);
            }
        }
        Ok(facts)
    }

    pub(super) fn app_message(&self) -> Result<Message, ArchiveError> {
        serde_json::from_value(self.message.clone()).map_err(|_| {
            unsupported(
                self.closed.entry.ordinal,
                "the stored message can't be decoded",
            )
        })
    }
}

/// `row` as a read serves it, with those facts that `asked` accepts by name. `media` and
/// `tool_media` are the read's own members. `None` when descriptors were asked for and what is
/// left of the message without its payloads is still over the limit of one message.
pub fn read_row(
    row: &ClosedRow,
    asked: impl Fn(&str) -> bool,
    media: MediaMode,
    tool_media: bool,
) -> Result<Option<Value>, ArchiveError> {
    let entry = &row.closed.entry;
    let ordinal = entry.ordinal;
    let message = row.app_message()?;
    let mut out = row.app_facts()?;
    out.retain(|name, _| asked(name));
    // The stored block of a file has no place for its name, so the row says it beside the message.
    let names: Vec<_> = entry
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::File(file) => {
                let block = part.id.parse::<u32>().ok()?;
                Some(json!({"part": block, "name": file.name.as_ref()?}))
            }
            _ => None,
        })
        .collect();
    if !names.is_empty() {
        out.insert("file_names".into(), Value::Array(names));
    }
    out.insert("ordinal".into(), json!(ordinal));
    out.insert("mid".into(), json!(entry.mid));
    out.insert("role".into(), json!(message.role));

    let mode = match media {
        MediaMode::Blocks => ServedMedia::BlocksWithIdentity,
        MediaMode::MediaRefs => ServedMedia::Refs { tool_media },
        MediaMode::Descriptors => {
            // What stands around the message counts against its limit, so it is measured first.
            let identified = Identified::of(&message, ordinal);
            out.insert("digest".into(), json!(identified.digest));
            out.insert("part_digests".into(), json!(identified.part_digests));
            out.insert("message".into(), Value::Null);
            let around = Value::Object(out.clone()).to_string().len() - "null".len();
            let Ok(described) = identified.describe(around as u64) else {
                return Ok(None);
            };
            out.insert("message".into(), described.message);
            unframe_described(&mut out);
            return Ok(Some(Value::Object(out)));
        }
        _ => ServedMedia::Inline,
    };
    let shown = served(&message, ordinal, mode)
        .map_err(|_| unsupported(ordinal, "the message can't be shown"))?;
    if let Some(digest) = shown.digest {
        out.insert("digest".into(), json!(digest));
    }
    if let Some(digests) = shown.part_digests {
        out.insert("part_digests".into(), json!(digests));
    }
    out.insert("message".into(), shown.message);
    Ok(Some(Value::Object(out)))
}

/// Take away the frames of texts that a reference has replaced: a frame counts the bytes of a text
/// that the row then doesn't have. The marks beside frames are those of their edges.
fn unframe_described(out: &mut Map<String, Value>) {
    let Some(Value::Array(frames)) = out.get("host_frames") else {
        return;
    };
    let ordinal = out["ordinal"].as_u64().unwrap_or_default();
    let (kept, gone): (Vec<_>, Vec<_>) = frames.iter().cloned().partition(|frame| {
        let block = frame["part"].as_u64().unwrap_or(u64::MAX) as usize;
        out["message"]["content"][block]["text"].is_string()
    });
    if gone.is_empty() {
        return;
    }
    let edges: Vec<_> = gone
        .iter()
        .filter_map(|frame| Some(part_name(ordinal, frame["part"].as_u64()? as usize) + "#"))
        .collect();
    if let Some(Value::Array(marks)) = out.get_mut("host_parts") {
        marks.retain(|mark| {
            let part = mark["part"].as_str().unwrap_or_default();
            !edges.iter().any(|edge| part.starts_with(edge.as_str()))
        });
    }
    out.insert("host_frames".into(), Value::Array(kept));
    for member in ["host_frames", "host_parts"] {
        let list = out.get(member).and_then(Value::as_array);
        if list.is_some_and(Vec::is_empty) {
            out.remove(member);
        }
    }
}
