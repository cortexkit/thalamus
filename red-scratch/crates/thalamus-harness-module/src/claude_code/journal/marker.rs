//! The compaction marker the runner has Claude Code 2.1.318 write, and what Claude Code
//! makes of it.
//!
//! The host writes the marker as one stdin line, `/compact <marker>`, where the marker is
//! `<thalamus-marker id="<id>" checkpoint="<n>"/>` ([`text`]). Claude Code runs the line as
//! its `/compact` command, and the module's Claude Code plugin
//! (`claude-code-plugin/thalamus`) answers the command's hook with the marker as the
//! compaction's only message. Claude Code then stores, after the history it keeps in the
//! file:
//!
//! - a `system` row of subtype `compact_boundary`;
//! - a `user` row whose content is the marker string exactly;
//! - the command's three records: the caveat ([`CAVEAT`]), the command line
//!   ([`command_record`]) and its output ([`COMPACTED`]), each a `user` row.
//!
//! Its next model request starts from the boundary. Its first message merges the marker
//! row, the three records and the next prompt into one user message, each text block but
//! the last of a text run followed by a line feed, and it is stored as a request blob:
//!
//! ```text
//! user["<marker>\n", "<caveat>\n", "<command record>\n", "<compacted>\n", <prompt blocks>...]
//! ```
//!
//! The session's history leaves the marker and the records out ([`split`]): the prompt
//! after them is the message it would have been without the marker. The forms here are
//! the ones measured on Claude Code 2.1.318 and are matched exactly, so a changed form is
//! never taken for a marker.
use serde_json::Value;

/// The record Claude Code 2.1.318 writes before a command it ran itself, exactly.
pub const CAVEAT: &str = "<local-command-caveat>The command below was run directly in Claude Code, not sent to you as a request, and its output goes straight to the user. It's recorded here as context for later messages.</local-command-caveat>";

/// The record of `/compact`'s output once the hook stored the marker, exactly: note the
/// space after `Compacted`.
pub const COMPACTED: &str = "<local-command-stdout>Compacted </local-command-stdout>";

/// How a marker starts and ends.
const OPEN: &str = "<thalamus-marker id=\"";
const CHECKPOINT: &str = "\" checkpoint=\"";
const CLOSE: &str = "\"/>";

/// The marker for the runner's marker `id` at numbering checkpoint `checkpoint`.
pub fn text(id: &str, checkpoint: u64) -> String {
    format!("{OPEN}{id}{CHECKPOINT}{checkpoint}{CLOSE}")
}

/// The stdin text that has Claude Code write `marker`: the command, unescaped, so Claude
/// Code runs it rather than sending it to the model.
pub fn command(marker: &str) -> String {
    format!("/compact {marker}")
}

/// Whether `id` can stand in a marker: it is not empty and holds only ASCII letters and
/// digits, `.`, `_`, `:` and `-`, as the module's Claude Code plugin requires. A UUID
/// does.
pub fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// The id of a marker with a valid id and a nonempty ASCII-digit checkpoint. The
/// checkpoint's numeric value is not read. Returns `None` for other text.
pub fn id_of(text: &str) -> Option<&str> {
    let rest = text.strip_prefix(OPEN)?.strip_suffix(CLOSE)?;
    let (id, checkpoint) = rest.split_once(CHECKPOINT)?;
    (valid_id(id) && !checkpoint.is_empty() && checkpoint.bytes().all(|b| b.is_ascii_digit()))
        .then_some(id)
}

/// The record of the `/compact <marker>` command line, exactly.
pub fn command_record(marker: &str) -> String {
    format!(
        "<command-name>/compact</command-name>\n            <command-message>compact</command-message>\n            <command-args>{marker}</command-args>"
    )
}

/// The text of `block` when it is a text block.
fn block_text(block: &Value) -> Option<&str> {
    (block["type"] == "text").then(|| block["text"].as_str())?
}

/// The marker at the head of `blocks`, a user message's content, and how many of its
/// blocks the marker and the command's records take: 4 when the message starts with the
/// marker and the three records exactly as Claude Code merges them, each followed by its
/// line feed (the last only when a text block follows it). `None` for any other message.
pub fn split(blocks: &[Value]) -> Option<(&str, usize)> {
    let marker = records(blocks)?;
    // The command's records are followed by the prompt that sent the request.
    (blocks.len() > 4).then_some((marker, 4))
}

/// A marker's standalone user message, not merged into a later user prompt.
pub(super) fn standalone(blocks: &[Value]) -> Option<&str> {
    if blocks.len() != 4
        || blocks.iter().any(|block| {
            !block.as_object().is_some_and(|fields| {
                fields
                    .keys()
                    .all(|key| matches!(key.as_str(), "type" | "text" | "cache_control"))
            })
        })
    {
        return None;
    }
    records(blocks)
}

fn records(blocks: &[Value]) -> Option<&str> {
    let marker = block_text(blocks.first()?)?.strip_suffix('\n')?;
    id_of(marker)?;
    let line = |at: usize, record: &str| {
        let text = blocks.get(at).and_then(block_text)?;
        let follows_text = blocks.get(at + 1).and_then(block_text).is_some();
        let expected = if follows_text {
            text.strip_suffix('\n')?
        } else {
            text
        };
        (expected == record).then_some(())
    };
    line(1, CAVEAT)?;
    line(2, &command_record(marker))?;
    line(3, COMPACTED)?;
    Some(marker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const MARKER: &str =
        "<thalamus-marker id=\"0b8f5c1e-7d2a-4c1b-9e3f-5a6b7c8d9e0f\" checkpoint=\"42\"/>";

    fn merged(marker: &str, prompt: Value) -> Vec<Value> {
        let text = |text: String| json!({"type": "text", "text": text});
        let mut blocks = vec![
            text(format!("{marker}\n")),
            text(format!("{CAVEAT}\n")),
            text(format!("{}\n", command_record(marker))),
            text(format!("{COMPACTED}\n")),
        ];
        blocks.push(prompt);
        blocks
    }

    #[test]
    fn a_marker_is_written_and_read_back_exactly() {
        let marker = text("0b8f5c1e-7d2a-4c1b-9e3f-5a6b7c8d9e0f", 42);
        assert_eq!(marker, MARKER);
        assert_eq!(id_of(&marker), Some("0b8f5c1e-7d2a-4c1b-9e3f-5a6b7c8d9e0f"));
        assert_eq!(command(&marker), format!("/compact {MARKER}"));
        for other in [
            "",
            "<thalamus-marker id=\"\" checkpoint=\"4\"/>",
            "<thalamus-marker id=\"m1\" checkpoint=\"\"/>",
            "<thalamus-marker id=\"m1\" checkpoint=\"-4\"/>",
            "<thalamus-marker id=\"m 1\" checkpoint=\"4\"/>",
            "<thalamus-marker id=\"m1\" checkpoint=\"4\">",
            "<thalamus-marker checkpoint=\"4\" id=\"m1\"/>",
            " <thalamus-marker id=\"m1\" checkpoint=\"4\"/>",
            "<thalamus-marker id=\"m1\" checkpoint=\"4\"/>\n",
        ] {
            assert_eq!(id_of(other), None, "{other:?}");
        }
    }

    /// The first message Claude Code sends after a marker, as measured: the marker and the
    /// three records take its first four blocks, and the prompt stays.
    #[test]
    fn the_marker_and_its_records_are_split_off_the_merged_message() {
        let prompt =
            json!({"type": "text", "text": "[[script:plain]] first prompt after the marker"});
        let blocks = merged(MARKER, prompt.clone());
        assert_eq!(split(&blocks), Some((MARKER, 4)));
        // A prompt of files alone: the output record gets no line feed.
        let image = json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AA=="}});
        let mut blocks = merged(MARKER, image);
        blocks[3]["text"] = json!(COMPACTED);
        assert_eq!(split(&blocks), Some((MARKER, 4)));
    }

    #[test]
    fn anything_but_the_exact_form_is_no_marker() {
        let prompt = json!({"type": "text", "text": "a prompt"});
        let good = merged(MARKER, prompt.clone());
        let mut cases: Vec<Vec<Value>> = Vec::new();
        // Nothing after the records.
        cases.push(good[..4].to_vec());
        // Each block changed in turn.
        for at in 0..4 {
            let mut changed = good.clone();
            changed[at]["text"] = json!(format!("x{}", changed[at]["text"].as_str().unwrap()));
            cases.push(changed);
            let mut bare = good.clone();
            bare[at]["text"] = json!(bare[at]["text"].as_str().unwrap().trim_end());
            cases.push(bare);
        }
        // The command's arguments naming another marker.
        let mut other = good.clone();
        other[2]["text"] = json!(format!(
            "{}\n",
            command_record("<thalamus-marker id=\"m2\" checkpoint=\"42\"/>")
        ));
        cases.push(other);
        // A person's prompt holding the marker's text alone.
        cases.push(vec![json!({"type": "text", "text": MARKER}), prompt]);
        for case in cases {
            assert_eq!(split(&case), None, "{case:?}");
        }
    }
}
