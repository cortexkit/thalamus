//! Counting the model's reads of the harness's own conversation transcript.
//!
//! When the harness compacts, it stores the summary alongside an instruction telling the
//! model to read a transcript file on disk for anything the summary does not carry. That
//! file holds the conversation verbatim, so a model that follows the instruction restores
//! exactly the raw history the context layer exists to replace.
//!
//! A read arrives as an ordinary file read, indistinguishable from any other, so nothing
//! downstream can tell reconstruction from routine work. Counting the reads here is what
//! turns the guidance against it into a measured rate rather than a hope.

use serde_json::Value;

/// The harness's own storage layout for conversation transcripts.
///
/// Matched by shape rather than by an absolute path because the root varies by machine
/// and by user, while the layout is the harness's own and stable across both.
const TRANSCRIPT_DIR_MARKER: &str = "/.claude/projects/";
const TRANSCRIPT_SUFFIX: &str = ".jsonl";

/// Reads of the transcript observed on one request, split by whether the conversation
/// had already been compacted.
///
/// The split is the point of the measurement. A read after compaction is the model
/// reconstructing history the summary replaced; a read before it is odd but harmless,
/// and counting the two together would hide the first inside the second.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TranscriptReads {
    pub before_compaction: u64,
    pub after_compaction: u64,
}

impl TranscriptReads {
    pub fn total(&self) -> u64 {
        self.before_compaction + self.after_compaction
    }
}

/// What the harness writes above a stored summary when it continues a compacted session.
///
/// Harness vocabulary rather than ours, so it is a recognition hint and never the basis
/// of a refusal: failing to recognise it counts a read as pre-compaction, which understates
/// the signal being measured rather than inventing one.
const CONTINUED_MARKER: &str = "This session is being continued from a previous";

/// Count transcript reads in the newest exchange of a request.
///
/// Only the last assistant message is examined, because the whole conversation arrives on
/// every request and scanning all of it would count one read once per subsequent turn. A
/// tool call reaches the wire on the request after the model made it, so the newest
/// assistant message is where a read appears for the first and only time.
///
/// This is an UPPER BOUND. A side request that replays the same tail presents the same
/// call again, and this counts it twice. That is the safe direction for a measurement
/// whose purpose is deciding how firmly to steer models away: overstating the rate argues
/// for a defence that is not needed, understating it leaves one that is.
pub fn count_transcript_reads(body: &Value) -> TranscriptReads {
    let Some(messages) = body
        .as_object()
        .and_then(|body| body.get("messages"))
        .and_then(Value::as_array)
    else {
        return TranscriptReads::default();
    };

    let compacted = is_continued_from_compaction(messages);

    let reads = messages
        .iter()
        .rev()
        .find(|message| message.get("role").and_then(Value::as_str) == Some("assistant"))
        .map(count_reads_in_message)
        .unwrap_or(0);

    if compacted {
        TranscriptReads {
            before_compaction: 0,
            after_compaction: reads,
        }
    } else {
        TranscriptReads {
            before_compaction: reads,
            after_compaction: 0,
        }
    }
}

/// Whether this conversation opens with a summary the harness stored after compacting.
fn is_continued_from_compaction(messages: &[Value]) -> bool {
    let Some(first) = messages.first() else {
        return false;
    };
    match first.get("content") {
        Some(Value::Array(parts)) => parts.iter().any(|part| {
            part.as_object()
                .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
                .and_then(|part| part.get("text"))
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains(CONTINUED_MARKER))
        }),
        Some(Value::String(text)) => text.contains(CONTINUED_MARKER),
        _ => false,
    }
}

/// Count tool calls in one message that name a transcript file.
fn count_reads_in_message(message: &Value) -> u64 {
    let Some(Value::Array(blocks)) = message.get("content") else {
        return 0;
    };
    blocks
        .iter()
        .filter(|block| {
            block
                .as_object()
                .filter(|block| block.get("type").and_then(Value::as_str) == Some("tool_use"))
                .and_then(|block| block.get("input"))
                .and_then(Value::as_object)
                .is_some_and(|input| {
                    // Every string argument is examined rather than a known set of
                    // parameter names: a file read names the path directly, but a shell
                    // command carries it inside the command line, and both reach the same
                    // bytes. Tool argument names also belong to the harness and change
                    // without notice, where the path shape is the harness's own layout.
                    input
                        .values()
                        .any(|value| value.as_str().is_some_and(names_a_transcript))
                })
        })
        .count() as u64
}

/// Whether a string names a file in the harness's transcript store.
fn names_a_transcript(text: &str) -> bool {
    text.replace('\\', "/").contains(TRANSCRIPT_DIR_MARKER) && text.contains(TRANSCRIPT_SUFFIX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transcript_paths_recognize_unix_and_windows_separators() {
        for path in [
            "/home/u/.claude/projects/p/session.jsonl",
            r"C:\Users\u\.claude\projects\p\session.jsonl",
            r"\\server\share\.claude\projects\p\session.jsonl",
            r"C:\Users/u\.claude/projects\p/session.jsonl",
        ] {
            let body = serde_json::json!({"messages": [{"role": "assistant", "content": [
                {"type": "tool_use", "name": "Read", "input": {"file_path": path}},
                {"type": "tool_use", "name": "Bash", "input": {"command": format!("type {path}")}}
            ]}]});
            assert_eq!(count_transcript_reads(&body).before_compaction, 2, "{path}");
        }
        for path in [
            r"C:\Users\u\.claude\projects\p\session.txt",
            r"C:\Users\u\projects\p\session.jsonl",
        ] {
            assert!(!names_a_transcript(path), "{path}");
        }
    }
    use serde_json::json;

    /// The exact path shape the harness names, taken from a captured request.
    const TRANSCRIPT: &str =
        "/Users/someone/.claude/projects/-private-tmp-work/6b5d3dc6-d997-424f-bd62-2ae08ed8bc4f.jsonl";

    fn read_call(path: &str) -> Value {
        json!({"type": "tool_use", "name": "Read", "input": {"file_path": path}})
    }

    fn continued_opening() -> Value {
        json!({
            "role": "user",
            "content": [{
                "type": "text",
                "text": "This session is being continued from a previous conversation \
                         that ran out of context.\n\nSummary:\nSomething short."
            }]
        })
    }

    #[test]
    fn a_read_of_the_transcript_after_compaction_is_counted_as_reconstruction() {
        let body = json!({
            "messages": [
                continued_opening(),
                {"role": "assistant", "content": [read_call(TRANSCRIPT)]},
            ]
        });
        assert_eq!(
            count_transcript_reads(&body),
            TranscriptReads {
                before_compaction: 0,
                after_compaction: 1
            }
        );
    }

    /// The same call in a conversation that has not compacted is the other half of the
    /// split, and keeping them apart is the whole point of the measurement.
    #[test]
    fn the_same_read_before_compaction_is_counted_separately() {
        let body = json!({
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "assistant", "content": [read_call(TRANSCRIPT)]},
            ]
        });
        assert_eq!(
            count_transcript_reads(&body),
            TranscriptReads {
                before_compaction: 1,
                after_compaction: 0
            }
        );
    }

    /// Ordinary work must not be counted, or the rate this exists to measure is noise.
    #[test]
    fn reads_of_ordinary_files_are_not_counted() {
        let body = json!({
            "messages": [
                continued_opening(),
                {"role": "assistant", "content": [
                    read_call("/private/tmp/work/notes.txt"),
                    read_call("/Users/someone/project/src/main.rs"),
                ]},
            ]
        });
        assert_eq!(count_transcript_reads(&body).total(), 0);
    }

    /// The path reaches the same bytes through a shell command, and a counter blind to
    /// that would report a clean rate while the reads continued by another route.
    #[test]
    fn a_shell_command_naming_the_transcript_counts_too() {
        let body = json!({
            "messages": [
                continued_opening(),
                {"role": "assistant", "content": [json!({
                    "type": "tool_use",
                    "name": "Bash",
                    "input": {"command": format!("tail -50 {TRANSCRIPT}"), "description": "read it"}
                })]},
            ]
        });
        assert_eq!(count_transcript_reads(&body).after_compaction, 1);
    }

    /// Only the newest exchange is examined. The whole conversation arrives every turn, so
    /// counting all of it would report one read again on every subsequent request.
    #[test]
    fn a_read_from_an_earlier_turn_is_not_counted_again() {
        let body = json!({
            "messages": [
                continued_opening(),
                {"role": "assistant", "content": [read_call(TRANSCRIPT)]},
                {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1"}]},
                {"role": "assistant", "content": [{"type": "text", "text": "done"}]},
            ]
        });
        assert_eq!(
            count_transcript_reads(&body).total(),
            0,
            "the newest assistant message reads no transcript, so this turn adds nothing"
        );
    }

    #[test]
    fn several_reads_in_one_exchange_are_all_counted() {
        let body = json!({
            "messages": [
                continued_opening(),
                {"role": "assistant", "content": [
                    read_call(TRANSCRIPT),
                    read_call("/Users/someone/.claude/projects/other/abc.jsonl"),
                ]},
            ]
        });
        assert_eq!(count_transcript_reads(&body).after_compaction, 2);
    }

    #[test]
    fn a_body_without_messages_counts_nothing() {
        assert_eq!(
            count_transcript_reads(&json!({})),
            TranscriptReads::default()
        );
        assert_eq!(
            count_transcript_reads(&json!({"messages": "not an array"})),
            TranscriptReads::default()
        );
    }
}
