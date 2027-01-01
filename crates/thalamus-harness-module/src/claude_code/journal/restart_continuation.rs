//! Claude Code 2.1.332 resumes a turn a restart cut (the module starts it with
//! `--resume` and `CLAUDE_CODE_RESUME_INTERRUPTED_TURN=1`) by writing a user row of its
//! own, `isMeta: true`, holding [`CONTINUE`]. From that request on it merges the row into
//! the user message before it: the earlier text block gains a line feed, and [`CONTINUE`]
//! follows as a text block of its own, carrying the message's cache marker when it is the
//! request's last block. The model would read an instruction the person never gave, and
//! the resumed request would no longer be the request the restart cut.
//!
//! Two rules here undo it. The session-file reader keeps the original transcript
//! identity: the merged message is aliased back to the original message's hash, and the
//! resume row is recorded so readers leave it out ([`Aliases`]). The gateway takes the
//! merged block out of each message of a model request that holds a proven merge ([`plan`],
//! used by `gateway::request::strip_resume_continuations`), so the resumed request is byte
//! for byte the request the restart cut, and every later request sends the same bytes for
//! that message. The words alone prove nothing, since a person can send them too: a merge
//! is proven by this reader ([`Journal::proves_restart_merge`]), or, before the reader has
//! seen it, by being the last message (an effort setting behind it aside) of the first
//! request that holds the words after the module launched a process to resume a cut turn.

use super::image_note::{Block, Change};
use super::{last_spoken, message_hash, unhex, Hash, Journal};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};

/// The text Claude Code 2.1.332 writes in its resume row and merges into the user message
/// before it when it resumes an interrupted turn, read from the real binary's requests and
/// session file.
pub const CONTINUE: &str = "Continue from where you left off.";

/// The changes that take Claude Code's resume continuations out of `blocks`, a user
/// message's blocks in order: each whole text block holding exactly [`CONTINUE`] merged
/// after another block goes, and a whole text block right before it loses the one line
/// feed the merge added. A continuation alone in its message is the resume row itself,
/// which readers leave out by its row, so it is not touched here.
pub fn plan(blocks: &[Block<'_>]) -> Vec<(usize, Change)> {
    let mut changes = Vec::new();
    for (at, block) in blocks.iter().enumerate().skip(1) {
        if *block != Block::Text(CONTINUE) {
            continue;
        }
        if let Block::Text(before) = blocks[at - 1] {
            if let Some(merged) = before.strip_suffix('\n') {
                changes.push((at - 1, Change::Text(merged.to_owned())));
            }
        }
        changes.push((at, Change::Remove));
    }
    changes
}

#[derive(Default)]
pub(super) struct Aliases {
    pending: Option<String>,
    original_by_merge: HashMap<Hash, Hash>,
    excluded: BTreeSet<String>,
}

impl Aliases {
    pub(super) fn note_row(&mut self, entry: &Value) -> bool {
        if entry["isSidechain"] == true {
            return false;
        }
        self.pending = (entry["type"] == "user" && entry["isMeta"] == true)
            .then(|| {
                let [block] = entry["message"]["content"].as_array()?.as_slice() else {
                    return None;
                };
                let uuid = entry["uuid"].as_str()?;
                (continuation(block) && uuid::Uuid::parse_str(uuid).is_ok())
                    .then(|| uuid.to_owned())
            })
            .flatten();
        self.pending.is_some()
    }

    pub(super) fn note_blob(&mut self, merged: Hash, body: &Value, previous: Option<Hash>) {
        let Some(previous) = previous.map(|hash| self.original(hash)) else {
            return;
        };
        if self.pending.is_none() {
            return;
        }
        let mut original = body.clone();
        let Some(blocks) = original["content"].as_array_mut() else {
            return;
        };
        if blocks.len() < 2 || !blocks.last().is_some_and(continuation) {
            return;
        }
        blocks.pop();
        // The start of this request must be the exact original from the request
        // that was cut. A string match on the continuation alone is not enough.
        if unhex(&message_hash(&original)) == Some(previous)
            || without_merge_newline(&mut original, previous)
        {
            self.original_by_merge.insert(merged, previous);
        }
    }

    fn finish(&mut self, latest: Option<Hash>, original: Option<(Hash, Value)>) {
        let Some(uuid) = self.pending.take() else {
            return;
        };
        let Some(latest) = latest else {
            return;
        };
        if let Some((hash, body)) = original {
            if matches_merge(body, latest) {
                self.original_by_merge.insert(latest, hash);
            }
        }
        if self.original_by_merge.contains_key(&latest) {
            self.excluded.insert(uuid);
        }
    }

    pub(super) fn original(&self, hash: Hash) -> Hash {
        self.original_by_merge.get(&hash).copied().unwrap_or(hash)
    }
}

/// Some releases journal only the merged hash. Reconstruct the two wire forms
/// from the original user message, and accept neither without that exact hash.
fn matches_merge(mut original: Value, merged: Hash) -> bool {
    if original["role"] != "user" {
        return false;
    }
    let Some(blocks) = original["content"].as_array_mut() else {
        return false;
    };
    let Some(last) = blocks.len().checked_sub(1) else {
        return false;
    };
    blocks.push(json!({"type":"text", "text": CONTINUE}));
    if unhex(&message_hash(&original)) == Some(merged) {
        return true;
    }
    let last = &mut original["content"][last];
    if last["type"] != "text" {
        return false;
    }
    let Some(text) = last["text"].as_str() else {
        return false;
    };
    last["text"] = json!(format!("{text}\n"));
    unhex(&message_hash(&original)) == Some(merged)
}

fn continuation(block: &Value) -> bool {
    block["type"] == "text" && block["text"] == CONTINUE
}

fn without_merge_newline(original: &mut Value, previous: Hash) -> bool {
    let Some(last) = original["content"]
        .as_array_mut()
        .and_then(|blocks| blocks.last_mut())
        .filter(|last| last["type"] == "text")
    else {
        return false;
    };
    let Some(text) = last["text"]
        .as_str()
        .and_then(|text| text.strip_suffix('\n'))
    else {
        return false;
    };
    last["text"] = Value::String(text.to_owned());
    unhex(&message_hash(original)) == Some(previous)
}

impl Journal {
    pub(super) fn finish_restart_continuation(&mut self, previous: Option<Hash>) {
        let Some(aliases) = &self.restart_continuations else {
            return;
        };
        let latest = self
            .latest
            .as_ref()
            .ok()
            .and_then(|path| last_spoken(&self.index, path));
        // Read the original body only for a pending continuation a blob didn't prove.
        // A body we can't read and verify supplies no evidence for an alias.
        let original = latest
            .filter(|hash| {
                aliases.pending.is_some() && !aliases.original_by_merge.contains_key(hash)
            })
            .and(previous)
            .and_then(|hash| {
                let original = aliases.original(hash);
                let mut file = self.open().ok()?;
                let (body, _) = self.read_raw(&mut file, &original, false).ok()?;
                Some((original, body))
            });
        if let Some(aliases) = &mut self.restart_continuations {
            aliases.finish(latest, original);
        }
    }

    pub(crate) fn recognizing_restart_continuations(mut self, enabled: bool) -> Self {
        self.restart_continuations = enabled.then(Aliases::default);
        self
    }

    pub(crate) fn restart_exclusions(&self) -> Vec<String> {
        self.restart_continuations
            .as_ref()
            .map_or_else(Vec::new, |aliases| {
                aliases.excluded.iter().cloned().collect()
            })
    }

    /// Whether the session file proves that the message Claude Code hashes as `hash` (hex,
    /// [`message_hash`]) holds a resume continuation Claude Code merged: a resume row came
    /// right after the original message, and a later request's journal held this message as
    /// that original with the continuation after it.
    pub(crate) fn proves_restart_merge(&self, hash: &str) -> bool {
        self.restart_continuations.as_ref().is_some_and(|aliases| {
            unhex(hash).is_some_and(|hash| aliases.original_by_merge.contains_key(&hash))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_merged_continuation_goes_with_the_line_feed_its_merge_added() {
        let blocks = [Block::Text("resume this step\n"), Block::Text(CONTINUE)];
        assert_eq!(
            plan(&blocks),
            vec![
                (0, Change::Text("resume this step".into())),
                (1, Change::Remove)
            ]
        );
        // After tool results there is no text to take a line feed from.
        assert_eq!(
            plan(&[Block::Other, Block::Text(CONTINUE)]),
            vec![(1, Change::Remove)]
        );
        // Alone, it is the resume row; other words, or another block, are untouched.
        assert!(plan(&[Block::Text(CONTINUE)]).is_empty());
        assert!(plan(&[
            Block::Text("a\n"),
            Block::Text("Continue from where you left off")
        ])
        .is_empty());
        assert!(plan(&[Block::Text("a\n"), Block::Other]).is_empty());
    }

    #[test]
    fn claude_restart_meta_rows_prove_the_merge_when_no_blob_was_written() {
        let tool_result = json!({"type":"tool_result", "tool_use_id":"toolu_echo", "content":"hi"});
        let text = json!({"type":"text", "text":"carry on"});
        let cases = [
            (
                "tool result",
                tool_result.clone(),
                tool_result.clone(),
                true,
                true,
            ),
            ("text unchanged", text.clone(), text.clone(), true, true),
            (
                "text with added newline",
                text.clone(),
                json!({"type":"text","text":"carry on\n"}),
                true,
                true,
            ),
            (
                "different original",
                text.clone(),
                json!({"type":"text","text":"other text\n"}),
                true,
                false,
            ),
            (
                "person's continuation",
                tool_result.clone(),
                tool_result,
                false,
                false,
            ),
        ];
        let resume_uuid = "89742362-11ec-407c-9a29-b23e3009e662";
        for (case, last, merged_first, meta, proved) in cases {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("session.jsonl");
            let original = json!({"role":"user", "content":[last]});
            let continuation = json!({"type":"text", "text": CONTINUE});
            let merged = json!({"role":"user", "content":[merged_first, continuation]});
            let original_hash = message_hash(&original);
            let merged_hash = message_hash(&merged);
            let rows = [
                json!({"type":"user", "uuid":"0174a1fd-9600-4eb1-b7b0-86752d3514b1",
                    "isSidechain":false, "message":original}),
                json!({"type":"api-request", "id":"cut", "tail":[original_hash]}),
                json!({"type":"user", "uuid":resume_uuid, "isMeta":meta, "isSidechain":false,
                    "message":{"role":"user", "content":[continuation]}}),
                json!({"type":"api-request", "id":"resumed", "tail":[merged_hash]}),
                json!({"type":"api-request", "id":"later", "base":"resumed", "keep":1, "tail":[]}),
            ];
            std::fs::write(
                &file,
                rows.iter()
                    .map(|row| format!("{row}\n"))
                    .collect::<String>(),
            )
            .unwrap();

            let mut reader = Journal::new(&file).recognizing_restart_continuations(true);
            reader.refresh().unwrap();
            assert_eq!(reader.proves_restart_merge(&merged_hash), proved, "{case}");
            if proved {
                let history = reader.history(false).unwrap();
                assert_eq!(history.len(), 1, "{case}");
                assert_eq!(history.mid(0), original_hash, "{case}");
                assert_eq!(reader.restart_exclusions(), [resume_uuid], "{case}");
                // Whoever reads the chat without its host finds the message by the same name.
                let content = crate::claude_code::content::claude_code_journal(&file, 0);
                content.leave_out([resume_uuid.to_owned()].into());
                let found = content.transcript_rows(&[&original_hash], usize::MAX);
                assert_eq!(found.unwrap().len(), 1, "{case}");
            } else {
                assert!(reader.restart_exclusions().is_empty(), "{case}");
            }
        }
    }

    /// Claude Code sets the effort in a system message behind the newest one, and can name
    /// another effort when it goes on.
    #[test]
    fn an_effort_setting_behind_the_message_hides_no_merge() {
        let text = |text: &str| json!({"type":"text", "text":text});
        let prompt = json!({"role":"user", "content":[text("first words")]});
        let merged = json!({"role":"user", "content":[text("first words\n"), text(CONTINUE)]});
        let effort =
            |level: &str| json!({"role":"system", "content":[], "output_config":{"effort":level}});
        let (before, after) = (effort("xhigh"), effort("medium"));
        let blob = |message: &Value| json!({"type":"api-request-blob", "hash":message_hash(message), "message":message});
        let request = |id: &str, tail: [&Value; 2]| json!({"type":"api-request", "id":id, "tail":tail.map(message_hash)});
        let uuid = "89742362-11ec-407c-9a29-b23e3009e662";
        for with_blob in [true, false] {
            let mut rows = vec![
                blob(&prompt),
                blob(&before),
                request("cut", [&prompt, &before]),
                json!({"type":"user", "uuid":uuid, "isMeta":true, "message":{"role":"user", "content":[text(CONTINUE)]}}),
            ];
            if with_blob {
                rows.push(blob(&merged));
            }
            rows.push(blob(&after));
            rows.push(request("resumed", [&merged, &after]));
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("session.jsonl");
            let lines: String = rows.iter().map(|row| format!("{row}\n")).collect();
            std::fs::write(&file, lines).unwrap();
            let mut reader = Journal::new(&file).recognizing_restart_continuations(true);
            reader.refresh().unwrap();
            assert!(reader.proves_restart_merge(&message_hash(&merged)));
            assert_eq!(reader.restart_exclusions(), [uuid]);
            let history = reader.history(false).unwrap();
            assert_eq!(history.mid(0), message_hash(&prompt));
        }
    }

    #[test]
    fn claude_restart_meta_rows_keep_the_original_user_id_and_text() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        let prompt = json!({"role":"user", "content":"original text\n"});
        let merged = json!({"role":"user", "content":[
            {"type":"text", "text":"original text\n\n"}, {"type":"text", "text": CONTINUE}
        ]});
        let original_id = message_hash(&prompt);
        let merged_id = message_hash(&merged);
        let uuid = "89742362-11ec-407c-9a29-b23e3009e662";
        let again = "0174a1fd-9600-4eb1-b7b0-86752d3514b1";
        let blob = |hash: &str, message: &Value| json!({"type":"api-request-blob", "hash":hash, "message":message});
        let request = |id: &str, hash: &str| json!({"type":"api-request", "id":id, "tail":[hash]});
        let continuation = |uuid: &str, meta: bool| {
            json!({"type":"user", "uuid":uuid, "isMeta":meta,
            "message":{"role":"user", "content":[{"type":"text", "text":CONTINUE}]}})
        };
        let run = |meta: bool, enabled: bool| {
            let rows = [
                blob(&original_id, &prompt),
                request("req-first", &original_id),
                continuation(uuid, meta),
                blob(&merged_id, &merged),
                request("req-resume", &merged_id),
                continuation(again, meta),
                request("req-resume-again", &merged_id),
            ];
            std::fs::write(
                &file,
                rows.iter()
                    .map(|row| format!("{row}\n"))
                    .collect::<String>(),
            )
            .unwrap();
            let mut reader = Journal::new(&file).recognizing_restart_continuations(enabled);
            reader.refresh().unwrap();
            let history = reader.history(false).unwrap();
            assert_eq!(history.len(), 1);
            let mid = history.mid(0).into_owned();
            let known = reader
                .known(false, std::slice::from_ref(&merged_id))
                .unwrap()
                .pop()
                .flatten()
                .unwrap();
            assert_eq!(known.mid, mid);
            assert_eq!(known.parts.len(), if meta && enabled { 1 } else { 2 });
            // Only a merge after a resume row is proven; the original never is.
            assert_eq!(reader.proves_restart_merge(&merged_id), meta && enabled);
            assert!(!reader.proves_restart_merge(&original_id));
            (mid, reader.restart_exclusions())
        };
        assert_eq!(
            run(true, true),
            (original_id.clone(), vec![again.to_owned(), uuid.to_owned()])
        );
        assert_eq!(run(false, true), (merged_id.clone(), vec![]));
        assert_eq!(run(true, false), (merged_id, vec![]));
    }
}
