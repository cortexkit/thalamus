//! The request the model sees, rendered from the plan last applied (llm-runner
//! `session_change`, `plan_notes`).
//!
//! Claude Code sends the plan's system text as exactly one block of each main-thread
//! request's `system` array, byte for byte (the rendering's first real test proves it on
//! 2.1.318). Which text that is, is Claude Code's own record: a fresh launch sends what it
//! was given in `--system-prompt-file` and records it in the session file's prompt
//! snapshot, and a `--resume` relaunch sends the snapshot's text, whatever its own file
//! says (`crate::claude_code::journal::PROMPT_SNAPSHOT`). The text the session's plan
//! holds can change while the session lives, so each request is rendered here from the
//! plan last applied:
//! - the one `system` block whose text equals the text Claude Code sends for the session
//!   (the plan-text block) carries the plan's system text instead; every other block
//!   stays as Claude Code sent it, in its order, with its cache markers;
//! - each plan note follows the user message it names, by the message's entry id (Claude
//!   Code's content hash of the message, `crate::claude_code::journal`). Where Claude Code
//!   already put a `role: system` message right after that message (its per-turn control
//!   message, `{"role":"system","content":[],"output_config":{..}}`), the note's texts
//!   are added to that message's content, its other members kept, so the request still
//!   holds one system message there. Elsewhere the note is a system message of its own.
//!
//! A request with no plan-text block, or more than one, can't be rendered: which block
//! holds the plan's words can't be told, so it is never forwarded.
//!
//! Every byte the rendering doesn't change is copied as Claude Code wrote it, so the
//! provider's prompt cache sees the same prefix from request to request: the plan text
//! and the notes come from the runner's records, which a module restart doesn't change.

use super::request::encoded;
use super::scan::{self, Edits, Malformed, Span};
use crate::claude_code::journal::message_hash;
use serde_json::Value;
use std::collections::HashMap;

/// The reason a run ends with when one of its requests was held because it had no
/// plan-text block, or more than one.
pub const PLAN_TEXT_MISSING: &str = "plan_text_missing";

/// A plan note as a request lists it: the user message it follows, by entry id, and its
/// texts in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Note {
    pub after: String,
    pub texts: Vec<String>,
}

/// What a request is rendered from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rendering {
    /// The text Claude Code sends for the session's plan: the plan-text block is the one
    /// `system` block whose text equals it.
    pub plan_text: String,
    /// Where `plan_text` was read from, as a refusal names it: the session file's prompt
    /// snapshot, or the launch's `--system-prompt-file` before Claude Code wrote one.
    pub plan_text_from: &'static str,
    /// The system text of the plan last applied, which the plan-text block carries.
    pub system: String,
    /// The plan notes the request lists, oldest first.
    pub notes: Vec<Note>,
}

/// A rendered request.
#[derive(Debug)]
pub(super) struct Rendered {
    pub body: Vec<u8>,
    /// The `after` of every note whose message the request doesn't carry: those notes
    /// were left out.
    pub missing: Vec<String>,
}

/// Why a request can't be rendered.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Unrendered {
    /// The request has no plan-text block, or more than one; the text says which.
    PlanText(String),
    /// The body couldn't be walked.
    Malformed(String),
}

/// Render `body`, the request as the model would otherwise see it (plan tools renamed),
/// from `rendering`. `sent` is the request as Claude Code sent it: the entry ids of its
/// messages are the content hashes of those, before any renaming. Both hold the same
/// messages in the same order.
pub(super) fn render(
    body: &[u8],
    sent: &Value,
    rendering: &Rendering,
) -> Result<Rendered, Unrendered> {
    let walk = |Malformed(at)| {
        Unrendered::Malformed(format!("the request body could not be walked at byte {at}"))
    };
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let mut edits = Edits::default();

    let block = plan_text_block(body, &top, rendering).map_err(|error| match error {
        Located::Malformed(at) => walk(at),
        Located::Not(why) => Unrendered::PlanText(why),
    })?;
    if rendering.system != rendering.plan_text {
        edits.replace(block, encoded(&rendering.system));
    }

    let mut missing = Vec::new();
    if !rendering.notes.is_empty() {
        let messages = scan::member(&top, "messages")
            .filter(|m| scan::is_array(body, &m.value))
            .map(|m| scan::array(body, &m.value))
            .transpose()
            .map_err(walk)?
            .unwrap_or_default();
        let ids = entry_ids(sent);
        // The notes for each message, in the order listed.
        let mut placed: Vec<(&str, Vec<&str>)> = Vec::new();
        for note in &rendering.notes {
            match placed.iter_mut().find(|(after, _)| *after == note.after) {
                Some((_, texts)) => texts.extend(note.texts.iter().map(String::as_str)),
                None => placed.push((
                    note.after.as_str(),
                    note.texts.iter().map(String::as_str).collect(),
                )),
            }
        }
        for (after, texts) in placed {
            let found = ids
                .iter()
                .position(|(id, role)| id.as_str() == after && role.as_str() == "user")
                .filter(|at| *at < messages.len());
            let Some(at) = found else {
                missing.push(after.to_owned());
                continue;
            };
            if texts.is_empty() {
                continue;
            }
            let blocks: Vec<Vec<u8>> = texts.iter().map(|text| text_block(text)).collect();
            match messages
                .get(at + 1)
                .filter(|next| role_of(body, next).as_deref() == Some("system"))
            {
                Some(control) => join(body, control, &blocks, &mut edits).map_err(walk)?,
                None => {
                    let mut message = br#"{"role":"system","content":["#.to_vec();
                    message.extend(blocks.join(&b","[..]));
                    message.extend_from_slice(b"]}");
                    let mut inserted = b",".to_vec();
                    inserted.extend(message);
                    let end = messages[at].end;
                    edits.replace(end..end, inserted);
                }
            }
        }
    }

    let body = edits.apply(body).map_err(walk)?;
    Ok(Rendered { body, missing })
}

enum Located {
    Malformed(Malformed),
    Not(String),
}

/// The span of the string literal holding the plan-text block's text: the one `system`
/// block whose text equals `rendering`'s plan text.
fn plan_text_block(
    body: &[u8],
    top: &[scan::Member],
    rendering: &Rendering,
) -> Result<Span, Located> {
    let launch = rendering.plan_text.as_str();
    let system = scan::member(top, "system")
        .ok_or_else(|| Located::Not("the request has no system text".to_owned()))?;
    let mut matching = Vec::new();
    if scan::is_array(body, &system.value) {
        for item in scan::array(body, &system.value).map_err(Located::Malformed)? {
            if !scan::is_object(body, &item) {
                continue;
            }
            let fields = scan::object(body, &item).map_err(Located::Malformed)?;
            if let Some(text) = scan::member(&fields, "text") {
                if scan::string(body, &text.value).as_deref() == Some(launch) {
                    matching.push(text.value.clone());
                }
            }
        }
    } else if scan::string(body, &system.value).as_deref() == Some(launch) {
        matching.push(system.value.clone());
    }
    match matching.len() {
        1 => Ok(matching.remove(0)),
        0 => Err(Located::Not(format!(
            "no system block of the request equals the plan text of {}",
            rendering.plan_text_from
        ))),
        count => Err(Located::Not(format!(
            "{count} system blocks of the request equal the plan text of {}",
            rendering.plan_text_from
        ))),
    }
}

/// Each message's entry id and role, in order: Claude Code's content hash of the
/// message, with `.<n>` for the n-th repeat of an identical earlier message, as the
/// session file's request journal names them.
fn entry_ids(sent: &Value) -> Vec<(String, String)> {
    let mut seen: HashMap<String, usize> = HashMap::new();
    sent["messages"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|message| {
            let hash = message_hash(message);
            let repeats = seen.entry(hash.clone()).or_default();
            let id = if *repeats == 0 {
                hash
            } else {
                format!("{hash}.{repeats}")
            };
            *repeats += 1;
            (id, message["role"].as_str().unwrap_or_default().to_owned())
        })
        .collect()
}

/// The entry id of the request's first message: what it renders first after its system
/// text and tools, which the reconcile point compares from run to run.
pub fn first_entry(sent: &Value) -> Option<String> {
    entry_ids(sent).into_iter().next().map(|(id, _)| id)
}

/// The entry id of the message a turn's first request ends with: the user message
/// carrying the turn's prompt, the last message apart from any `role: system` message
/// after it. `None` when the request ends otherwise: with tool results (a later step of
/// a turn, a steer riding along with them), or with the model's own message.
pub fn turn_prompt(sent: &Value) -> Option<String> {
    let messages = sent["messages"].as_array()?;
    let at = messages
        .iter()
        .rposition(|message| message["role"] != "system")?;
    let message = &messages[at];
    if message["role"] != "user" {
        return None;
    }
    let starts_turn = match &message["content"] {
        Value::String(_) => true,
        Value::Array(blocks) => {
            blocks.iter().any(|block| block["type"] == "text")
                && !blocks.iter().any(|block| block["type"] == "tool_result")
        }
        _ => false,
    };
    if !starts_turn {
        return None;
    }
    entry_ids(sent).into_iter().nth(at).map(|(id, _)| id)
}

fn role_of(body: &[u8], message: &Span) -> Option<String> {
    if !scan::is_object(body, message) {
        return None;
    }
    let fields = scan::object(body, message).ok()?;
    scan::string(body, &scan::member(&fields, "role")?.value)
}

/// A text block holding `text`.
fn text_block(text: &str) -> Vec<u8> {
    let mut block = br#"{"type":"text","text":"#.to_vec();
    block.extend(encoded(text));
    block.push(b'}');
    block
}

/// Add `blocks` to the content of the system message at `message`, keeping its other
/// members and its own content first. A string content becomes the one text block it
/// stands for, followed by the blocks.
fn join(
    body: &[u8],
    message: &Span,
    blocks: &[Vec<u8>],
    edits: &mut Edits,
) -> Result<(), Malformed> {
    let joined = blocks.join(&b","[..]);
    let fields = scan::object(body, message)?;
    let Some(content) = scan::member(&fields, "content") else {
        // No content member: one is added after the last member.
        let mut added = br#","content":["#.to_vec();
        added.extend(joined);
        added.push(b']');
        let close = message.end - 1;
        edits.replace(close..close, added);
        return Ok(());
    };
    let span = content.value.clone();
    if scan::is_array(body, &span) {
        let items = scan::array(body, &span)?;
        let mut added = if items.is_empty() {
            Vec::new()
        } else {
            b",".to_vec()
        };
        added.extend(joined);
        // Before the closing bracket, after the last item (or inside an empty array).
        let at = items.last().map_or(span.start + 1, |last| last.end);
        edits.replace(at..at, added);
        return Ok(());
    }
    let mut replaced = br#"[{"type":"text","text":"#.to_vec();
    replaced.extend_from_slice(&body[span.clone()]);
    replaced.extend_from_slice(b"},");
    replaced.extend(joined);
    replaced.push(b']');
    edits.replace(span, replaced);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const LAUNCH: &str = "The plan's text.\n";

    fn rendering(system: &str, notes: Vec<Note>) -> Rendering {
        Rendering {
            plan_text: LAUNCH.to_owned(),
            plan_text_from: "the test",
            system: system.to_owned(),
            notes,
        }
    }

    fn id(message: &Value) -> String {
        message_hash(message)
    }

    fn rendered(body: &str, rendering: &Rendering) -> Result<(String, Vec<String>), Unrendered> {
        let sent: Value = serde_json::from_str(body).unwrap();
        render(body.as_bytes(), &sent, rendering).map(|rendered| {
            let text = String::from_utf8(rendered.body).unwrap();
            serde_json::from_str::<Value>(&text).expect("the rendering is JSON");
            (text, rendered.missing)
        })
    }

    /// A request whose plan text and notes are what Claude Code already sends goes out
    /// byte for byte as it came: whitespace, key order and cache markers included.
    #[test]
    fn a_request_on_the_plan_it_was_launched_with_is_unchanged() {
        let body = format!(
            r#"{{"model":"m", "system":[{{"type":"text","text":"x-anthropic-billing-header: v"}},
 {{"type":"text","text":{},"cache_control":{{"type":"ephemeral"}}}}],
 "messages":[{{"role":"user","content":[{{"type":"text","text":"go","cache_control":{{"type":"ephemeral"}}}}]}},
  {{"role":"system","content":[],"output_config":{{"effort":"medium"}}}}]}}"#,
            serde_json::to_string(LAUNCH).unwrap()
        );
        let (out, missing) = rendered(&body, &rendering(LAUNCH, Vec::new())).unwrap();
        assert_eq!(out, body);
        assert!(missing.is_empty());
    }

    /// The plan-text block alone carries the plan's new text; the blocks around it, its
    /// cache marker and every other byte stay.
    #[test]
    fn the_plan_text_block_carries_the_applied_text_and_nothing_else_changes() {
        let body = format!(
            r#"{{"system":[{{"type":"text","text":"billing"}},{{"type":"text","text":{},"cache_control":{{"type":"ephemeral"}}}}],"messages":[{{"role":"user","content":"go"}}]}}"#,
            serde_json::to_string(LAUNCH).unwrap()
        );
        let (out, _) = rendered(&body, &rendering("New text \u{e9}\n", Vec::new())).unwrap();
        assert_eq!(
            out,
            r#"{"system":[{"type":"text","text":"billing"},{"type":"text","text":"New text é\n","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"go"}]}"#
        );
    }

    /// No block equal to the launch's text, two of them, or no system text at all: the
    /// request can't be rendered, and the reason says which.
    #[test]
    fn a_request_without_exactly_one_plan_text_block_is_not_rendered() {
        let launch = serde_json::to_string(LAUNCH).unwrap();
        for (system, why) in [
            (
                r#"[{"type":"text","text":"other"}]"#.to_owned(),
                "no system block",
            ),
            (
                format!(r#"[{{"type":"text","text":{launch}}},{{"type":"text","text":{launch}}}]"#),
                "2 system blocks",
            ),
            // A block whose text differs only by a trailing line break is another text.
            (
                r#"[{"type":"text","text":"The plan's text."}]"#.to_owned(),
                "no system block",
            ),
        ] {
            let body =
                format!(r#"{{"system":{system},"messages":[{{"role":"user","content":"go"}}]}}"#);
            match rendered(&body, &rendering("new", Vec::new())) {
                Err(Unrendered::PlanText(reason)) => assert!(reason.contains(why), "{reason}"),
                other => panic!("{system}: {other:?}"),
            }
        }
        match rendered(
            r#"{"messages":[{"role":"user","content":"go"}]}"#,
            &rendering(LAUNCH, Vec::new()),
        ) {
            Err(Unrendered::PlanText(reason)) => assert!(reason.contains("no system text")),
            other => panic!("{other:?}"),
        }
    }

    /// A note for a message followed by Claude Code's control message joins that
    /// message: its texts go after the message's own content, its other members stay,
    /// and the request holds one system message there. Every other byte is unchanged.
    #[test]
    fn a_note_joins_the_control_message_that_follows_its_message() {
        let prompt = json!({"role":"user","content":[{"type":"text","text":"go","cache_control":{"type":"ephemeral"}}]});
        let body = format!(
            r#"{{"system":[{{"type":"text","text":{}}}],"messages":[{}, {{"role":"system","content":[],"output_config":{{"effort":"high"}}}}]}}"#,
            serde_json::to_string(LAUNCH).unwrap(),
            prompt
        );
        let note = Note {
            after: id(&prompt),
            texts: vec!["The plan changed.".into(), "Tool x was removed.".into()],
        };
        let (out, missing) = rendered(&body, &rendering(LAUNCH, vec![note])).unwrap();
        assert!(missing.is_empty());
        let expected = body.replace(
            r#""content":[],"output_config""#,
            r#""content":[{"type":"text","text":"The plan changed."},{"type":"text","text":"Tool x was removed."}],"output_config""#,
        );
        assert_eq!(out, expected);
        super::super::outbound::check(out.as_bytes()).unwrap();
    }

    /// A control message whose content already holds a block, or a string, keeps it
    /// first; the note's texts follow it.
    #[test]
    fn a_note_follows_what_the_control_message_already_holds() {
        let prompt = json!({"role":"user","content":"go"});
        for (content, expected) in [
            (
                r#"[{"type":"text","text":"env"}]"#,
                r#"[{"type":"text","text":"env"},{"type":"text","text":"n"}]"#,
            ),
            (
                r#""env""#,
                r#"[{"type":"text","text":"env"},{"type":"text","text":"n"}]"#,
            ),
        ] {
            let body = format!(
                r#"{{"system":{},"messages":[{prompt},{{"role":"system","content":{content}}},{{"role":"assistant","content":"ok"}}]}}"#,
                serde_json::to_string(LAUNCH).unwrap()
            );
            let note = Note {
                after: id(&prompt),
                texts: vec!["n".into()],
            };
            let (out, _) = rendered(&body, &rendering(LAUNCH, vec![note])).unwrap();
            assert_eq!(out, body.replace(content, expected), "{content}");
        }
    }

    /// With no system message after its message, a note is a system message of its own,
    /// placed right after it: last in the request, or before the run's next answer.
    #[test]
    fn a_note_without_a_control_message_is_its_own_system_message() {
        let first = json!({"role":"user","content":"first"});
        let answer = json!({"role":"assistant","content":[{"type":"text","text":"done"}]});
        let second = json!({"role":"user","content":"second"});
        let messages = [&first, &answer, &second];
        let list = |items: &[&Value]| {
            items
                .iter()
                .map(|m| m.to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        let launch = serde_json::to_string(LAUNCH).unwrap();
        let note = Note {
            after: id(&second),
            texts: vec!["n1".into(), "n2".into()],
        };
        let body = format!(r#"{{"system":{launch},"messages":[{}]}}"#, list(&messages));
        let (out, _) = rendered(&body, &rendering(LAUNCH, vec![note.clone()])).unwrap();
        let system = r#"{"role":"system","content":[{"type":"text","text":"n1"},{"type":"text","text":"n2"}]}"#;
        assert_eq!(
            out,
            format!(
                r#"{{"system":{launch},"messages":[{},{system}]}}"#,
                list(&messages)
            )
        );
        super::super::outbound::check(out.as_bytes()).unwrap();
        // The run's next step: the note stays right after its message, before the answer.
        let later = json!({"role":"assistant","content":[{"type":"text","text":"next"}]});
        let body = format!(
            r#"{{"system":{launch},"messages":[{},{later}]}}"#,
            list(&messages)
        );
        let (out, _) = rendered(&body, &rendering(LAUNCH, vec![note])).unwrap();
        assert_eq!(
            out,
            format!(
                r#"{{"system":{launch},"messages":[{},{system},{later}]}}"#,
                list(&messages)
            )
        );
        super::super::outbound::check(out.as_bytes()).unwrap();
    }

    /// A note names its message by entry id: the content hash Claude Code's journal
    /// gives it, cache markers aside, with `.<n>` for the n-th repeat of an identical
    /// earlier message. A note whose message the request doesn't carry is left out and
    /// reported.
    #[test]
    fn notes_find_their_message_by_entry_id() {
        let marked = json!({"role":"user","content":[{"type":"text","text":"same","cache_control":{"type":"ephemeral"}}]});
        let plain = json!({"role":"user","content":"same"});
        let answer = json!({"role":"assistant","content":[{"type":"text","text":"a"}]});
        let launch = serde_json::to_string(LAUNCH).unwrap();
        let body = format!(r#"{{"system":{launch},"messages":[{plain},{answer},{marked}]}}"#);
        assert_eq!(id(&plain), id(&marked), "cache markers aren't hashed");
        let notes = vec![
            Note {
                after: format!("{}.1", id(&plain)),
                texts: vec!["second".into()],
            },
            Note {
                after: "gone".into(),
                texts: vec!["lost".into()],
            },
        ];
        let (out, missing) = rendered(&body, &rendering(LAUNCH, notes)).unwrap();
        assert_eq!(missing, ["gone"]);
        let system = r#"{"role":"system","content":[{"type":"text","text":"second"}]}"#;
        assert_eq!(
            out,
            format!(r#"{{"system":{launch},"messages":[{plain},{answer},{marked},{system}]}}"#)
        );
    }
}
