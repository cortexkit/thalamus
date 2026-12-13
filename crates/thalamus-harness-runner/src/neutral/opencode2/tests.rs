//! Rows are written in the shape OpenCode 2.2.3 decodes from `session_message`
//! (`packages/schema/src/session-message.ts`), with an assistant row's parts joined in.

use cortexkit_role_compaction::part::{PartBody, Seal, ToolStatus};
use cortexkit_role_compaction::read::Role;
use serde_json::{json, Value};

use super::*;
use crate::neutral::Known;

fn server_fallback_row() -> Value {
    serde_json::from_str(include_str!(concat!(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
        "/test-vectors/server-fallback-stored-v1/opencode2-stored-message.json"
    )))
    .unwrap()
}

/// The fallback boundary, genuine thinking and usage marker are ordinary signed
/// reasoning to the mapper. Numbering must not rewrite them: the auth plugin needs
/// the boundary signature and the genuine thinking/signature in their original order.
#[test]
fn server_fallback_mapping_and_numbering_keep_all_five_parts_in_order() {
    let row = server_fallback_row();
    let original = row.clone();
    let mut mapped = entries(&[&row], 1, &Known::default()).unwrap();
    let entry = &mapped[0];
    assert_eq!(entry.role, Role::Assistant);
    assert_eq!(
        kinds(entry),
        ["reasoning", "reasoning", "text", "tool", "reasoning"]
    );
    assert_eq!(
        entry
            .parts
            .iter()
            .map(|part| part.id.as_str())
            .collect::<Vec<_>>(),
        ["0", "1", "2", "3", "4"]
    );
    for index in [0, 1, 4] {
        assert_eq!(entry.parts[index].seal, Seal::Signed);
        let PartBody::Reasoning { text, text_bytes } = &entry.parts[index].body else {
            panic!("part {index} is not reasoning");
        };
        let stored = row["content"][index]["text"].as_str().unwrap();
        assert_eq!(text.as_deref(), Some(stored));
        assert_eq!(*text_bytes, Some(stored.len() as u64));
    }
    assert_eq!(
        text_of(entry, 2),
        row["content"][2]["text"].as_str().unwrap()
    );
    let PartBody::Tool(tool) = &entry.parts[3].body else {
        panic!("part 3 is not a tool");
    };
    assert_eq!(tool.input, row["content"][3]["state"]["input"]);
    assert_eq!(tool.status, ToolStatus::Completed);
    let before = entry.parts.clone();
    crate::neutral::number(20, &mut mapped);
    assert_eq!(
        mapped[0]
            .parts
            .iter()
            .map(|part| part.tag)
            .collect::<Vec<_>>(),
        [None, None, Some(21), Some(22), None],
        "reasoning takes no tag; the text and tool result take successive tags"
    );
    for (numbered, original) in mapped[0].parts.iter().zip(before) {
        assert_eq!(numbered.id, original.id);
        assert_eq!(numbered.body, original.body);
        assert_eq!(numbered.seal, original.seal);
    }
    assert_eq!(
        row, original,
        "mapping and numbering must not mutate stored native signatures"
    );
}

/// Tag cleanup is for reply text, not reasoning. Tag-bearing derivatives of all
/// three reasoning parts prove the mapper bypasses clean_reply rather than merely
/// passing invisible marker text that happens not to contain any tag notation.
#[test]
fn server_fallback_reasoning_bypasses_reply_tag_cleaning() {
    let mut row = server_fallback_row();
    let sign = '\u{a7}';
    for index in [0, 1, 2, 4] {
        let text = row["content"][index]["text"].as_str().unwrap();
        row["content"][index]["text"] = json!(format!("{sign}35{sign} {text}"));
    }
    let original = row.clone();
    let mapped = entries(&[&row], 1, &Known::default()).unwrap();
    for index in [0, 1, 4] {
        let PartBody::Reasoning { text, .. } = &mapped[0].parts[index].body else {
            panic!("part {index} is not reasoning");
        };
        assert_eq!(text.as_deref(), row["content"][index]["text"].as_str());
    }
    assert_eq!(
        text_of(&mapped[0], 2),
        "I will read the project overview first."
    );
    assert_eq!(row, original);
}

fn row(id: &str, kind: &str, created: u64, fields: Value) -> Value {
    let mut row = json!({"id": id, "type": kind, "time": {"created": created}});
    for (key, value) in fields.as_object().unwrap() {
        row[key] = value.clone();
    }
    row
}

fn kinds(entry: &Entry) -> Vec<&'static str> {
    entry
        .parts
        .iter()
        .map(|part| match &part.body {
            PartBody::Text { .. } => "text",
            PartBody::Reasoning { .. } => "reasoning",
            PartBody::Tool(_) => "tool",
            PartBody::File(_) => "file",
            _ => "other",
        })
        .collect()
}

fn text_of(entry: &Entry, index: usize) -> &str {
    match &entry.parts[index].body {
        PartBody::Text { text } => text,
        other => panic!("part {index} is not text: {other:?}"),
    }
}

#[test]
fn markers_and_rows_the_model_never_sees_are_not_entries() {
    let rows = vec![
        row("m1", "user", 1, json!({"text": "first"})),
        row("m2", "agent-switched", 2, json!({"agent": "build"})),
        row("m3", "idle", 3, json!({"outcome": "succeeded"})),
        row(
            "m4",
            "shell",
            4,
            json!({"command": "sleep 9", "metadata": {"background": true}}),
        ),
        row(
            "m5",
            "compaction",
            5,
            json!({"status": "completed", "reason": "manual", "summary": "s"}),
        ),
        row(
            "m6",
            "model-switched",
            6,
            json!({"model": {"providerID": "a", "id": "b"}}),
        ),
        row("m7", "user", 7, json!({"text": "second"})),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    let ids: Vec<_> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    assert_eq!(ids, ["m1", "m6", "m7"]);
    let ordinals: Vec<_> = entries.iter().map(|entry| entry.ordinal).collect();
    assert_eq!(
        ordinals,
        [1, 2, 3],
        "numbers have no gaps for left-out rows"
    );
    assert!(
        entries[1].parts.is_empty(),
        "a model switch is an entry with no parts"
    );
}

#[test]
fn user_rows_send_skills_text_and_attachments_in_order() {
    let rows = vec![row(
        "m1",
        "user",
        1,
        json!({
            "text": "look",
            "skills": [{"text": "skill text"}, {}],
            "files": [
                {"mime": "text/plain", "name": "a.txt", "data": "aGVsbG8=", "source": {"type": "inline"}},
                {"mime": "image/png", "name": "b.png", "data": "AAAA", "source": {"type": "inline"}},
                {"mime": "application/zip", "name": "c.zip", "data": "AAAA", "source": {"type": "inline"}},
            ],
        }),
    )];
    let entry = &entries(&rows, 1, &Known::default()).unwrap()[0];
    assert_eq!(entry.role, Role::User);
    assert_eq!(kinds(entry), ["text", "text", "text", "file"]);
    assert_eq!(text_of(entry, 0), "skill text");
    assert_eq!(text_of(entry, 1), "look");
    assert_eq!(text_of(entry, 2), "\n\nAttached file: a.txt\n\nhello");
    let ids: Vec<_> = entry.parts.iter().map(|part| part.id.as_str()).collect();
    assert_eq!(ids, ["skill:0", "text", "file:0", "file:1"]);
}

#[test]
fn location_and_foreground_shell_rows_are_one_text_part_as_the_model_sees_them() {
    let rows = vec![
        row(
            "m1",
            "location-switched",
            1,
            json!({"location": {"directory": "/work/b"}}),
        ),
        row(
            "m2",
            "shell",
            2,
            json!({"command": "ls", "output": {"output": "a\nb"}}),
        ),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    assert_eq!(
        text_of(&entries[0], 0),
        "The working directory has been changed to /work/b."
    );
    assert_eq!(
        text_of(&entries[1], 0),
        "The following shell command was executed by the user:\n\nCommand:\nls\n\nOutput:\na\nb"
    );
}

#[test]
fn assistant_content_maps_text_reasoning_and_tools_with_their_seals() {
    let rows = vec![row(
        "m1",
        "assistant",
        1,
        json!({
            "agent": "build",
            "model": {"providerID": "anthropic", "id": "opus"},
            "content": [
                {"type": "reasoning", "text": "think", "native": {"signature": "sig"}},
                {"type": "text", "text": ""},
                {"type": "text", "text": "answer"},
                {"type": "tool", "id": "call-1", "name": "read", "state": {
                    "status": "completed", "input": {"path": "a"},
                    "content": [{"type": "text", "text": "file body"}]}},
                {"type": "tool", "id": "call-2", "name": "edit", "state": {
                    "status": "error", "input": {}, "error": {"message": "denied"}}},
                {"type": "tool", "id": "call-3", "name": "bash", "state": {
                    "status": "streaming", "input": "{\"cmd\":\"ls\"}"}},
            ],
            "tokens": {"input": 10, "output": 5, "reasoning": 2, "cache": {"read": 100, "write": 0}},
        }),
    )];
    let entry = &entries(&rows, 1, &Known::default()).unwrap()[0];
    assert_eq!(entry.role, Role::Assistant);
    assert_eq!(kinds(entry), ["reasoning", "text", "tool", "tool", "tool"]);
    let ids: Vec<_> = entry.parts.iter().map(|part| part.id.as_str()).collect();
    assert_eq!(
        ids,
        ["0", "2", "3", "4", "5"],
        "part ids are content positions, and the empty separator takes none"
    );
    assert_eq!(entry.parts[0].seal, Seal::Signed);
    let tool = |index: usize| match &entry.parts[index].body {
        PartBody::Tool(tool) => tool,
        other => panic!("part {index} is not a tool: {other:?}"),
    };
    assert_eq!(tool(2).status, ToolStatus::Completed);
    assert_eq!(tool(2).output.as_deref(), Some("file body"));
    assert_eq!(tool(3).status, ToolStatus::Error);
    assert_eq!(tool(3).output.as_deref(), Some("denied"));
    assert_eq!(tool(4).status, ToolStatus::Running);
    assert_eq!(tool(4).input, json!({"cmd": "ls"}));
    let usage = entry.usage.as_ref().unwrap();
    assert_eq!(usage.prompt_tokens, Some(110));
    assert_eq!(usage.cache_write_tokens, None, "a stored 0 is unknown");
    assert_eq!(usage.output_tokens, Some(7));
}

#[test]
fn a_dead_step_is_an_entry_with_no_parts() {
    let rows = vec![row(
        "m1",
        "assistant",
        1,
        json!({"agent": "build", "model": {"providerID": "a", "id": "b"}, "content": []}),
    )];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].parts.is_empty());
}

#[test]
fn a_row_this_runner_cannot_read_is_refused_by_name() {
    let rows = vec![row("m1", "future-kind", 1, json!({}))];
    let refused = entries(&rows, 1, &Known::default()).unwrap_err();
    assert_eq!(refused.message, "m1");
    assert_eq!(refused.reason, "message type this runner doesn't know");
}

/// A reply is mapped as the model meant it: the tag it echoed (`§35§ ok`) is cleaned
/// off, as `session.entries` serves it to the compaction provider. A person's own text
/// keeps every character.
#[test]
fn a_reply_is_mapped_cleaned_of_the_tag_it_echoed_and_a_persons_text_as_typed() {
    let sign = '\u{a7}';
    let rows = vec![
        row(
            "u1",
            "user",
            1,
            json!({"text": format!("{sign}1{sign} is what I mean")}),
        ),
        row(
            "a1",
            "assistant",
            2,
            json!({"finish": "stop", "time": {"created": 2, "completed": 3},
            "content": [{"type": "text", "text": format!("{sign}35{sign} ok")}]}),
        ),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    assert_eq!(
        text_of(&entries[0], 0),
        format!("{sign}1{sign} is what I mean")
    );
    assert_eq!(text_of(&entries[1], 0), "ok");
}
