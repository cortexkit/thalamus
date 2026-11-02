use ck_contract_draft::part::{Delivered, PartBody, Seal, ToolStatus, Transport};
use ck_contract_draft::read::{entry_digest, NoticeOrigin, Role};
use serde_json::{json, Value};

use super::*;
use crate::neutral::{number, Known};

fn user(id: &str, created: u64, parts: Value) -> Value {
    json!({"info": {"id": id, "role": "user", "time": {"created": created}}, "parts": parts})
}

fn assistant(id: &str, created: u64, extra: Value, parts: Value) -> Value {
    let mut info = json!({"id": id, "role": "assistant", "time": {"created": created}});
    for (key, value) in extra.as_object().unwrap() {
        info[key] = value.clone();
    }
    json!({"info": info, "parts": parts})
}

fn text(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "text", "text": text})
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
            PartBody::Opaque(_) => "opaque",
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
fn a_completed_compaction_pair_is_the_marker_and_an_unfinished_one_is_sent_like_any_row() {
    let compaction = |id: &str| json!([{"id": id, "type": "compaction", "auto": false}]);
    let messages = vec![
        user("m1", 1, json!([text("p1", "first")])),
        // A completed pair: neither row is an entry.
        user("c1", 2, compaction("cp1")),
        assistant(
            "s1",
            3,
            json!({"summary": true, "finish": "stop", "parentID": "c1"}),
            json!([text("sp1", "summary")]),
        ),
        // An unfinished pair: its summary failed, so OpenCode sends both rows.
        user("c2", 4, compaction("cp2")),
        assistant(
            "s2",
            5,
            json!({"summary": true, "parentID": "c2",
                   "error": {"name": "APIError", "data": {"message": "overloaded"}}}),
            json!([text("sp2", "half a summary")]),
        ),
        user("m2", 6, json!([text("p2", "second")])),
    ];
    let entries = entries(&messages, 1, &Known::default()).unwrap();
    let mids: Vec<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    assert_eq!(mids, ["m1", "c2", "s2", "m2"]);
    let ordinals: Vec<u64> = entries.iter().map(|entry| entry.ordinal).collect();
    assert_eq!(ordinals, [1, 2, 3, 4]);
    assert_eq!(text_of(&entries[1], 0), COMPACTION_PROMPT);
    // The failed summary ended in an error that isn't an abort: OpenCode doesn't send it.
    assert!(entries[2].parts.is_empty());
}

#[test]
fn rows_the_model_never_sees_are_entries_with_no_parts() {
    let messages = vec![
        user("u1", 1, json!([text("a", "hi")])),
        // A dead step: no parts, never finished, no error.
        assistant("dead", 2, json!({}), json!([])),
        // A step that failed after writing text.
        assistant(
            "failed",
            3,
            json!({"error": {"name": "APIError", "data": {}}}),
            json!([{"id": "s", "type": "step-start"}, text("t", "partial")]),
        ),
        // An aborted step that wrote text is still sent.
        assistant(
            "aborted",
            4,
            json!({"error": {"name": "MessageAbortedError", "data": {}}}),
            json!([{"id": "s2", "type": "step-start"}, text("t2", "kept")]),
        ),
        // An aborted step with only reasoning is not.
        assistant(
            "aborted-thinking",
            5,
            json!({"error": {"name": "MessageAbortedError", "data": {}}}),
            json!([{"id": "r", "type": "reasoning", "text": "hmm"}]),
        ),
    ];
    let entries = entries(&messages, 10, &Known::default()).unwrap();
    assert_eq!(entries.len(), 5, "every row is an entry");
    assert_eq!(entries[4].ordinal, 14);
    assert!(entries[1].parts.is_empty());
    assert!(entries[2].parts.is_empty());
    assert_eq!(kinds(&entries[3]), ["text"]);
    assert!(entries[4].parts.is_empty());
}

#[test]
fn user_parts_are_what_opencode_sends() {
    let png = "data:image/png;base64,iVBORw0KGgo=";
    let messages = vec![user(
        "u1",
        1,
        json!([
            text("t1", "visible"),
            {"id": "t2", "type": "text", "text": "hidden", "ignored": true},
            text("t3", ""),
            {"id": "f1", "type": "file", "mime": "text/plain", "url": "file:///a.txt"},
            {"id": "f2", "type": "file", "mime": "image/png", "filename": "shot.png", "url": png},
            {"id": "f3", "type": "file", "mime": "application/pdf", "url": "https://example.com/a.pdf"},
            {"id": "st", "type": "subtask", "prompt": "x"},
            {"id": "ag", "type": "agent", "name": "build"},
        ]),
    )];
    let entries = entries(&messages, 1, &Known::default()).unwrap();
    let entry = &entries[0];
    assert_eq!(kinds(entry), ["text", "file", "file", "text"]);
    let ids: Vec<&str> = entry.parts.iter().map(|part| part.id.as_str()).collect();
    assert_eq!(ids, ["t1", "f2", "f3", "st"]);
    let PartBody::File(image) = &entry.parts[1].body else {
        unreachable!()
    };
    assert_eq!(image.transport, Transport::Inline);
    assert_eq!(image.name.as_deref(), Some("shot.png"));
    assert_eq!(image.size, Some(8));
    let PartBody::File(pdf) = &entry.parts[2].body else {
        unreachable!()
    };
    assert_eq!(pdf.transport, Transport::Url);
    assert_eq!(text_of(entry, 3), SUBTASK_PROMPT);
}

#[test]
fn a_tool_call_and_its_result_are_one_part_as_opencode_sends_them() {
    let tool = |id: &str, call: &str, state: Value| json!({"id": id, "type": "tool", "callID": call, "tool": "bash", "state": state});
    let messages = vec![assistant(
        "a1",
        1,
        json!({"finish": "tool-calls"}),
        json!([
            tool(
                "p1",
                "c1",
                json!({"status": "completed", "input": {"command": "ls"}, "output": "a\nb",
                "time": {"start": 1, "end": 2},
                "attachments": [
                    {"id": "img", "type": "file", "mime": "image/png", "url": "data:image/png;base64,AAAA"},
                    {"id": "web", "type": "file", "mime": "image/png", "url": "https://x/y.png"}]})
            ),
            tool(
                "p2",
                "c2",
                json!({"status": "error", "input": {}, "error": "boom"})
            ),
            tool(
                "p3",
                "c3",
                json!({"status": "error", "input": {}, "error": "stopped",
                "metadata": {"interrupted": true, "output": "partial output"}})
            ),
            tool(
                "p4",
                "c4",
                json!({"status": "running", "input": {"command": "sleep"}})
            ),
            tool(
                "p5",
                "c5",
                json!({"status": "completed", "input": {}, "output": "old",
                "time": {"start": 1, "end": 2, "compacted": 3}})
            ),
        ]),
    )];
    let mut known = Known::default();
    known.delivered.insert(
        "c1".into(),
        vec![Delivered::new(
            "magic-context",
            Some("reminder".into()),
            "note".into(),
        )],
    );
    let entries = entries(&messages, 1, &known).unwrap();
    let tools: Vec<&ToolPart> = entries[0]
        .parts
        .iter()
        .map(|part| match &part.body {
            PartBody::Tool(tool) => tool,
            other => panic!("not a tool: {other:?}"),
        })
        .collect();
    assert_eq!(tools[0].status, ToolStatus::Completed);
    assert_eq!(tools[0].output.as_deref(), Some("a\nb"));
    assert_eq!(tools[0].output_bytes, Some(3));
    assert_eq!(tools[0].input, json!({"command": "ls"}));
    let attached: Vec<&str> = tools[0].attachments.iter().map(|a| a.id.as_str()).collect();
    assert_eq!(attached, ["img"], "only inline data reaches the model");
    assert_eq!(tools[0].delivered.len(), 1);
    assert_eq!(
        (tools[1].status, tools[1].output.as_deref()),
        (ToolStatus::Error, Some("boom"))
    );
    assert_eq!(
        (tools[2].status, tools[2].output.as_deref()),
        (ToolStatus::Completed, Some("partial output"))
    );
    assert_eq!(
        (tools[3].status, tools[3].output.as_deref()),
        (ToolStatus::Error, Some(INTERRUPTED_CALL))
    );
    assert_eq!(tools[4].output.as_deref(), Some(CLEARED_RESULT));
}

#[test]
fn seals_usage_and_runner_facts_are_mapped() {
    let messages = vec![
        user("u1", 1, json!([text("t", "remind me")])),
        assistant(
            "a1",
            2,
            json!({"finish": "stop",
                   "tokens": {"input": 10, "output": 5, "reasoning": 3, "cache": {"read": 100, "write": 0}}}),
            json!([
                {"id": "r1", "type": "reasoning", "text": "think",
                 "metadata": {"anthropic": {"signature": "sig"}}},
                {"id": "r2", "type": "reasoning", "text": "",
                 "metadata": {"openai": {"reasoningEncryptedContent": "enc"}}},
                text("x", "answer"),
            ]),
        ),
    ];
    let mut known = Known::default();
    let origin = NoticeOrigin {
        sender: "prefrontal-core".into(),
        template: None,
    };
    known.notices.insert("u1".into(), origin.clone());
    let entries = entries(&messages, 1, &known).unwrap();
    assert_eq!(entries[0].notice.as_ref(), Some(&origin));
    let seals: Vec<Seal> = entries[1].parts.iter().map(|part| part.seal).collect();
    assert_eq!(seals, [Seal::Signed, Seal::Encrypted, Seal::None]);
    let usage = entries[1].usage.unwrap();
    assert_eq!(usage.prompt_tokens, Some(110));
    assert_eq!(usage.cache_read_tokens, Some(100));
    assert_eq!(
        usage.cache_write_tokens, None,
        "OpenCode's 0 means unreported"
    );
    assert_eq!(
        usage.output_tokens,
        Some(8),
        "the whole reply, reasoning included"
    );
    assert_eq!(usage.reasoning_tokens, Some(3));
}

#[test]
fn numbering_counts_from_the_checkpoint_and_the_entry_checksum_covers_it() {
    let messages = vec![
        user("u1", 1, json!([text("t1", "q")])),
        assistant(
            "a1",
            2,
            json!({"finish": "stop"}),
            json!([{"id": "r", "type": "reasoning", "text": "x"}, text("t2", "a")]),
        ),
    ];
    let mut entries = entries(&messages, 1, &Known::default()).unwrap();
    let before = entries[1].digest.clone();
    number(40, &mut entries);
    let tags: Vec<Option<u64>> = entries
        .iter()
        .flat_map(|entry| entry.parts.iter().map(|part| part.tag))
        .collect();
    assert_eq!(tags, [Some(41), None, Some(42)]);
    assert_ne!(entries[1].digest, before);
    assert_eq!(
        entries[1].digest,
        entry_digest(Role::Assistant, None, &entries[1].parts)
    );
}

#[test]
fn a_reply_is_mapped_cleaned_of_tag_notation_and_user_text_is_not() {
    let sign = '\u{a7}';
    let noted = format!("{sign}7{sign} done, see {sign}3{sign}");
    let messages = vec![
        user("u1", 1, json!([text("t1", &noted)])),
        assistant(
            "a1",
            2,
            json!({"finish": "stop"}),
            json!([text("t2", &noted)]),
        ),
    ];
    let entries = entries(&messages, 1, &Known::default()).unwrap();
    assert_eq!(text_of(&entries[0], 0), noted);
    assert_eq!(text_of(&entries[1], 0), "done, see");
}

#[test]
fn an_empty_text_separator_between_signed_thinking_is_not_a_part() {
    let thinking = |id: &str| json!({"id": id, "type": "reasoning", "text": "x", "metadata": {"anthropic": {"signature": "s"}}});
    let messages = vec![assistant(
        "a1",
        1,
        json!({"finish": "stop"}),
        json!([
            thinking("r1"),
            text("sep", ""),
            thinking("r2"),
            text("t", "done")
        ]),
    )];
    let mut entries = entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let ids: Vec<(&str, Option<u64>)> = entries[0]
        .parts
        .iter()
        .map(|part| (part.id.as_str(), part.tag))
        .collect();
    assert_eq!(ids, [("r1", None), ("r2", None), ("t", Some(1))]);
}

/// The numbering vectors the plugin's own numbering of new messages is also tested
/// against (`shim/numbered.mjs`), so the module and the plugin number alike.
#[test]
fn the_shared_numbering_vectors_hold() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../../opencode-plugin/thalamus/test/vectors/neutral-numbering-opencode1.json"
    ))
    .unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let messages = case["messages"].as_array().unwrap();
        let mut entries = entries(messages, 1, &Known::default()).unwrap();
        number(case["checkpoint"].as_u64().unwrap(), &mut entries);
        let actual: Vec<Value> = entries
            .iter()
            .map(|entry| {
                let parts: Vec<Value> = entry
                    .parts
                    .iter()
                    .map(|part| json!([part.id, part.tag]))
                    .collect();
                json!({"mid": entry.mid, "parts": parts})
            })
            .collect();
        assert_eq!(Value::from(actual), case["entries"], "case {name}");
    }
}
