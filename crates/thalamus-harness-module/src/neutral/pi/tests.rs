use cortexkit_role_compaction::part::{PartBody, Seal, ToolStatus};
use cortexkit_role_compaction::read::{NoticeOrigin, Role};
use serde_json::{json, Value};

use super::*;
use crate::neutral::Known;

const AT: &str = "2026-11-02T10:00:00.000Z";

fn message(id: &str, message: Value) -> Value {
    json!({"type": "message", "id": id, "parentId": null, "timestamp": AT, "message": message})
}

fn bodies(entry: &Entry) -> Vec<&PartBody> {
    entry.parts.iter().map(|part| &part.body).collect()
}

fn rows() -> Vec<Value> {
    vec![
        message(
            "u1",
            json!({"role": "user", "content": "hello", "timestamp": 1}),
        ),
        json!({"type": "model_change", "id": "mc", "parentId": "u1", "timestamp": AT,
               "provider": "anthropic", "modelId": "claude"}),
        message(
            "a1",
            json!({"role": "assistant", "stopReason": "toolUse",
                "usage": {"input": 10, "output": 4, "cacheRead": 90, "cacheWrite": 0, "totalTokens": 104},
                "content": [
                    {"type": "thinking", "thinking": "plan", "thinkingSignature": "sig"},
                    {"type": "text", "text": "running it"},
                    {"type": "toolCall", "id": "call_1", "name": "bash", "arguments": {"command": "ls"}}]}),
        ),
        message(
            "r1",
            json!({"role": "toolResult", "toolCallId": "call_1", "toolName": "bash", "isError": false,
                "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"},
                            {"type": "image", "data": "AAAA", "mimeType": "image/png"}]}),
        ),
        json!({"type": "custom_message", "id": "c1", "parentId": "r1", "timestamp": AT,
               "customType": "cortexkit:note", "content": "a reminder", "display": false}),
        json!({"type": "branch_summary", "id": "b1", "parentId": "c1", "timestamp": AT,
               "fromId": "u1", "summary": "tried another way"}),
        json!({"type": "compaction", "id": "k1", "parentId": "b1", "timestamp": AT,
               "summary": "s", "firstKeptEntryId": "u1", "tokensBefore": 1}),
        message(
            "a2",
            json!({"role": "assistant", "stopReason": "toolUse",
                "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0},
                "content": [{"type": "toolCall", "id": "call_2", "name": "read", "arguments": {"path": "x"}}]}),
        ),
    ]
}

#[test]
fn every_message_row_extension_message_and_branch_summary_is_an_entry_in_order() {
    let entries = entries(&rows(), 1, &Known::default()).unwrap();
    let mids: Vec<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    assert_eq!(
        mids,
        ["u1", "a1", "r1", "c1", "b1", "a2"],
        "the model change and the marker aren't"
    );
    let ordinals: Vec<u64> = entries.iter().map(|entry| entry.ordinal).collect();
    assert_eq!(ordinals, [1, 2, 3, 4, 5, 6]);
    let roles: Vec<Role> = entries.iter().map(|entry| entry.role.clone()).collect();
    assert_eq!(
        roles,
        [
            Role::User,
            Role::Assistant,
            Role::User,
            Role::User,
            Role::User,
            Role::Assistant
        ]
    );
    assert!(
        entries[2].parts.is_empty(),
        "a tool result row's result sits in the call's part"
    );
    match bodies(&entries[4])[..] {
        [PartBody::Text { text }] => assert!(text.contains("tried another way"), "{text}"),
        ref other => panic!("{other:?}"),
    }
}

#[test]
fn a_tool_call_carries_its_result_from_the_later_row_and_waits_while_there_is_none() {
    let entries = entries(&rows(), 1, &Known::default()).unwrap();
    let tool = entries[1]
        .parts
        .iter()
        .find_map(|part| match &part.body {
            PartBody::Tool(tool) => Some((part, tool)),
            _ => None,
        })
        .unwrap();
    assert_eq!(tool.0.id, "call_1");
    assert_eq!(tool.1.status, ToolStatus::Completed);
    assert_eq!(tool.1.output.as_deref(), Some("a\nb"));
    assert_eq!(tool.1.input, json!({"command": "ls"}));
    assert_eq!(tool.1.attachments.len(), 1);
    let PartBody::Tool(waiting) = &entries[5].parts[0].body else {
        unreachable!()
    };
    assert_eq!(waiting.status, ToolStatus::Running);
    assert_eq!(waiting.output, None);
}

#[test]
fn seals_usage_and_the_runners_notices_are_mapped() {
    let mut known = Known::default();
    let origin = NoticeOrigin::new("magic-context").with_template("note");
    known.notices.insert("c1".into(), origin.clone());
    let entries = entries(&rows(), 1, &known).unwrap();
    let seals: Vec<Seal> = entries[1]
        .parts
        .iter()
        .map(|part| part.seal.clone())
        .collect();
    assert_eq!(seals, [Seal::Signed, Seal::None, Seal::None]);
    let usage = entries[1].usage.unwrap();
    assert_eq!(usage.prompt_tokens, Some(100));
    assert_eq!(usage.cache_read_tokens, Some(90));
    assert_eq!(usage.output_tokens, Some(4));
    assert_eq!(entries[5].usage, None, "all-zero counts are unreported");
    assert_eq!(entries[3].notice.as_ref(), Some(&origin));
}

#[test]
fn a_reply_is_mapped_cleaned_of_tag_notation() {
    let sign = '\u{a7}';
    let reply = format!("{sign}7{sign} done, see {sign}3{sign}");
    let rows = vec![message(
        "a1",
        json!({"role": "assistant", "stopReason": "stop", "content": [{"type": "text", "text": reply}]}),
    )];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    match bodies(&entries[0])[..] {
        [PartBody::Text { text }] => assert_eq!(text, "done, see"),
        ref other => panic!("{other:?}"),
    }
}

#[test]
fn an_empty_text_block_is_not_a_part() {
    let rows = vec![message(
        "a1",
        json!({"role": "assistant", "stopReason": "stop",
            "content": [{"type": "text", "text": ""}, {"type": "text", "text": "done"}]}),
    )];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    let ids: Vec<&str> = entries[0]
        .parts
        .iter()
        .map(|part| part.id.as_str())
        .collect();
    assert_eq!(ids, ["1"]);
}

/// The numbering vectors the extension's own numbering of new entries is also tested
/// against (`head/numbered.mjs`), so the module and the extension number alike.
#[test]
fn the_shared_numbering_vectors_hold() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../../pi-extension/thalamus/test/vectors/neutral-numbering-pi.json"
    ))
    .unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let rows = case["entries"].as_array().unwrap();
        let mut entries = entries(rows, 1, &Known::default()).unwrap();
        crate::neutral::number(case["checkpoint"].as_u64().unwrap(), &mut entries);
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
        assert_eq!(Value::from(actual), case["parts"], "case {name}");
    }
}
