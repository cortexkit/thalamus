use super::*;
use crate::runner::store::entry_codec::for_profile;
use cortexkit_role_llm_runner::{
    read::ReadMessage, serializer_profile::pi_session_projection, tags::PartTag,
};
use serde_json::json;
use thalamus_runner_core::compaction::contract::digest::content_digest;

fn fixtures() -> impl Iterator<Item = Vec<Value>> {
    [
        include_str!("../runner/fixtures/pi/pi-1.3.0.jsonl"),
        include_str!("../runner/fixtures/pi/pi-1.4.0.jsonl"),
    ]
    .into_iter()
    .map(|fixture| {
        fixture
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    })
}

fn check_served(row: &Value, ordinal: u64, expected_count: usize) {
    let codec = for_profile("pi").unwrap();
    let decoded = codec.decode(row);
    assert_eq!(decoded.mid, row["id"].as_str());
    assert_eq!(
        decoded.role,
        Some(
            cortexkit_role_llm_runner::display::pi(row, None)
                .unwrap()
                .role
                .as_str()
        )
    );
    assert!(decoded.parent_mid.is_none());
    assert_eq!(decoded.origin, "host");
    assert!(decoded.native);
    assert!(decoded.delivered_as.is_none());
    assert_eq!(decoded.semantic_digest, content_digest(row));
    assert_eq!(decoded.content_digest, content_digest(row));
    assert_eq!(decoded.native_parts.as_ref().unwrap().len(), expected_count);
    assert_eq!(top_level_part_count("pi", row), Ok(expected_count));
    let (described, stored, _) = codec.describe(row, false).unwrap();
    assert!(described.optional.is_empty());
    assert_eq!(described.digest, content_digest(row));
    let mut read = ReadMessage::new(ordinal, decoded.mid.unwrap(), described.base);
    read.digest = Some(described.digest);
    read.part_digests = Some(described.part_digests);
    read.tags = stored
        .iter()
        .map(|part| PartTag::untagged(part.part.clone()))
        .collect();
    read.check_descriptor_rows("pi").unwrap();
    for (index, (native, stored)) in decoded
        .native_parts
        .unwrap()
        .iter()
        .zip(&stored)
        .enumerate()
    {
        assert_eq!(native.id, index.to_string());
        assert_eq!(native.wire, index);
        assert_eq!(stored.part, native.id);
        assert_eq!(stored.digest, native.digest);
    }
}

#[test]
fn pi_every_fixture_served_body_decodes() {
    for journal in fixtures() {
        // Every recorded ordinal-bearing row is on the active path of its own
        // journal prefix, including the branch abandoned later in the recording.
        for end in 1..=journal.len() {
            let projection = pi_session_projection(&journal[..end]).unwrap();
            for entry in projection.entries {
                check_served(&entry.served_body, entry.ordinal, entry.part_count);
                if role(&entry.served_body) == Some("bashExecution") {
                    assert_eq!(
                        synthesized_content(&entry.served_body).unwrap(),
                        entry.projected_content
                    );
                }
            }
        }
    }
}

#[test]
fn pi_string_content_is_part_zero() {
    let row = json!({"type":"message", "id":"string", "parentId":"control", "message":{"role":"user", "content":"hello"}});
    let codec = for_profile("pi").unwrap();
    let decoded = codec.decode(&row);
    let native = &decoded.native_parts.unwrap()[0];
    assert_eq!(native.id, "0");
    assert_eq!(native.digest, content_digest(&json!("hello")));
    let (described, _, _) = codec.describe(&row, false).unwrap();
    assert_eq!(
        described.serve_part("/message/content", 0).unwrap(),
        "hello"
    );
    assert_eq!(described.part_digests[0].part, "0");
}

#[test]
fn pi_details_is_never_a_part() {
    let mut row = json!({"type":"message", "id":"result", "message":{"role":"toolResult", "content":[{"type":"text", "text":"result"}, {"type":"image", "mimeType":"image/png", "data":"aGVsbG8="}], "details":{"content":[{"type":"text", "text":"not a part"}], "type":"text", "text":"also not a part"}}});
    let codec = for_profile("pi").unwrap();
    let (_, original, _) = codec.describe(&row, false).unwrap();
    assert_eq!(original.len(), 2);
    assert_eq!(original[0].tag_kind.as_deref(), Some("tool_result_text"));
    assert!(original[1].tag_kind.is_none());
    assert_eq!(codec.decode(&row).native_parts.unwrap().len(), 2);
    row["message"].as_object_mut().unwrap().remove("details");
    let (_, without, _) = codec.describe(&row, false).unwrap();
    assert_eq!(without.len(), 2);
    for (left, right) in original.iter().zip(without) {
        assert_eq!(left.part, right.part);
        assert_eq!(left.digest, right.digest);
        assert_eq!(left.tag_kind, right.tag_kind);
    }
}

#[test]
fn pi_edited_entry_decodes_served_content() {
    for journal in fixtures() {
        let projection = pi_session_projection(&journal).unwrap();
        let edited = projection
            .entries
            .iter()
            .find(|entry| entry.entry_id == "entry-019")
            .unwrap();
        let stored = journal
            .iter()
            .find(|entry| entry["id"] == "entry-019")
            .unwrap();
        let codec = for_profile("pi").unwrap();
        let decoded = codec.decode(&edited.served_body);
        assert_eq!(
            decoded.value["message"]["content"][0]["text"],
            "Fixture edited assistant text."
        );
        assert_ne!(decoded.content_digest, codec.decode(stored).content_digest);
        assert_eq!(
            decoded.native_parts.unwrap()[0].digest,
            content_digest(&json!({"type":"text", "text":"Fixture edited assistant text."}))
        );
        let (described, _, _) = codec.describe(&edited.served_body, false).unwrap();
        assert_eq!(described.base, edited.served_body);
    }
}

#[test]
fn pi_runtime_roles_and_synthesized_branch_content() {
    let journal = vec![
        json!({"type":"custom_message", "id":"custom", "parentId":null, "timestamp":"2026-01-01T00:00:00Z", "content":"notice"}),
        json!({"type":"branch_summary", "id":"branch", "parentId":"custom", "timestamp":"2026-01-01T00:00:01Z", "summary":"kept knowledge"}),
        json!({"type":"context_edit", "id":"edit", "parentId":"branch", "targetId":"branch", "replacement":{"content":"ignored replacement"}}),
    ];
    let projection = pi_session_projection(&journal).unwrap();
    for entry in &projection.entries {
        check_served(&entry.served_body, entry.ordinal, entry.part_count);
        if entry.entry_type == "branch_summary" {
            assert_eq!(
                synthesized_content(&entry.served_body).unwrap(),
                entry.projected_content
            );
            assert_eq!(parts(&entry.served_body).unwrap()[0].1["text"], "The following is a summary of a branch that this conversation came back from:\n\n<summary>\nkept knowledge</summary>");
        }
    }
    assert_eq!(role(&projection.entries[0].served_body), Some("custom"));
    assert_eq!(
        role(&projection.entries[1].served_body),
        Some("branchSummary")
    );
}

#[test]
fn pi_timestamp_settlement_and_unreported_facts() {
    let codec = for_profile("pi").unwrap();
    let mut row = json!({"type":"message", "id":"facts", "timestamp":"2026-01-01T01:00:04.123+01:00", "message":{"role":"assistant", "timestamp":1, "content":[]}});
    let pending = codec.decode(&row);
    assert_eq!(pending.created, 1_767_225_604_123);
    assert!(!pending.settled);
    assert!(pending.compaction_facts.usage.is_none());
    assert!(pending.compaction_facts.model.is_none());
    assert!(pending.part_shapes.is_empty());
    row["message"]["stopReason"] = json!("toolUse");
    assert!(codec.decode(&row).settled);
    row["message"]["role"] = json!("toolResult");
    row["message"].as_object_mut().unwrap().remove("stopReason");
    assert!(codec.decode(&row).settled);
    row["timestamp"] = json!("invalid");
    assert_eq!(codec.decode(&row).created, 0);
}

#[test]
fn pi_tag_content_uses_shared_classification_and_cleaning() {
    let codec = for_profile("pi").unwrap();
    let row = json!({"type":"message", "id":"tags", "message":{"role":"assistant", "content":[
        {"type":"thinking", "thinking":"private", "thinkingSignature":"signed"},
        {"type":"redacted", "data":"opaque", "text":"not exposed text"},
        {"type":"text", "text":"§12§ hello", "textSignature":"keep"},
        {"type":"toolCall", "id":"call", "name":"read", "arguments":{}}
    ]}});
    let (described, stored, _) = codec.describe(&row, true).unwrap();
    assert_eq!(
        stored
            .iter()
            .map(|part| part.tag_kind.as_deref())
            .collect::<Vec<_>>(),
        [None, None, Some("assistant_text"), None]
    );
    assert_eq!(described.base["message"]["content"][2]["text"], "hello");
    assert_eq!(
        described.base["message"]["content"][2]["textSignature"],
        "keep"
    );
    assert_eq!(
        described.base["message"]["content"][0],
        row["message"]["content"][0]
    );
    assert_eq!(codec.describe(&row, false).unwrap().0.base, row);

    let result = json!({"type":"message", "id":"images", "message":{"role":"toolResult", "content":[{"type":"image"}, {"type":"image"}]}});
    let (_, stored, _) = codec.describe(&result, false).unwrap();
    assert_eq!(
        stored[0].tag_kind.as_deref(),
        Some("tool_result_image_only")
    );
    assert!(stored[1].tag_kind.is_none());
}
