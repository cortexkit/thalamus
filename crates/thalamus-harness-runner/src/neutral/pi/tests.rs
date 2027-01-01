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
    assert_eq!(tool.1.attachments().len(), 1);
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
/// against (`head/numbered.ts`), so the module and the extension number alike.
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

/// An assistant row calling each of `calls`, stopped as `stop`.
fn calling(id: &str, stop: &str, calls: &[&str]) -> Value {
    let content: Vec<Value> = calls
        .iter()
        .map(|call| json!({"type": "toolCall", "id": call, "name": "bash", "arguments": {"command": "ls"}}))
        .collect();
    message(
        id,
        json!({"role": "assistant", "stopReason": stop, "content": content}),
    )
}

fn result_row(id: &str, call: &str, text: &str) -> Value {
    message(
        id,
        json!({"role": "toolResult", "toolCallId": call, "toolName": "bash", "isError": false,
            "content": [{"type": "text", "text": text}]}),
    )
}

fn user_row(id: &str) -> Value {
    message(
        id,
        json!({"role": "user", "content": [{"type": "text", "text": "next"}]}),
    )
}

/// The tool parts of the entry with id `mid`, in order.
fn tools<'a>(entries: &'a [Entry], mid: &str) -> Vec<&'a ToolPart> {
    entries
        .iter()
        .find(|entry| entry.mid == mid)
        .unwrap()
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool),
            _ => None,
        })
        .collect()
}

/// The error Pi sends the model for a call it closed without a result.
fn assert_no_result(tool: &ToolPart) {
    assert_eq!(tool.status, ToolStatus::Error, "{tool:?}");
    assert_eq!(tool.output.as_deref(), Some("No result provided"));
    assert_eq!(tool.output_bytes, Some("No result provided".len() as u64));
    assert!(tool.attachments().is_empty());
}

/// Pi answers a call with `No result provided`, as an error, once a user message follows
/// it with no result between: the call's part carries that answer.
#[test]
fn a_call_a_user_row_follows_without_a_result_is_closed_with_no_result() {
    let rows = [calling("a1", "toolUse", &["call_1"]), user_row("u2")];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    assert_no_result(tools(&entries, "a1")[0]);
}

#[test]
fn a_call_nothing_follows_is_still_running() {
    let rows = [user_row("u1"), calling("a1", "toolUse", &["call_1"])];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    let tool = tools(&entries, "a1")[0];
    assert_eq!(tool.status, ToolStatus::Running);
    assert_eq!(tool.output, None);
}

#[test]
fn a_call_answered_before_the_user_row_keeps_its_stored_result() {
    let rows = [
        calling("a1", "toolUse", &["call_1"]),
        result_row("r1", "call_1", "listed"),
        user_row("u2"),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    let tool = tools(&entries, "a1")[0];
    assert_eq!(tool.status, ToolStatus::Completed);
    assert_eq!(tool.output.as_deref(), Some("listed"));
}

/// The next assistant row closes the calls before it too, and only the unanswered one
/// takes Pi's answer.
#[test]
fn an_assistant_row_closes_only_the_unanswered_calls_before_it() {
    let rows = [
        calling("a1", "toolUse", &["call_1", "call_2"]),
        result_row("r1", "call_1", "listed"),
        message(
            "a2",
            json!({"role": "assistant", "stopReason": "stop",
                "content": [{"type": "text", "text": "done"}]}),
        ),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    let tools = tools(&entries, "a1");
    assert_eq!(tools[0].status, ToolStatus::Completed);
    assert_eq!(tools[0].output.as_deref(), Some("listed"));
    assert_no_result(tools[1]);
}

/// Pi sends an extension message as user text, so it closes a call as a user row does.
#[test]
fn an_extension_message_closes_a_call() {
    let rows = [
        calling("a1", "toolUse", &["call_1"]),
        json!({"type": "custom_message", "id": "c1", "parentId": "a1", "timestamp": AT,
               "customType": "cortexkit:note", "content": "a reminder", "display": false}),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    assert_no_result(tools(&entries, "a1")[0]);
}

/// An assistant row Pi leaves out of the history (stopped by an error) has its calls
/// closed by what follows like any other, and a result stored after the closing row
/// isn't the call's: Pi has already answered it.
#[test]
fn a_skipped_rows_calls_close_and_a_late_result_is_not_taken() {
    let rows = [
        calling("a1", "error", &["call_1"]),
        user_row("u2"),
        result_row("r3", "call_1", "late"),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    assert_no_result(tools(&entries, "a1")[0]);
}

/// A system row is not one Pi closes calls at.
#[test]
fn a_system_row_closes_nothing() {
    let rows = [
        calling("a1", "toolUse", &["call_1"]),
        message(
            "s2",
            json!({"role": "system", "content": [{"type": "text", "text": "note"}]}),
        ),
    ];
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    assert_eq!(tools(&entries, "a1")[0].status, ToolStatus::Running);
}

/// Rows read as runs with rows left out between them: a call whose run ends while it
/// waits is decided by nothing in a later run, since what lies between may close it.
#[test]
fn a_call_waiting_at_the_end_of_its_run_takes_nothing_from_a_later_run() {
    let first = [calling("a1", "toolUse", &["call_1"])];
    let later = [result_row("r5", "call_1", "listed"), user_row("u6")];
    let results = results_in_runs([&first[..], &later[..]]);
    assert!(!results.contains_key(&("a1", "call_1")), "{results:?}");
    let together = [first[0].clone(), later[0].clone(), later[1].clone()];
    assert_eq!(
        results_in_runs([&together[..]])[&("a1", "call_1")]["content"][0]["text"],
        "listed"
    );
}

/// The provider learns that a call it was sent running is now closed the way it learns
/// that a result arrived: the call's entry changed, so the next notice starts at it again
/// and carries it as the error Pi sends the model.
#[test]
fn a_notice_after_the_closing_row_sends_the_closed_call_again() {
    use cortexkit_role_compaction::notice::{Conditions, NoticeAnswer};
    use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
    use cortexkit_role_compaction::setup::ModelRef;

    use crate::neutral::notices::Outbox;
    let conditions = || {
        Conditions::new(
            ModelRef::new("anthropic", "claude-opus-5-5"),
            1_000_000,
            32_000,
            ProviderRules::new(SignedParts::Bound, EditCost::Suffix),
        )
    };
    let numbered = |rows: &[Value]| {
        let mut entries = entries(rows, 1, &Known::default()).unwrap();
        crate::neutral::number(0, &mut entries);
        entries
    };
    let mut rows = vec![user_row("u1"), calling("a1", "toolUse", &["call_1"])];
    let mut outbox = Outbox::default();
    outbox.wrote();
    let first = outbox
        .next(&numbered(&rows), None, conditions(), None, false)
        .unwrap();
    assert_eq!(first.entries.len(), 2);
    assert_eq!(tools(&first.entries, "a1")[0].status, ToolStatus::Running);
    outbox.answered(Some(NoticeAnswer::Received));

    rows.push(user_row("u3"));
    outbox.wrote();
    let next = outbox
        .next(&numbered(&rows), None, conditions(), None, false)
        .unwrap();
    let mids: Vec<&str> = next
        .entries
        .iter()
        .map(|entry| entry.mid.as_str())
        .collect();
    assert_eq!(mids, ["a1", "u3"], "the closed call's entry is sent again");
    // A notice carries entries compact: a tool's output by its size alone.
    let closed = tools(&next.entries, "a1")[0];
    assert_eq!(closed.status, ToolStatus::Error);
    assert_eq!(closed.output_bytes, Some("No result provided".len() as u64));
}

#[test]
fn a_reply_with_the_counts_of_a_whole_turn_has_the_size_of_the_conversation() {
    let counts = json!({"input": 1_200, "output": 449, "cacheRead": 2_836_798, "cacheWrite": 0});
    let size = |api: &str, more: Value| {
        let mut usage = counts.clone();
        let more = more.as_object().unwrap().clone();
        usage.as_object_mut().unwrap().extend(more);
        let usage = super::usage(&json!({"api": api, "usage": usage})).unwrap();
        (usage.prompt_tokens, usage.cache_read_tokens)
    };
    let sum = (Some(2_837_998), Some(2_836_798));
    let whole = (Some(209_000), None);
    let said = |source: &str| json!({"contextTokens": 209_449, "contextTokensSource": source});
    assert_eq!(size("other", said("server")), whole);
    assert_eq!(
        size("antigravity-acp", json!({"contextTokens": 209_449})),
        whole
    );
    let mut long = said("server");
    long["output"] = json!(180_000);
    assert_eq!(size("other", long), (Some(209_449), None));
    // A number that the provider worked out itself can be far too small.
    assert_eq!(size("other", json!({"contextTokens": 209_449})), sum);
    assert_eq!(size("antigravity-acp", said("estimate")), sum);
    assert_eq!(size("other", said("estimate")), sum);
    assert_eq!(size("antigravity-acp", json!({})), sum);
    let more = json!({"contextTokens": 3_000_000, "contextTokensSource": "server"});
    assert_eq!(size("other", more), sum);
}
