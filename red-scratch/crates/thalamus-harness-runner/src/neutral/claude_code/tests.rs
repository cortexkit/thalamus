use super::*;
use cortexkit_role_compaction::part::Delivered;
use serde_json::json;

fn message(id: &str, role: &str, content: Value, at: u64) -> Value {
    json!({"id": id, "type": "message", "role": role,
        "message": {"role": role, "content": content}, "time": {"created": at}})
}

fn answer(id: &str, content: Value, at: u64) -> Value {
    let mut row = message(id, "assistant", content, at);
    row["model"] = json!("claude-haiku-5-5");
    row["usage"] = json!({"input_tokens": 4, "cache_read_input_tokens": 900,
        "cache_creation_input_tokens": 100, "output_tokens": 50});
    row
}

/// A turn that called a plan tool, as the host reads it: the prompt, Claude Code's
/// empty system message, the answer that called the tool, the result's message, and the
/// final answer.
fn tool_turn() -> Vec<Value> {
    vec![
        message("hash-prompt", "user", json!("call echo please"), 1_000),
        message("hash-system", "system", json!([]), 1_000),
        answer(
            "msg_call",
            json!([{"type": "text", "text": "Calling echo."},
                {"type": "tool_use", "id": "toolu_1", "name": "echo", "input": {"text": "hi"}}]),
            2_000,
        ),
        message(
            "hash-result",
            "user",
            json!([{"type": "tool_result", "tool_use_id": "toolu_1",
                "content": [{"type": "text", "text": "echo: hi"}]}]),
            3_000,
        ),
        answer(
            "msg_final",
            json!([{"type": "text", "text": "Echo said hi."}]),
            4_000,
        ),
    ]
}

fn texts(entry: &Entry) -> Vec<String> {
    entry
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Text { text } => Some(text.to_string()),
            _ => None,
        })
        .collect()
}

/// Every message is an entry in order, a call and its result are one tool part on the
/// call's answer, and the result's message is an entry with no part.
#[test]
fn a_tool_turn_maps_to_one_entry_per_message_with_the_call_and_result_as_one_part() {
    let rows = tool_turn();
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    let mids: Vec<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    assert_eq!(
        mids,
        [
            "hash-prompt",
            "hash-system",
            "msg_call",
            "hash-result",
            "msg_final"
        ]
    );
    let ordinals: Vec<u64> = entries.iter().map(|entry| entry.ordinal).collect();
    assert_eq!(ordinals, [1, 2, 3, 4, 5]);
    assert_eq!(entries[0].role, Role::User);
    assert_eq!(texts(&entries[0]), ["call echo please"]);
    assert_eq!(entries[0].parts[0].id, "0");
    assert_eq!(entries[1].role, Role::System);
    assert!(entries[1].parts.is_empty());
    assert!(entries[3].parts.is_empty(), "{:?}", entries[3].parts);
    let call = &entries[2];
    assert_eq!(call.role, Role::Assistant);
    assert_eq!(call.parts.len(), 2);
    assert_eq!(call.parts[0].id, "0");
    assert_eq!(call.parts[1].id, "toolu_1");
    let PartBody::Tool(tool) = &call.parts[1].body else {
        panic!("{:?}", call.parts[1]);
    };
    assert_eq!(tool.call_id, "toolu_1");
    assert_eq!(tool.name, "echo");
    assert_eq!(tool.input, json!({"text": "hi"}));
    assert_eq!(tool.status, ToolStatus::Completed);
    assert_eq!(tool.output.as_deref(), Some("echo: hi"));
    let usage = call.usage.unwrap();
    assert_eq!(usage.prompt_tokens, Some(1_004));
    assert_eq!(usage.cache_read_tokens, Some(900));
    assert_eq!(usage.cache_write_tokens, Some(100));
    assert_eq!(usage.output_tokens, Some(50));
    assert_eq!(call.written_at, 2_000);
}

/// A call whose result the history doesn't hold yet is running; a result Claude Code
/// stored as an error makes the call's part an error.
#[test]
fn a_call_without_its_result_runs_and_an_error_result_fails_it() {
    let rows = tool_turn();
    let running = entries(&rows[..3], 1, &Known::default()).unwrap();
    let PartBody::Tool(tool) = &running[2].parts[1].body else {
        panic!();
    };
    assert_eq!(tool.status, ToolStatus::Running);
    assert_eq!(tool.output, None);
    let mut rows = tool_turn();
    rows[3]["message"]["content"][0]["is_error"] = json!(true);
    rows[3]["message"]["content"][0]["content"] = json!("the tool failed");
    let failed = entries(&rows, 1, &Known::default()).unwrap();
    let PartBody::Tool(tool) = &failed[2].parts[1].body else {
        panic!();
    };
    assert_eq!(tool.status, ToolStatus::Error);
    assert_eq!(tool.output.as_deref(), Some("the tool failed"));
}

/// A compaction marker's row is no entry, and the entries after it are numbered on from
/// the ones before.
#[test]
fn a_marker_is_no_entry_and_ordinals_run_on_past_it() {
    let mut rows = tool_turn();
    rows.push(json!({"id": "boundary-1", "type": "compaction",
        "marker": "<thalamus-marker id=\"m1\" checkpoint=\"3\"/>", "time": {"created": 5_000}}));
    rows.push(message(
        "hash-next",
        "user",
        json!("after the marker"),
        6_000,
    ));
    let entries = entries(&rows, 10, &Known::default()).unwrap();
    assert_eq!(entries.len(), 6);
    assert_eq!(entries[5].mid, "hash-next");
    assert_eq!(entries[5].ordinal, 15);
}

/// A steer Claude Code carried with a tool result is a text part of the result's
/// message, and the sends delivered with a call's result ride on its tool part, by the
/// call's key.
#[test]
fn a_steer_and_the_sends_delivered_with_a_result_reach_their_entries() {
    let mut rows = tool_turn();
    rows[3]["message"]["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type": "text", "text": "The user sent a new message while you were working:\nsteer"}));
    let mut known = Known::default();
    let delivered = vec![Delivered::new("prefrontal-core", "rode with the result")];
    known
        .delivered
        .insert(call_key("msg_call", "toolu_1"), delivered.clone());
    let entries = entries(&rows, 1, &known).unwrap();
    assert_eq!(
        texts(&entries[3]),
        ["The user sent a new message while you were working:\nsteer"]
    );
    assert_eq!(entries[3].parts[0].id, "1");
    let PartBody::Tool(tool) = &entries[2].parts[1].body else {
        panic!();
    };
    assert_eq!(tool.delivered().unwrap_or_default(), &delivered[..]);
    // What mapping the call read is listed for reuse: its delivered sends and result.
    let results = results(&rows);
    let inputs = inputs("msg_call", Some(&entries[2]), &known, &results);
    assert_eq!(inputs.calls.len(), 1);
    assert_eq!(inputs.calls[0].0, Some(&delivered));
    assert_eq!(inputs.calls[0].1, Some(&rows[3]["message"]["content"][0]));
}

/// The part ids the gateway is told for each block are those the entry's parts carry: a
/// tool result's and an empty text's are none.
#[test]
fn the_part_ids_of_a_message_are_its_entrys() {
    let mut rows = tool_turn();
    rows[2]["message"]["content"]
        .as_array_mut()
        .unwrap()
        .insert(
            0,
            json!({"type": "thinking", "thinking": "hmm", "signature": "sig"}),
        );
    rows[4]["message"]["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type": "text", "text": ""}));
    let entries = entries(&rows, 1, &Known::default()).unwrap();
    for (row, entry) in rows.iter().zip(&entries) {
        let named: Vec<String> = part_ids(&row["message"]).into_iter().flatten().collect();
        let parts: Vec<String> = entry.parts.iter().map(|part| part.id.clone()).collect();
        assert_eq!(named, parts, "{row}");
    }
    assert_eq!(
        part_ids(&rows[2]["message"]),
        [Some("0".into()), Some("1".into()), Some("toolu_1".into())]
    );
    assert_eq!(part_ids(&rows[3]["message"]), [None]);
    assert_eq!(part_ids(&rows[4]["message"]), [Some("0".into()), None]);
    assert_eq!(part_ids(&rows[0]["message"]), [Some("0".into())]);
    assert_eq!(entries[2].parts[0].seal, Seal::Signed);
    assert!(matches!(
        &entries[2].parts[0].body,
        PartBody::Reasoning { text: Some(text), .. } if text == "hmm"
    ));
}

/// An answer Claude Code wrote itself reports no usage, and a message the history can't
/// say enough about is unreadable rather than guessed.
#[test]
fn unreported_usage_is_unknown_and_unreadable_rows_are_refused() {
    let mut row = answer("msg_synthetic", json!([{"type": "text", "text": "x"}]), 1);
    row.as_object_mut().unwrap().remove("usage");
    let mapped = entries(&[row], 1, &Known::default()).unwrap();
    assert_eq!(mapped[0].usage, None);
    let good = message("hash", "user", json!("x"), 1);
    for (change, reason) in [
        (json!({"id": null}), "row has no id"),
        (
            json!({"role": "tool"}),
            "message has a role Claude Code doesn't send",
        ),
        (json!({"time": {}}), "message has no time"),
        (
            json!({"type": "other"}),
            "row of a kind this runner doesn't know",
        ),
    ] {
        let mut row = good.clone();
        for (key, value) in change.as_object().unwrap() {
            row[key] = value.clone();
        }
        let error = entries(&[row], 1, &Known::default()).unwrap_err();
        assert_eq!(error.reason, reason);
    }
}
