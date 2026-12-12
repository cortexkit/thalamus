use crate::runner::media::MediaPart;
use crate::runner::store::entry_codec::opencode2::OpenCode2;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_INTERRUPTION;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_INTERRUPTION_TEXT;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_OUTPUT_LIMIT;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_OUTPUT_LIMIT_TEXT;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_RESTART;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_RESTART_TEXT;
use crate::runner::store::entry_codec::opencode2::*;
use crate::runner::store::entry_codec::EntryCodec;
use serde_json::json;
use serde_json::Value;

/// The raw entry and descriptor read must retain all five stored content items,
/// including native signature bytes. The compaction projection carries only a seal;
/// replay uses these native rows, not a reconstruction from that projection.
#[test]
fn server_fallback_entry_codec_reads_back_marker_signatures_and_order() {
    let row: Value = serde_json::from_str(include_str!(concat!(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
        "/test-vectors/server-fallback-stored-v1/opencode2-stored-message.json"
    )))
    .unwrap();
    let decoded = OpenCode2.decode(&row);
    assert_eq!(decoded.role, Some("assistant"));
    assert_eq!(decoded.value, &row);
    assert_eq!(
        decoded
            .native_parts
            .unwrap()
            .iter()
            .map(|part| part.id.as_str())
            .collect::<Vec<_>>(),
        ["0", "1", "2", "3", "4"]
    );
    for tagged in [false, true] {
        assert_eq!(OpenCode2.exposed(&row, tagged), row);
        let (described, parts, media) = OpenCode2.describe(&row, tagged).unwrap();
        let served = described.serve(0).unwrap();
        assert_eq!(
            served["content"], row["content"],
            "descriptor reads retain native signatures"
        );
        assert_eq!(parts.len(), 5);
        assert!(media.is_empty());
        for (index, part) in parts.iter().enumerate() {
            assert_eq!(part.part, index.to_string());
        }
    }
}

fn assistant(completed: Option<u64>, finish: Option<&str>, content: Value) -> Value {
    let mut row = json!({
        "id": "msg_a", "type": "assistant", "agent": "build",
        "model": {"providerID": "anthropic", "id": "claude-opus-5-5"},
        "time": {"created": 10}, "content": content,
        "tokens": {"input": 5, "output": 7, "reasoning": 3, "cache": {"read": 100, "write": 20}},
    });
    if let Some(completed) = completed {
        row["time"]["completed"] = json!(completed);
    }
    if let Some(finish) = finish {
        row["finish"] = json!(finish);
    }
    row
}

#[test]
fn a_finished_step_reads_its_run_facts_and_usage() {
    let row = assistant(
        Some(20),
        Some("tool-calls"),
        json!([
            {"type": "text", "text": "reading"},
            {"type": "tool", "id": "call-1", "name": "read",
             "state": {"status": "completed", "input": {"path": "a"}, "content": [{"type": "text", "text": "body"}]}},
        ]),
    );
    let entry = OpenCode2.decode(&row);
    assert_eq!(entry.mid, Some("msg_a"));
    assert_eq!(entry.role, Some("assistant"));
    assert!(entry.finished_at.is_some());
    assert_eq!(entry.origin, "host");
    assert!(entry.run_facts.step && entry.run_facts.completed_step);
    assert_eq!(entry.run_facts.finish.as_deref(), Some("tool-calls"));
    assert_eq!(entry.run_facts.provider, "anthropic");
    assert_eq!(entry.run_facts.model, "claude-opus-5-5");
    assert_eq!(entry.run_facts.usage.input_tokens, Some(5));
    assert_eq!(entry.run_facts.usage.cached_input_tokens, Some(100));
    assert_eq!(entry.run_facts.usage.output_tokens, Some(10));
    let ids: Vec<_> = entry
        .native_parts
        .unwrap()
        .into_iter()
        .map(|part| part.id)
        .collect();
    assert_eq!(ids, ["0", "1"]);
    // A call's key names its message beside the model's call id, which a model may reuse.
    let call = OpenCode2.tool_call_at(&row, 0).unwrap();
    assert_eq!(
        (call.name.as_str(), call.input, call.call_key.as_deref()),
        ("read", json!({"path": "a"}), Some("msg_a/call-1"))
    );
}

#[test]
fn fork_shaped_message_ids_are_opaque_and_keep_tool_identity() {
    let mut row = assistant(
        Some(20),
        Some("tool-calls"),
        json!([
            {"type":"tool","id":"call_1","name":"read","state":{"status":"completed",
             "input":{"path":"a"},"content":[{"type":"text","text":"body"}]}}
        ]),
    );
    row["id"] = json!("msg_019abcdef012ABCDEFGHIJKLMN_12");
    let entry = OpenCode2.decode(&row);
    assert_eq!(entry.mid, Some("msg_019abcdef012ABCDEFGHIJKLMN_12"));
    let call = OpenCode2.tool_call_at(&row, 0).unwrap();
    assert_eq!(
        call.call_key.as_deref(),
        Some("msg_019abcdef012ABCDEFGHIJKLMN_12/call_1")
    );
}

/// A reply's tool items are its run's calls, with what became of each: OpenCode 2
/// keeps them in `content`, not in an OpenCode 1 `parts` list. A finished reply's item
/// left running was cut off with its step; one the model was still writing never ran.
#[test]
fn a_replys_tool_items_are_its_calls_with_what_became_of_each() {
    use crate::runner::store::entry_codec::CallState;
    let items = json!([
        {"type": "text", "text": "reading"},
        {"type": "tool", "id": "call-1", "name": "read",
         "state": {"status": "completed", "input": {"path": "a"}, "content": [{"type": "text", "text": "body"}]}},
        {"type": "tool", "id": "call-2", "name": "bash",
         "state": {"status": "error", "input": {}, "error": {"message": "exit 1"}}},
        {"type": "tool", "id": "call-3", "name": "bash",
         "state": {"status": "error", "input": {},
             "error": {"message": crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT}}},
        {"type": "tool", "id": "call-4", "name": "read", "state": {"status": "running", "input": {}}},
        {"type": "tool", "id": "call-5", "name": "read", "state": {"status": "streaming", "input": "{\"pa"}},
    ]);
    let states = |row: &Value| -> Vec<(String, CallState, Option<String>)> {
        OpenCode2
            .tool_calls(row)
            .into_iter()
            .map(|call| (call.tool_call_id, call.state, call.call_key))
            .collect()
    };
    let live = assistant(None, None, items.clone());
    assert_eq!(
        states(&live),
        [
            (
                "call-1".into(),
                CallState::Completed,
                Some("msg_a/call-1".into())
            ),
            (
                "call-2".into(),
                CallState::Failed,
                Some("msg_a/call-2".into())
            ),
            (
                "call-3".into(),
                CallState::NotExecuted,
                Some("msg_a/call-3".into())
            ),
            (
                "call-4".into(),
                CallState::Running,
                Some("msg_a/call-4".into())
            ),
            ("call-5".into(), CallState::Writing, None),
        ]
    );
    let finished = assistant(Some(20), Some("tool-calls"), items);
    let finished_states: Vec<_> = states(&finished).into_iter().map(|(_, s, _)| s).collect();
    assert_eq!(
        finished_states,
        [
            CallState::Completed,
            CallState::Failed,
            CallState::NotExecuted,
            CallState::CutOff,
            CallState::NotExecuted,
        ]
    );
    let calls = OpenCode2.tool_calls(&finished);
    assert_eq!(calls[0].name, "read");
    assert_eq!(calls[0].input, json!({"path": "a"}));
    assert_eq!(
        calls[0].result,
        Some(json!([{"type": "text", "text": "body"}]))
    );
    assert_eq!(calls[1].result, Some(json!({"message": "exit 1"})));
    assert_eq!(calls[3].result, None);
    let user = json!({"id": "msg_u", "type": "user", "text": "hi", "time": {"created": 5}});
    assert!(OpenCode2.tool_calls(&user).is_empty());
}

#[test]
fn an_unfinished_step_has_no_finish_time_and_an_error_is_no_completed_step() {
    let running = assistant(None, None, json!([]));
    let entry = OpenCode2.decode(&running);
    assert!(entry.finished_at.is_none() && !entry.run_facts.step);
    let mut failed = assistant(Some(20), Some("error"), json!([]));
    failed["error"] = json!({"type": "provider.error", "message": "overloaded"});
    let entry = OpenCode2.decode(&failed);
    assert!(entry.run_facts.errored && !entry.run_facts.completed_step);
}

#[test]
fn a_runner_delivery_is_marked_from_the_rows_metadata() {
    let row = json!({
        "id": "msg_u", "type": "user", "text": "hello", "time": {"created": 5},
        "metadata": {DELIVERY_KEY: {"mode": "idle_start", "delivery_id": "llmr:1"}},
    });
    let entry = OpenCode2.decode(&row);
    // OpenCode stored it, so it is a host message; its delivery says how it went in.
    assert_eq!(entry.origin, "host");
    assert!(entry
        .delivered_as
        .as_deref()
        .is_some_and(|d| d.contains("idle_start")));
    let typed = json!({"id": "msg_t", "type": "user", "text": "typed", "time": {"created": 6}});
    let typed = OpenCode2.decode(&typed);
    assert_eq!(typed.origin, "host");
    assert!(typed.delivered_as.is_none());
}

#[test]
fn rows_the_model_never_sees_have_no_role_and_a_row_without_a_time_no_id() {
    for (row, role) in [
        (json!({"type": "user"}), Some("user")),
        (json!({"type": "synthetic"}), Some("user")),
        (json!({"type": "shell"}), Some("user")),
        (
            json!({"type": "shell", "metadata": {"background": true}}),
            None,
        ),
        (json!({"type": "model-switched"}), Some("user")),
        (json!({"type": "system"}), Some("system")),
        (json!({"type": "compaction"}), None),
        (json!({"type": "idle"}), None),
        (json!({"type": "agent-switched"}), None),
    ] {
        assert_eq!(model_role(&row), role, "{row}");
    }
    let no_time = json!({"id": "msg_x", "type": "user", "text": "x"});
    assert_eq!(OpenCode2.decode(&no_time).mid, None);
}

/// OpenCode writes a model or folder switch as its own row, which the model sees in the
/// user role. Nobody took a turn with it, so it is no turn; a prompt is.
#[test]
fn switch_rows_are_no_turn_and_prompts_are() {
    let row = |kind: &str, id: &str| {
        let mut row = json!({"id": id, "type": kind, "time": {"created": 1}});
        if kind == "user" {
            row["text"] = json!("hello");
        } else {
            row["model"] = json!({"providerID": "probe", "id": "blind"});
        }
        row
    };
    let user = row("user", "msg_user");
    let model = row("model-switched", "msg_model");
    let place = row("location-switched", "msg_place");
    assert!(OpenCode2.decode(&user).turn, "a prompt is a turn");
    for (name, raw) in [("model-switched", &model), ("location-switched", &place)] {
        let decoded = OpenCode2.decode(raw);
        assert_eq!(
            decoded.role,
            Some("user"),
            "{name}: the model sees it as a user row"
        );
        assert!(!decoded.turn, "{name}: a switch is no turn");
    }
}

/// A 1×1 PNG, base64-encoded.
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

/// OpenCode 2.2.3 stores an image a tool answered with as a `file` block of the tool
/// item's `state.content` whose `uri` is the base64 `data:` URL; a person's attached
/// image is a `files` entry with base64 `data`. Both are media: a descriptors read
/// serves each as a `media_ref` over the decoded bytes, in place. The tool's image sits
/// inside a message part (the tool item), so its ref carries no `part` member of its
/// own. The media index records where each sits.
#[test]
fn tool_result_and_attached_images_are_described_as_media_over_their_decoded_bytes() {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes);
    let row = assistant(
        Some(20),
        Some("tool-calls"),
        json!([{"type": "tool", "id": "call_probe", "name": "bash", "executed": false,
        "state": {"status": "completed", "input": {"command": "x"}, "metadata": {"truncated": false},
            "content": [
                {"type": "text", "text": "before-media"},
                {"type": "file", "mime": "image/png", "uri": format!("data:image/png;base64,{PNG}")},
                {"type": "text", "text": "after-media"},
            ]}}]),
    );
    let (described, _, media) = OpenCode2.describe(&row, false).unwrap();
    let block = &described.serve(0).unwrap()["content"][0]["state"]["content"][1];
    assert_eq!(block["type"], "file");
    assert_eq!(block["mime"], "image/png");
    let reference = &block["uri"];
    assert_eq!(reference["type"], "media_ref", "{block}");
    assert_eq!(reference["sha256"], sha256);
    assert_eq!(reference["byte_size"], bytes.len());
    assert!(
        reference.get("part").is_none(),
        "a nested ref has no part key"
    );
    assert_eq!(
        media,
        [MediaPart {
            path: "$.content[0].state.content[1].uri".into(),
            mime: "image/png".into(),
            size: bytes.len() as u64,
            sha256: sha256.clone(),
        }]
    );

    let user = json!({"id": "msg_u", "type": "user", "text": "Look at this.", "time": {"created": 5},
        "files": [{"data": PNG, "mime": "image/png", "source": {"type": "inline"}}]});
    let (described, _, media) = OpenCode2.describe(&user, false).unwrap();
    let reference = &described.serve(0).unwrap()["files"][0]["data"];
    assert_eq!(reference["type"], "media_ref");
    assert_eq!(reference["sha256"], sha256);
    assert_eq!(media[0].path, "$.files[0].data");
}
#[test]
fn only_exact_synthetic_continuation_texts_carry_host_codes() {
    use cortexkit_role_llm_runner::display::host_codes as contract;
    let cases = [
        (
            CONTINUED_AFTER_INTERRUPTION_TEXT,
            contract::CONTINUED_AFTER_INTERRUPTION_TEXT,
            CONTINUED_AFTER_INTERRUPTION,
            "continued_after_interruption",
        ),
        (
            CONTINUED_AFTER_OUTPUT_LIMIT_TEXT,
            contract::CONTINUED_AFTER_OUTPUT_LIMIT_TEXT,
            CONTINUED_AFTER_OUTPUT_LIMIT,
            "continued_after_output_limit",
        ),
        (
            CONTINUED_AFTER_RESTART_TEXT,
            contract::CONTINUED_AFTER_RESTART_TEXT,
            CONTINUED_AFTER_RESTART,
            "continued_after_restart",
        ),
    ];
    for (text, pinned, code, name) in cases {
        assert_eq!(text.as_bytes(), pinned.as_bytes());
        assert_eq!(code, name);
        assert_eq!(
            host_code(&json!({"type": "synthetic", "text": text})),
            Some(code)
        );
        assert_eq!(host_code(&json!({"type": "user", "text": text})), None);
        let mut changed = text.to_owned().into_bytes();
        changed[0] ^= 1;
        assert_eq!(
            host_code(&json!({"type": "synthetic", "text": String::from_utf8(changed).unwrap()})),
            None
        );
        for changed in [
            format!("{text}\n"),
            format!("prefix {text}"),
            format!("{text} suffix"),
        ] {
            assert_eq!(
                host_code(&json!({"type": "synthetic", "text": changed})),
                None
            );
        }
    }
    assert_eq!(
        host_code(&json!({"type": "synthetic", "text": "A background job completed."})),
        None
    );
}
