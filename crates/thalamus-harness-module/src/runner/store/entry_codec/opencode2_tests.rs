use super::*;
use serde_json::json;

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
    assert!(entry.settled);
    assert_eq!(entry.origin, "host");
    assert!(entry.run_facts.step && entry.run_facts.completed_step);
    assert_eq!(entry.run_facts.finish.as_deref(), Some("tool-calls"));
    assert_eq!(entry.run_facts.provider, "anthropic");
    assert_eq!(entry.run_facts.model, "claude-opus-5-5");
    assert_eq!(entry.run_facts.usage.input_tokens, Some(5));
    assert_eq!(entry.run_facts.usage.cached_input_tokens, Some(100));
    assert_eq!(entry.run_facts.usage.output_tokens, Some(10));
    let assistant = entry.compaction_facts.assistant.unwrap();
    assert!(
        !assistant.ends_run && assistant.sends_tool_call,
        "a step that asked for tools doesn't end its run"
    );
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
fn an_unfinished_step_is_not_settled_and_an_error_ends_the_run() {
    let running = assistant(None, None, json!([]));
    let entry = OpenCode2.decode(&running);
    assert!(!entry.settled && !entry.run_facts.step);
    let mut failed = assistant(Some(20), Some("error"), json!([]));
    failed["error"] = json!({"type": "provider.error", "message": "overloaded"});
    let entry = OpenCode2.decode(&failed);
    assert!(entry.run_facts.errored && !entry.run_facts.completed_step);
    assert!(entry.compaction_facts.assistant.unwrap().ends_run);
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
    assert!(entry.compaction_facts.prompt);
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
