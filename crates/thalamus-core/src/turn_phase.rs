//! Identify assistant-tool continuations from the original native message array.
//!
//! Text accompanying a paired tool result does not identify a new user turn. Native
//! requests carry no authorship metadata for that text, so classify by tool IDs rather
//! than reminder wording. A later user message with no matching result is a boundary.

use serde_json::Value;
use std::collections::HashSet;

/// Whether the newest user message contains results matching the latest assistant's
/// tool calls. Callers must first exclude auxiliary requests, such as conversation
/// summaries, that do not continue normal conversation processing. System-role messages
/// are ignored. Even after the final tool result arrives, the assistant still needs to
/// consume it and continue its turn.
pub fn is_tool_continuation(messages: &[Value]) -> bool {
    let Some(assistant_index) = messages
        .iter()
        .rposition(|m| m.get("role").and_then(Value::as_str) == Some("assistant"))
    else {
        return false;
    };
    let Some(blocks) = messages[assistant_index]
        .get("content")
        .and_then(Value::as_array)
    else {
        return false;
    };
    let calls: HashSet<&str> = blocks
        .iter()
        .filter(|b| b.get("type").and_then(Value::as_str) == Some("tool_use"))
        .filter_map(|b| b.get("id").and_then(Value::as_str))
        .filter(|id| !id.is_empty())
        .collect();
    if calls.is_empty() {
        return false;
    }
    let Some(carrier) = messages[assistant_index + 1..]
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) != Some("system"))
    else {
        return false;
    };
    if carrier.get("role").and_then(Value::as_str) != Some("user") {
        return false;
    }
    let Some(results) = carrier.get("content").and_then(Value::as_array) else {
        return false;
    };
    results.iter().any(|b| {
        b.get("type").and_then(Value::as_str) == Some("tool_result")
            && b.get("tool_use_id")
                .and_then(Value::as_str)
                .is_some_and(|id| calls.contains(id))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn call() -> Value {
        json!({"role":"assistant","content":[{"type":"text","text":"working"},{"type":"tool_use","id":"a","name":"read","input":{}}]})
    }
    fn result() -> Value {
        json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"done"}]})
    }

    #[test]
    fn receiving_the_final_result_still_continues_the_turn() {
        assert!(is_tool_continuation(&[call(), result()]));
        assert!(!is_tool_continuation(&[call()]));
    }
    #[test]
    fn explicit_system_tail_does_not_complete_a_tool_turn() {
        assert!(is_tool_continuation(&[
            call(),
            result(),
            json!({"role":"system","content":"reminder"})
        ]));
    }
    #[test]
    fn text_in_a_paired_carrier_is_transparent_but_a_later_user_turn_is_not() {
        for text in ["stop now", "<system-reminder>stop now</system-reminder>"] {
            assert!(!is_tool_continuation(&[
                call(),
                result(),
                json!({"role":"user","content":text})
            ]));
            assert!(is_tool_continuation(&[
                call(),
                json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"done"},{"type":"text","text":text}]})
            ]));
        }
    }
    #[test]
    fn result_must_answer_the_latest_assistants_call() {
        let wrong = json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"old","content":"done"}]});
        assert!(!is_tool_continuation(&[call(), wrong]));
    }
    #[test]
    fn final_text_and_new_conversations_are_boundaries() {
        assert!(!is_tool_continuation(&[]));
        assert!(!is_tool_continuation(&[
            call(),
            result(),
            json!({"role":"assistant","content":"finished"})
        ]));
    }
}
