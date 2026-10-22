//! Identify assistant-tool continuations from the original native message array.
//!
//! Text accompanying a paired tool result does not identify a new user turn. Native
//! requests carry no authorship metadata for that text, so classify by tool IDs rather
//! than reminder wording. A later user message with no matching result is a boundary.

use serde_json::Value;
use std::collections::HashSet;

fn role(message: &Value) -> Option<&str> {
    message.get("role").and_then(Value::as_str)
}

/// The non-empty ids of the tool calls an assistant message makes.
fn calls(assistant: &Value) -> HashSet<&str> {
    assistant
        .get("content")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .filter(|b| b.get("type").and_then(Value::as_str) == Some("tool_use"))
        .filter_map(|b| b.get("id").and_then(Value::as_str))
        .filter(|id| !id.is_empty())
        .collect()
}

/// Whether `carrier` is a user message holding a result for one of `calls`.
fn answers(carrier: &Value, calls: &HashSet<&str>) -> bool {
    role(carrier) == Some("user")
        && carrier
            .get("content")
            .and_then(Value::as_array)
            .is_some_and(|blocks| {
                blocks.iter().any(|b| {
                    b.get("type").and_then(Value::as_str) == Some("tool_result")
                        && b.get("tool_use_id")
                            .and_then(Value::as_str)
                            .is_some_and(|id| calls.contains(id))
                })
            })
}

/// Whether the newest user message contains results matching the latest assistant's
/// tool calls. Callers must first exclude auxiliary requests, such as conversation
/// summaries, that do not continue normal conversation processing. System-role messages
/// are ignored. Even after the final tool result arrives, the assistant still needs to
/// consume it and continue its turn.
pub fn is_tool_continuation(messages: &[Value]) -> bool {
    let Some(assistant_index) = messages.iter().rposition(|m| role(m) == Some("assistant")) else {
        return false;
    };
    let calls = calls(&messages[assistant_index]);
    if calls.is_empty() {
        return false;
    }
    messages[assistant_index + 1..]
        .iter()
        .rev()
        .find(|m| role(m) != Some("system"))
        .is_some_and(|carrier| answers(carrier, &calls))
}

/// Where the current user turn starts: the index of the newest user message that
/// carries no tool result answering the newest assistant message before it. A user
/// message answering those calls continues the turn, whatever text rides with the
/// results, by the same tool-id rule as [`is_tool_continuation`]. `None` when no user
/// message starts a turn.
pub fn turn_start(messages: &[Value]) -> Option<usize> {
    let mut start = None;
    let mut open: Option<HashSet<&str>> = None;
    for (at, message) in messages.iter().enumerate() {
        match role(message) {
            Some("assistant") => open = Some(calls(message)),
            Some("user") if !open.as_ref().is_some_and(|calls| answers(message, calls)) => {
                start = Some(at)
            }
            _ => {}
        }
    }
    start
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
    /// Text riding with a paired result, an injected reminder or the host's own
    /// `<system-reminder>`, never starts a turn; a user message without a paired result
    /// does, and so does the first prompt.
    #[test]
    fn turn_start_skips_results_carrying_text() {
        let prompt = json!({"role":"user","content":"do it"});
        for text in [
            "steered reminder",
            "<system-reminder>todo</system-reminder>",
        ] {
            let carrier = json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"done"},{"type":"text","text":text}]});
            assert_eq!(
                turn_start(&[prompt.clone(), call(), carrier.clone(), call(), result()]),
                Some(0)
            );
            assert_eq!(
                turn_start(&[
                    prompt.clone(),
                    call(),
                    carrier,
                    json!({"role":"assistant","content":"finished"}),
                    prompt.clone()
                ]),
                Some(4)
            );
        }
        let wrong = json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"old","content":"done"}]});
        assert_eq!(turn_start(&[prompt.clone(), call(), wrong]), Some(2));
        assert_eq!(turn_start(&[call()]), None);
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
