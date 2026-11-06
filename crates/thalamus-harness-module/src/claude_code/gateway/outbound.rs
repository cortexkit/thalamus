//! The Anthropic Messages rules a request must meet before the gateway sends it.
//!
//! Anthropic refuses a request that breaks any of these, so a request that breaks one is
//! refused here, before any credential is attached or any byte leaves the machine. Today
//! the gateway sends Claude Code's own messages with only tool names changed, and these
//! catch a change that went wrong; once the gateway renders the messages itself they
//! guard that rendering. Each rule is checked on the exact bytes that would be sent.

use serde_json::Value;

/// The most cache breakpoints (`cache_control` markers) one request may carry.
const MAX_CACHE_MARKERS: usize = 4;

/// Check the exact body that would be sent; the error names the rule it breaks.
pub(super) fn check(body: &[u8]) -> Result<(), String> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|error| format!("the body is not valid JSON: {error}"))?;
    let messages = value
        .get("messages")
        .and_then(Value::as_array)
        .ok_or("the body has no messages array")?;
    let first = messages.first().ok_or("the messages array is empty")?;
    if role(first) == Some("system") {
        return Err("messages[0] has role system".to_owned());
    }
    // A role `system` message may stand only where the provider accepts one: never first,
    // and followed by an assistant message or nothing.
    for (index, message) in messages.iter().enumerate() {
        let role = role(message).ok_or_else(|| format!("messages[{index}] has no string role"))?;
        if !matches!(role, "user" | "assistant" | "system") {
            return Err(format!("messages[{index}] has unsupported role {role:?}"));
        }
        if role != "system" {
            continue;
        }
        match messages.get(index + 1).and_then(self::role) {
            None | Some("assistant") => {}
            Some(next) => {
                return Err(format!(
                    "messages[{index}] has role system and is followed by {next:?}, not an assistant message"
                ))
            }
        }
    }
    no_merged_reasoning_turns(messages)?;
    contiguous_tool_arcs(messages)?;
    let markers = cache_markers(&value);
    if markers > MAX_CACHE_MARKERS {
        return Err(format!(
            "{markers} cache_control markers exceed the provider's {MAX_CACHE_MARKERS}"
        ));
    }
    Ok(())
}

fn role(message: &Value) -> Option<&str> {
    message.get("role").and_then(Value::as_str)
}

fn blocks(message: &Value) -> &[Value] {
    message
        .get("content")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn ids<'a>(message: &'a Value, kind: &str, field: &str) -> Vec<&'a str> {
    blocks(message)
        .iter()
        .filter(|block| block.get("type").and_then(Value::as_str) == Some(kind))
        .filter_map(|block| block.get(field).and_then(Value::as_str))
        .collect()
}

/// Every tool result must answer a tool call in the same request, and every tool call
/// must be answered by the message straight after it. The provider refuses either half
/// on its own, naming the id; neither shows when messages are checked one at a time.
fn contiguous_tool_arcs(messages: &[Value]) -> Result<(), String> {
    let called: std::collections::HashSet<&str> = messages
        .iter()
        .flat_map(|message| ids(message, "tool_use", "id"))
        .collect();
    for (index, message) in messages.iter().enumerate() {
        if let Some(id) = ids(message, "tool_result", "tool_use_id")
            .into_iter()
            .find(|id| !called.contains(id))
        {
            return Err(format!(
                "messages[{index}] holds a tool_result for {id:?}, which no tool_use in this request makes"
            ));
        }
        let calls = ids(message, "tool_use", "id");
        if calls.is_empty() {
            continue;
        }
        let answered = messages
            .get(index + 1)
            .map(|next| ids(next, "tool_result", "tool_use_id"))
            .unwrap_or_default();
        if let Some(missing) = calls.iter().find(|id| !answered.contains(id)) {
            return Err(format!(
                "messages[{index}] makes the tool call {missing:?}, which the next message does not answer"
            ));
        }
    }
    Ok(())
}

/// The provider joins adjacent assistant messages into one turn, and refuses a turn
/// whose reasoning blocks differ from the ones it produced. So a run of adjacent
/// assistant messages may carry at most one reasoning block between them, although each
/// message on its own is well formed.
fn no_merged_reasoning_turns(messages: &[Value]) -> Result<(), String> {
    let reasoning = |message: &Value| {
        blocks(message)
            .iter()
            .filter(|block| {
                matches!(
                    block.get("type").and_then(Value::as_str),
                    Some("thinking" | "redacted_thinking")
                )
            })
            .count()
    };
    let mut run_start = 0;
    let mut in_run = 0;
    for (index, message) in messages.iter().enumerate() {
        if role(message) != Some("assistant") {
            run_start = index + 1;
            in_run = 0;
            continue;
        }
        in_run += reasoning(message);
        if in_run > 1 && index > run_start {
            return Err(format!(
                "messages[{run_start}..={index}] are adjacent assistant messages carrying {in_run} \
                 reasoning blocks; the provider merges them into one turn and refuses that"
            ));
        }
    }
    Ok(())
}

/// Markers count where the provider reads them: on system blocks, tool definitions and
/// message content blocks (and the blocks nested in a tool result). A key named
/// `cache_control` inside a tool's input or schema is data and doesn't count.
fn cache_markers(value: &Value) -> usize {
    let content = |value: &Value| match value {
        Value::Array(blocks) => blocks.iter().map(block_markers).sum(),
        Value::Object(_) => block_markers(value),
        _ => 0,
    };
    value.get("system").map_or(0, content)
        + value
            .get("tools")
            .and_then(Value::as_array)
            .map_or(0, |tools| tools.iter().map(block_markers).sum())
        + value
            .get("messages")
            .and_then(Value::as_array)
            .map_or(0, |messages| {
                messages
                    .iter()
                    .map(|message| message.get("content").map_or(0, content))
                    .sum()
            })
}

fn block_markers(block: &Value) -> usize {
    let Some(object) = block.as_object() else {
        return 0;
    };
    usize::from(object.contains_key("cache_control"))
        + object
            .get("content")
            .and_then(Value::as_array)
            .map_or(0, |nested| nested.iter().map(block_markers).sum())
}

#[cfg(test)]
mod tests {
    use super::check;
    use serde_json::json;

    fn checked(body: serde_json::Value) -> Result<(), String> {
        check(&serde_json::to_vec(&body).unwrap())
    }

    #[test]
    fn a_well_formed_request_with_four_markers_passes() {
        checked(json!({
            "system": [
                {"type":"text","text":"a","cache_control":{"type":"ephemeral"}},
                {"type":"text","text":"b","cache_control":{"type":"ephemeral"}}
            ],
            "tools": [{"name":"echo","input_schema":{"properties":{"cache_control":{}}}}],
            "messages": [
                {"role":"user","content":[{"type":"text","text":"go","cache_control":{"type":"ephemeral"}}]},
                {"role":"assistant","content":[
                    {"type":"thinking","thinking":"","signature":"s"},
                    {"type":"tool_use","id":"t1","name":"echo","input":{"cache_control":{}}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]},
                {"role":"system","content":"reminder"},
                {"role":"assistant","content":[{"type":"text","text":"done","cache_control":{"type":"ephemeral"}}]}
            ]
        }))
        .unwrap();
    }

    /// Each body breaks exactly one rule and must be refused naming that rule, so a
    /// check that stopped firing can't hide behind an earlier one.
    #[test]
    fn each_rule_refuses_a_body_that_breaks_only_it() {
        let marked = json!({"type":"text","text":"m","cache_control":{"type":"ephemeral"}});
        let cases = [
            (json!({}), "no messages array"),
            (json!({"messages": []}), "is empty"),
            (
                json!({"messages":[{"role":"system","content":"s"}]}),
                "messages[0] has role system",
            ),
            (json!({"messages":[{"content":"x"}]}), "no string role"),
            (
                json!({"messages":[{"role":"tool","content":"x"}]}),
                "unsupported role",
            ),
            (
                json!({"messages":[{"role":"user","content":"x"},{"role":"system","content":"s"},{"role":"user","content":"y"}]}),
                "followed by \"user\"",
            ),
            (
                json!({"messages":[
                    {"role":"user","content":"x"},
                    {"role":"assistant","content":[{"type":"thinking","thinking":"a","signature":"s"}]},
                    {"role":"assistant","content":[{"type":"redacted_thinking","data":"b"}]}]}),
                "reasoning blocks",
            ),
            (
                json!({"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"r"}]}]}),
                "which no tool_use",
            ),
            (
                json!({"messages":[
                    {"role":"user","content":"go"},
                    {"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"n","input":{}}]},
                    {"role":"assistant","content":[{"type":"text","text":"aside"}]},
                    {"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}]}),
                "does not answer",
            ),
            (
                json!({"system":[marked.clone(), marked.clone()],"messages":[
                    {"role":"user","content":[marked.clone()]},
                    {"role":"assistant","content":[{"type":"tool_use","id":"t","name":"n","input":{}}]},
                    {"role":"user","content":[
                        {"type":"tool_result","tool_use_id":"t","content":[marked.clone(), marked]}]}]}),
                "5 cache_control markers",
            ),
        ];
        for (body, rule) in cases {
            let error = checked(body).expect_err(rule);
            assert!(error.contains(rule), "refused for {error:?}, not {rule:?}");
        }
    }

    #[test]
    fn reasoning_in_separate_assistant_turns_passes() {
        checked(json!({"messages":[
            {"role":"user","content":"go"},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"a"}]},
            {"role":"user","content":"next"},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"b"}]},
            {"role":"assistant","content":[{"type":"text","text":"done"}]}
        ]}))
        .unwrap();
    }
}
