//! Final Anthropic request validation for transformed provider-bound bytes.
//!
//! This gate runs after all wire mutations, including the frozen guidance append.
//! A transformed request that fails here is never sent upstream. The proxy refuses
//! the turn with a retryable 503; it never falls back to Claude Code's original
//! request bytes, which would send history Magic Context has not managed.

/// Validate the exact final Anthropic request body that would leave the proxy.
pub fn validate_anthropic_outbound(bytes: &[u8]) -> Result<(), String> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("outbound body is not valid JSON: {error}"))?;
    let messages = value
        .get("messages")
        .and_then(serde_json::Value::as_array)
        .ok_or("outbound body has no messages array")?;
    let first = messages
        .first()
        .ok_or("outbound body has an empty messages array")?;

    fn role_at(message: &serde_json::Value) -> Option<&str> {
        message.get("role").and_then(serde_json::Value::as_str)
    }

    if role_at(first) == Some("system") {
        return Err("messages[0].role == system".to_string());
    }
    for (index, message) in messages.iter().enumerate() {
        let role =
            role_at(message).ok_or_else(|| format!("messages[{index}] has no string role"))?;
        if !matches!(role, "user" | "assistant" | "system") {
            return Err(format!("messages[{index}] has unsupported role '{role}'"));
        }
        if role != "system" {
            continue;
        }
        match messages.get(index + 1).and_then(role_at) {
            None | Some("assistant") => {}
            Some(next) => {
                return Err(format!(
                    "messages[{index}] system is followed by '{next}' (must be 'assistant' or end the array)"
                ));
            }
        }
    }

    reject_merged_reasoning_turns(messages)?;
    reject_split_tool_arcs(messages)?;

    let markers = anthropic_cache_control_count_value(&value);
    if markers > 4 {
        return Err(format!(
            "{markers} cache_control markers exceed the cap of 4"
        ));
    }
    Ok(())
}

/// Reject a tool arc whose two halves are not both present and adjacent.
///
/// The provider requires every `tool_result` to name a `tool_use` in the same request, and
/// every `tool_use` to be answered by the message straight after it. Both halves are its
/// own rules, each observed as a refusal naming the offending id.
///
/// The shape arises when an array is rebuilt from parts: an arc whose invocation is
/// summarised away while its result survives leaves a result pointing at nothing, and the
/// reverse leaves an invocation nothing answers. Neither is visible one message at a time,
/// which is why this looks across the array rather than validating messages in isolation.
fn reject_split_tool_arcs(messages: &[serde_json::Value]) -> Result<(), String> {
    fn blocks(message: &serde_json::Value) -> &[serde_json::Value] {
        message
            .get("content")
            .and_then(serde_json::Value::as_array)
            .map_or(&[], Vec::as_slice)
    }
    fn ids_of(message: &serde_json::Value, kind: &str, field: &str) -> Vec<String> {
        blocks(message)
            .iter()
            .filter(|block| block.get("type").and_then(serde_json::Value::as_str) == Some(kind))
            .filter_map(|block| {
                block
                    .get(field)
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            })
            .collect()
    }

    let invoked: std::collections::HashSet<String> = messages
        .iter()
        .flat_map(|message| ids_of(message, "tool_use", "id"))
        .collect();

    for (index, message) in messages.iter().enumerate() {
        for id in ids_of(message, "tool_result", "tool_use_id") {
            if !invoked.contains(&id) {
                return Err(format!(
                    "messages[{index}] holds a tool_result for '{id}', which no tool_use in \
                     this request invokes"
                ));
            }
        }

        let called = ids_of(message, "tool_use", "id");
        if called.is_empty() {
            continue;
        }
        let answered: std::collections::HashSet<String> = messages
            .get(index + 1)
            .map(|next| ids_of(next, "tool_result", "tool_use_id"))
            .unwrap_or_default()
            .into_iter()
            .collect();
        if let Some(missing) = called.iter().find(|id| !answered.contains(*id)) {
            return Err(format!(
                "messages[{index}] invokes '{missing}', which the next message does not answer"
            ));
        }
    }
    Ok(())
}

/// Reject adjacent assistant messages that together carry more than one reasoning block.
///
/// The provider combines consecutive same-role messages into a single turn, and refuses a
/// turn whose reasoning blocks differ from the ones it originally produced. So a run of
/// assistant messages holding two reasoning blocks between them is rejected on arrival,
/// even though every message in it is individually well formed and no single block is
/// wrong. Nothing further down can see the problem, because the shape that violates the
/// rule only exists after a merge performed at the far end.
///
/// Written against the merge rule rather than against the way the shape tends to arise
/// (an assistant message that keeps its reasoning while losing the tool call beside it):
/// the provider refuses the merged turn however the run came to be, so a check keyed to
/// one cause would pass the same invalid request reached another way.
fn reject_merged_reasoning_turns(messages: &[serde_json::Value]) -> Result<(), String> {
    fn reasoning_blocks(message: &serde_json::Value) -> usize {
        message
            .get("content")
            .and_then(serde_json::Value::as_array)
            .map(|blocks| {
                blocks
                    .iter()
                    .filter(|block| {
                        matches!(
                            block.get("type").and_then(serde_json::Value::as_str),
                            Some("thinking") | Some("redacted_thinking")
                        )
                    })
                    .count()
            })
            .unwrap_or(0)
    }

    let mut run_start = 0usize;
    let mut run_reasoning = 0usize;
    for (index, message) in messages.iter().enumerate() {
        let is_assistant =
            message.get("role").and_then(serde_json::Value::as_str) == Some("assistant");
        if !is_assistant {
            run_start = index + 1;
            continue;
        }
        // Reset here rather than when the run ends: this is the single point where a new
        // run begins, so the count cannot survive into one it does not belong to.
        if index == run_start {
            run_reasoning = 0;
        }
        run_reasoning += reasoning_blocks(message);
        if run_reasoning > 1 && index > run_start {
            return Err(format!(
                "messages[{run_start}..={index}] are adjacent assistant messages carrying \
                 {run_reasoning} reasoning blocks; the provider merges them into one turn \
                 and refuses reasoning it did not produce"
            ));
        }
    }
    Ok(())
}

/// Count provider cache breakpoints in top-level fields U0 preserves byte-for-byte.
///
/// The raw `system` array and tool definitions survive complete message replacement,
/// so their markers consume the global budget before message anchors are planned.
pub fn preserved_cache_control_count(bytes: &[u8]) -> Result<usize, String> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("request body is not valid JSON: {error}"))?;
    Ok(preserved_cache_control_count_value(&value))
}

/// Extract the preserved marker count and newest authored message marker in one parse.
///
/// A parse failure uses [`preserved_cache_control_count`]'s error because preserved
/// markers are the first metadata validated by the transform. Message-policy errors
/// retain [`latest_message_cache_control`]'s error unchanged.
pub fn preserved_markers_and_message_policy(
    bytes: &[u8],
) -> Result<(usize, Option<serde_json::Value>), String> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("request body is not valid JSON: {error}"))?;
    let preserved_markers = preserved_cache_control_count_value(&value);
    let authored_message_policy = latest_message_cache_control_value(&value)?;
    Ok((preserved_markers, authored_message_policy))
}

/// Return the exact newest authored cache marker attached to a direct message content
/// block. Nested markers still count toward the global provider budget, but they are not
/// Claude Code's movable top-level message breakpoint and must not define its TTL policy.
pub fn latest_message_cache_control(body: &[u8]) -> Result<Option<serde_json::Value>, String> {
    let root: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid JSON: {e}"))?;
    latest_message_cache_control_value(&root)
}

fn preserved_cache_control_count_value(value: &serde_json::Value) -> usize {
    value
        .get("system")
        .map(count_content_value_markers)
        .unwrap_or(0)
        + value
            .get("tools")
            .and_then(serde_json::Value::as_array)
            .map(|tools| tools.iter().map(count_block_markers).sum())
            .unwrap_or(0)
}

fn latest_message_cache_control_value(
    root: &serde_json::Value,
) -> Result<Option<serde_json::Value>, String> {
    let messages = match root.get("messages").and_then(serde_json::Value::as_array) {
        Some(messages) => messages,
        None => return Ok(None),
    };

    for message in messages.iter().rev() {
        let Some(blocks) = message.get("content").and_then(serde_json::Value::as_array) else {
            continue;
        };
        for block in blocks.iter().rev() {
            let Some(marker) = block.get("cache_control") else {
                continue;
            };
            if marker.is_object() {
                return Ok(Some(marker.clone()));
            }
            return Err("message cache_control must be an object".to_string());
        }
    }
    Ok(None)
}

pub fn encoded_messages_cache_control_count(
    messages: &[Box<serde_json::value::RawValue>],
) -> Result<usize, String> {
    messages.iter().try_fold(0usize, |total, message| {
        let value: serde_json::Value = serde_json::from_str(message.get())
            .map_err(|error| format!("encoded message is not valid JSON: {error}"))?;
        Ok(total + count_message_markers(&value))
    })
}

fn anthropic_cache_control_count_value(value: &serde_json::Value) -> usize {
    let system = value
        .get("system")
        .map(count_content_value_markers)
        .unwrap_or(0);
    let tools = value
        .get("tools")
        .and_then(serde_json::Value::as_array)
        .map(|tools| tools.iter().map(count_block_markers).sum())
        .unwrap_or(0);
    let messages = value
        .get("messages")
        .and_then(serde_json::Value::as_array)
        .map(|messages| messages.iter().map(count_message_markers).sum())
        .unwrap_or(0);
    system + tools + messages
}

fn count_message_markers(message: &serde_json::Value) -> usize {
    message
        .get("content")
        .map(count_content_value_markers)
        .unwrap_or(0)
}

pub(crate) fn count_content_value_markers(content: &serde_json::Value) -> usize {
    match content {
        serde_json::Value::Array(blocks) => blocks.iter().map(count_block_markers).sum(),
        serde_json::Value::Object(_) => count_block_markers(content),
        _ => 0,
    }
}

/// Count marker fields only where Anthropic interprets a content block. Arbitrary
/// nested tool input and JSON-schema keys named `cache_control` are user data.
fn count_block_markers(block: &serde_json::Value) -> usize {
    let Some(object) = block.as_object() else {
        return 0;
    };
    usize::from(object.contains_key("cache_control"))
        + object
            .get("content")
            .map(count_content_value_markers)
            .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accepts_valid_messages_and_four_markers() {
        let body = json!({
            "system": [
                {"type":"text","text":"a","cache_control":{"type":"ephemeral"}},
                {"type":"text","text":"b","cache_control":{"type":"ephemeral"}}
            ],
            "messages": [
                {"role":"user","content":[{"type":"text","text":"m0","cache_control":{"type":"ephemeral"}}]},
                {"role":"system","content":"reminder"},
                {"role":"assistant","content":[{"type":"text","text":"tail","cache_control":{"type":"ephemeral"}}]}
            ]
        });
        validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap()).unwrap();
    }

    /// Every check in the validator is reachable, proven one violation at a time.
    ///
    /// The checks run in order and each returns on the first failure, so a body that
    /// breaks several proves only that the earliest one fires. The later a check sits,
    /// the more ways there are for a fixture to never reach it -- and a fixture that
    /// stops early passes the test while leaving the check it names unexercised, which
    /// looks identical to coverage. So each body here is valid in every respect but one,
    /// and is matched against the message that names ITS OWN check rather than against
    /// `is_err()`: the marker cap is last, and every other check stands between a
    /// careless fixture and it.
    #[test]
    fn each_check_is_reachable_by_a_body_that_breaks_only_it() {
        let cases: Vec<(serde_json::Value, &str)> = vec![
            (json!({}), "no messages array"),
            (json!({"messages": []}), "empty messages array"),
            (
                json!({"messages":[{"role":"system","content":"s"}]}),
                "messages[0].role == system",
            ),
            (
                json!({"messages":[{"role":"user","content":"x"},{"content":"y"}]}),
                "messages[1] has no string role",
            ),
            (
                json!({"messages":[{"role":"user","content":"x"},{"role":"tool","content":"y"}]}),
                "messages[1] has unsupported role 'tool'",
            ),
            (
                json!({"messages":[
                    {"role":"user","content":"x"},
                    {"role":"system","content":"s"},
                    {"role":"user","content":"y"}
                ]}),
                "messages[1] system is followed by 'user'",
            ),
            (
                json!({"messages":[
                    {"role":"user","content":"x"},
                    {"role":"assistant","content":[{"type":"thinking","thinking":"a","signature":"s"}]},
                    {"role":"assistant","content":[{"type":"thinking","thinking":"b","signature":"s"}]}
                ]}),
                "reasoning",
            ),
            (
                json!({"messages":[
                    {"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"r"}]}
                ]}),
                "tool_use",
            ),
            (
                json!({"messages":[
                    {"role":"user","content":[
                        {"type":"text","text":"a","cache_control":{"type":"ephemeral"}},
                        {"type":"text","text":"b","cache_control":{"type":"ephemeral"}},
                        {"type":"text","text":"c","cache_control":{"type":"ephemeral"}},
                        {"type":"text","text":"d","cache_control":{"type":"ephemeral"}},
                        {"type":"text","text":"e","cache_control":{"type":"ephemeral"}}
                    ]}
                ]}),
                "cache_control markers exceed the cap",
            ),
        ];

        for (body, expected) in cases {
            let error = validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap())
                .expect_err(&format!("expected a refusal naming {expected}"));
            assert!(
                error.contains(expected),
                "refused for the wrong reason: wanted {expected}, got {error}"
            );
        }
    }

    /// Bytes that don't parse are refused as such, so the decision log names the real
    /// fault rather than a missing messages array.
    #[test]
    fn bytes_that_are_not_json_are_refused_as_not_json() {
        let error = validate_anthropic_outbound(br#"{"messages":["#)
            .expect_err("truncated bytes must be refused");
        assert!(
            error.starts_with("outbound body is not valid JSON"),
            "refused for the wrong reason: {error}"
        );
    }

    #[test]
    fn rejects_missing_empty_or_leading_system_messages() {
        for body in [
            json!({}),
            json!({"messages": []}),
            json!({"messages": [{"role":"system","content":"x"}]}),
        ] {
            assert!(validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap()).is_err());
        }
    }

    #[test]
    fn rejects_invalid_system_placement_and_roles() {
        for body in [
            json!({"messages":[
                {"role":"user","content":"x"},
                {"role":"system","content":"s"},
                {"role":"user","content":"y"}
            ]}),
            json!({"messages":[{"role":"tool","content":"x"}]}),
            json!({"messages":[{"content":"x"}]}),
        ] {
            assert!(validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap()).is_err());
        }
    }

    #[test]
    fn rejects_five_markers_including_nested_tool_result_marker() {
        let body = json!({
            "system": [
                {"cache_control":{}},
                {"cache_control":{}}
            ],
            "messages": [{
                "role":"user",
                "content":[{
                    "type":"tool_result",
                    "cache_control":{},
                    "content":[
                        {"type":"text","text":"a","cache_control":{}},
                        {"type":"text","text":"b","cache_control":{}}
                    ]
                }]
            }]
        });
        let error = validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap()).unwrap_err();
        assert!(error.contains("5 cache_control markers"));
    }

    #[test]
    fn preserved_marker_count_includes_system_and_tools_but_not_messages_or_user_data() {
        let body = json!({
            "system":[
                {"text":"cache_control is only text"},
                {"cache_control":{}},
                {"nested":{"cache_control":{}}}
            ],
            "tools":[{
                "name":"x",
                "cache_control":{},
                "input_schema":{"type":"object","properties":{"cache_control":{"type":"string"}}}
            }],
            "messages":[{"role":"user","content":[{"cache_control":{}}]}]
        });
        assert_eq!(
            preserved_cache_control_count(&serde_json::to_vec(&body).unwrap()).unwrap(),
            2
        );
    }

    #[test]
    fn final_marker_gate_ignores_arbitrary_tool_input_and_schema_keys() {
        let body = json!({
            "system":[{"type":"text","text":"s","cache_control":{}}],
            "tools":[{
                "name":"x",
                "input_schema":{"properties":{"cache_control":{"type":"string"}}}
            }],
            // A whole invocation-and-result pair rather than a lone invocation, so the
            // request is structurally valid and reaches the cache_control counting this
            // test is about. The shape rules run first and would otherwise reject it
            // before a single marker was counted.
            "messages":[{
                "role":"user",
                "content":[{"type":"text","text":"go"}]
            },{
                "role":"assistant",
                "content":[{
                    "type":"tool_use",
                    "id":"t",
                    "name":"x",
                    "input":{"cache_control":{},"nested":{"cache_control":{}}},
                    "cache_control":{}
                }]
            },{
                "role":"user",
                "content":[{"type":"tool_result","tool_use_id":"t","content":"ok"}]
            }]
        });
        validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap()).unwrap();
    }

    #[test]
    fn latest_message_marker_preserves_policy_and_ignores_nested_user_data() {
        let body = br#"{
            "messages": [
                {"role":"user","content":[{"type":"text","text":"a","cache_control":{"type":"ephemeral","ttl":"1h"}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"text","text":"b","cache_control":{"type":"nested-user-data"}}]}]}
            ]
        }"#;
        assert_eq!(
            latest_message_cache_control(body).unwrap(),
            Some(serde_json::json!({"type":"ephemeral","ttl":"1h"}))
        );
        assert_eq!(
            latest_message_cache_control(br#"{"messages":[]}"#).unwrap(),
            None
        );
    }

    #[test]
    fn malformed_top_level_message_marker_is_rejected() {
        let body = br#"{"messages":[{"role":"user","content":[{"type":"text","text":"a","cache_control":"bad"}]}]}"#;
        assert_eq!(
            latest_message_cache_control(body).unwrap_err(),
            "message cache_control must be an object"
        );
    }

    #[test]
    fn combined_marker_metadata_matches_independent_helpers() {
        let marked = serde_json::to_vec(&json!({
            "system": [{"type":"text","text":"s","cache_control":{"type":"ephemeral"}}],
            "tools": [{"name":"x","cache_control":{"type":"ephemeral"}}],
            "messages": [{
                "role":"user",
                "content":[{"type":"text","text":"m","cache_control":{"type":"ephemeral","ttl":"1h"}}]
            }]
        }))
        .unwrap();
        let unmarked = br#"{"system":[],"tools":[],"messages":[{"role":"user","content":[{"type":"text","text":"m"}]}]}"#.to_vec();

        for body in [marked, unmarked] {
            let separate = (
                preserved_cache_control_count(&body).unwrap(),
                latest_message_cache_control(&body).unwrap(),
            );
            assert_eq!(
                preserved_markers_and_message_policy(&body).unwrap(),
                separate
            );
        }

        let non_object = br#"{"messages":[{"role":"user","content":[{"type":"text","text":"a","cache_control":"bad"}]}]}"#;
        assert_eq!(preserved_cache_control_count(non_object).unwrap(), 0);
        assert_eq!(
            preserved_markers_and_message_policy(non_object).unwrap_err(),
            latest_message_cache_control(non_object).unwrap_err()
        );

        let invalid = br#"{"messages":["#;
        assert_eq!(
            preserved_markers_and_message_policy(invalid).unwrap_err(),
            preserved_cache_control_count(invalid).unwrap_err()
        );
        assert!(latest_message_cache_control(invalid)
            .unwrap_err()
            .starts_with("invalid JSON:"));
    }

    #[test]
    fn encoded_message_count_includes_raw_block_marker_not_nested_input_data() {
        let message = serde_json::value::RawValue::from_string(
            serde_json::to_string(&json!({
                "role":"assistant",
                "content":[{
                    "type":"server_tool_use",
                    "cache_control":{},
                    "input":{"cache_control":{}}
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(encoded_messages_cache_control_count(&[message]).unwrap(), 1);
    }

    /// An invocation the following message does not answer.
    ///
    /// The provider requires the answer to arrive in the message straight after, so a cut
    /// that ends an array on an invocation leaves a request it refuses by name.
    #[test]
    fn refuses_an_invocation_the_next_message_does_not_answer() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"n","input":{}}]}
        ]}"#;
        let error = validate_anthropic_outbound(body).unwrap_err();
        assert!(
            error.contains("which the next message does not answer"),
            "unexpected error: {error}"
        );
    }

    /// The same invocation, answered where the provider expects it.
    ///
    /// Without this the rule above could be satisfied by refusing every request that
    /// contains an invocation at all.
    #[test]
    fn allows_an_invocation_answered_by_the_next_message() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"n","input":{}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}
        ]}"#;
        validate_anthropic_outbound(body).unwrap();
    }

    /// An answer that arrives a message late is still a refusal, because the provider
    /// requires adjacency rather than mere presence. Pins the rule to the position, which a
    /// whole-array membership check would miss.
    #[test]
    fn refuses_an_answer_that_does_not_immediately_follow() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"n","input":{}}]},
            {"role":"assistant","content":[{"type":"text","text":"aside"}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}
        ]}"#;
        let error = validate_anthropic_outbound(body).unwrap_err();
        assert!(
            error.contains("which the next message does not answer"),
            "unexpected error: {error}"
        );
    }

    /// The shape a provider refuses: two assistant messages side by side, each holding a
    /// reasoning block. Neither message is wrong on its own, which is why this needs a
    /// check spanning the pair rather than a stricter per-message rule.
    #[test]
    fn refuses_adjacent_assistant_messages_that_merge_into_two_reasoning_blocks() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"a"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"b"},{"type":"text","text":"hi"}]}
        ]}"#;
        let error = validate_anthropic_outbound(body).unwrap_err();
        assert!(
            error.contains("adjacent assistant messages"),
            "unexpected error: {error}"
        );
    }

    /// One reasoning block spread across an adjacent pair is legal, so the check has to key
    /// on how many the merged turn ends up holding rather than on the adjacency itself.
    /// Without this, the rule above could be satisfied by refusing every adjacent pair.
    #[test]
    fn allows_adjacent_assistant_messages_holding_one_reasoning_block_between_them() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"a"}]},
            {"role":"assistant","content":[{"type":"text","text":"hi"}]}
        ]}"#;
        validate_anthropic_outbound(body).unwrap();
    }

    /// A reclaimed tool result still separates the assistants around it.
    ///
    /// When a reduction keeps the arc as a `[dropped]` shell instead of removing it, the
    /// result stays on the wire as a user-role message. That message is what keeps the two
    /// reasoning-bearing assistants apart, so the provider never merges them and the pair
    /// is legal. Remove it and the same three messages become the refused shape.
    ///
    /// Pinned here because the transform deliberately keeps the reclaimed result as that
    /// separator. Tightening this check to key on assistants being near each other rather
    /// than adjacent would refuse the very output produced to keep the pair legal.
    #[test]
    fn allows_reasoning_bearing_assistants_separated_by_a_reclaimed_tool_result() {
        let call = serde_json::json!({
            "role": "assistant",
            "content": [
                { "type": "thinking", "thinking": "", "signature": "a" },
                { "type": "tool_use", "id": "t1", "name": "read", "input": {} },
            ],
        });
        let skeleton = serde_json::json!({
            "role": "user",
            "content": [
                { "type": "tool_result", "tool_use_id": "t1", "content": "[dropped §7§]" },
            ],
        });
        let next = serde_json::json!({
            "role": "assistant",
            "content": [{ "type": "thinking", "thinking": "", "signature": "b" }],
        });
        let user = serde_json::json!({
            "role": "user",
            "content": [{ "type": "text", "text": "go" }],
        });

        let separated = serde_json::to_vec(&serde_json::json!({
            "messages": [user, call, skeleton, next],
        }))
        .unwrap();
        validate_anthropic_outbound(&separated)
            .expect("a reclaimed result keeps the assistants apart");

        // Same messages, separator removed: the shape the reduction must not produce.
        let collapsed = serde_json::to_vec(&serde_json::json!({
            "messages": [user, next.clone(), next],
        }))
        .unwrap();
        let error = validate_anthropic_outbound(&collapsed)
            .expect_err("without the separator the pair must be refused");
        assert!(
            error.contains("adjacent assistant messages"),
            "unexpected error: {error}"
        );
    }

    /// A long conversation reaches two reasoning blocks over many separated turns, which is
    /// ordinary and must stay legal. This pins the counter to the RUN rather than the array,
    /// the mistake that would reject almost every real request.
    #[test]
    fn allows_many_reasoning_blocks_when_the_assistant_turns_are_separated() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"a"}]},
            {"role":"user","content":[{"type":"text","text":"next"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"b"}]},
            {"role":"user","content":[{"type":"text","text":"more"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"c"}]}
        ]}"#;
        validate_anthropic_outbound(body).unwrap();
    }

    /// An adjacent pair late in a conversation is judged on its OWN reasoning blocks, not on
    /// what earlier turns accumulated. This is the case that catches a counter which is never
    /// reset: the pair here holds one block and is legal, while the conversation as a whole
    /// holds two.
    #[test]
    fn judges_an_adjacent_pair_by_its_own_blocks_not_the_conversation_total() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"a"}]},
            {"role":"user","content":[{"type":"text","text":"next"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"b"}]},
            {"role":"assistant","content":[{"type":"text","text":"done"}]}
        ]}"#;
        validate_anthropic_outbound(body).unwrap();
    }

    /// A single assistant message may carry several reasoning blocks when the provider
    /// produced them that way, so the check must not fire without adjacency.
    #[test]
    fn allows_one_assistant_message_carrying_several_reasoning_blocks() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[
                {"type":"thinking","thinking":"","signature":"a"},
                {"type":"thinking","thinking":"","signature":"b"},
                {"type":"text","text":"hi"}]}
        ]}"#;
        validate_anthropic_outbound(body).unwrap();
    }

    /// Redacted reasoning is the same block to the provider and must count the same, or the
    /// rule is bypassed by whichever form a session happens to carry.
    #[test]
    fn counts_redacted_reasoning_the_same_as_reasoning() {
        let body = br#"{"messages":[
            {"role":"user","content":[{"type":"text","text":"go"}]},
            {"role":"assistant","content":[{"type":"redacted_thinking","data":"x"}]},
            {"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"b"}]}
        ]}"#;
        let error = validate_anthropic_outbound(body).unwrap_err();
        assert!(
            error.contains("adjacent assistant messages"),
            "unexpected error: {error}"
        );
    }
}
