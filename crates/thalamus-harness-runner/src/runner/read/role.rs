//! The reader's speaker label is independent of the host's model role. Leave
//! the native body, its digest and the compaction provider's entries unchanged.

use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
use serde_json::Value;

impl super::ReadOptions {
    pub(super) fn envelope_role<'a>(&self, harness: &str, role: &'a str, body: &Value) -> &'a str {
        if self.neutral_roles {
            envelope(harness, role, body)
        } else {
            role
        }
    }
}

fn envelope<'a>(harness: &str, role: &'a str, body: &Value) -> &'a str {
    match (harness, role) {
        (PI, "toolResult") => "tool",
        (OPENCODE2, "user") if body["type"] == "model-switched" => "system",
        (ANTIGRAVITY, "user") if body["kind"] == "tool" => "tool",
        // A user message can carry the person's own words beside tool results.
        (CLAUDE_CODE, "user")
            if body["content"].as_array().is_some_and(|blocks| {
                !blocks.is_empty() && blocks.iter().all(|block| block["type"] == "tool_result")
            }) =>
        {
            "tool"
        }
        _ => role,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_pure_tool_result_changes_the_speaker_of_a_claude_user_message() {
        let result = json!({"type":"tool_result","tool_use_id":"call","content":"answer"});
        let text = json!({"type":"text","text":"my question"});
        for content in [json!([result]), json!([result, result])] {
            assert_eq!(
                envelope(CLAUDE_CODE, "user", &json!({"content":content})),
                "tool"
            );
        }
        for content in [
            json!([result, text]),
            json!([text, result]),
            json!([]),
            json!("hello"),
        ] {
            assert_eq!(
                envelope(CLAUDE_CODE, "user", &json!({"content":content})),
                "user"
            );
        }
    }

    #[test]
    fn reader_labels_do_not_change_the_recorded_message() {
        for (host, native, message, expected) in [
            (
                PI,
                "toolResult",
                json!({"message":{"role":"toolResult"}}),
                "tool",
            ),
            (
                OPENCODE2,
                "user",
                json!({"type":"model-switched"}),
                "system",
            ),
            (OPENCODE2, "user", json!({"type":"user"}), "user"),
            (
                ANTIGRAVITY,
                "user",
                json!({"kind":"tool","role":"user"}),
                "tool",
            ),
            (
                ANTIGRAVITY,
                "user",
                json!({"kind":"prompt","role":"user"}),
                "user",
            ),
        ] {
            let mut reader = super::super::ReadOptions::default();
            assert_eq!(reader.envelope_role(host, native, &message), native);
            reader.neutral_roles = true;
            assert_eq!(reader.envelope_role(host, native, &message), expected);
        }
    }
}
