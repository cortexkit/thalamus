//! Replies for the real-host tests which prove that a provider's program-only data never
//! reaches a model. A reply can carry `structuredContent` for programs beside the
//! `content` a model reads. Each host is given the same replies with and without such
//! data, and the model requests it then makes must be the same and must not contain it,
//! also when the reply has no usable `content` to send.
use cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT;
use serde_json::{json, Value};
use std::collections::BTreeMap;

const PROGRAM_ONLY: &str = "PROGRAM_ONLY_DATA_";
const MODEL_TEXT: &str = "MODEL_FACING_TEXT";

/// What the model must be given for a reply.
#[derive(Clone, Copy, PartialEq)]
enum Shown {
    Text,
    /// Nothing: a host may put its own words in place of an empty result.
    Empty,
    /// The runner's fixed error.
    NoContent,
}

pub struct Case {
    pub name: String,
    pub reply: Value,
    /// Cases with the same group differ only in what the model must not notice.
    group: String,
    shown: Shown,
}

/// Every reply shape, with `isError` absent, false and true, and each of those without
/// and with program data.
pub fn cases() -> Vec<Case> {
    let shapes = [
        (
            "text",
            json!({"content":[{"type":"text","text":MODEL_TEXT}]}),
            Shown::Text,
        ),
        ("missing-content", json!({}), Shown::NoContent),
        (
            "malformed-content",
            json!({"content":{"text":"bad"}}),
            Shown::NoContent,
        ),
        ("empty-content", json!({"content":[]}), Shown::Empty),
        (
            "empty-text",
            json!({"content":[{"type":"text","text":""}]}),
            Shown::Empty,
        ),
        ("output", json!({"output":MODEL_TEXT}), Shown::Text),
        (
            "output-and-content",
            json!({"output":MODEL_TEXT,"content":[{"type":"text","text":"NOT_SHOWN"}]}),
            Shown::Text,
        ),
    ];
    let mut cases = Vec::new();
    for (shape, reply, shown) in shapes {
        for (status, is_error) in [
            ("no-status", None),
            ("ok", Some(false)),
            ("error", Some(true)),
        ] {
            for program in [false, true] {
                let mut reply = reply.clone();
                if let Some(is_error) = is_error {
                    reply["isError"] = json!(is_error);
                }
                if program {
                    // Larger than the model's limit, so a copy would also be cut.
                    reply["structuredContent"] =
                        json!({"program":format!("{PROGRAM_ONLY}{}", "x".repeat(60_000))});
                }
                let failed = is_error == Some(true) || shown == Shown::NoContent;
                cases.push(Case {
                    name: format!(
                        "{shape}-{status}-{}",
                        if program { "program" } else { "plain" }
                    ),
                    reply,
                    group: format!("{shape}-{failed}"),
                    shown,
                });
            }
        }
    }
    cases
}

/// What one host's model was sent, checked case by case.
#[derive(Default)]
pub struct Seen(BTreeMap<String, String>);

impl Seen {
    /// Check the model `requests` made after `case` was answered, and the one tool
    /// `result` they carry.
    pub fn check(&mut self, case: &Case, requests: &[Value], result: &Value) {
        let Case {
            name, group, shown, ..
        } = case;
        assert!(!requests.is_empty(), "{name}: no model request");
        assert!(
            !json!(requests).to_string().contains(PROGRAM_ONLY),
            "{name}: program data reached the model: {result}"
        );
        // Ids and cache marks differ between calls without any change to the result.
        let mut result = result.clone();
        for member in ["tool_use_id", "tool_call_id", "id", "cache_control"] {
            result.as_object_mut().unwrap().remove(member);
        }
        let result = result.to_string();
        assert!(!result.contains("NOT_SHOWN"), "{name}: {result}");
        assert_eq!(
            result.contains(MODEL_TEXT),
            *shown == Shown::Text,
            "{name}: {result}"
        );
        assert_eq!(
            result.contains(NO_MODEL_FACING_CONTENT),
            *shown == Shown::NoContent,
            "{name}: {result}"
        );
        let first = self
            .0
            .entry(group.clone())
            .or_insert_with(|| result.clone());
        assert_eq!(
            &result, first,
            "{name}: the model could tell the replies apart"
        );
    }
}
