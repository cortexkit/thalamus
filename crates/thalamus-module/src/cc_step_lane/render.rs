//! Hook subjects inside a native message, admission-tag validation, and legacy
//! operation replay.
//!
//! An operation only ever changes the text of one addressed block; every other byte of
//! the message, including signed thinking and tool calls, is left exactly as admitted.

use cortexkit_role_step_transform_provider::{answer::Operation, subscription::Hook};
use serde_json::{value::RawValue, Value};

use crate::cc_step_codec::{edit_text, CodecError, PathStep};

/// One path step, owned so specs can outlive the message they were read from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Step {
    Member(&'static str),
    Index(usize),
}

/// One hookable subject of a message: which hook sees it, its text blocks in order, and
/// where each block's text lives in the raw message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SubjectSpec {
    /// Stable within the message: `user`, `assistant`, or the tool-use id a result
    /// answers.
    pub part: String,
    pub hook: Hook,
    /// `(tool name, tool-use id, is_error)` for a tool result.
    pub tool: Option<(String, String, bool)>,
    pub blocks: Vec<String>,
    pub paths: Vec<Vec<Step>>,
}

/// The subjects a message offers to step hooks. A user message carrying tool results
/// is a tool step: each result is its own `post_tool` subject. Any other user message
/// is one `pre_user` subject over its text blocks, and an assistant message one
/// `post_assistant` subject over its text blocks. Thinking, tool calls and media are
/// never subjects. `tool_name` resolves a tool-use id to the name of the call.
pub(super) fn subjects(
    message: &Value,
    tool_name: impl Fn(&str) -> Option<String>,
) -> Vec<SubjectSpec> {
    let role = message["role"].as_str().unwrap_or_default();
    let content = &message["content"];
    let (hook, part) = match role {
        "user" => (Hook::PreUser, "user"),
        "assistant" => (Hook::PostAssistant, "assistant"),
        _ => return Vec::new(),
    };
    if let Some(text) = content.as_str() {
        return vec![SubjectSpec {
            part: part.to_string(),
            hook,
            tool: None,
            blocks: vec![text.to_string()],
            paths: vec![vec![Step::Member("content")]],
        }];
    }
    let Some(blocks) = content.as_array() else {
        return Vec::new();
    };
    if role == "user" {
        let results: Vec<SubjectSpec> = blocks
            .iter()
            .enumerate()
            .filter(|(_, block)| block["type"] == "tool_result")
            .filter_map(|(index, block)| tool_subject(index, block, &tool_name))
            .collect();
        if blocks.iter().any(|block| block["type"] == "tool_result") {
            return results;
        }
    }
    let mut texts = Vec::new();
    let mut paths = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        if block["type"] == "text" {
            if let Some(text) = block["text"].as_str() {
                texts.push(text.to_string());
                paths.push(vec![
                    Step::Member("content"),
                    Step::Index(index),
                    Step::Member("text"),
                ]);
            }
        }
    }
    // Even a tool-only assistant message completes an assistant step (§3 of the
    // step-transform-provider contract). Its empty text subject still lets the
    // provider ingest the tool calls before the corresponding post_tool hooks.
    if texts.is_empty() && role != "assistant" {
        return Vec::new();
    }
    vec![SubjectSpec {
        part: part.to_string(),
        hook,
        tool: None,
        blocks: texts,
        paths,
    }]
}

fn tool_subject(
    index: usize,
    block: &Value,
    tool_name: &impl Fn(&str) -> Option<String>,
) -> Option<SubjectSpec> {
    let id = block["tool_use_id"].as_str().filter(|id| !id.is_empty())?;
    let name = tool_name(id).unwrap_or_default();
    let is_error = block["is_error"].as_bool().unwrap_or(false);
    let base = [Step::Member("content"), Step::Index(index)];
    let (texts, paths) = match &block["content"] {
        Value::String(text) => (
            vec![text.clone()],
            vec![[base.to_vec(), vec![Step::Member("content")]].concat()],
        ),
        Value::Array(parts) => parts
            .iter()
            .enumerate()
            .filter(|(_, part)| part["type"] == "text" && part["text"].is_string())
            .map(|(child, part)| {
                (
                    part["text"].as_str().unwrap_or_default().to_string(),
                    [
                        base.to_vec(),
                        vec![
                            Step::Member("content"),
                            Step::Index(child),
                            Step::Member("text"),
                        ],
                    ]
                    .concat(),
                )
            })
            .unzip(),
        _ => (Vec::new(), Vec::new()),
    };
    Some(SubjectSpec {
        part: id.to_string(),
        hook: Hook::PostTool,
        tool: Some((name, id.to_string(), is_error)),
        blocks: texts,
        paths,
    })
}

/// Reasons to reject a hook answer that passed the general hook contract but
/// cannot be applied as one fresh admission tag without disturbing signed bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ApplicatorRefusal {
    NotFresh,
    Append,
    Replace,
    SecondOp,
    LaterToolResultText,
    BeforeSignature,
    InvalidTag,
}

impl ApplicatorRefusal {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::NotFresh => "applicator_refused:not_fresh",
            Self::Append => "applicator_refused:append",
            Self::Replace => "applicator_refused:replace",
            Self::SecondOp => "applicator_refused:second_op",
            Self::LaterToolResultText => "applicator_refused:later_tool_result_text",
            Self::BeforeSignature => "applicator_refused:before_signature",
            Self::InvalidTag => "applicator_refused:invalid_tag",
        }
    }
}

/// Resolve a contract text-list index to the native carrier used by the byte splice.
/// Thinking, signatures and tool inputs are never in that list. An out-of-range
/// index is a contract-invalid answer rejected by StepClient before this applicator.
pub(super) fn admission_op(
    message: &Value,
    spec: &SubjectSpec,
    ops: &[Operation],
) -> Result<Vec<(usize, u64)>, ApplicatorRefusal> {
    let mut blocks = std::collections::HashSet::new();
    let mut edits = Vec::new();
    for op in ops {
        if !blocks.insert(op.block()) {
            return Err(ApplicatorRefusal::SecondOp);
        }
        let text = match op {
            Operation::Prepend { text, .. } => text,
            Operation::Append { .. } => return Err(ApplicatorRefusal::Append),
            Operation::Replace { .. } => return Err(ApplicatorRefusal::Replace),
        };
        if spec.hook == Hook::PostTool && op.block() != 0 {
            return Err(ApplicatorRefusal::LaterToolResultText);
        }
        let path = &spec.paths[op.block() as usize];
        let native_index = match path.get(1) {
            Some(Step::Index(index)) => *index,
            _ => 0,
        };
        if message["role"] == "assistant"
            && message["content"].as_array().is_some_and(|blocks| {
                blocks.iter().skip(native_index + 1).any(|block| {
                    matches!(
                        block["type"].as_str(),
                        Some("thinking" | "redacted_thinking")
                    )
                })
            })
        {
            return Err(ApplicatorRefusal::BeforeSignature);
        }
        let Some(number) = tag_number(text) else {
            return Err(ApplicatorRefusal::InvalidTag);
        };
        edits.push((native_index, number));
    }
    Ok(edits)
}

fn tag_number(text: &str) -> Option<u64> {
    let digits = text.strip_prefix('§')?.strip_suffix("§ ")?;
    let number: u64 = digits.parse().ok()?;
    (text == format!("§{number}§ ")).then_some(number)
}

/// Replay operations for legacy format-1 records. Format-2 records instead splice
/// once before saving their served message bytes and replay those saved bytes.
pub(super) fn apply_ops(
    message: &RawValue,
    spec: &SubjectSpec,
    ops: &[Operation],
) -> Result<Box<RawValue>, CodecError> {
    let mut texts = spec.blocks.clone();
    for op in ops {
        let text = texts
            .get_mut(op.block() as usize)
            .ok_or_else(|| CodecError("frozen operation names a missing block".into()))?;
        match op {
            Operation::Prepend { text: before, .. } => text.insert_str(0, before),
            Operation::Append { text: after, .. } => text.push_str(after),
            Operation::Replace { value, .. } => value.clone_into(text),
        }
    }
    let mut current = message.to_owned();
    for ((path, before), after) in spec.paths.iter().zip(&spec.blocks).zip(&texts) {
        if before == after {
            continue;
        }
        let steps: Vec<PathStep<'_>> = path
            .iter()
            .map(|step| match step {
                Step::Member(name) => PathStep::Member(name),
                Step::Index(index) => PathStep::Index(*index),
            })
            .collect();
        current = edit_text(&current, &steps, after)?;
    }
    Ok(current)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(text: &str) -> Box<RawValue> {
        RawValue::from_string(text.to_string()).unwrap()
    }

    #[test]
    fn ops_change_only_the_addressed_text_and_keep_signed_bytes() {
        let message = r#"{"role":"assistant","content":[{ "type":"thinking", "thinking":"x", "signature":"s\u0041" },{"type":"text","text":"answer"}]}"#;
        let value: Value = serde_json::from_str(message).unwrap();
        let specs = subjects(&value, |_| None);
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].hook, Hook::PostAssistant);
        let ops: Vec<Operation> =
            serde_json::from_str(r#"[{"op":"prepend","block":0,"text":"§1§ "}]"#).unwrap();
        let edited = apply_ops(&raw(message), &specs[0], &ops).unwrap();
        assert_eq!(
            edited.get(),
            r#"{"role":"assistant","content":[{ "type":"thinking", "thinking":"x", "signature":"s\u0041" },{"type":"text","text":"§1§ answer"}]}"#
        );
    }

    #[test]
    fn a_user_message_with_tool_results_is_a_tool_step() {
        let message = r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"out"},{"type":"tool_result","tool_use_id":"t2","content":[{"type":"text","text":"a"},{"type":"image","source":{}},{"type":"text","text":"b"}]}]}"#;
        let value: Value = serde_json::from_str(message).unwrap();
        let specs = subjects(&value, |id| Some(format!("tool-{id}")));
        assert_eq!(specs.len(), 2);
        assert!(specs.iter().all(|spec| spec.hook == Hook::PostTool));
        assert_eq!(specs[1].blocks, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(specs[1].tool.as_ref().unwrap().0, "tool-t2");
        let ops: Vec<Operation> =
            serde_json::from_str(r#"[{"op":"append","block":1,"text":"!"}]"#).unwrap();
        let edited = apply_ops(&raw(message), &specs[1], &ops).unwrap();
        assert!(edited.get().contains(r#"{"type":"text","text":"b!"}"#));
        assert!(edited.get().contains(r#""content":"out""#));
    }

    #[test]
    fn assistant_without_text_has_one_empty_subject() {
        for content in [
            serde_json::json!([]),
            serde_json::json!([{"type": "thinking", "thinking": "private", "signature": "signed"}]),
            serde_json::json!([{"type": "tool_use", "id": "call", "name": "Read", "input": {}}]),
        ] {
            let message = serde_json::json!({"role": "assistant", "content": content});
            let specs = subjects(&message, |_| None);
            assert_eq!(specs.len(), 1);
            assert_eq!(specs[0].part, "assistant");
            assert_eq!(specs[0].hook, Hook::PostAssistant);
            assert!(specs[0].blocks.is_empty());
            assert!(specs[0].paths.is_empty());
            let original = raw(&message.to_string());
            assert_eq!(
                apply_ops(&original, &specs[0], &[]).unwrap().get(),
                original.get()
            );
        }
    }
}
