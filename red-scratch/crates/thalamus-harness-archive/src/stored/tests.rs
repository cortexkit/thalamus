//! Recorded and generated chats, written as rows and through a store's real files. What the
//! converter does with each fact of a message is tested in `broca-neutral`.

mod generated;
mod samples;

use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, Role};
use serde_json::{json, Map};

use super::*;
use crate::{NeutralMessage, ResultForm, ResultPlace};

fn row(ordinal: u64, base: u64, role: Role, parts: Vec<Part>) -> ClosedMessage {
    NeutralMessage {
        entry: Entry::new(ordinal, format!("m{ordinal}-x"), role, 500 + ordinal, parts),
        left_out: Default::default(),
        tag_base: Some(base),
        facts: Map::new(),
        results: Vec::new(),
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

fn text(id: &str, words: &str) -> Part {
    let text = words.into();
    Part::new(id, PartBody::Text { text })
}

fn running(id: &str) -> ToolPart {
    ToolPart::new(id, "catalog", json!({"item": 7}), ToolStatus::Running)
}

fn answered(id: &str, status: ToolStatus, output: &str) -> ToolPart {
    ToolPart::new(id, "catalog", json!({"item": 7}), status)
        .with_output(output)
        .with_output_bytes(output.len() as u64)
}

fn call(id: &str, tool: ToolPart) -> Part {
    Part::new(id, PartBody::Tool(tool))
}

fn place(call: u64, call_id: &str, index: usize) -> ResultPlace {
    ResultPlace {
        call,
        call_id: call_id.into(),
        index,
    }
}

/// One item for the call `id`, as both fact lists have it.
fn item(id: &str, more: Value) -> Value {
    let mut item = json!({"tool_call_id": id});
    let more = more.as_object().unwrap().clone();
    item.as_object_mut().unwrap().extend(more);
    item
}

fn set(message: &mut NeutralMessage, facts: Value) {
    message.facts.extend(facts.as_object().unwrap().clone());
}

/// The shared form lets a message come without the number before it and then counts by itself. A
/// closed message has numbers that a model saw, so a missing one is a fault and never counted.
#[test]
fn a_closed_message_without_the_number_before_it_is_refused() {
    let mut message = row(4, 9, Role::User, vec![text("0", "hello")]);
    assert_eq!(encode(vec![message.clone()], 9).unwrap().len(), 1);
    message.tag_base = None;
    let refused = encode(vec![message], 9).unwrap_err();
    assert!(
        matches!(&refused, ArchiveError::Unsupported { ordinal: 4, reason }
            if reason.contains("no part number before it")),
        "{refused}"
    );
}

/// What a runner's cut left out of the result of the call at `part`.
fn cut_form(
    part: &str,
    cut: cortexkit_role_llm_runner::tool_result_limit::ResultCut,
) -> ResultForm {
    ResultForm {
        part: part.into(),
        cut: Some(cut),
        order: Vec::new(),
    }
}

/// A cut that names no result would be lost, so the message is refused.
#[test]
fn a_cut_of_something_else_than_a_result_is_refused() {
    let cut = cortexkit_role_llm_runner::tool_result_limit::ResultCut::new(3, 400);
    let parts = vec![text("0", "words"), call("1", running("open"))];
    for part in ["0", "1", "2"] {
        let mut message = row(1, 0, Role::Assistant, parts.clone());
        message.result_forms.push(cut_form(part, cut));
        let refused = encode(vec![message], 0).unwrap_err();
        assert!(
            refused.to_string().contains("a cut or an order"),
            "{part}: {refused}"
        );
    }
}
