//! The Claude Code gateway's admission-tag vectors, run through [`crate::render`].
//!
//! The gateway inserts a tag by splicing `§N§ ` after a text carrier's opening quote in
//! the message's raw JSON. A runner renders a part's text with [`crate::render`]. Both
//! must produce the same bytes, so this test finds each vector's target string the way
//! the gateway does, replaces its raw contents with `render(contents, tag)`, and
//! requires the gateway's expected message byte for byte. It also checks the decoded
//! text, which is what a runner holding the part's plain text renders.
//!
//! The vectors are read from the gateway crate's copy rather than duplicated, so a
//! change there is checked here too. Only the file is shared: this crate does not
//! depend on the gateway.

use std::collections::HashMap;

use serde::Deserialize;
use serde_json::value::RawValue;

use crate::{render, Tag};

const VECTORS: &str =
    include_str!("../../thalamus-module/src/cc_step_codec/vectors/admission-tags.json");

#[derive(Deserialize)]
struct Edit {
    part_index: usize,
    number: u64,
}

#[derive(Deserialize)]
struct Vector {
    name: String,
    raw_message: String,
    expected: String,
    part_index: Option<usize>,
    number: Option<u64>,
    edits: Option<Vec<Edit>>,
}

impl Vector {
    /// The vector's tag edits. A vector names them either as an `edits` list or as one
    /// `part_index` plus `number` pair, never both and never neither, and a list must
    /// be in ascending part order. Any other shape fails the test, because the shared
    /// vector file requires every reader to reject it.
    fn edits(&self) -> Vec<(usize, Tag)> {
        let edits: Vec<(usize, u64)> = match (&self.edits, self.part_index, self.number) {
            (Some(edits), None, None) => edits.iter().map(|e| (e.part_index, e.number)).collect(),
            (None, Some(part_index), Some(number)) => vec![(part_index, number)],
            _ => panic!("{}: needs exactly one edit form", self.name),
        };
        assert!(!edits.is_empty(), "{}: empty edit list", self.name);
        assert!(
            edits.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "{}: part indices must strictly ascend",
            self.name
        );
        edits
            .into_iter()
            .map(|(part, number)| (part, Tag::new(number).unwrap()))
            .collect()
    }
}

fn fields(raw: &str) -> HashMap<String, &RawValue> {
    serde_json::from_str(raw).unwrap()
}

fn kind(fields: &HashMap<String, &RawValue>) -> Option<String> {
    fields
        .get("type")
        .and_then(|value| serde_json::from_str(value.get()).ok())
}

/// The raw JSON string that carries a part's text: scalar content for index 0, a text
/// block's `text`, or a tool result's scalar content or its first text child's `text`.
/// The returned value borrows `raw`, so its address gives its byte offset there.
fn carrier(raw: &str, part_index: usize) -> &RawValue {
    let content = fields(raw)["content"];
    if content.get().starts_with('"') {
        assert_eq!(part_index, 0, "scalar content has only part 0");
        return content;
    }
    let blocks: Vec<&RawValue> = serde_json::from_str(content.get()).unwrap();
    let block = fields(blocks[part_index].get());
    match kind(&block).as_deref() {
        Some("text") => block["text"],
        Some("tool_result") => {
            let content = block["content"];
            if content.get().starts_with('"') {
                return content;
            }
            let children: Vec<&RawValue> = serde_json::from_str(content.get()).unwrap();
            children
                .into_iter()
                .map(|child| fields(child.get()))
                .find(|child| kind(child).as_deref() == Some("text"))
                .map(|child| child["text"])
                .expect("tool result has a text child")
        }
        other => panic!("part {part_index} has no text carrier: {other:?}"),
    }
}

/// The message with one carrier's raw contents replaced by `render(contents, tag)`.
fn render_carrier(raw: &str, part_index: usize, tag: Tag) -> String {
    let target = carrier(raw, part_index).get();
    assert!(target.starts_with('"') && target.ends_with('"'));
    let start = target.as_ptr() as usize - raw.as_ptr() as usize;
    let end = start + target.len();
    let contents = &target[1..target.len() - 1];
    format!(
        "{}\"{}\"{}",
        &raw[..start],
        render(contents, tag),
        &raw[end..]
    )
}

fn decoded(raw: &str, part_index: usize) -> String {
    serde_json::from_str(carrier(raw, part_index).get()).unwrap()
}

#[test]
fn render_matches_the_gateway_admission_tag_vectors() {
    let vectors: Vec<Vector> = serde_json::from_str(VECTORS).unwrap();
    assert!(vectors.len() >= 15, "only {} vectors found", vectors.len());
    let mut checked = 0;
    for vector in &vectors {
        let edits = vector.edits();
        // Highest index first, so each splice leaves the earlier carriers' offsets alone.
        let mut message = vector.raw_message.clone();
        for &(part_index, tag) in edits.iter().rev() {
            message = render_carrier(&message, part_index, tag);
        }
        assert_eq!(
            message.as_bytes(),
            vector.expected.as_bytes(),
            "{}: rendered message differs from the gateway's bytes",
            vector.name
        );
        for &(part_index, tag) in &edits {
            assert_eq!(
                decoded(&vector.expected, part_index),
                render(&decoded(&vector.raw_message, part_index), tag),
                "{}: rendered text differs for part {part_index}",
                vector.name
            );
            checked += 1;
        }
    }
    println!("checked {checked} tags across {} vectors", vectors.len());
}
