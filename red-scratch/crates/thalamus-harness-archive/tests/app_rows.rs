//! The rows that an app gets of a closed message.

mod common;

use common::row;
use cortexkit_role_compaction::part::{Part, PartBody};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_llm_runner::read::MediaMode;
use serde_json::{json, Value};
use thalamus_harness_archive::{display_row, read_row, ClosedRow};

/// Message 5, a person's texts, with these facts beside it.
fn said(texts: &[String], facts: Value) -> ClosedRow {
    let parts = texts.iter().enumerate().map(|(at, text)| {
        let text = text.as_str().into();
        Part::new(at.to_string(), PartBody::Text { text })
    });
    let mut closed = row(5, 0, Role::User, parts.collect());
    closed.facts = facts.as_object().unwrap().clone();
    let content: Vec<_> = texts
        .iter()
        .map(|text| json!({"type": "text", "text": text}))
        .collect();
    ClosedRow {
        closed,
        message: json!({"role": "user", "content": content}),
    }
}

fn read(row: &ClosedRow, media: MediaMode) -> Value {
    read_row(row, |_| true, media, false).unwrap().unwrap()
}

/// A frame counts bytes of a text. Where descriptors have a reference in the text's place, the
/// frame and its marks go, and those of the other texts stay.
#[test]
fn a_text_that_became_a_reference_has_no_frame() {
    let frame =
        |part: u32| json!({"part": part, "code": "sample", "head_bytes": 2, "tail_bytes": 3});
    let mark = |part: &str| json!({"part": part, "host_code": "sample"});
    let facts = json!({
        "host_frames": [frame(0), frame(1)],
        "host_parts": [mark("0#host_frame:head"), mark("0#host_frame:tail"),
            mark("1#host_frame:head"), mark("1#host_frame:tail")],
    });
    let large = "long ".repeat(60_000);
    let row = said(&[large, "a short one".into()], facts.clone());

    let inline = read(&row, MediaMode::Inline);
    assert_eq!(inline["host_frames"], facts["host_frames"]);
    assert_eq!(inline["host_parts"][0]["part"], "m4#0#host_frame:head");
    let described = read(&row, MediaMode::Descriptors);
    let texts = &described["message"]["content"];
    assert_eq!(texts[0]["text"]["type"], "text_ref", "{texts}");
    assert_eq!(described["host_frames"], json!([frame(1)]));
    assert_eq!(
        described["host_parts"],
        json!([mark("m4#1#host_frame:head"), mark("m4#1#host_frame:tail")])
    );

    let only = json!({"host_frames": [frame(0)],
        "host_parts": [mark("0#host_frame:head"), mark("0#host_frame:tail")]});
    let described = read(
        &said(&["long ".repeat(60_000)], only),
        MediaMode::Descriptors,
    );
    assert_eq!(described.get("host_frames"), None);
    assert_eq!(described.get("host_parts"), None);
}

/// A row that says the same part under two names would lose a mark, so a fact whose name can't be
/// read refuses the row.
#[test]
fn a_fact_with_an_unknown_name_refuses_the_row() {
    for facts in [
        json!({"part_keys": ["first"]}),
        json!({"part_orders": [{"part": "first", "order": 0}]}),
        json!({"host_parts": [{"host_code": "sample"}]}),
        json!({"host_parts": "0"}),
    ] {
        let row = said(&["hello".into()], facts.clone());
        assert!(
            read_row(&row, |_| true, MediaMode::Inline, false).is_err(),
            "{facts}"
        );
        assert!(display_row(&row, None).is_err(), "{facts}");
    }
}
