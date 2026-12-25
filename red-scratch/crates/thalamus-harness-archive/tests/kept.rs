//! What a file must give back when the harness's own copy is gone. Every expected value is written
//! out here. A comparison with `normalize` would not notice what `normalize` itself lost.

mod common;

use common::*;
use cortexkit_role_compaction::part::{FileMedia, Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_llm_runner::read::MediaMode;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use serde_json::{json, Value};
use thalamus_harness_archive::{
    display_row, read_row, ClosedMessage, ClosedRow, Medium, Numbered, Reader, ResultForm,
    ResultPlace,
};

/// A chat sealed as one part, and its reader. The folder goes when this does.
struct Sealed {
    reader: Reader,
    _folder: tempfile::TempDir,
}

async fn sealed(chat: Vec<ClosedMessage>) -> Sealed {
    let folder = tempfile::tempdir().unwrap();
    let store = store(folder.path());
    let first = chat[0].entry.ordinal;
    let mut writer = store.create_part(name("kept"), first, 0).await.unwrap();
    writer.begin_step(manifest(&chat)).unwrap();
    writer.append_page(chat).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    Sealed {
        reader: store.open_reader(&part).await.unwrap(),
        _folder: folder,
    }
}

impl Sealed {
    async fn page(&self) -> Vec<ClosedMessage> {
        self.reader.page(1, 100).await.unwrap()
    }

    async fn row(&self, ordinal: u64) -> ClosedRow {
        self.reader.rows(ordinal, 1).await.unwrap().remove(0)
    }

    /// Message `ordinal` as `session.read` answers it.
    async fn read(&self, ordinal: u64) -> Value {
        let row = self.row(ordinal).await;
        read_row(&row, |_| true, MediaMode::Inline, false)
            .unwrap()
            .unwrap()
    }
}

fn words(id: &str, text: &str) -> Part {
    Part::new(id, PartBody::Text { text: text.into() })
}

#[tokio::test]
async fn results_beside_a_persons_words_keep_their_places() {
    let parts = vec![tool("one", "first", 1), tool("two", "second", 2)];
    let caller = row(1, 0, Role::Assistant, parts);
    // The second call's result, a person's words, and the first call's result.
    let mut carrier = row(2, 2, Role::User, vec![words("said", "wait").with_tag(3)]);
    let place = |call_id: &str, index| ResultPlace {
        call: 1,
        call_id: call_id.into(),
        index,
    };
    carrier.results = vec![place("two", 0), place("one", 2)];
    let chat = sealed(vec![caller, carrier]).await;

    let read = chat.page().await;
    assert_eq!(read[1].results, [place("two", 0), place("one", 2)]);
    assert_eq!(read[1].entry.parts[0].id, "1");
    let content = &chat.row(2).await.message["content"];
    let kinds: Vec<_> = (0..3).map(|at| content[at]["type"].clone()).collect();
    assert_eq!(kinds, ["tool_result", "text", "tool_result"]);
    assert_eq!(content[0]["output"]["text"], "second");
    assert_eq!(content[2]["output"]["text"], "first");
}

#[tokio::test]
async fn numbers_that_are_lost_are_never_made_up() {
    // Messages 2 and 3 can have used every number up to 7.
    let lost = |ordinal| {
        let parts = vec![words("a", "one"), words("b", "two")];
        let mut message = row(ordinal, 7, Role::User, parts);
        message.entry.numbers_unknown = true;
        message
    };
    let chat = sealed(vec![text(1, 1), lost(2), lost(3), text(4, 8)]).await;
    for message in &chat.page().await[1..3] {
        assert!(message.entry.numbers_unknown);
        assert_eq!(message.tag_base, Some(7));
        let tags: Vec<_> = message.entry.parts.iter().map(|part| part.tag).collect();
        assert_eq!(tags, [None, None]);
    }
    for tag in 2..=7 {
        let found = chat.reader.row_by_tag(tag).await.unwrap();
        assert_eq!(found, Numbered::Unknown, "{tag}");
    }
    let found = chat.reader.row_by_tag(8).await.unwrap();
    assert!(matches!(found, Numbered::Row(row) if row.closed.entry.ordinal == 4));
}

fn cut_form(part: &str, cut: ResultCut) -> ResultForm {
    ResultForm {
        part: part.into(),
        cut: Some(cut),
        order: Vec::new(),
    }
}

/// The three ways a result stands to its call: right after it, in the next message, and in a later
/// one behind another result.
#[tokio::test]
async fn what_was_cut_from_a_result_is_told_with_its_call() {
    let (short, long, last) = (
        ResultCut::new(3, 400),
        ResultCut::new(7, 90_000),
        ResultCut::new(1, 12),
    );
    let parts = vec![tool("a", "whole", 1), tool("b", "short", 2)];
    let mut inline = row(1, 0, Role::Assistant, parts);
    inline.results_inline = true;
    inline.result_forms.push(cut_form("tool-2", short));
    let parts = vec![
        tool("c", "long", 3),
        tool("d", "whole", 4),
        tool("e", "x", 5),
    ];
    let mut caller = row(2, 2, Role::Assistant, parts);
    caller.result_forms.push(cut_form("tool-3", long));
    caller.result_forms.push(cut_form("tool-5", last));
    let mut later = result(4, 5, 2, "d");
    later.results.push(ResultPlace {
        call: 2,
        call_id: "e".into(),
        index: 1,
    });
    let chat = sealed(vec![inline, caller, result(3, 5, 2, "c"), later]).await;

    let read = chat.page().await;
    let cuts = |at: usize| -> Vec<_> {
        let forms = read[at].result_forms.iter();
        forms
            .map(|form| (form.part.as_str(), form.cut.unwrap()))
            .collect()
    };
    assert_eq!(cuts(0), [("2", short)]);
    assert_eq!(cuts(1), [("0", long), ("2", last)]);
    assert!(cuts(2).is_empty() && cuts(3).is_empty());
    // A page that ends before the results knows them too.
    let page = chat.reader.page(2, 1).await.unwrap();
    assert_eq!(page[0].result_forms, read[1].result_forms);

    // An app sees the cut on the result.
    let row = chat.row(1).await;
    assert_eq!(row.message["content"][1].get("cut"), None);
    assert_eq!(row.message["content"][3]["cut"], json!(short));
    let shown = json!(display_row(&row, None).unwrap());
    assert_eq!(shown["parts"][3]["cut"], json!(short));
    assert_eq!(chat.row(4).await.message["content"][1]["cut"], json!(last));
}

#[tokio::test]
async fn a_notice_stays_a_notice() {
    let mut said = text(1, 1);
    said.entry.notice =
        Some(serde_json::from_value(json!({"sender": "example-module", "keep": true})).unwrap());
    let facts = json!({"sender": "example-module", "notice": true, "keep": true});
    said.facts = facts.as_object().unwrap().clone();
    let chat = sealed(vec![said, text(2, 2)]).await;

    let read = chat.read(1).await;
    assert_eq!(read["notice"], true);
    assert_eq!(read["keep"], true);
    assert_eq!(read["sender"], "example-module");
    let shown = display_row(&chat.row(1).await, None).unwrap();
    assert!(shown.notice && shown.keep);
    let entry = json!(chat.page().await[0].entry);
    let notice = json!({"sender": "example-module", "keep": true});
    assert_eq!(entry["notice"], notice);
    // A person's own words don't become one.
    assert_eq!(chat.read(2).await.get("notice"), None);
}

#[tokio::test]
async fn a_file_keeps_its_name() {
    // The runner contract allows 1,024 bytes.
    let long = format!("{}.pdf", "n".repeat(1_020));
    let named = |ordinal, name: &str| {
        let mut file = FileMedia::inline("application/pdf", Some(3));
        file.name = Some(name.into());
        let mut message = row(
            ordinal,
            0,
            Role::User,
            vec![Part::new("file", PartBody::File(file))],
        );
        message.media.push(Medium {
            part: "file".into(),
            attachment: None,
            mime: "application/pdf".into(),
            bytes: b"yes".to_vec().into(),
        });
        message
    };
    let chat = sealed(vec![named(1, "plan.pdf"), named(2, &long)]).await;
    for (ordinal, name) in [(1, "plan.pdf"), (2, &long)] {
        let read = chat.read(ordinal).await;
        assert_eq!(read["file_names"], json!([{"part": 0, "name": name}]));
        let shown = json!(display_row(&chat.row(ordinal).await, None).unwrap());
        assert_eq!(shown["parts"][0]["filename"], name);
    }
}

/// Every call names the runner that recorded it, also a call that never got a key.
#[tokio::test]
async fn every_call_names_its_runner() {
    let parts = vec![
        tool("with", "a", 1),
        tool("without", "b", 2),
        tool("own", "c", 3),
        tool("model-runner", "d", 4),
    ];
    let mut message = row(1, 0, Role::Assistant, parts);
    message.results_inline = true;
    let calls = json!([
        {"tool_call_id": "with", "call_key": "k-1", "call_carrier": "pretend-carrier"},
        {"tool_call_id": "without", "call_carrier": "elsewhere"},
        {"tool_call_id": "own", "call_key": "k-3", "call_carrier": "thalamus-harness"},
        {"tool_call_id": "model-runner", "call_key": "k-4", "call_carrier": "broca"},
    ]);
    message.facts.insert("tool_calls".into(), calls.clone());
    message.facts.insert("tool_times".into(), calls);
    let chat = sealed(vec![message]).await;

    let read = chat.read(1).await;
    for list in ["tool_calls", "tool_times"] {
        let calls = read[list].as_array().unwrap().iter();
        let named: Vec<_> = calls
            .map(|call| (call.get("call_key").cloned(), call["call_carrier"].clone()))
            .collect();
        let expected = [
            (Some(json!("k-1")), json!("pretend-carrier")),
            (None, json!("elsewhere")),
            (Some(json!("k-3")), json!("thalamus-harness")),
            (Some(json!("k-4")), json!("broca")),
        ];
        assert_eq!(named, expected, "{list}");
    }
    // The key alone doesn't name a call: another runner can have made the same one.
    for (carrier, key, known) in [
        ("pretend-carrier", "k-1", true),
        ("thalamus-harness", "k-1", false),
        ("broca", "k-4", true),
        ("thalamus-harness", "k-4", false),
    ] {
        let found = chat.reader.row_by_call_key(carrier, key).await.unwrap();
        assert_eq!(found.is_some(), known, "{carrier} {key}");
    }
}

#[tokio::test]
async fn a_message_that_was_never_shown_stays_hidden() {
    let mut hidden = row(2, 1, Role::User, vec![words("0", "left behind")]);
    hidden.entry.parts[0].omitted = true;
    hidden.listed = false;
    let chat = sealed(vec![text(1, 1), hidden, text(3, 2)]).await;
    let page = chat.page().await;
    let listed: Vec<_> = page.iter().map(|message| message.listed).collect();
    assert_eq!(listed, [true, false, true]);
    assert!(!chat.row(2).await.closed.listed);
    assert!(page[1].facts.is_empty());
}

/// The mark of a call that the model provider ran itself stands on the call's part. An app reads
/// it beside the message.
#[tokio::test]
async fn a_call_that_the_provider_ran_says_so() {
    let searched = ToolPart::new("search", "web_search", json!({}), ToolStatus::Completed)
        .with_output("found")
        .with_output_bytes(5)
        .with_provider_executed(true);
    let parts = vec![
        Part::new("0", PartBody::Tool(searched)),
        tool("own", "done", 1),
    ];
    let mut message = row(1, 0, Role::Assistant, parts);
    message.results_inline = true;
    let chat = sealed(vec![message]).await;
    let times = &chat.read(1).await["tool_times"];
    assert_eq!(times[0]["provider_executed"], true);
    assert_eq!(times[1].get("provider_executed"), None);
    let shown = json!(display_row(&chat.row(1).await, None).unwrap());
    assert_eq!(shown["parts"][0]["provider_executed"], true);
}
