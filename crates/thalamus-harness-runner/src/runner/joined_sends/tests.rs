use super::*;
use serde_json::json;
use thalamus_harness::ledger::delivery_text_sha256;

fn sent(id: &str, text: &str) -> SendFacts {
    SendFacts {
        wrote_message: true,
        sender: Some("occipital".into()),
        send_id: Some(id.into()),
        client_message_id: Some(format!("app-{id}")),
        text_sha256: Some(delivery_text_sha256(text)),
        ..SendFacts::default()
    }
}

/// Each found send with its words, as a reader cuts them out of the stored part.
fn words(message: &Value, sends: &[SendFacts]) -> Vec<(String, String)> {
    of_joined_text(message, sends)
        .iter()
        .map(|item| {
            let part = &message["content"][item.part as usize]["text"];
            let text = message["content"].as_str().or(part.as_str()).unwrap();
            let words = &text[item.start as usize..item.end as usize];
            (item.send_id.clone().unwrap(), words.to_owned())
        })
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let own = |(id, text): &(&str, &str)| (id.to_string(), text.to_string());
    expected.iter().map(own).collect()
}

#[test]
fn each_send_of_a_joined_text_is_found_by_its_digest() {
    let first = "Straße\nzwei Zeilen";
    let message = json!({"role": "user", "content": format!("{first}\nand this")});
    // The order of the records says nothing; the text's own order counts.
    let sends = [sent("b", "and this"), sent("a", first)];
    assert_eq!(
        words(&message, &sends),
        pairs(&[("a", first), ("b", "and this")])
    );
    let item = &of_joined_text(&message, &sends)[1];
    assert_eq!((item.start, item.end), (20, 28), "bytes, not characters");
    assert_eq!(
        serde_json::to_value(item).unwrap(),
        json!({"part": 0, "start": 20, "end": 28, "sender": "occipital", "send_id": "b",
            "client_message_id": "app-b"})
    );
}

#[test]
fn a_send_that_begins_like_another_one_is_told_apart() {
    let message = json!({"role": "user", "content": "yes\nand more\nyes"});
    let sends = [sent("short", "yes"), sent("long", "yes\nand more")];
    assert_eq!(
        words(&message, &sends),
        pairs(&[("long", "yes\nand more"), ("short", "yes")])
    );
    // Two equal messages are two sends.
    let message = json!({"role": "user", "content": "yes\nyes"});
    let sends = [sent("one", "yes"), sent("two", "yes")];
    assert_eq!(
        words(&message, &sends),
        pairs(&[("one", "yes"), ("two", "yes")])
    );
}

#[test]
fn sends_beside_a_picture_are_found_in_their_own_parts() {
    let message = json!({"role": "user", "content": [
        {"type": "image", "source": {}},
        {"type": "text", "text": "look"},
        {"type": "text", "text": "and this\nlast"}]});
    let sends = [sent("a", "look"), sent("b", "and this"), sent("c", "last")];
    assert_eq!(
        words(&message, &sends),
        pairs(&[("a", "look"), ("b", "and this"), ("c", "last")])
    );
    let parts: Vec<u32> = of_joined_text(&message, &sends)
        .iter()
        .map(|item| item.part)
        .collect();
    assert_eq!(parts, [1, 2, 2]);
}

/// Claude Code ends a text with a line feed when another one follows it, and says between them
/// that the person stopped the first message's turn.
#[test]
fn unanswered_sends_are_found_in_the_message_they_were_joined_into() {
    let block = |text: &str| json!({"type": "text", "text": text});
    let sends = [sent("a", "first\nmessage"), sent("b", "ends in a line\n")];
    for between in [
        vec![],
        vec!["[Request interrupted by user]\n"],
        vec!["[Request interrupted by user for tool use]\n"],
    ] {
        let mut blocks = vec![block("first\nmessage\n")];
        blocks.extend(between.iter().map(|text| block(text)));
        blocks.push(block("ends in a line\n"));
        let message = json!({"role": "user", "content": blocks});
        assert_eq!(
            words(&message, &sends),
            pairs(&[("a", "first\nmessage"), ("b", "ends in a line\n")]),
            "{message}"
        );
    }
}

#[test]
fn a_removed_send_is_found_beside_words_that_are_not_its_own() {
    let digests = |texts: &[&str]| {
        texts
            .iter()
            .map(|text| delivery_text_sha256(text))
            .collect()
    };
    let blocks = |texts: &[&str]| {
        let block = |text: &&str| json!({"type": "text", "text": text});
        json!({"role": "user", "content": texts.iter().map(block).collect::<Vec<_>>()})
    };
    let joined = blocks(&["one\ntwo\n", "new words"]);
    assert_eq!(
        beside_others(&joined, digests(&["other", "one", "two"])),
        [1, 2]
    );
    // Part of a text is no message.
    assert_eq!(beside_others(&joined, digests(&["one"])), [0; 0]);
    // A text alone is a message of its own: the same words typed again.
    assert_eq!(beside_others(&blocks(&["one"]), digests(&["one"])), [0; 0]);
    // The word of a stop beside it makes it a message that was written anew.
    for stopped in [
        "[Request interrupted by user]",
        "[Request interrupted by user]\n",
    ] {
        let alone = blocks(&["one\n", stopped]);
        assert_eq!(beside_others(&alone, digests(&["two", "one"])), [1]);
    }
}

#[test]
fn a_text_that_the_sends_do_not_make_up_names_none_of_them() {
    let message = json!({"role": "user", "content": "one\ntwo"});
    let one = sent("one", "one");
    for sends in [
        vec![one.clone()],
        vec![one.clone(), sent("other", "three")],
        vec![one.clone(), sent("two", "two"), sent("three", "three")],
        vec![
            one.clone(),
            SendFacts {
                sender: None,
                ..sent("two", "two")
            },
        ],
    ] {
        assert_eq!(of_joined_text(&message, &sends), [], "{sends:?}");
    }
    let more = json!({"role": "user", "content": "one\ntwo\nhost words"});
    assert_eq!(of_joined_text(&more, &[one, sent("two", "two")]), []);
}

/// Readers see one message, so it names every module that changed any of its sends, once.
#[test]
fn a_joined_message_names_who_changed_any_of_its_sends() {
    let changed = |id: &str, modules: &[&str]| SendFacts {
        changed_by: modules.iter().map(|module| (*module).to_owned()).collect(),
        ..sent(id, id)
    };
    let sends = vec![
        changed("a", &[]),
        changed("b", &["hide"]),
        changed("c", &["shout", "hide"]),
        SendFacts {
            delivered_as: Some("tool_result".into()),
            ..changed("ride", &["other"])
        },
    ];
    let of_message = SendFacts::of_message(sends).unwrap();
    assert_eq!(of_message.send_id.as_deref(), Some("a"));
    assert_eq!(of_message.changed_by, ["hide", "shout"]);
}
