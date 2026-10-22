//! The anthropic-messages payload adapter against the published descriptor vectors.
use super::*;
use cortexkit_role_llm_runner::content_digest::content_digest;
use cortexkit_role_llm_runner::read::descriptors::{self, DESCRIPTOR_MESSAGE_MAX};
use cortexkit_role_llm_runner::read::ReadMessage;

fn vectors() -> Value {
    serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("read-descriptors.json")
            .expect("the published descriptor vectors"),
    )
    .unwrap()
}

/// A vector case's inline message with its `expand` rows applied.
fn inline(case: &Value) -> Value {
    let mut inline = case["inline"].clone();
    for expand in case["expand"].as_array().unwrap() {
        let text = format!(
            "{}{}{}",
            expand["before"].as_str().unwrap(),
            expand["unit"]
                .as_str()
                .unwrap()
                .repeat(expand["count"].as_u64().unwrap() as usize),
            expand["after"].as_str().unwrap()
        );
        *inline
            .pointer_mut(expand["pointer"].as_str().unwrap())
            .unwrap() = json!(text);
    }
    inline
}

#[test]
fn every_published_anthropic_case_is_described_exactly_with_its_published_digests() {
    let file = vectors();
    for case in file["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        assert_eq!(case["profile"], "anthropic-messages", "{name}");
        let inline = inline(case);
        let found = payloads(&inline);
        // The adapter finds the published payloads (and possibly more, smaller ones the
        // fallback never needs for these messages).
        for expected in case["payloads"].as_array().unwrap() {
            let pointer = expected["pointer"].as_str().unwrap();
            let payload = found
                .iter()
                .find(|p| p.pointer == pointer)
                .unwrap_or_else(|| panic!("{name}: no payload at {pointer}"));
            assert_eq!(
                serde_json::to_value(&payload.reference).unwrap(),
                expected["reference"],
                "{name}"
            );
            assert_eq!(payload.required, expected["required"], "{name}");
        }
        let stored = describe(&inline).unwrap();
        let served = stored.serve(0).unwrap();
        assert_eq!(served, case["expected"], "{name}");
        assert_eq!(stored.digest, case["digest"], "{name}");
        let digests: Vec<&str> = stored
            .part_digests
            .iter()
            .map(|p| p.digest.as_str())
            .collect();
        assert_eq!(json!(digests), case["part_digests"], "{name}");
        let mut read = ReadMessage::new(0, "m0", served);
        read.digest = Some(stored.digest.clone());
        read.part_digests = Some(stored.part_digests.clone());
        let keys: Vec<String> = parts(&inline).into_iter().map(|(key, _)| key).collect();
        let decoded: ReadMessage =
            serde_json::from_value(serde_json::to_value(&read).unwrap()).expect(name);
        decoded.check_descriptors(&keys).expect(name);
    }
}

#[test]
fn published_fallback_vectors_select_the_same_text_blocks_through_the_adapter() {
    let file = vectors();
    let equal = vec!["x".repeat(250 * 1024); 20];
    let mixed: Vec<String> = file["mixed_fallback"]["byte_sizes"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, size)| {
            let head = format!(
                "{}{i:02}:",
                file["mixed_fallback"]["prefix"].as_str().unwrap()
            );
            format!(
                "{head}{}",
                "x".repeat(size.as_u64().unwrap() as usize - head.len())
            )
        })
        .collect();
    for (texts, expected) in [
        (equal, &file["fallback"]["described_parts"]),
        (mixed, &file["mixed_fallback"]["described_parts"]),
    ] {
        let inline = json!({"role":"user","content": texts.iter().map(|t| json!({"type":"text","text":t})).collect::<Vec<_>>()});
        let served = describe(&inline).unwrap().serve(0).unwrap();
        let selected: Vec<usize> = served["content"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .filter_map(|(i, block)| (block["type"] == "text_ref").then_some(i))
            .collect();
        assert_eq!(json!(selected), *expected);
        assert_eq!(
            served,
            descriptors::describe(&inline, &payloads(&inline), DESCRIPTOR_MESSAGE_MAX).unwrap(),
            "storing the record must not change the helper's answer"
        );
    }
}

#[test]
fn string_content_is_the_one_top_level_part() {
    let inline = json!({"role":"user","content":"x".repeat(300_000)});
    let stored = describe(&inline).unwrap();
    let served = stored.serve(0).unwrap();
    assert_eq!(served["content"]["type"], "text_ref");
    assert_eq!(served["content"]["part"], "0");
    assert_eq!(stored.part_digests.len(), 1);
    assert_eq!(stored.part_digests[0].part, "0");
    assert_eq!(
        stored.part_digests[0].digest,
        content_digest(&inline["content"])
    );
    assert_eq!(part_pointer(&inline, 0), "/content");
}
