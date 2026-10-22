use super::*;
use serde_json::json;

fn vectors() -> Value {
    serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("read-descriptors.json")
            .expect("the published descriptor vectors"),
    )
    .unwrap()
}

/// Text blocks `{type, text}`, each a top-level text payload replaced whole.
fn text_blocks(texts: &[String]) -> (Value, Vec<Payload>) {
    let inline = json!({"content": texts.iter().map(|t| json!({"type":"text","text":t})).collect::<Vec<_>>()});
    let payloads = texts
        .iter()
        .enumerate()
        .map(|(i, t)| text(format!("/content/{i}"), Some(i.to_string()), t))
        .collect();
    (inline, payloads)
}

fn parts(inline: &Value) -> Vec<(String, &Value)> {
    inline["content"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, p)| (i.to_string(), p))
        .collect()
}

fn described_indexes(value: &Value) -> Vec<usize> {
    value["content"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .filter_map(|(i, p)| (p["type"] == "text_ref").then_some(i))
        .collect()
}

#[test]
fn intake_then_read_equals_one_describe_call_on_the_published_fallback_vectors() {
    let file = vectors();
    let equal = vec!["x".repeat(250 * 1024); 20];
    let sizes: Vec<usize> = file["mixed_fallback"]["byte_sizes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n.as_u64().unwrap() as usize)
        .collect();
    let prefix = file["mixed_fallback"]["prefix"].as_str().unwrap();
    let mixed: Vec<String> = sizes
        .iter()
        .enumerate()
        .map(|(i, size)| {
            let head = format!("{prefix}{i:02}:");
            format!("{head}{}", "x".repeat(size - head.len()))
        })
        .collect();
    for (texts, expected) in [
        (equal, &file["fallback"]["described_parts"]),
        (mixed, &file["mixed_fallback"]["described_parts"]),
    ] {
        let (inline, payloads) = text_blocks(&texts);
        let whole = descriptors::describe(&inline, &payloads, DESCRIPTOR_MESSAGE_MAX).unwrap();
        let stored = Described::intake(&inline, &parts(&inline), payloads).unwrap();
        assert!(
            !stored.optional.is_empty(),
            "a message over the budget keeps its fallback references"
        );
        let served = stored.serve(0).unwrap();
        assert_eq!(served, whole, "the intake/read split changed the answer");
        assert_eq!(json!(described_indexes(&served)), *expected);
        // Repeated reads answer the same bytes.
        assert_eq!(stored.serve(0).unwrap(), served);
    }
}

#[test]
fn digests_cover_the_full_inline_message_and_parts_never_the_references() {
    let image =
        json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"AQID"}});
    let inline = json!({"role":"user","content":[image, {"type":"text","text":"hi"}]});
    let payloads = vec![media(
        "/content/0".into(),
        Some("0".into()),
        "image/png",
        &[1, 2, 3],
    )];
    let stored = Described::intake(&inline, &parts(&inline), payloads).unwrap();
    assert_eq!(stored.base["content"][0]["type"], "media_ref");
    assert_eq!(stored.digest, content_digest(&inline));
    assert_ne!(stored.digest, content_digest(&stored.base));
    assert_eq!(
        stored.part_digests,
        vec![
            PartDigest::new("0", &inline["content"][0]),
            PartDigest::new("1", &inline["content"][1]),
        ]
    );
    // Required media is replaced at intake, so a read only sees the reference.
    assert_eq!(stored.serve(0).unwrap(), stored.base);
}

#[test]
fn a_message_well_under_the_budget_stores_no_fallback_references() {
    let (inline, payloads) = text_blocks(&["short".into(), "x".repeat(300_000)]);
    let stored = Described::intake(&inline, &parts(&inline), payloads).unwrap();
    assert!(stored.optional.is_empty());
    assert_eq!(stored.base["content"][0]["type"], "text");
    assert_eq!(stored.base["content"][1]["type"], "text_ref");
}

#[test]
fn over_budget_structure_is_refused_and_a_large_envelope_shrinks_the_budget() {
    let inline = json!({"metadata": "x".repeat(DESCRIPTOR_MESSAGE_MAX)});
    let stored = Described::intake(&inline, &[], vec![]).unwrap();
    assert!(stored.serve(0).is_err());
    let small = json!({"content":"x".repeat(1000)});
    let stored = Described::intake(&small, &[], vec![]).unwrap();
    assert!(stored.serve(0).is_ok());
    assert!(stored.serve(DESCRIPTOR_MESSAGE_MAX).is_err());
}

#[test]
fn one_part_is_served_with_only_its_own_fallback_payloads() {
    let texts = vec!["y".repeat(250 * 1024); 20];
    let (mut inline, mut payloads) = text_blocks(&texts);
    inline["content"][3] =
        json!({"type":"tool_result","tool_use_id":"c1","content":"z".repeat(300_000)});
    payloads[3] = text("/content/3/content".into(), None, &"z".repeat(300_000));
    let stored = Described::intake(&inline, &parts(&inline), payloads).unwrap();
    let part = stored.serve_part("/content/3", 0).unwrap();
    assert_eq!(part["tool_use_id"], "c1");
    assert_eq!(part["content"]["type"], "text_ref");
    let text_part = stored.serve_part("/content/0", 0).unwrap();
    assert_eq!(
        text_part,
        json!({"type":"text","text":"y".repeat(250 * 1024)})
    );
}

#[test]
fn data_urls_decode_to_bytes_and_png_gif_headers_give_dimensions() {
    let png = base64_bytes("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII=").unwrap();
    assert_eq!(image_dimensions(&png), Some((1, 1)));
    assert_eq!(image_dimensions(b"GIF89a\x02\x00\x03\x00"), Some((2, 3)));
    assert_eq!(image_dimensions(b"not an image"), None);
    let (mime, bytes) = data_url("data:image/png;base64,AQID").unwrap();
    assert_eq!((mime, bytes), ("image/png", vec![1, 2, 3]));
    assert!(data_url("https://example.org/x.png").is_none());
    assert!(data_url("data:text/plain,hello").is_none());
    assert_eq!(media_kind("image/png"), "image");
    assert_eq!(media_kind("application/pdf"), "pdf");
    assert_eq!(media_kind("audio/wav"), "audio");
    assert_eq!(media_kind("application/octet-stream"), "file");
}

#[test]
fn structural_members_are_never_text_payloads() {
    let value = json!({"id":"p1","callID":"c1","type":"tool","tool":"read","state":{"status":"completed","output":"out","metadata":{"a":["one","two"],"title/x":"t"}}});
    let mut out = Vec::new();
    strings(&value, "/parts/0", &|key| key == "skipped", &mut out);
    let pointers: Vec<_> = out.iter().map(|p| p.pointer.as_str()).collect();
    assert_eq!(
        pointers,
        [
            "/parts/0/state/metadata/a/0",
            "/parts/0/state/metadata/a/1",
            "/parts/0/state/metadata/title~1x",
            "/parts/0/state/output",
        ]
    );
}
