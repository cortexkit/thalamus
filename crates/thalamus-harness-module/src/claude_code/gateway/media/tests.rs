use super::*;

// A PNG header of a known size, as base64: only what the side check reads.
fn png(width: u32, height: u32) -> String {
    let mut bytes = vec![0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
    bytes.extend(13u32.to_be_bytes());
    bytes.extend(b"IHDR");
    bytes.extend(width.to_be_bytes());
    bytes.extend(height.to_be_bytes());
    bytes.extend([8, 6, 0, 0, 0, 0, 0, 0, 0]);
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes)
}

fn image(data: &str) -> Value {
    json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": data}})
}

// A person's message with two images, a reply calling a tool, and a message holding the
// tool's result: text and a screenshot.
fn body() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "model": "claude",
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "look"}, image(&png(100, 100)), image(&png(5000, 200))]},
            {"role": "assistant", "content": [{"type": "text", "text": "taking one"}, {"type": "tool_use", "id": "toolu_1", "name": "shot", "input": {}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_1", "content": [{"type": "text", "text": "here"}, image(&png(300, 300))]}]},
        ],
    }))
    .unwrap()
}

fn limits(value: Value) -> Limits {
    Limits::from_value(&value).unwrap()
}

const MIDS: [Option<&str>; 3] = [Some("u1"), Some("a1"), Some("r1")];
fn mids() -> Vec<Option<String>> {
    MIDS.iter().map(|mid| mid.map(str::to_owned)).collect()
}

#[test]
fn a_request_s_media_are_counted_and_named_as_the_runner_resolves_them() {
    let limits = limits(
        json!({"count": {"max": 600}, "long_edge_above": [{"above": 2, "px": 2000}], "request_bytes": 100}),
    );
    let body = body();
    let found = find(&body, &limits).unwrap();
    assert_eq!((found.images, found.documents, found.edge), (3, 0, 5000));
    assert!(!found.item_over());
    // Three items is more than two, so the 2,000-pixel side applies and the 5,000 breaks
    // it; the body is larger than 100 bytes.
    assert_eq!(
        found.over(&limits, body.len() as u64),
        vec![
            json!({"limit": "long_edge_above", "value": 2000, "actual": 5000}),
            json!({"limit": "request_bytes", "value": 100, "actual": body.len()}),
        ]
    );
    let names: Vec<_> = found
        .inventory(&mids())
        .into_iter()
        .map(|item| (item["mid"].clone(), item["part"].clone()))
        .collect();
    assert_eq!(
        names,
        vec![
            (json!("u1"), json!("media:0")),
            (json!("u1"), json!("media:1")),
            // A result's item belongs to the message holding its call.
            (json!("a1"), json!("call:toolu_1/1")),
        ]
    );
    // An item whose entry can't be told is left out.
    assert_eq!(
        found.inventory(&[None, Some("a1".to_owned()), None]).len(),
        1
    );
}

#[test]
fn each_limit_is_checked_only_where_it_is_known() {
    let body = body();
    let none = limits(json!({}));
    let found = find(&body, &none).unwrap();
    assert!(found.over(&none, body.len() as u64).is_empty());
    assert_eq!(found.edge, 0, "no limit needed an image's sides");
    let count = limits(json!({"count": {"max": 2, "kinds": ["document"]}}));
    assert!(find(&body, &count).unwrap().over(&count, 0).is_empty());
    let both = limits(json!({"count": {"max": 2}}));
    assert_eq!(
        find(&body, &both).unwrap().over(&both, 0),
        vec![json!({"limit": "count", "value": 2, "actual": 3})]
    );
}

#[test]
fn an_image_over_a_limit_of_its_own_is_marked() {
    let body = body();
    assert!(find(&body, &limits(json!({"image_long_edge_px": 4000})))
        .unwrap()
        .item_over());
    assert!(!find(&body, &limits(json!({"image_long_edge_px": 8000})))
        .unwrap()
        .item_over());
    assert!(find(&body, &limits(json!({"image_formats": ["jpeg"]})))
        .unwrap()
        .item_over());
    assert!(
        !find(&body, &limits(json!({"image_formats": ["png", "jpeg"]})))
            .unwrap()
            .item_over()
    );
    assert!(find(&body, &limits(json!({"image_bytes": 10})))
        .unwrap()
        .item_over());
}

#[test]
fn the_runner_s_rows_go_out_as_notes_and_every_other_byte_is_kept() {
    let body = body();
    let found = find(&body, &limits(json!({}))).unwrap();
    let noted = found
        .with_notes(
            &body,
            &mids(),
            &[
                json!({"mid": "u1", "part": "media:0", "note": "[an \"earlier\" image]"}),
                json!({"mid": "a1", "part": "call:toolu_1/1", "note": "[a screenshot]"}),
            ],
        )
        .unwrap();
    let value: Value = serde_json::from_slice(&noted).unwrap();
    assert_eq!(
        value["messages"][0]["content"][1],
        json!({"type": "text", "text": "[an \"earlier\" image]"})
    );
    assert_eq!(
        value["messages"][2]["content"][0]["content"][1],
        json!({"type": "text", "text": "[a screenshot]"})
    );
    let before: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        value["messages"][0]["content"][2],
        before["messages"][0]["content"][2]
    );
    assert_eq!(value["messages"][1], before["messages"][1]);
    // Only the named blocks' bytes changed.
    let text = String::from_utf8(noted).unwrap();
    assert!(text.starts_with(r#"{"messages":[{"content":[{"text":"look","type":"text"},{"type":"text","text":"[an \"earlier\" image]"}"#), "{text}");
    let missing = found.with_notes(
        &body,
        &mids(),
        &[json!({"mid": "u1", "part": "media:7", "note": "x"})],
    );
    assert!(missing.unwrap_err().contains("doesn't hold"));
}
