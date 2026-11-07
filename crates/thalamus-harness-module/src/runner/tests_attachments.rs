//! Upload admission and history authorization use the real store and runner route.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::content_digest::sha256_hex;

async fn admit(f: &Fixture, binding: &Binding) {
    f.call(binding, "session.send", send("hello", "first"))
        .await
        .unwrap();
}
async fn begin(f: &Fixture, binding: &Binding, bytes: &[u8], hash: &str) -> String {
    f.call(
        binding,
        "session.upload_begin",
        json!({"mime":"image/png","bytes":bytes.len(),"sha256":hash}),
    )
    .await
    .unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_owned()
}
async fn append(
    f: &Fixture,
    binding: &Binding,
    id: &str,
    offset: u64,
    bytes: &[u8],
) -> Result<Value, Refusal> {
    f.call(
        binding,
        "session.upload_append",
        json!({"upload_id":id,"offset":offset,"data":STANDARD.encode(bytes)}),
    )
    .await
}
async fn commit(f: &Fixture, binding: &Binding, id: &str) -> Result<Value, Refusal> {
    f.call(binding, "session.upload_commit", json!({"upload_id":id}))
        .await
}
async fn upload(f: &Fixture, bytes: &[u8]) -> String {
    let id = begin(f, &owner(), bytes, &sha256_hex(bytes)).await;
    append(f, &owner(), &id, 0, bytes).await.unwrap();
    commit(f, &owner(), &id).await.unwrap();
    id
}
/// A send whose delivery list (`delivery: ["steer", ...]`) puts `steer` first, sent
/// while a run is going, joins that run under a new delivery id. The host reads the send's files by that delivery, so its
/// uploads must be found under it, or a photo sent mid-turn is posted as an empty message.
#[tokio::test]
async fn an_ordered_send_that_joins_the_running_run_keeps_its_uploads() {
    let f = fixture();
    admit(&f, &owner()).await;
    let bytes = b"photo bytes";
    let id = upload(&f, bytes).await;
    let params = json!({"send_id":"photo", "prompt":"look at this", "delivery":["steer", "idle_start"],
        "content":[{"type":"upload","upload_id":id}]});
    f.call(&owner(), "session.send", params).await.unwrap();
    f.runner.observe(&owner().session_ref().unwrap()).await;
    let delivery: String = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT json_extract(record,'$.delivery_id') FROM harness_runner_send WHERE send_id LIKE '%\"photo\"%'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(delivery.ends_with(":join"), "{delivery}");
    assert_eq!(
        f.runner.delivery_uploads(&delivery).unwrap(),
        vec![("image/png".to_owned(), bytes.to_vec())]
    );
}

#[test]
fn uploads_interleaved_tool_media_renders_in_stored_order() {
    let message = json!({"info":{"role":"assistant"},"parts":[{"type":"tool","state":{"status":"completed","output":"before\nafter","attachments":[{"type":"file","mime":"image/png","url":"data:image/png;base64,YWJj"}],"metadata":{"media_order":[{"text":"before"},{"attachment":0},{"text":"after"}]}}}]});
    let rendered = super::super::attachments::inline(&message, "opencode").unwrap();
    assert_eq!(rendered["parts"][0]["state"]["output"],"before\n[media not shown: kind=image mime=image/png bytes=3 sha256=ba7816bf8f01 reason=not_requested]\nafter");
    assert!(rendered["parts"][0]["state"].get("attachments").is_none());
    assert!(message["parts"][0]["state"]["attachments"].is_array());
}

/// OpenCode 2 keeps a person's attached image as a `files` entry with base64 `data`, and
/// an image a tool answered with as a `file` block of the tool's `state.content` holding
/// a base64 `data:` URL. A default read serves each as the exact marker: the attached
/// file as a text item in its place, the tool result as the one text block a text-only
/// result is stored as, its texts and markers joined in order. The full digest is never
/// served, and the served row has exactly the stored row's members: a user row has no
/// `content` and an assistant row no `files`, and neither gains one.
#[test]
fn an_opencode2_default_read_serves_markers_for_attached_and_tool_result_media() {
    let members = |row: &Value| row.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    let bytes = b"abc";
    let data = STANDARD.encode(bytes);
    let marker = "[media not shown: kind=image mime=image/png bytes=3 sha256=ba7816bf8f01 reason=not_requested]";
    let user = json!({"id":"msg_u","type":"user","text":"Look.","time":{"created":1},
        "files":[{"data":data,"mime":"image/png","source":{"type":"inline"}}]});
    let rendered = super::super::attachments::inline(&user, crate::opencode2::HARNESS).unwrap();
    assert_eq!(rendered["files"], json!([{"type":"text","text":marker}]));
    assert_eq!(rendered["text"], "Look.");
    assert_eq!(members(&rendered), members(&user));
    let tool = json!({"id":"msg_a","type":"assistant","time":{"created":2},"content":[
        {"type":"text","text":"looking"},
        {"type":"tool","id":"call_1","name":"shot","state":{"status":"completed","input":{},"content":[
            {"type":"text","text":"before"},
            {"type":"file","mime":"image/png","uri":format!("data:image/png;base64,{data}")},
            {"type":"text","text":"after"}]}}]});
    let rendered = super::super::attachments::inline(&tool, crate::opencode2::HARNESS).unwrap();
    assert_eq!(
        rendered["content"][1]["state"]["content"],
        json!([{"type":"text","text":format!("before\n{marker}\nafter")}])
    );
    assert_eq!(rendered["content"][0], tool["content"][0]);
    assert_eq!(rendered["content"][1]["id"], "call_1");
    assert_eq!(members(&rendered), members(&tool));
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(bytes);
    assert!(!rendered.to_string().contains(&sha256));
    // A text-only result is served as stored.
    let plain = json!({"id":"msg_p","type":"assistant","time":{"created":3},"content":[
        {"type":"tool","id":"call_2","name":"read","state":{"status":"completed","input":{},
            "content":[{"type":"text","text":"body"}]}}]});
    assert!(super::super::attachments::inline(&plain, crate::opencode2::HARNESS).is_none());
}

/// An inline read of a message too large for one frame is served with markers when the
/// message holds media references (the media its stored description names); on OpenCode 2
/// that media sits in a user row's files and in tool result blocks.
#[test]
fn described_opencode2_media_is_found_for_a_marker_read() {
    let reference =
        json!({"type":"media_ref","sha256":"00","byte_size":3,"mime":"image/png","kind":"image"});
    let has = super::super::attachments::has_media_refs;
    assert!(has(
        &json!({"type":"user","files":[{"mime":"image/png","data":reference}]})
    ));
    assert!(has(
        &json!({"type":"assistant","content":[{"type":"tool","state":{"content":[
        {"type":"text","text":"t"},{"type":"file","mime":"image/png","uri":reference}]}}]})
    ));
    assert!(!has(
        &json!({"type":"assistant","content":[{"type":"tool","state":{"content":[
        {"type":"text","text":"t"}]}}]})
    ));
}

#[test]
fn uploads_a_data_url_range_decodes_only_its_bytes() {
    let bytes: Vec<u8> = (0..1000).map(|n| (n % 256) as u8).collect();
    let url = format!("data:image/png;base64,{}", STANDARD.encode(&bytes));
    for (start, end) in [
        (0, 0),
        (0, 1),
        (1, 2),
        (2, 7),
        (3, 6),
        (997, 1000),
        (0, 1000),
        (500, 1000),
    ] {
        assert_eq!(
            super::super::attachments::data_url_range(&url, start, end).unwrap(),
            bytes[start as usize..end as usize],
            "{start}..{end}"
        );
    }
}
