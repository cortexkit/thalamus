use serde_json::{json, to_value, Value};

use super::entry;
use crate::neutral::compact;

#[test]
fn shared_history_matches_the_full_and_compact_reads() {
    let records: Vec<Value> = serde_json::from_str(include_str!("fixtures/records.json")).unwrap();
    let projection: Value = serde_json::from_str(include_str!("fixtures/projection.json")).unwrap();
    let expected_compact: Value =
        serde_json::from_str(include_str!("fixtures/compact.json")).unwrap();
    let full: Vec<_> = records
        .iter()
        .map(|record| entry(record).unwrap())
        .collect();
    assert_eq!(to_value(&full).unwrap(), projection["entries"]);

    // The sample compact page starts after the view's cut, but reads the original parts.
    let through = projection["view"]["edits"]
        .as_array()
        .unwrap()
        .iter()
        .find(|edit| edit["op"] == "cut")
        .unwrap()["through"]
        .as_str()
        .unwrap();
    let cut = full.iter().position(|row| row.mid == through).unwrap();
    let compact_page: Vec<_> = full[cut + 1..].iter().map(compact).collect();
    assert_eq!(to_value(compact_page).unwrap(), expected_compact);
}

#[test]
fn shared_history_preserves_original_parts_and_never_uses_position_as_ordinal() {
    let mut record = json!({
        "position": 93,
        "entry": {
            "source_entry": 502,
            "source_mid": "msg:例",
            "at_ms": 91,
            "role": "assistant",
            "parts": [
                {"id":"first", "kind":"text", "host_written":true, "text":"雪 <keep>"},
                {"id":"second", "kind":"reasoning", "seal":"encrypted", "signature":{
                    "provider":"test", "model":"demo", "data":"c2VhbGVk"
                }},
                {"id":"third", "kind":"tool", "name":"check", "call_id":"reuse", "input":null,
                 "status":"error", "output_format":"text", "output":"失敗\n[cut note: 2 lines]",
                 "cut":{"lines_omitted":2,"bytes_omitted":25}, "result_entry":971,"result_index":7},
                {"id":"fourth", "kind":"tool", "name":"check", "call_id":"next", "input":{},
                 "status":"completed", "output_format":"text", "output":"ok", "output_bytes":8}
            ]
        },
        "tags": [
            {"part_id":"fourth", "number":10013}, {"part_id":"third", "number":10012},
            {"part_id":"first", "number":10011}
        ],
        "display": null
    });
    let full = to_value(entry(&record).unwrap()).unwrap();
    assert_eq!(full["ordinal"], 502);
    assert_eq!(full["mid"], "msg:例");
    assert_eq!(full["written_at"], 91);
    assert_eq!(full["host_parts"], json!([{"part":"first"}]));
    assert_eq!(full["parts"][0]["tag"], 10011);
    assert_eq!(full["parts"][0]["text"], "雪 <keep>");
    assert_eq!(full["parts"][1]["seal"], "encrypted");
    assert!(full["parts"][1].get("tag").is_none());
    assert_eq!(full["parts"][2]["tag"], 10012);
    assert_eq!(full["parts"][2]["call_id"], "reuse");
    assert_eq!(full["parts"][2]["status"], "error");
    assert_eq!(full["parts"][2]["output"], "失敗\n[cut note: 2 lines]");
    assert_eq!(full["parts"][2]["output_bytes"], 26);
    assert_eq!(full["parts"][3]["tag"], 10013);
    assert_eq!(full["parts"][3]["output_bytes"], 8);

    assert!(!full.to_string().contains("c2VhbGVk"));
    record["entry"]["parts"][1]["signature"]["data"] = json!("bmV3LXN0YXRl");
    record["position"] = json!(31);
    assert_eq!(to_value(entry(&record).unwrap()).unwrap(), full);
}

#[test]
fn shared_history_keeps_the_stored_file_descriptor() {
    let record = json!({
        "position": 1,
        "entry": {"source_entry":80,"source_mid":"image","at_ms":5,"role":"user","parts":[{
            "id":"file:7", "kind":"file", "media_ref":"fixture.png", "mime":"image/png",
            "bytes":2051, "sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "name":"café.png", "width":202, "height":101
        }]},
        "tags": [{"part_id":"file:7","number":881}],
        "display": null
    });
    let full = to_value(entry(&record).unwrap()).unwrap();
    let media = &full["parts"][0];
    assert_eq!(media["id"], "file:7");
    assert_eq!(media["tag"], 881);
    assert_eq!(media["mime"], "image/png");
    assert_eq!(media["transport"], "inline");
    assert_eq!(media["name"], "café.png");
    assert_eq!(media["size"], 2051);
    assert_eq!(media["width"], 202);
    assert_eq!(media["height"], 101);
}

#[test]
fn shared_history_refuses_unrepresentable_rows() {
    let records: Vec<Value> = serde_json::from_str(include_str!("fixtures/records.json")).unwrap();
    let mut record = records[0].clone();
    record["entry"].as_object_mut().unwrap().remove("at_ms");
    let timestamp_error = "shared entry timestamp is missing or not representable";
    assert_eq!(entry(&record).unwrap_err(), timestamp_error);
    record["entry"]["at_ms"] = json!(-1);
    assert_eq!(entry(&record).unwrap_err(), timestamp_error);

    let mut record = records[2].clone();
    record["entry"]["parts"][1]["output_format"] = json!("json");
    assert_eq!(
        entry(&record).unwrap_err(),
        "unsupported shared tool output format"
    );
    record["entry"]["parts"][1]["output_format"] = json!("text");
    record["entry"]["parts"][1]["output_parts"] = json!([{"kind":"text","text":"not scalar"}]);
    assert_eq!(
        entry(&record).unwrap_err(),
        "unsupported field in shared history"
    );

    let mut record = records[0].clone();
    record["entry"]["parts"][0]["kind"] = json!("unknown");
    assert_eq!(entry(&record).unwrap_err(), "unsupported shared part kind");
}
