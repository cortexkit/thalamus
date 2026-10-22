use super::*;
use cortexkit_role_llm_runner::content_digest::{content_digest, sha256_hex};
use serde_json::json;
use thalamus_runner_core::media::{DESCRIPTOR_MESSAGE_MAX, PART_INLINE_MAX};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII=";

fn big(fill: char, bytes: usize) -> String {
    fill.to_string().repeat(bytes)
}

/// An assistant row holding one module tool result as OpenCode 1 stores it: the text in
/// `state.output`, the MCP `structuredContent` under `state.metadata.aft` (the key the
/// plugin uses for every module tool's structured result), and an image in
/// `state.attachments`.
fn aft_tool_row() -> Value {
    json!({
        "info": {"id": "msg_tool", "role": "assistant", "sessionID": "ses", "time": {"created": 1, "completed": 2}},
        "parts": [
            {"id": "prt_text", "type": "text", "text": "looking", "sessionID": "ses", "messageID": "msg_tool"},
            {"id": "prt_tool", "type": "tool", "callID": "call_1", "tool": "aft_outline", "sessionID": "ses", "messageID": "msg_tool",
             "state": {"status": "completed", "input": {"target": "src"}, "title": "outline",
                       "output": big('o', PART_INLINE_MAX + 10),
                       "metadata": {"aft": {"files": [big('a', PART_INLINE_MAX + 1), "small", big('b', PART_INLINE_MAX + 2)]}},
                       "attachments": [{"id": "prt_att", "type": "file", "mime": "image/png", "url": format!("data:image/png;base64,{PNG}")}],
                       "time": {"start": 1, "end": 2}}}
        ]
    })
}

#[test]
fn a_tool_results_output_and_each_large_metadata_string_are_described_separately_in_place() {
    let row = aft_tool_row();
    let (described, parts) = describe(&row, false).unwrap();
    let served = described.serve(0).unwrap();
    let tool = &served["parts"][1];
    // The pairing and identity of the call stay as stored.
    for key in ["id", "type", "callID", "tool", "sessionID", "messageID"] {
        assert_eq!(tool[key], row["parts"][1][key], "{key}");
    }
    assert_eq!(tool["state"]["status"], "completed");
    assert_eq!(
        tool["state"]["input"],
        json!({"target": "src"}),
        "small arguments stay inline"
    );
    let output = &tool["state"]["output"];
    assert_eq!(output["type"], "text_ref");
    assert!(output.get("part").is_none(), "a nested ref has no part key");
    assert_eq!(output["byte_size"], PART_INLINE_MAX + 10);
    let files = &tool["state"]["metadata"]["aft"]["files"];
    assert_eq!(files[0]["type"], "text_ref");
    assert_eq!(
        files[0]["sha256"],
        sha256_hex(big('a', PART_INLINE_MAX + 1).as_bytes())
    );
    assert_eq!(files[1], "small");
    assert_eq!(files[2]["type"], "text_ref");
    assert_eq!(files[2]["byte_size"], PART_INLINE_MAX + 2);
    let image = &tool["state"]["attachments"][0];
    let bytes = thalamus_runner_core::media::base64_bytes(PNG).unwrap();
    assert_eq!(
        *image,
        json!({"type":"media_ref","kind":"image","mime":"image/png","byte_size":bytes.len(),"sha256":sha256_hex(&bytes),"width":1,"height":1})
    );
    assert_eq!(
        served["parts"][0], row["parts"][0],
        "small text stays inline"
    );
    assert_eq!(served["info"], row["info"]);
    // Identities are over the inline row and keyed exactly as the read's tags are.
    assert_eq!(described.digest, content_digest(&row));
    assert_eq!(
        parts,
        vec![
            StoredPart {
                part: "0".into(),
                digest: content_digest(&row["parts"][0]),
                tag_kind: Some("assistant_text".into()),
            },
            StoredPart {
                part: "1".into(),
                digest: content_digest(&row["parts"][1]),
                tag_kind: Some("tool_result_text".into()),
            },
        ]
    );
}

/// A descriptor record describes the message as a read exposes it: the model's text is
/// cleaned of the tag notation it wrote when the run that wrote it rendered tags, and
/// left as stored otherwise. A part that cleans to nothing does not count.
#[test]
fn descriptors_describe_the_cleaned_model_text_of_a_tag_rendering_run() {
    let row = json!({
        "info": {"id": "msg_a", "role": "assistant", "time": {"created": 1, "completed": 2}},
        "parts": [
            {"id": "prt_a", "type": "text", "text": "§4§ mine"},
            {"id": "prt_b", "type": "text", "text": "§5§"}
        ]
    });
    let (described, parts) = describe(&row, true).unwrap();
    let served = described.serve(0).unwrap();
    assert_eq!(served["parts"][0]["text"], "mine");
    assert_eq!(parts[0].tag_kind.as_deref(), Some("assistant_text"));
    assert_eq!(
        parts[1].tag_kind, None,
        "a part cleaned to nothing does not count"
    );
    let (described, parts) = describe(&row, false).unwrap();
    assert_eq!(described.serve(0).unwrap()["parts"][0]["text"], "§4§ mine");
    assert_eq!(parts[1].tag_kind.as_deref(), Some("assistant_text"));
}

#[test]
fn byte_backed_file_parts_become_top_level_media_refs_and_url_files_stay_inline() {
    let row = json!({
        "info": {"id": "msg_user", "role": "user", "time": {"created": 1}},
        "parts": [
            {"id": "prt_img", "type": "file", "mime": "image/png", "filename": "a.png", "url": format!("data:image/png;base64,{PNG}")},
            {"id": "prt_pdf", "type": "file", "mime": "application/pdf", "url": "data:application/pdf;base64,AQID"},
            {"id": "prt_url", "type": "file", "mime": "image/png", "url": "https://example.org/x.png"}
        ]
    });
    let (described, parts) = describe(&row, false).unwrap();
    let served = described.serve(0).unwrap();
    assert_eq!(served["parts"][0]["type"], "media_ref");
    assert_eq!(served["parts"][0]["part"], "0");
    assert_eq!(served["parts"][1]["kind"], "pdf");
    assert_eq!(served["parts"][1]["byte_size"], 3);
    assert_eq!(served["parts"][1]["part"], "1");
    assert_eq!(served["parts"][2], row["parts"][2]);
    assert!(parts.iter().all(|p| p.tag_kind.is_none()));
}

#[test]
fn reasoning_text_is_described_and_its_provider_metadata_kept() {
    let signature = big('s', PART_INLINE_MAX + 5);
    let row = json!({
        "info": {"id": "msg_r", "role": "assistant", "time": {"created": 1}},
        "parts": [{"id": "prt_r", "type": "reasoning", "text": big('r', PART_INLINE_MAX + 1),
                   "metadata": {"anthropic": {"signature": signature, "redacted": big('e', PART_INLINE_MAX + 1)}}}]
    });
    let served = describe(&row, false).unwrap().0.serve(0).unwrap();
    let part = &served["parts"][0];
    assert_eq!(part["text"]["type"], "reasoning_ref");
    assert_eq!(part["metadata"], row["parts"][0]["metadata"]);
    assert_eq!(part["id"], "prt_r");
}

#[test]
fn large_tool_arguments_become_an_args_ref_named_for_the_tool() {
    let input = json!({"oversize": big('x', 4 * 1024 * 1024)});
    let row = json!({
        "info": {"id": "msg_a", "role": "assistant", "time": {"created": 1}},
        "parts": [{"id": "prt_t", "type": "tool", "callID": "call_9", "tool": "write",
                   "state": {"status": "error", "input": input, "error": "denied", "time": {"start": 1, "end": 2}}}]
    });
    let served = describe(&row, false).unwrap().0.serve(0).unwrap();
    let state = &served["parts"][0]["state"];
    assert_eq!(state["input"]["type"], "args_ref");
    assert_eq!(state["input"]["name"], "write");
    assert_eq!(
        state["input"]["sha256"],
        sha256_hex(&serde_json::to_vec(&input).unwrap())
    );
    assert_eq!(state["error"], "denied");
    assert_eq!(served["parts"][0]["callID"], "call_9");
}

#[test]
fn many_inline_sized_metadata_strings_fall_back_largest_first_within_the_budget() {
    let texts: Vec<Value> = (0..20)
        .map(|i| json!(format!("{i:02}{}", big('m', 250 * 1024 - 2))))
        .collect();
    let row = json!({
        "info": {"id": "msg_m", "role": "assistant", "time": {"created": 1}},
        "parts": [{"id": "prt_t", "type": "tool", "callID": "call_m", "tool": "aft",
                   "state": {"status": "completed", "input": {}, "output": "", "metadata": {"aft": texts}}}]
    });
    let described = describe(&row, false).unwrap().0;
    let served = described.serve(0).unwrap();
    let files = served["parts"][0]["state"]["metadata"]["aft"]
        .as_array()
        .unwrap();
    let refs: Vec<usize> = files
        .iter()
        .enumerate()
        .filter_map(|(i, f)| (f["type"] == "text_ref").then_some(i))
        .collect();
    // Equal sizes: the earliest are described until the message fits.
    assert_eq!(refs, (0..8).collect::<Vec<_>>());
    assert!(serde_json::to_vec(&served).unwrap().len() <= DESCRIPTOR_MESSAGE_MAX);
}
