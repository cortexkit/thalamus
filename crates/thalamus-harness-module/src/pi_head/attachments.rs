use super::*;
use cortexkit_role_llm_runner::attachments as wire;

/// Keep Pi's journal shape on ordinary reads, but show a marker instead of silently
/// sending an image's base64 to a text reader. Descriptors and media reads use the
/// journal's indexed payload; the model still receives Pi's original image block.
pub(super) fn inline(entry: &Value) -> Option<Value> {
    let message = if entry["type"] == "custom_message" {
        entry
    } else {
        &entry["message"]
    };
    let blocks = message["content"].as_array()?;
    let mut changed = false;
    let rendered: Vec<Value> = blocks
        .iter()
        .map(|block| {
            if block["type"] != "image" {
                return block.clone();
            }
            let Some(bytes) = block["data"]
                .as_str()
                .and_then(|data| STANDARD.decode(data).ok())
            else {
                return block.clone();
            };
            changed = true;
            let mime = block["mimeType"]
                .as_str()
                .unwrap_or("application/octet-stream");
            json!({"type":"text", "text":wire::marker("image", mime, bytes.len() as u64,
            &cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes), "not_requested")})
        })
        .collect();
    if !changed {
        return None;
    }
    let rendered = if message["role"] == "toolResult" {
        let texts: Vec<String> = rendered
            .iter()
            .filter_map(|block| block["text"].as_str().map(str::to_owned))
            .collect();
        json!([{"type":"text","text":wire::join_tool_result(&texts)}])
    } else {
        json!(rendered)
    };
    let mut out = entry.clone();
    if entry["type"] == "custom_message" {
        out["content"] = rendered;
    } else {
        out["message"]["content"] = rendered;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pi_read_replaces_user_and_tool_images_with_markers_in_order() {
        let marker = "[media not shown: kind=image mime=image/png bytes=3 sha256=ba7816bf8f01 reason=not_requested]";
        for role in ["user", "toolResult"] {
            let entry = json!({"type":"message","id":"image-entry","message":{"role":role,"content":[
                {"type":"text","text":"before"},
                {"type":"image","mimeType":"image/png","data":"YWJj"},
                {"type":"text","text":"after"}
            ]}});
            let rendered = inline(&entry).unwrap();
            let expected = if role == "user" {
                json!([
                    {"type":"text","text":"before"},{"type":"text","text":marker},{"type":"text","text":"after"}
                ])
            } else {
                json!([{"type":"text","text":format!("before\n{marker}\nafter")}])
            };
            assert_eq!(rendered["message"]["content"], expected);
            assert_eq!(entry["message"]["content"][1]["data"], "YWJj");
        }
    }
}
