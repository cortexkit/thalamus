use super::*;
use cortexkit_role_llm_runner::attachments as wire;

/// A Pi user message as its sender wrote it. For a prompt with images, Pi stores its text
/// followed by a blank line and one note per image it converted, resized or left out
/// ([`super::stored_as`]). Those notes tell the model how the image it sees maps to the
/// original; they aren't the person's words, so a read shows the message without them.
/// `sent` answers the text of the delivery that wrote the message, which tells where the
/// sender's words end: a sender's own last paragraph can look like a note, and only what
/// Pi added after the sent text is taken off. A message whose delivery can't be found is
/// shown as stored. `None` when the entry has nothing to take off.
pub(crate) fn without_image_notes(
    entry: &Value,
    sent: impl FnOnce() -> Option<String>,
) -> Option<Value> {
    if entry["type"] != "message" || entry["message"]["role"] != "user" {
        return None;
    }
    let blocks = entry["message"]["content"].as_array()?;
    if !blocks.iter().any(|block| block["type"] == "image") {
        return None;
    }
    let sent = sent()?;
    let mut out = entry.clone();
    for block in out["message"]["content"].as_array_mut()? {
        if block["type"] != "text" {
            continue;
        }
        let Some(text) = block["text"].as_str() else {
            continue;
        };
        if text != sent && super::stored_as(text, &sent) {
            block["text"] = json!(sent);
            return Some(out);
        }
    }
    None
}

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
    fn a_pi_read_leaves_out_the_image_notes_pi_added_to_a_photo_message() {
        let note = "[Image: original 3000x1035, displayed at 2000x690. Multiply coordinates by 1.50 to map to original image.]";
        let sent = "What's this about?\n\nSecond paragraph.";
        let entry = json!({"type":"message","id":"photo","message":{"role":"user","content":[
            {"type":"text","text":format!("{sent}\n\n{note}\n[Image omitted: too large]")},
            {"type":"image","mimeType":"image/jpeg","data":"YWJj"}
        ]}});
        let shown = without_image_notes(&entry, || Some(sent.into())).unwrap();
        assert_eq!(shown["message"]["content"][0]["text"], sent);
        assert_eq!(
            shown["message"]["content"][1],
            entry["message"]["content"][1]
        );
        // An image-only prompt keeps an empty text.
        let alone = json!({"type":"message","message":{"role":"user","content":[
            {"type":"text","text":format!("\n\n{note}")},
            {"type":"image","mimeType":"image/png","data":"YWJj"}
        ]}});
        assert_eq!(
            without_image_notes(&alone, || Some(String::new())).unwrap()["message"]["content"][0]
                ["text"],
            ""
        );
        // Text that only looks like a note stays when the message has no image, and a
        // last paragraph that isn't all notes stays too.
        let no_image = json!({"type":"message","message":{"role":"user","content":[
            {"type":"text","text":format!("Look:\n\n{note}")}
        ]}});
        assert!(without_image_notes(&no_image, || Some("Look:".into())).is_none());
        let mixed = json!({"type":"message","message":{"role":"user","content":[
            {"type":"text","text":format!("Look:\n\n{note}\nand this")},
            {"type":"image","mimeType":"image/png","data":"YWJj"}
        ]}});
        assert!(without_image_notes(&mixed, || Some("Look:".into())).is_none());
    }

    /// The sender's own last paragraph can look like one of Pi's notes. Only what Pi
    /// added after the text its delivery handed Pi is taken off; a message whose delivery
    /// isn't known is shown as stored.
    #[test]
    fn a_senders_paragraph_that_looks_like_an_image_note_is_kept() {
        let sent = "Here is the chart.\n\n[Image reference for the report]";
        let image = json!({"type":"image","mimeType":"image/png","data":"YWJj"});
        let unchanged = json!({"type":"message","message":{"role":"user","content":[
            {"type":"text","text":sent}, image
        ]}});
        assert!(without_image_notes(&unchanged, || Some(sent.into())).is_none());
        assert!(without_image_notes(&unchanged, || None).is_none());
        let note = "[Image: original 3000x1035, displayed at 2000x690. Multiply coordinates by 1.50 to map to original image.]";
        let resized = json!({"type":"message","message":{"role":"user","content":[
            {"type":"text","text":format!("{sent}\n\n{note}")}, image
        ]}});
        assert_eq!(
            without_image_notes(&resized, || Some(sent.into())).unwrap()["message"]["content"][0]
                ["text"],
            sent
        );
        assert!(without_image_notes(&resized, || None).is_none());
    }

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
