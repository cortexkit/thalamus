//! Where an OpenCode 1 message keeps its payloads, for `media: "descriptors"` reads.
//!
//! An entry is the host's own message row, `{info, parts}`, and its top-level parts are
//! the `parts` array, keyed by position (`"0"`, `"1"`, …) exactly as the read entry's
//! tags name them. The descriptors computed here are stored with the entry when it is
//! stored ([`super::store::Tx::append_entries`]); a read computes and stores them only
//! for an entry that has none (one stored before records existed, or whose record could
//! not be computed then).
//!
//! Payload locations, in message order:
//!
//! - a `file` part whose `url` is a `data:…;base64,…` URL is byte-backed media: the `url`
//!   value becomes a `media_ref` in place, with no part key of its own (it is nested in
//!   the part, which stays the unit for tags and digests). The part keeps its `id`,
//!   `sessionID`, `messageID`, `type`, `mime`, `filename` and every other member. Any
//!   other URL stays inline.
//! - a `tool` part's `state.input` is the call's arguments (`args_ref`, with the tool's
//!   name); each `state.attachments` entry with a data URL is media the same way as a
//!   `file` part: its `url` becomes a `media_ref` and the attachment keeps its `id` and
//!   every other member. The part's `callID`, `tool`, status and every other identity
//!   stay as they are.
//! - a `reasoning` part's `text` is reasoning data (`reasoning_ref`); its `metadata`,
//!   where OpenCode keeps provider signatures and encrypted content, is kept verbatim.
//! - every other string in the message is text and may become a nested `text_ref`: a
//!   text part's `text`, a tool's `state.output`, `state.error`, and every string under
//!   `state.metadata`, at any depth. That is how one OpenCode tool result carries several
//!   payloads: OpenCode stores a tool's text as the single `state.output` string, and our
//!   plugin stores a module tool's structured result (its MCP `structuredContent`) under
//!   `state.metadata.aft`, so each large string there is described separately. Member
//!   names that identify or pair a value ([`media::STRUCTURAL`]) are never described.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thalamus_runner_core::media::{self, Described, Payload};

/// One top-level part as a descriptors read needs it without the inline part: its key,
/// its content digest and, when it counts for a tag number, its kind in the tag
/// contract's terms (`assistant_text`, `tool_result_text`, ...).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredPart {
    pub part: String,
    pub digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag_kind: Option<String>,
}

/// Every payload location of `message`, in message order.
pub(crate) fn payloads(message: &Value) -> Vec<Payload> {
    let mut out = Vec::new();
    let Some(object) = message.as_object() else {
        return out;
    };
    for (key, value) in object {
        if key != "parts" {
            media::strings(value, &media::pointer("", key), &|_| false, &mut out);
        }
    }
    for (index, part) in message["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        part_payloads(part, index, &mut out);
    }
    out
}

fn part_payloads(part: &Value, index: usize, out: &mut Vec<Payload>) {
    let at = format!("/parts/{index}");
    let none = |_: &str| false;
    match part["type"].as_str() {
        Some("file") => {
            file_url(part, &at, out);
            media::strings(part, &at, &none, out);
        }
        Some("reasoning") => {
            media::strings(part, &at, &|key| key == "text" || key == "metadata", out);
            if let Some(text) = part["text"].as_str() {
                out.push(media::reasoning(format!("{at}/text"), text));
            }
        }
        Some("tool") => {
            media::strings(part, &at, &|key| key == "state", out);
            let state = &part["state"];
            let state_at = format!("{at}/state");
            if let Some(input) = state.get("input") {
                out.push(media::arguments(
                    format!("{state_at}/input"),
                    part["tool"].as_str().unwrap_or_default(),
                    input,
                ));
            }
            for (j, attachment) in state["attachments"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                let attachment_at = format!("{state_at}/attachments/{j}");
                file_url(attachment, &attachment_at, out);
                media::strings(attachment, &attachment_at, &none, out);
            }
            media::strings(
                state,
                &state_at,
                &|key| key == "input" || key == "attachments",
                out,
            );
        }
        _ => media::strings(part, &at, &none, out),
    }
}

/// The media payload of an OpenCode file object (a `file` part or a tool attachment) at
/// `at`, when its `url` is a base64 data URL. Only the `url` value is the payload: the
/// reference goes in its place and the object keeps its `id`, `sessionID`, `messageID`,
/// `type`, `mime`, `filename` and anything else beside it, as the contract requires of
/// a reference (it replaces only payload bytes, so ids and pairing survive). Because the
/// reference sits inside the part rather than replacing it, it is a nested reference and
/// has no part key of its own. Any other URL is not byte-backed and stays inline; `url`
/// is a structural member, so [`media::strings`] never describes it either way.
fn file_url(file: &Value, at: &str, out: &mut Vec<Payload>) {
    if let Some((mime, bytes)) = file["url"].as_str().and_then(media::data_url) {
        out.push(media::media(
            media::pointer(at, "url"),
            None,
            file["mime"].as_str().unwrap_or(mime),
            &bytes,
        ));
    }
}

/// One byte-backed media payload of a message, as the media index records it: where it
/// sits in the stored message (an SQLite JSON path), its type, decoded size and SHA-256.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MediaPart {
    pub path: String,
    pub mime: String,
    pub size: u64,
    pub sha256: String,
}

/// The SQLite JSON path (`$.parts[1].url`) of a JSON pointer (`/parts/1/url`), the form
/// SQLite's `json_tree` names a node by, so rows recorded here and rows backfilled
/// from stored descriptor records name a payload the same way.
pub(crate) fn json_path(pointer: &str) -> String {
    let mut path = String::from("$");
    for token in pointer.split('/').skip(1) {
        let token = token.replace("~1", "/").replace("~0", "~");
        if !token.is_empty() && token.bytes().all(|b| b.is_ascii_digit()) {
            path.push_str(&format!("[{token}]"));
        } else if !token.is_empty()
            && token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            path.push('.');
            path.push_str(&token);
        } else {
            path.push_str(&format!(".\"{}\"", token.replace('"', "\\\"")));
        }
    }
    path
}

/// The descriptors of `message`, its parts' stored facts and its media payloads. `tag_rendered` is
/// whether the run that wrote the message rendered tags: the descriptors are of the
/// message as a read exposes it, with the model's text cleaned where that run rendered
/// tags, and each part's counted kind is the one an inline read decides from the
/// stored bytes. The media payloads are hashed here, once, for the descriptors and the
/// media index alike.
pub(crate) fn describe(
    message: &Value,
    tag_rendered: bool,
) -> Result<(Described, Vec<StoredPart>, Vec<MediaPart>), String> {
    let kinds = crate::compaction::service::Compaction::counted_kinds(tag_rendered, message)
        .map_err(|error| error.to_string())?;
    let cleaned = crate::compaction::opencode::exposed(message, tag_rendered);
    let exposed = cleaned.as_ref().unwrap_or(message);
    let parts: Vec<(String, &Value)> = exposed["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, part)| (index.to_string(), part))
        .collect();
    let payloads = payloads(exposed);
    let media = payloads
        .iter()
        .filter_map(|payload| match &payload.reference {
            media::Reference::MediaRef {
                mime,
                byte_size,
                sha256,
                ..
            } => Some(MediaPart {
                path: json_path(&payload.pointer),
                mime: mime.clone(),
                size: *byte_size,
                sha256: sha256.clone(),
            }),
            _ => None,
        })
        .collect();
    let described = Described::intake(exposed, &parts, payloads)?;
    let stored = described
        .part_digests
        .iter()
        .zip(kinds)
        .map(|(digest, kind)| StoredPart {
            part: digest.part.clone(),
            digest: digest.digest.clone(),
            tag_kind: kind.map(|kind| {
                serde_json::to_value(kind)
                    .ok()
                    .and_then(|kind| kind.as_str().map(str::to_owned))
                    .unwrap_or_default()
            }),
        })
        .collect();
    Ok((described, stored, media))
}

#[cfg(test)]
mod tests;
