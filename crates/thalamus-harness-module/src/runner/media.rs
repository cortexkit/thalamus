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
//! - a `file` part whose `url` is a `data:…;base64,…` URL is byte-backed media: the whole
//!   part becomes a `media_ref` carrying its part key. Any other URL stays inline.
//! - a `tool` part's `state.input` is the call's arguments (`args_ref`, with the tool's
//!   name); each `state.attachments` entry with a data URL is nested media (a `media_ref`
//!   with no part key, in place of the attachment). The part's `callID`, `tool`, status
//!   and every other identity stay as they are.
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
        Some("file") => match part["url"].as_str().and_then(media::data_url) {
            Some((mime, bytes)) => out.push(media::media(
                at,
                Some(index.to_string()),
                part["mime"].as_str().unwrap_or(mime),
                &bytes,
            )),
            None => media::strings(part, &at, &none, out),
        },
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
                match attachment["url"].as_str().and_then(media::data_url) {
                    Some((mime, bytes)) => out.push(media::media(
                        attachment_at,
                        None,
                        attachment["mime"].as_str().unwrap_or(mime),
                        &bytes,
                    )),
                    None => media::strings(attachment, &attachment_at, &none, out),
                }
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

/// The descriptors of `message`, and its parts' stored facts. `tag_rendered` is
/// whether the run that wrote the message rendered tags: the descriptors are of the
/// message as a read exposes it, with the model's text cleaned where that run rendered
/// tags, and each part's counted kind is the one an inline read decides from the
/// stored bytes.
pub(crate) fn describe(
    message: &Value,
    tag_rendered: bool,
) -> Result<(Described, Vec<StoredPart>), String> {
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
    let described = Described::intake(exposed, &parts, payloads(exposed))?;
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
    Ok((described, stored))
}

#[cfg(test)]
mod tests;
