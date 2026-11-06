//! OpenCode's existing entry and payload extraction rules.
use super::{DecodedEntry, EntryCodec, NativePart};
use crate::runner::descriptor::{self as media, Described, Payload};
use crate::runner::media::{json_path, MediaPart, StoredPart};
use crate::runner::store::transcript::digest;
use serde_json::{json, Value};

pub(super) struct OpenCode;

impl EntryCodec for OpenCode {
    fn profile(&self) -> &'static str {
        crate::compaction::SERIALIZER_PROFILE
    }

    /// OpenCode stores only the AI SDK's normalized reason, as `finish` on each step's
    /// assistant message.
    fn finish_source(&self) -> Option<&'static str> {
        Some("ai-sdk")
    }

    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a> {
        #[cfg(test)]
        super::DECODES.set(super::DECODES.get() + 1);
        let own = &value["info"][crate::compaction::opencode::DELIVERED_SEND];
        let delivered_as = serde_json::from_value::<
            cortexkit_role_llm_runner::delivery_order::EntryDelivery,
        >(own.clone())
        .ok()
        .and_then(|delivered| serde_json::to_string(&delivered).ok());
        DecodedEntry {
            codec: &OpenCode,
            value,
            mid: value["info"]["id"].as_str(),
            role: value["info"]["role"].as_str(),
            parent_mid: value["info"]["parentID"].as_str(),
            origin: if crate::compaction::opencode::delivered_send(value) {
                "runner"
            } else {
                "host"
            },
            semantic_digest: digest(&json!([value["info"]["id"], value["parts"]])),
            content_digest: digest(value),
            delivered_as,
            native_parts: value["parts"].as_array().map(|parts| {
                parts
                    .iter()
                    .enumerate()
                    // Array positions are not substitutes for stable native identity.
                    .filter_map(|(wire, part)| {
                        Some(NativePart {
                            wire,
                            id: part["id"].as_str()?.to_owned(),
                            digest: digest(part),
                        })
                    })
                    .collect()
            }),
            run_facts: crate::runner::usage::facts(value),
            created: value["info"]["time"]["created"].as_u64().unwrap_or(0),
            native: value["info"]["thalamus_delivery"]["mode"] != "tool_result",
            settled: value["info"]["role"] != "assistant"
                || value["info"]["time"]["completed"].is_number(),
            turn: true,
        }
    }

    /// An OpenCode tool part names its call by `callID`, and its part id is the call key.
    fn tool_call(&self, message: &Value, call: &str) -> Option<super::ToolCallRef> {
        let part = message["parts"]
            .as_array()?
            .iter()
            .find(|part| part["type"] == "tool" && part["callID"] == call)?;
        Some(super::ToolCallRef {
            name: part["tool"].as_str()?.to_owned(),
            input: part["state"].get("input")?.clone(),
            call_key: crate::runner::call_identity::key(part).map(str::to_owned),
        })
    }

    fn tool_call_at(&self, message: &Value, position: usize) -> Option<super::ToolCallRef> {
        let part = message["parts"]
            .as_array()?
            .iter()
            .filter(|part| part["type"] == "tool")
            .nth(position)?;
        Some(super::ToolCallRef {
            name: part["tool"].as_str()?.to_owned(),
            input: part["state"].get("input")?.clone(),
            call_key: crate::runner::call_identity::key(part).map(str::to_owned),
        })
    }

    /// An OpenCode tool part, by its `state.status`. A finished message can still hold a
    /// `running` part, which OpenCode finishes and stores again, so no part is ever read as
    /// cut off here.
    fn tool_calls(&self, message: &Value) -> Vec<super::StoredCall> {
        use super::CallState;
        message["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|part| part["type"] == "tool")
            .map(|part| {
                let state = &part["state"];
                // The plugin stores a call it blocked at the run's step limit as an
                // `error` part whose error text is its never-executed refusal.
                let never_executed = state["status"] == "error"
                    && state["error"].as_str().is_some_and(|error| {
                        error.contains(crate::runner::run_params::NOT_EXECUTED)
                    });
                let (state_of, result) = match state["status"].as_str() {
                    _ if never_executed => (CallState::NotExecuted, state.get("error")),
                    Some("completed") => (CallState::Completed, state.get("output")),
                    Some("error") => (CallState::Failed, state.get("error")),
                    Some("running") => (CallState::Running, None),
                    _ => (CallState::Writing, None),
                };
                super::StoredCall {
                    tool_call_id: part["callID"].as_str().unwrap_or_default().to_owned(),
                    name: part["tool"].as_str().unwrap_or_default().to_owned(),
                    input: state.get("input").cloned().unwrap_or(Value::Null),
                    state: state_of,
                    result: result.cloned(),
                    call_key: crate::runner::call_identity::key(part).map(str::to_owned),
                }
            })
            .collect()
    }

    fn exposed(&self, message: &Value, _tag_rendered: bool) -> Value {
        message.clone()
    }

    fn describe(
        &self,
        message: &Value,
        _tag_rendered: bool,
    ) -> Result<(Described, Vec<StoredPart>, Vec<MediaPart>), String> {
        let exposed = message;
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
            .map(|digest| StoredPart {
                part: digest.part.clone(),
                digest: digest.digest.clone(),
                tag_kind: None,
            })
            .collect();
        Ok((described, stored, media))
    }
}

/// Every payload location of `message`, in message order.
fn payloads(message: &Value) -> Vec<Payload> {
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
