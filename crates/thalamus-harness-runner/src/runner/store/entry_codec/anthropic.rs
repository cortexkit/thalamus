//! Messages under the `anthropic-messages` serializer profile (llm-runner §4.4): each body
//! is a message exactly as a client sent it in an Anthropic Messages request, `{role,
//! content}` and whatever other member the client sent with it, cache markers removed.
//!
//! Such a body names no message id, no time and no finish reason. The entry's id is the
//! one its index row was stored under, which the host chose when it handed the message
//! over ([`EntryCodec::ids_from_index`]); a step's end is reported by the host itself.
use super::{DecodedEntry, EntryCodec, NativePart};
use crate::runner::descriptor::{self as media, Described, Payload};
use crate::runner::media::{json_path, MediaPart, StoredPart};
use crate::runner::usage::EntryFacts;
use cortexkit_role_llm_runner::content_digest::content_digest;
use cortexkit_role_llm_runner::run::StepUsage;
use serde_json::Value;

pub struct Anthropic;

/// A message's content as blocks: a string is the one text block it stands for.
fn blocks(message: &Value) -> Vec<&Value> {
    match &message["content"] {
        Value::Array(blocks) => blocks.iter().collect(),
        content @ Value::String(_) => vec![content],
        _ => Vec::new(),
    }
}

/// Whether this message starts a person's (or a sender's) turn. Tool-only results do
/// not; neither do results followed only by words Claude Code put into the running turn.
/// Other mixed messages can hold a new prompt, so they keep their usual classification.
fn is_turn(message: &Value) -> bool {
    message["role"] == "user"
        && !super::anthropic_formats::is_merged_steer(message)
        && blocks(message)
            .iter()
            .any(|block| block.is_string() || block["type"] != "tool_result")
}

impl EntryCodec for Anthropic {
    fn tool_output_pointers(&self, stored: &Value) -> Vec<String> {
        stored["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, part)| part["type"] == "tool_result" && part.get("content").is_some())
            .map(|(index, _)| format!("/content/{index}/content"))
            .collect()
    }

    fn omit_unindexed_tool_media(&self, stored: &Value, rendered: &mut Value) {
        for (result, shown) in super::paired_items(stored, rendered, "content") {
            if result["type"] != "tool_result" {
                continue;
            }
            for (block, shown) in super::paired_items(result, shown, "content") {
                let source = &block["source"];
                if !matches!(block["type"].as_str(), Some("image" | "document"))
                    || source["type"] != "base64"
                    || shown["source"]["data"]["type"] == "media_ref"
                {
                    continue;
                }
                if let Some(bytes) = source["data"].as_str().and_then(media::base64_bytes) {
                    let mime = source["media_type"]
                        .as_str()
                        .unwrap_or("application/octet-stream");
                    *shown = super::tool_media_marker(mime, &bytes);
                }
            }
        }
    }

    fn finish_source(&self) -> Option<&'static str> {
        Some("anthropic.messages")
    }
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }

    fn ids_from_index(&self) -> bool {
        true
    }

    /// A client sends a call's result in a `user` message after the answer that made the
    /// call, and the Claude Code host stores that answer while the call runs.
    fn answer_stored_before_its_results(&self) -> bool {
        true
    }

    fn steer_frames<'a>(
        &self,
        value: &'a Value,
        list: bool,
    ) -> Vec<(&'a str, cortexkit_role_llm_runner::attribution::HostFrame)> {
        use super::anthropic_formats;
        if list {
            anthropic_formats::steer_frames(value)
        } else {
            anthropic_formats::steer_frame(value).into_iter().collect()
        }
    }

    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a> {
        #[cfg(any(test, feature = "test-seams"))]
        super::DECODES.set(super::DECODES.get() + 1);
        let role = value["role"].as_str();
        let assistant = role == Some("assistant");
        // A runner-only final stand-in has no provider step to count and no native body
        // for the harness to serve later.
        let runner = value[crate::runner::request_rides::RUNNER_ENTRY_KEY] == true;
        DecodedEntry {
            codec: &Anthropic,
            value,
            // The body has no id; [`super::decode_with_id`] puts the index's id here.
            mid: None,
            role,
            parent_mid: None,
            origin: if runner { "runner" } else { "host" },
            semantic_digest: content_digest(value),
            content_digest: content_digest(value),
            delivered_as: None,
            native_parts: Some(
                parts(value)
                    .into_iter()
                    .enumerate()
                    .map(|(wire, (id, part))| NativePart {
                        wire,
                        id,
                        digest: content_digest(part),
                    })
                    .collect(),
            ),
            // Every assistant message in a request is a finished model step: a client
            // sends an answer back only once it ended. How it ended (and what it cost)
            // isn't in the body, so no finish reason and no usage are claimed.
            run_facts: EntryFacts {
                host_request_id: None,
                host_message_id: None,
                assistant,
                errored: false,
                finish: None,
                step: assistant && !runner,
                completed_step: assistant && !runner,
                provider: String::new(),
                model: String::new(),
                variant: None,
                usage: StepUsage::unreported(),
                step_timing: None,
                ..EntryFacts::none()
            },
            // No time in the body. Zero also keeps a head's rule for typed turns (only
            // messages created after the head was hosted count) from taking one of
            // these for a person's turn: nobody types into a hosted Claude Code session.
            created: 0,
            finished_at: None,
            native: !runner,
            turn: is_turn(value),
            pictures: None,
        }
    }

    /// A `tool_use` block names its call by `id`; the body has no message id to make a
    /// stable key from, so no key is claimed.
    fn tool_call(&self, value: &Value, call: &str) -> Option<super::ToolCallRef> {
        blocks(value)
            .into_iter()
            .find(|block| block["type"] == "tool_use" && block["id"] == call)
            .and_then(tool_ref)
    }

    fn length_calls<'a>(&self, value: &'a Value) -> super::LengthCalls<'a> {
        let mut calls = super::LengthCalls::default();
        for block in value["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "tool_use")
        {
            calls.has_tools = true;
            if block["input"]["__unparsedToolInput"].is_object() {
                calls.waiting.extend(block["id"].as_str());
            }
        }
        calls
    }

    fn incomplete_results<'a>(&self, value: &'a Value) -> Vec<&'a str> {
        value["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "tool_result" && block["is_error"] == true)
            .filter(|block| {
                crate::runner::tool_calls::result_text(block).is_some_and(|text| {
                    text.starts_with("<tool_use_error>InputValidationError:")
                        && text.contains("could not be parsed as JSON")
                })
            })
            .filter_map(|block| block["tool_use_id"].as_str())
            .collect()
    }

    fn tool_call_at(&self, value: &Value, position: usize) -> Option<super::ToolCallRef> {
        blocks(value)
            .into_iter()
            .filter(|block| block["type"] == "tool_use")
            .nth(position)
            .and_then(tool_ref)
    }

    /// The stored body is the Messages API message in the form the runner serves it; the
    /// compaction mapping reads it as the `message` of a row Claude Code's journal gives
    /// (`claude_code::journal::Journal::transcript`), which adds the id, role and time the
    /// body doesn't name. A call's results come in the next message, so a call's part is
    /// numbered with or without them, and a `tool_result` block is no part of its own.
    fn numbered_parts(&self, value: &Value, mid: &str, written_at: u64) -> Option<u64> {
        let row = serde_json::json!({
            "id": mid,
            "type": "message",
            "role": value["role"],
            "message": value,
            "time": {"created": written_at},
        });
        let known = crate::neutral::Known::default();
        let entry = crate::neutral::claude_code::entry(
            0,
            &row,
            1,
            &known,
            &std::collections::HashMap::new(),
        )
        .ok()?;
        Some(entry.as_ref().map_or(0, crate::neutral::numbered_parts))
    }

    /// A user message's `tool_result` blocks; each projects as the result part keyed by
    /// its block's position in the message's content.
    fn result_parts<'a>(&self, value: &'a Value) -> Vec<super::ResultPart<'a>> {
        value["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, block)| block["type"] == "tool_result")
            .filter_map(|(at, block)| {
                Some(super::ResultPart {
                    tool_call_id: block["tool_use_id"].as_str().filter(|id| !id.is_empty())?,
                    part: at.to_string(),
                })
            })
            .collect()
    }

    /// The calls that a user message's `tool_result` blocks answer.
    fn held_results<'a>(&self, value: &'a Value) -> super::HeldResults<'a> {
        super::HeldResults {
            calls: self
                .result_parts(value)
                .into_iter()
                .map(|result| result.tool_call_id)
                .collect(),
            own: false,
        }
    }

    fn exposed(&self, value: &Value, _tag_rendered: bool) -> Value {
        value.clone()
    }

    fn describe(&self, value: &Value, _tag_rendered: bool) -> super::Description {
        let parts = parts(value);
        let payloads = payloads(value);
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
        let described = Described::intake(value, &parts, payloads)?;
        let stored = described
            .part_digests
            .iter()
            .map(|part| StoredPart {
                part: part.part.clone(),
                digest: part.digest.clone(),
                tag_kind: None,
            })
            .collect();
        Ok((described, stored, media))
    }
}

fn tool_ref(block: &Value) -> Option<super::ToolCallRef> {
    Some(super::ToolCallRef {
        name: block["name"].as_str()?.to_owned(),
        input: block.get("input")?.clone(),
        call_key: None,
    })
}

/// A message's top-level parts, keyed by position: its content blocks, or its string
/// content as one part (`serializer_profile::top_level_part_count`).
fn parts(message: &Value) -> Vec<(String, &Value)> {
    blocks(message)
        .into_iter()
        .enumerate()
        .map(|(index, block)| (index.to_string(), block))
        .collect()
}

/// Every payload location of a message: inline image and document data, tool inputs,
/// thinking text, and every other string, each at its JSON pointer.
fn payloads(message: &Value) -> Vec<Payload> {
    let mut out = Vec::new();
    let Some(members) = message.as_object() else {
        return out;
    };
    for (key, value) in members {
        if key != "content" && !media::STRUCTURAL.contains(&key.as_str()) {
            media::strings(value, &media::pointer("", key), &|_| false, &mut out);
        }
    }
    match &message["content"] {
        Value::String(text) => out.push(media::text("/content".into(), None, text)),
        Value::Array(blocks) => {
            for (index, block) in blocks.iter().enumerate() {
                block_payloads(
                    block,
                    &media::pointer("/content", &index.to_string()),
                    &mut out,
                );
            }
        }
        _ => {}
    }
    out
}

fn block_payloads(block: &Value, at: &str, out: &mut Vec<Payload>) {
    match block["type"].as_str() {
        Some("image" | "document") => {
            source_data(block, at, out);
            media::strings(block, at, &|key| key == "source", out);
        }
        Some("tool_use") => {
            if let Some(input) = block.get("input") {
                out.push(media::arguments(
                    media::pointer(at, "input"),
                    block["name"].as_str().unwrap_or_default(),
                    input,
                ));
            }
            media::strings(block, at, &|key| key == "input", out);
        }
        Some("thinking") => {
            if let Some(text) = block["thinking"].as_str() {
                out.push(media::reasoning(media::pointer(at, "thinking"), text));
            }
            media::strings(block, at, &|key| key == "thinking", out);
        }
        // Redacted thinking is opaque signed data, not text anyone reads.
        Some("redacted_thinking") => {}
        Some("tool_result") => match &block["content"] {
            Value::Array(nested) => {
                let content_at = media::pointer(at, "content");
                for (index, inner) in nested.iter().enumerate() {
                    block_payloads(inner, &media::pointer(&content_at, &index.to_string()), out);
                }
                media::strings(block, at, &|key| key == "content", out);
            }
            _ => media::strings(block, at, &|_| false, out),
        },
        _ => media::strings(block, at, &|_| false, out),
    }
}

/// The media payload of an image or document block sent with its bytes inline
/// (`source: {type: "base64", media_type, data}`). A block sent by URL stays as it is.
fn source_data(block: &Value, at: &str, out: &mut Vec<Payload>) {
    let source = &block["source"];
    if source["type"] != "base64" {
        if source.is_object() {
            media::strings(source, &media::pointer(at, "source"), &|_| false, out);
        }
        return;
    }
    let source_at = media::pointer(at, "source");
    if let Some(bytes) = source["data"].as_str().and_then(media::base64_bytes) {
        let mime = source["media_type"]
            .as_str()
            .unwrap_or("application/octet-stream");
        out.push(media::media(
            media::pointer(&source_at, "data"),
            None,
            mime,
            &bytes,
        ));
    }
    media::strings(source, &source_at, &|key| key == "data", out);
}

/// Whether `message` has words that Claude Code writes as an answer although nobody said them:
/// - what it fills in when a turn begins after messages that nobody answered, because the roles
///   must alternate for the model;
/// - a refusal by this module's own gateway, which the run's end tells in better words.
pub fn reads_as_unspoken(message: &Value) -> bool {
    let Some([block]) = message["content"].as_array().map(Vec::as_slice) else {
        return false;
    };
    let text = block["text"].as_str().filter(|_| block["type"] == "text");
    message["role"] == "assistant"
        && text.is_some_and(|text| {
            text == "No response requested."
                || text.contains("API Error: ") && text.contains(OWN_REFUSAL)
        })
}

/// How each message of a refusal by the Claude Code gateway begins.
pub const OWN_REFUSAL: &str = "thalamus gateway: ";
