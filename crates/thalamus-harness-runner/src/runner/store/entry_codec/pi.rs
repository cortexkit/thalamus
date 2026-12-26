//! Pi extraction consumes llm-runner's `served_body`: the journal row with its
//! model-visible content already edited by the active path's context edits.
use super::{DecodedEntry, EntryCodec, NativePart};
use crate::compaction::pi;
use crate::runner::descriptor::{self as media, Described, Payload};
use crate::runner::{
    media::{json_path, MediaPart, StoredPart},
    usage::EntryFacts,
};
use cortexkit_role_llm_runner::content_digest::content_digest;
use cortexkit_role_llm_runner::run::StepUsage;
use serde_json::Value;

pub(super) struct Pi;

/// `at` (milliseconds since the Unix epoch) as the UTC time Pi writes on its journal
/// entries (`2026-11-04T10:15:41.765Z`), for an entry the runner builds in Pi's shape.
pub fn timestamp(at: u64) -> String {
    let (days, ms) = (at / 86_400_000, at % 86_400_000);
    // Civil date from days since 1970-01-01 (Howard Hinnant's days_from_civil, inverted).
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        ms / 3_600_000,
        ms / 60_000 % 60,
        ms / 1_000 % 60,
        ms % 1_000
    )
}

impl EntryCodec for Pi {
    fn tool_output_pointers(&self, stored: &Value) -> Vec<String> {
        let message = &stored["message"];
        if message["role"] == "toolResult" && message.get("content").is_some() {
            vec!["/message/content".into()]
        } else {
            Vec::new()
        }
    }

    fn omit_unindexed_tool_media(&self, stored: &Value, rendered: &mut Value) {
        let result = &stored["message"];
        if result["role"] != "toolResult" {
            return;
        }
        let Some(shown) = rendered.get_mut("message") else {
            return;
        };
        for (block, shown) in super::paired_items(result, shown, "content") {
            if block["type"] != "image" || shown["data"]["type"] == "media_ref" {
                continue;
            }
            if let Some(bytes) = block["data"].as_str().and_then(media::base64_bytes) {
                let mime = block["mimeType"]
                    .as_str()
                    .unwrap_or("application/octet-stream");
                *shown = super::tool_media_marker(mime, &bytes);
            }
        }
    }

    fn host_parts(&self, _value: &Value) -> Option<Vec<cortexkit_role_llm_runner::read::HostPart>> {
        Some(Vec::new())
    }

    fn server_fallback_facts(&self, value: &Value) -> super::ServerFallbackFacts {
        if pi::role(value) != Some("assistant") {
            return super::ServerFallbackFacts::default();
        }
        let signatures = value["message"]["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter_map(|(index, part)| {
                if part["type"] != "thinking" {
                    return None;
                }
                Some((index, part["thinkingSignature"].as_str()?))
            });
        // Pi's display model ID is already in its native, unqualified form.
        super::ServerFallbackFacts::from_signatures(signatures, None)
    }

    fn profile(&self) -> &'static str {
        crate::compaction::PI_SERIALIZER_PROFILE
    }

    /// Pi records each step's `stopReason`, already normalized by its provider layer.
    fn finish_source(&self) -> Option<&'static str> {
        Some("pi-ai")
    }

    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a> {
        #[cfg(any(test, feature = "test-seams"))]
        super::DECODES.set(super::DECODES.get() + 1);
        // The stored role is the one the model sees, so run tracking finds a run's
        // prompt whether Pi stored it as a user message or as an extension message.
        let role = pi::model_role(value);
        let settled = role != Some("assistant") || value["message"].get("stopReason").is_some();
        let parts = pi::parts(value).ok();
        let created = value["timestamp"]
            .as_str()
            .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
            .and_then(|stamp| {
                u64::try_from(stamp.unix_timestamp_nanos().div_euclid(1_000_000)).ok()
            });
        let assistant = role == Some("assistant");
        let runner = value[crate::runner::request_rides::RUNNER_ENTRY_KEY] == true;
        let message = &value["message"];
        let stop = assistant.then(|| message["stopReason"].as_str()).flatten();
        let errored = matches!(stop, Some("error" | "aborted"));
        let usage = usage(value);
        DecodedEntry {
            codec: &Pi,
            value,
            // Leave mid unset for an invalid timestamp so ingest refuses the row
            // instead of accepting it with a fabricated epoch timestamp.
            mid: created.and_then(|_| value["id"].as_str()),
            role,
            // Pi's parentId may identify a control row, so leave parent_mid
            // unset. Protocol-4 batch items, not journal tree links, supply the
            // previous message on the active path.
            parent_mid: None,
            // Runner-only entries (a delivered send or an empty final stand-in) have no
            // native row to fetch. A final stand-in is not another model step.
            origin: if runner { "runner" } else { "host" },
            delivered_as: serde_json::from_value::<
                cortexkit_role_llm_runner::delivery_order::EntryDelivery,
            >(value[super::opencode2::DELIVERY_KEY].clone())
            .ok()
            .and_then(|delivered| serde_json::to_string(&delivered).ok()),
            native: !runner,
            semantic_digest: content_digest(value),
            content_digest: content_digest(value),
            native_parts: parts.map(|parts| {
                parts
                    .into_iter()
                    .enumerate()
                    .map(|(wire, (id, part))| NativePart {
                        wire,
                        id,
                        digest: content_digest(&part),
                    })
                    .collect()
            }),
            run_facts: EntryFacts {
                host_request_id: None,
                host_message_id: None,
                assistant,
                errored,
                // Pi's own reason, as written; `finish::normalize("pi-ai", …)` reads it.
                finish: stop.map(str::to_owned),
                step: assistant && stop.is_some() && !runner,
                completed_step: assistant && stop.is_some() && !errored && !runner,
                provider: message["provider"].as_str().unwrap_or_default().to_owned(),
                model: message["model"].as_str().unwrap_or_default().to_owned(),
                variant: None,
                usage: if errored {
                    stopped_usage(message)
                } else {
                    step_usage(usage, message)
                },
                step_timing: None,
                body_finished_at: created.filter(|_| settled),
                reply_marker: message["responseId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty()),
                cache_write_split: (
                    None,
                    message["usage"]["cacheWrite1h"]
                        .as_u64()
                        .filter(|n| *n != 0),
                ),
                ..EntryFacts::none()
            },
            created: created.unwrap_or(0),
            // Pi writes an entry once, whole: a reply when its step has ended.
            finished_at: created.filter(|_| settled),
            turn: true,
            pictures: None,
        }
    }

    /// A Pi assistant entry holds each call as a `toolCall` content block named by its
    /// `id`.
    fn tool_call(&self, value: &Value, call: &str) -> Option<super::ToolCallRef> {
        let block = value["message"]["content"]
            .as_array()?
            .iter()
            .find(|block| block["type"] == "toolCall" && block["id"] == call)?;
        Some(super::ToolCallRef {
            name: block["name"].as_str()?.to_owned(),
            input: block.get("arguments")?.clone(),
            // A Pi call's key names its session and whether the session imported it
            // (`call_identity::CallKeys::pi`), which a stored entry alone doesn't say.
            call_key: None,
        })
    }

    fn length_calls<'a>(&self, value: &'a Value) -> super::LengthCalls<'a> {
        let mut calls = super::LengthCalls::default();
        for block in crate::runner::call_identity::pi_calls(value) {
            calls.has_tools = true;
            // Pi refuses every call of a length-stopped reply, including complete ones.
            calls.waiting.extend(block["id"].as_str());
        }
        calls
    }

    fn incomplete_results<'a>(&self, value: &'a Value) -> Vec<&'a str> {
        let result = &value["message"];
        if result["role"] != "toolResult" || result["isError"] != true {
            return Vec::new();
        }
        let name = result["toolName"].as_str().unwrap_or_default();
        let text = format!("Tool call \"{name}\" was not executed: the response hit the output token limit, so its arguments may be truncated. Re-issue the tool call with complete arguments.");
        if matches!(result["content"].as_array().map(Vec::as_slice),
            Some([part]) if part["type"] == "text" && part["text"] == text)
        {
            result["toolCallId"].as_str().into_iter().collect()
        } else {
            Vec::new()
        }
    }

    fn tool_call_at(&self, value: &Value, position: usize) -> Option<super::ToolCallRef> {
        let block = value["message"]["content"]
            .as_array()?
            .iter()
            .filter(|block| block["type"] == "toolCall")
            .nth(position)?;
        Some(super::ToolCallRef {
            name: block["name"].as_str()?.to_owned(),
            input: block.get("arguments")?.clone(),
            call_key: None,
        })
    }

    /// The stored entry is the one Pi's journal serves, any `context_edit` applied: the
    /// row the compaction mapping reads. A tool's result is in an entry of its own, so a
    /// call's part is numbered with or without it.
    fn numbered_parts(&self, value: &Value, _mid: &str, _written_at: u64) -> Option<u64> {
        let known = crate::neutral::Known::default();
        let entry =
            crate::neutral::pi::entry(0, value, 1, &known, &std::collections::HashMap::new())
                .ok()?;
        Some(entry.as_ref().map_or(0, crate::neutral::numbered_parts))
    }

    /// Pi writes each call's result as a `toolResult` entry of its own, chained after the
    /// reply making the call or after that reply's earlier results. Its display row is the
    /// one result part, keyed `0`.
    fn chained_result<'a>(&self, value: &'a Value) -> Option<super::ChainedResult<'a>> {
        if value["type"] != "message" || value["message"]["role"] != "toolResult" {
            return None;
        }
        let tool_call_id = value["message"]["toolCallId"]
            .as_str()
            .filter(|id| !id.is_empty())?;
        Some(super::ChainedResult {
            result: super::ResultPart {
                tool_call_id,
                part: "0".to_owned(),
            },
            after: value["parentId"].as_str().filter(|id| !id.is_empty())?,
        })
    }

    /// The one call a `toolResult` entry answers.
    fn held_results<'a>(&self, value: &'a Value) -> super::HeldResults<'a> {
        let message = &value["message"];
        super::HeldResults {
            calls: message["toolCallId"]
                .as_str()
                .filter(|_| message["role"] == "toolResult")
                .into_iter()
                .collect(),
            own: false,
        }
    }

    fn exposed(&self, value: &Value, _tag_rendered: bool) -> Value {
        value.clone()
    }

    fn describe(&self, value: &Value, _tag_rendered: bool) -> super::Description {
        let exposed = value.clone();
        let parts = pi::parts(&exposed)?;
        let borrowed: Vec<_> = parts
            .iter()
            .map(|(key, part)| (key.clone(), part))
            .collect();
        let payloads = payloads(&exposed);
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
        let described = Described::intake(&exposed, &borrowed, payloads)?;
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

/// Pi reports a complete four-count reading or no reading at all. Zero cache
/// counts are valid, but an all-zero response is Pi's unreported usage sentinel.
/// Pi's journal cannot distinguish a provider's unreported count from a reported zero:
/// pi-ai 1.6.0's `dist/api/openai-completions.js` (`parseChunkUsage`) fills in zeros
/// before the message is written. Keep the host's counts rather than dropping known zeros.
fn usage(row: &Value) -> Option<(u64, u64, u64, u64)> {
    (pi::role(row) == Some("assistant")).then_some(())?;
    let usage = &row["message"]["usage"];
    let input = usage["input"].as_u64()?;
    let read = usage["cacheRead"].as_u64()?;
    let write = usage["cacheWrite"].as_u64()?;
    let output = usage["output"].as_u64()?;
    (input != 0 || read != 0 || write != 0 || output != 0).then_some((input, read, write, output))
}

fn step_usage(counts: Option<(u64, u64, u64, u64)>, message: &Value) -> StepUsage {
    let mut usage = StepUsage::unreported();
    if let Some((input, read, write, output)) = counts {
        usage.input_tokens = Some(input);
        usage.cached_input_tokens = Some(read);
        usage.cache_write_tokens = Some(write);
        usage.output_tokens = Some(output);
        usage.reasoning_tokens = message["usage"]["reasoning"].as_u64();
    }
    usage
}

fn stopped_usage(message: &Value) -> StepUsage {
    let usage = &message["usage"];
    let count = |key| usage[key].as_u64().filter(|n| *n != 0);
    let mut result = StepUsage::unreported();
    result.input_tokens = count("input");
    result.cached_input_tokens = count("cacheRead");
    result.cache_write_tokens = count("cacheWrite");
    result.output_tokens = count("output");
    result.reasoning_tokens = count("reasoning");
    result
}

fn structural(key: &str) -> bool {
    matches!(
        key,
        "parentId"
            | "timestamp"
            | "provider"
            | "model"
            | "stopReason"
            | "rawStopReason"
            | "toolCallId"
            | "toolName"
            | "thinkingLevel"
            | "thinkingSignature"
            | "textSignature"
    )
}

/// Payload pointers address the served journal row, never the synthesized part
/// array used for bash and branch-summary classification.
fn payloads(row: &Value) -> Vec<Payload> {
    let mut out = Vec::new();
    if let Some(fields) = row.as_object() {
        for (key, value) in fields {
            if key != "message"
                && key != "content"
                && !structural(key)
                && !media::STRUCTURAL.contains(&key.as_str())
            {
                media::strings(value, &media::pointer("", key), &structural, &mut out);
            }
        }
    }
    let (message, at) = if row["type"] == "custom_message" {
        (row, "")
    } else {
        (&row["message"], "/message")
    };
    if let Some(fields) = message.as_object() {
        for (key, value) in fields {
            // Custom-message metadata was already visited above.
            if !at.is_empty()
                && key != "content"
                && !structural(key)
                && !media::STRUCTURAL.contains(&key.as_str())
            {
                media::strings(value, &media::pointer(at, key), &structural, &mut out);
            }
        }
    }
    let content_at = media::pointer(at, "content");
    if let Some(parts) = message["content"].as_array() {
        for (index, part) in parts.iter().enumerate() {
            part_payloads(
                part,
                &media::pointer(&content_at, &index.to_string()),
                &mut out,
            );
        }
    } else if message["content"].is_string() {
        media::strings(&message["content"], &content_at, &structural, &mut out);
    }
    out
}

fn part_payloads(part: &Value, at: &str, out: &mut Vec<Payload>) {
    match part["type"].as_str() {
        Some("image") => {
            if let Some(bytes) = part["data"].as_str().and_then(media::base64_bytes) {
                out.push(media::media(
                    media::pointer(at, "data"),
                    None,
                    part["mimeType"]
                        .as_str()
                        .unwrap_or("application/octet-stream"),
                    &bytes,
                ));
            }
            media::strings(part, at, &|key| key == "data" || structural(key), out);
        }
        Some("toolCall") => {
            if let Some(args) = part.get("arguments") {
                out.push(media::arguments(
                    media::pointer(at, "arguments"),
                    part["name"].as_str().unwrap_or_default(),
                    args,
                ));
            }
            media::strings(part, at, &|key| key == "arguments" || structural(key), out);
        }
        Some("thinking") => {
            if let Some(text) = part["thinking"].as_str() {
                out.push(media::reasoning(media::pointer(at, "thinking"), text));
            }
            media::strings(part, at, &|key| key == "thinking" || structural(key), out);
        }
        // Redacted reasoning is opaque signed data, not exposed text.
        Some("redacted") => {}
        _ => media::strings(part, at, &structural, out),
    }
}

#[cfg(test)]
#[path = "pi_tests.rs"]
mod tests;
