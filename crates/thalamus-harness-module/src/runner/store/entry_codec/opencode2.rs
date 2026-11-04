//! OpenCode 2's stored messages at the ingest boundary.
//!
//! A row is the message as OpenCode 2's HTTP API serves it: `id`, `type`, `time`, the
//! type's own fields, and for an assistant row its `content` items. The runner keeps no
//! copy; it reads rows back through the same API.
//!
//! The runner's own deliveries are marked in the row's `metadata`, which OpenCode stores
//! as sent on a prompt, under [`DELIVERY_KEY`].
use super::{DecodedEntry, EntryCodec, NativePart};
use crate::compaction::opencode::{AssistantFacts, MessageFacts};
use crate::runner::descriptor::{self as media, Described, Payload};
use crate::runner::media::{json_path, MediaPart, StoredPart};
use crate::runner::usage::EntryFacts;
use cortexkit_role_llm_runner::content_digest::content_digest;
use serde_json::Value;

/// The `metadata` member that marks a message the runner delivered, holding the
/// delivery as the contract records it (`delivery_order::EntryDelivery`).
pub(crate) const DELIVERY_KEY: &str = "cortexkit_delivery";

pub(crate) struct OpenCode2;

/// The role the model sees a row in, or `None` for a row OpenCode never sends: its
/// compaction markers, idle and agent-switch rows, and background shell runs.
pub(crate) fn model_role(row: &Value) -> Option<&'static str> {
    match row["type"].as_str()? {
        "assistant" => Some("assistant"),
        "system" => Some("system"),
        "shell" if row["metadata"]["background"] == true => None,
        "user" | "synthetic" | "skill" | "shell" | "location-switched" | "model-switched" => {
            Some("user")
        }
        _ => None,
    }
}

fn content(row: &Value) -> &[Value] {
    row["content"].as_array().map_or(&[], Vec::as_slice)
}

impl EntryCodec for OpenCode2 {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    /// OpenCode 2 stores the AI SDK's normalized reason as `finish` on each assistant row.
    fn finish_source(&self) -> Option<&'static str> {
        Some("ai-sdk")
    }

    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a> {
        #[cfg(test)]
        super::DECODES.set(super::DECODES.get() + 1);
        let role = model_role(value);
        let assistant = role == Some("assistant");
        let created = value["time"]["created"].as_u64();
        let completed = value["time"]["completed"].is_number();
        let error = value.get("error").is_some_and(|error| !error.is_null());
        let finish = value["finish"].as_str();
        let delivery = &value["metadata"][DELIVERY_KEY];
        let delivered_as = serde_json::from_value::<
            cortexkit_role_llm_runner::delivery_order::EntryDelivery,
        >(delivery.clone())
        .ok()
        .and_then(|delivered| serde_json::to_string(&delivered).ok());
        let counts = usage(value);
        let settled = !assistant || completed;
        DecodedEntry {
            codec: &OpenCode2,
            value,
            // A row without a creation time is refused at ingest, never stored with a
            // made-up one.
            mid: created.and(value["id"].as_str()),
            role,
            parent_mid: None,
            // Every row OpenCode stored, the runner's delivered prompts included, is the
            // host's. `runner` marks an entry the runner holds and the host doesn't: a
            // send delivered with a tool result (`runner::request_rides`).
            origin: if value["metadata"][crate::runner::request_rides::RUNNER_ENTRY_KEY] == true {
                "runner"
            } else {
                "host"
            },
            semantic_digest: content_digest(value),
            content_digest: content_digest(value),
            delivered_as,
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
            compaction_facts: MessageFacts {
                prompt: matches!(value["type"].as_str(), Some("user" | "synthetic")),
                settled,
                assistant: assistant.then(|| AssistantFacts {
                    ends_run: error || finish.is_some_and(|finish| finish != "tool-calls"),
                    sends_tool_call: content(value).iter().any(|item| item["type"] == "tool"),
                }),
                reading: counts.and_then(|(input, read, write, _)| {
                    input
                        .checked_add(read)?
                        .checked_add(write)
                        .filter(|total| *total > 0)
                }),
                usage: counts,
                chars: chars(value),
                ..MessageFacts::default()
            },
            part_shapes: parts(value)
                .into_iter()
                .map(|(_, part)| (part["type"] == "tool", part_chars(part)))
                .collect(),
            run_facts: EntryFacts {
                assistant,
                errored: error,
                finish: finish.map(str::to_owned),
                step: assistant && completed,
                completed_step: assistant && completed && !error,
                provider: value["model"]["providerID"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                model: value["model"]["id"].as_str().unwrap_or_default().to_owned(),
                variant: value["model"]["variant"].as_str().map(str::to_owned),
                usage: crate::runner::usage::step(value),
            },
            created: created.unwrap_or(0),
            native: delivery["mode"] != "tool_result",
            settled,
            // OpenCode writes a model or folder switch as its own row the model sees as a
            // user turn; nobody took a turn with it.
            turn: !matches!(
                value["type"].as_str(),
                Some("model-switched" | "location-switched")
            ),
        }
    }

    /// An OpenCode 2 tool item names its call by `id`, which is also its stable key.
    fn tool_call(&self, value: &Value, call: &str) -> Option<super::ToolCallRef> {
        content(value)
            .iter()
            .find(|item| item["type"] == "tool" && item["id"] == call)
            .and_then(|item| tool_ref(value, item))
    }

    fn tool_call_at(&self, value: &Value, position: usize) -> Option<super::ToolCallRef> {
        content(value)
            .iter()
            .filter(|item| item["type"] == "tool")
            .nth(position)
            .and_then(|item| tool_ref(value, item))
    }

    fn exposed(&self, value: &Value, _tag_rendered: bool) -> Value {
        value.clone()
    }

    fn describe(&self, value: &Value, _tag_rendered: bool) -> super::Description {
        let parts: Vec<(String, &Value)> = parts(value);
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

fn tool_ref(row: &Value, item: &Value) -> Option<super::ToolCallRef> {
    Some(super::ToolCallRef {
        name: item["name"].as_str()?.to_owned(),
        input: item["state"].get("input")?.clone(),
        call_key: crate::runner::call_identity::opencode2_key(row, item),
    })
}

/// A row's parts and their ids, in the order the model sees them: an assistant row's
/// content items by position, a user row's attached files as `file:<i>`. The ids match
/// the row's contract entry parts (`neutral::opencode2`).
fn parts(row: &Value) -> Vec<(String, &Value)> {
    if row["type"] == "assistant" {
        return content(row)
            .iter()
            .enumerate()
            .map(|(index, item)| (index.to_string(), item))
            .collect();
    }
    row["files"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, file)| (format!("file:{index}"), file))
        .collect()
}

fn part_chars(part: &Value) -> u64 {
    let text = |value: &Value| value.as_str().map_or(0, |text| text.chars().count() as u64);
    match part["type"].as_str() {
        Some("tool") => part["state"]["content"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|block| text(&block["text"]))
            .sum(),
        _ => text(&part["text"]),
    }
}

fn chars(row: &Value) -> u64 {
    let own = row["text"]
        .as_str()
        .map_or(0, |text| text.chars().count() as u64);
    own + parts(row)
        .into_iter()
        .map(|(_, part)| part_chars(part))
        .sum::<u64>()
}

/// OpenCode 2 stores 0 for a count the provider didn't report, so all four at 0 is no
/// reading at all.
fn usage(row: &Value) -> Option<(u64, u64, u64, u64)> {
    let tokens = &row["tokens"];
    let input = tokens["input"].as_u64()?;
    let read = tokens["cache"]["read"].as_u64()?;
    let write = tokens["cache"]["write"].as_u64()?;
    let output = tokens["output"].as_u64()? + tokens["reasoning"].as_u64().unwrap_or(0);
    (input != 0 || read != 0 || write != 0 || output != 0).then_some((input, read, write, output))
}

/// Every payload location of `row`: inline file data and tool arguments, reasoning and
/// large strings, each at its JSON pointer in the row.
fn payloads(row: &Value) -> Vec<Payload> {
    let mut out = Vec::new();
    let Some(fields) = row.as_object() else {
        return out;
    };
    for (key, value) in fields {
        if key != "content" && key != "files" && !media::STRUCTURAL.contains(&key.as_str()) {
            media::strings(value, &media::pointer("", key), &|_| false, &mut out);
        }
    }
    for (index, file) in row["files"].as_array().into_iter().flatten().enumerate() {
        let at = media::pointer("/files", &index.to_string());
        file_data(file, &at, &mut out);
        media::strings(file, &at, &|key| key == "data", &mut out);
    }
    for (index, item) in content(row).iter().enumerate() {
        let at = media::pointer("/content", &index.to_string());
        match item["type"].as_str() {
            Some("reasoning") => {
                if let Some(text) = item["text"].as_str() {
                    out.push(media::reasoning(media::pointer(&at, "text"), text));
                }
                media::strings(item, &at, &|key| key == "text" || key == "native", &mut out);
            }
            Some("tool") => {
                let state_at = media::pointer(&at, "state");
                if let Some(input) = item["state"].get("input") {
                    out.push(media::arguments(
                        media::pointer(&state_at, "input"),
                        item["name"].as_str().unwrap_or_default(),
                        input,
                    ));
                }
                for (block_index, block) in item["state"]["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    let block_at = media::pointer(
                        &media::pointer(&state_at, "content"),
                        &block_index.to_string(),
                    );
                    file_data(block, &block_at, &mut out);
                    media::strings(block, &block_at, &|key| key == "data", &mut out);
                }
                media::strings(
                    item,
                    &at,
                    &|key| key == "state" || key == "native",
                    &mut out,
                );
                media::strings(
                    &item["state"],
                    &state_at,
                    &|key| key == "input" || key == "content",
                    &mut out,
                );
            }
            _ => media::strings(item, &at, &|key| key == "native", &mut out),
        }
    }
    out
}

/// The media payload of an OpenCode 2 file or media block at `at`, when it carries its
/// bytes inline as base64 `data`. A file stored by reference stays as it is.
fn file_data(file: &Value, at: &str, out: &mut Vec<Payload>) {
    let Some(bytes) = file["data"].as_str().and_then(media::base64_bytes) else {
        return;
    };
    let mime = file["mime"]
        .as_str()
        .or_else(|| file["mediaType"].as_str())
        .unwrap_or("application/octet-stream");
    out.push(media::media(media::pointer(at, "data"), None, mime, &bytes));
}

#[cfg(test)]
#[path = "opencode2_tests.rs"]
mod tests;
