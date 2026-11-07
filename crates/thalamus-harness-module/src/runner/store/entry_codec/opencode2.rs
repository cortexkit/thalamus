//! OpenCode 2's stored messages at the ingest boundary.
//!
//! A row is the message as OpenCode 2's HTTP API serves it: `id`, `type`, `time`, the
//! type's own fields, and for an assistant row its `content` items. The runner keeps no
//! copy; it reads rows back through the same API.
//!
//! The runner's own deliveries are marked in the row's `metadata`, which OpenCode stores
//! as sent on a prompt, under [`DELIVERY_KEY`].
use super::{DecodedEntry, EntryCodec, NativePart};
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

    /// An OpenCode 2 tool item, by its `state.status`. OpenCode 2 finishes a reply only
    /// once its step's tools have answered, so an item a finished reply left neither
    /// completed nor failed was cut off with its step: one that was running may or may
    /// not have run, and one the model was still writing was never sent to a tool.
    fn tool_calls(&self, value: &Value) -> Vec<super::StoredCall> {
        use super::CallState;
        let finished = value["time"]["completed"].is_number();
        content(value)
            .iter()
            .filter(|item| item["type"] == "tool")
            .map(|item| {
                let state = &item["state"];
                let (state_of, result) = match state["status"].as_str() {
                    Some("completed") => (CallState::Completed, state.get("content")),
                    Some("error")
                        if crate::runner::read::opencode2_unanswered(item)
                            == Some(
                                cortexkit_role_llm_runner::tool_calls::outcomes::NOT_EXECUTED,
                            ) =>
                    {
                        (CallState::NotExecuted, state.get("error"))
                    }
                    Some("error") => (CallState::Failed, state.get("error")),
                    Some("running") if finished => (CallState::CutOff, None),
                    Some("running") => (CallState::Running, None),
                    _ if finished => (CallState::NotExecuted, None),
                    _ => (CallState::Writing, None),
                };
                super::StoredCall {
                    tool_call_id: item["id"].as_str().unwrap_or_default().to_owned(),
                    name: item["name"].as_str().unwrap_or_default().to_owned(),
                    input: state.get("input").cloned().unwrap_or(Value::Null),
                    state: state_of,
                    result: result.cloned(),
                    call_key: crate::runner::call_identity::opencode2_key(value, item),
                }
            })
            .collect()
    }

    fn exposed(&self, value: &Value, _tag_rendered: bool) -> Value {
        value.clone()
    }

    fn describe(&self, value: &Value, _tag_rendered: bool) -> super::Description {
        let parts: Vec<(String, &Value)> = described_parts(value);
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

/// A row's native parts and their ids, in the order the model sees them: an assistant
/// row's content items by position, a user row's attached files as `file:<i>`. The ids
/// match the row's contract entry parts (`neutral::opencode2`). The runner stores each
/// part's position, and finds it again by that position when it re-applies a part edit
/// after a crash and when it places a send after a tool's result, so this list stays as
/// the stored rows were written; a user row's skills and text are listed only where a
/// reader checks parts ([`described_parts`]).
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

/// A row's parts as a read's part digests list them, each with the JSON value the row
/// holds it in: [`parts`], with a user row's skills and text ahead of its files, as
/// `skill:<i>` and `text`. These are the contract entry parts `neutral::opencode2` maps a
/// user row to, in the same order, so every part a reader can address by id is digested:
/// a skill that carries text, and the row's text when it isn't empty.
fn described_parts(row: &Value) -> Vec<(String, &Value)> {
    if row["type"] != "user" {
        return parts(row);
    }
    let skills = row["skills"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, skill)| skill["text"].is_string())
        .map(|(index, skill)| (format!("skill:{index}"), skill));
    let text = row["text"]
        .as_str()
        .filter(|text| !text.is_empty())
        .map(|_| ("text".to_owned(), &row["text"]));
    skills.chain(text).chain(parts(row)).collect()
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
        let held = file_data(file, &at, &mut out);
        media::strings(
            file,
            &at,
            &|key| key == "data" || Some(key) == held,
            &mut out,
        );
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
                    let held = file_data(block, &block_at, &mut out);
                    media::strings(
                        block,
                        &block_at,
                        &|key| key == "data" || Some(key) == held,
                        &mut out,
                    );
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
/// bytes inline ([`inline_media`]). Returns the member that holds them, which is then
/// not described again as text. A file stored by reference stays as it is.
fn file_data(file: &Value, at: &str, out: &mut Vec<Payload>) -> Option<&'static str> {
    let (member, mime, bytes) = inline_media(file)?;
    out.push(media::media(
        media::pointer(at, member),
        None,
        &mime,
        &bytes,
    ));
    Some(member)
}

/// The bytes an OpenCode 2 file or media block carries inline, with the member holding
/// them and the media's MIME type. OpenCode 2.2.3 keeps a user row's attached file as
/// base64 `data`, and a tool result's file block as the base64 `data:` URL the tool
/// answered with, in `uri`. Any other `uri` names a file stored elsewhere and carries no
/// bytes. The MIME type is the block's own, else the data URL's.
pub(crate) fn inline_media(file: &Value) -> Option<(&'static str, String, Vec<u8>)> {
    let declared = file["mime"].as_str().or_else(|| file["mediaType"].as_str());
    if let Some(bytes) = file["data"].as_str().and_then(media::base64_bytes) {
        let mime = declared.unwrap_or("application/octet-stream");
        return Some(("data", mime.to_owned(), bytes));
    }
    let (url_mime, bytes) = file["uri"].as_str().and_then(media::data_url)?;
    Some(("uri", declared.unwrap_or(url_mime).to_owned(), bytes))
}

#[cfg(test)]
#[path = "opencode2_tests.rs"]
mod tests;

#[cfg(test)]
mod described_parts_tests {
    use super::*;
    use cortexkit_role_llm_runner::read::descriptors::PartDigest;
    use serde_json::json;

    /// A user row's skills and text are parts a reader addresses by id, so a read's part
    /// digests list them ahead of its files, in the order the model sees them, each over
    /// the value the row holds it in. A skill without text and an empty text are no parts.
    /// The row's native parts, whose stored positions older rows keep, stay its files.
    #[test]
    fn a_user_rows_skills_and_text_have_part_digests() {
        let row = json!({
            "id": "msg_u", "type": "user", "time": {"created": 1},
            "text": "Look at this.",
            "skills": [{"name": "review", "text": "Review carefully."}, {"name": "bare"}],
            "files": [{"mime": "text/plain", "name": "a.txt", "data": "aGk=",
                "source": {"type": "inline"}}],
        });
        let (described, stored, _) = OpenCode2.describe(&row, false).unwrap();
        let expected: Vec<(String, String)> = [
            ("skill:0", &row["skills"][0]),
            ("text", &row["text"]),
            ("file:0", &row["files"][0]),
        ]
        .into_iter()
        .map(|(part, value)| {
            let digest = PartDigest::new(part, value);
            (digest.part, digest.digest)
        })
        .collect();
        let listed: Vec<(String, String)> = stored
            .iter()
            .map(|part| (part.part.clone(), part.digest.clone()))
            .collect();
        assert_eq!(listed, expected);
        let described: Vec<(String, String)> = described
            .part_digests
            .into_iter()
            .map(|part| (part.part, part.digest))
            .collect();
        assert_eq!(described, expected);

        let mut bare = row.clone();
        bare["text"] = json!("");
        let (_, stored, _) = OpenCode2.describe(&bare, false).unwrap();
        let ids: Vec<&str> = stored.iter().map(|part| part.part.as_str()).collect();
        assert_eq!(ids, ["skill:0", "file:0"]);

        let native: Vec<String> = OpenCode2
            .decode(&row)
            .native_parts
            .unwrap()
            .into_iter()
            .map(|part| part.id)
            .collect();
        assert_eq!(native, ["file:0"]);
    }
}
