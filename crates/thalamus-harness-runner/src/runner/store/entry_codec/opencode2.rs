//! OpenCode 2's stored messages at the ingest boundary.
//!
//! A row is the message as OpenCode 2's HTTP API serves it: `id`, `type`, `time`, the
//! type's own fields, and for an assistant row its `content` items. The runner keeps no
//! copy; it reads rows back through the same API.
//!
//! The runner's own deliveries are marked in the row's `metadata`, which OpenCode stores
//! as sent on a prompt, under [`DELIVERY_KEY`].
use super::{DecodedEntry, EntryCodec, NativePart, ServerFallbackFacts};
use crate::runner::descriptor::{self as media, Described, Payload};
use crate::runner::media::{json_path, MediaPart, StoredPart};
use crate::runner::usage::EntryFacts;
use cortexkit_role_llm_runner::content_digest::content_digest;
use serde_json::Value;
use std::borrow::Cow;

/// The `metadata` member that marks a message the runner delivered, holding the
/// delivery as the contract records it (`delivery_order::EntryDelivery`).
pub const DELIVERY_KEY: &str = "cortexkit_delivery";

pub struct OpenCode2;

pub const CONTINUED_AFTER_INTERRUPTION: &str =
    cortexkit_role_llm_runner::display::host_codes::CONTINUED_AFTER_INTERRUPTION;
pub const CONTINUED_AFTER_OUTPUT_LIMIT: &str =
    cortexkit_role_llm_runner::display::host_codes::CONTINUED_AFTER_OUTPUT_LIMIT;
pub const CONTINUED_AFTER_RESTART: &str =
    cortexkit_role_llm_runner::display::host_codes::CONTINUED_AFTER_RESTART;
pub const CONTINUED_AFTER_INTERRUPTION_TEXT: &str = "The previous response was interrupted. Continue from where you left off without repeating completed content.";
pub const CONTINUED_AFTER_OUTPUT_LIMIT_TEXT: &str = "Your last response hit the output token limit (stop reason: length). Do not apologize, recap, or repeat yourself. Break the remaining work into smaller pieces.";
pub const CONTINUED_AFTER_RESTART_TEXT: &str = "The server restarted while you were working. Continue from where you left off without repeating completed work.";

/// What OpenCode writes from 2.6 on after a reply without text and without a tool call, before
/// it asks the model again. The contract has no code for it.
pub const NO_VISIBLE_OUTPUT_TEXT: &str =
    "Your previous response had no visible output. Continue and produce a visible response.";

/// The whole text of the prompt this module posts to make OpenCode go on with a turn a
/// restart cut. The plugin takes it out of every model request.
pub const RESUME_PROMPT: &str = "[Thalamus resumes the interrupted turn]";

/// Whether a row reads like [`RESUME_PROMPT`]. The caller must also exclude messages
/// written by a runner send: a person can type these words.
pub fn is_resume_prompt(row: &Value) -> bool {
    row["type"] == "user" && row["text"] == RESUME_PROMPT
}

/// Recognize only OpenCode's fixed continuation rows. The caller must also exclude
/// messages written by a runner send: a sender can deliver these same words.
pub fn host_code(row: &Value) -> Option<&'static str> {
    if row["type"] != "synthetic" {
        return None;
    }
    match row["text"].as_str()? {
        CONTINUED_AFTER_INTERRUPTION_TEXT => Some(CONTINUED_AFTER_INTERRUPTION),
        CONTINUED_AFTER_OUTPUT_LIMIT_TEXT => Some(CONTINUED_AFTER_OUTPUT_LIMIT),
        CONTINUED_AFTER_RESTART_TEXT => Some(CONTINUED_AFTER_RESTART),
        _ => None,
    }
}

/// Whether OpenCode wrote a row's text itself, and the code the contract has for it. The same
/// exclusion as for [`host_code`] applies.
pub fn host_text(row: &Value) -> Option<Option<&'static str>> {
    let no_output = || row["type"] == "synthetic" && row["text"] == NO_VISIBLE_OUTPUT_TEXT;
    host_code(row)
        .map(Some)
        .or_else(|| no_output().then_some(None))
}

/// The role the model sees a row in, or `None` for a row OpenCode never sends: its
/// compaction markers, idle and agent-switch rows, and background shell runs.
pub fn model_role(row: &Value) -> Option<&'static str> {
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
    fn tool_output_pointers(&self, stored: &Value) -> Vec<String> {
        if stored["type"] != "assistant" {
            return Vec::new();
        }
        stored["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, part)| part["type"] == "tool" && part["state"].get("content").is_some())
            .map(|(index, _)| format!("/content/{index}/state/content"))
            .collect()
    }

    fn omit_unindexed_tool_media(&self, stored: &Value, rendered: &mut Value) {
        for (item, shown) in super::paired_items(stored, rendered, "content") {
            if item["type"] != "tool" {
                continue;
            }
            let Some(state) = shown.get_mut("state") else {
                continue;
            };
            for (block, shown) in super::paired_items(&item["state"], state, "content") {
                if shown["uri"]["type"] == "media_ref" || shown["data"]["type"] == "media_ref" {
                    continue;
                }
                if let Some((_, mime, bytes)) = inline_media(block) {
                    *shown = super::tool_media_marker(&mime, &bytes);
                }
            }
        }
    }

    fn display_part_key(&self, value: &Value, part: &str) -> String {
        if value["type"] == "synthetic" && part == "text" {
            "0".into()
        } else {
            part.to_owned()
        }
    }
    fn host_parts(&self, value: &Value) -> Option<Vec<cortexkit_role_llm_runner::read::HostPart>> {
        Some(
            host_text(value)
                .into_iter()
                .map(|code| {
                    let part = cortexkit_role_llm_runner::read::HostPart::new("text");
                    match code {
                        Some(code) => part.with_host_code(code),
                        None => part,
                    }
                })
                .collect(),
        )
    }
    fn read_host_parts(
        &self,
        value: &Value,
    ) -> Option<Vec<cortexkit_role_llm_runner::read::HostPart>> {
        if value["type"] != "synthetic" || !value["text"].is_string() {
            return Some(Vec::new());
        }
        // Compaction recognizes only the fixed continuations; reads can mark the
        // remaining synthetic text without changing how the model sees the history.
        let fact = cortexkit_role_llm_runner::read::HostPart::new("text");
        Some(vec![match host_code(value) {
            Some(code) => fact.with_host_code(code),
            None => fact,
        }])
    }
    fn server_fallback_facts(&self, value: &Value) -> ServerFallbackFacts {
        if value["type"] != "assistant" {
            return ServerFallbackFacts::default();
        }
        let signatures = content(value)
            .iter()
            .enumerate()
            .filter_map(|(index, part)| {
                if part["type"] != "reasoning" {
                    return None;
                }
                Some((index, part["native"]["signature"].as_str()?))
            });
        // OpenCode's display row qualifies its model ID with the stored provider.
        ServerFallbackFacts::from_signatures(signatures, value["model"]["providerID"].as_str())
    }
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    /// OpenCode 2 stores the AI SDK's normalized reason as `finish` on each assistant row.
    fn finish_source(&self) -> Option<&'static str> {
        Some("ai-sdk")
    }

    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a> {
        #[cfg(any(test, feature = "test-seams"))]
        super::DECODES.set(super::DECODES.get() + 1);
        let role = model_role(value);
        let assistant = role == Some("assistant");
        let runner = value["metadata"][crate::runner::request_rides::RUNNER_ENTRY_KEY] == true;
        let created = value["time"]["created"].as_u64();
        let completed = value["time"]["completed"].is_number();
        let error = value.get("error").is_some_and(|error| !error.is_null());
        let finish = value["finish"].as_str();
        let mut usage = crate::runner::usage::step(value);
        if error && value["tokens"]["output"].as_f64().is_none_or(|n| n < 1.0) {
            // A reasoning count alone doesn't say how much other output was billed.
            usage.output_tokens = None;
        }
        let delivery = &value["metadata"][DELIVERY_KEY];
        let delivered_as = serde_json::from_value::<
            cortexkit_role_llm_runner::delivery_order::EntryDelivery,
        >(delivery.clone())
        .ok()
        .and_then(|delivered| serde_json::to_string(&delivered).ok());
        DecodedEntry {
            codec: &OpenCode2,
            value,
            // A row without a creation time is refused at ingest, never stored with a
            // made-up one.
            mid: created.and(value["id"].as_str()),
            role,
            parent_mid: None,
            // Runner-only entries (a delivered send or an empty final stand-in) have no
            // native row to fetch. A final stand-in is not another model step.
            origin: if runner { "runner" } else { "host" },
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
                host_request_id: None,
                host_message_id: None,
                assistant,
                errored: error,
                finish: finish.map(str::to_owned),
                step: assistant && completed && !runner,
                completed_step: assistant && completed && !error && !runner,
                provider: value["model"]["providerID"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                model: value["model"]["id"].as_str().unwrap_or_default().to_owned(),
                variant: value["model"]["variant"].as_str().map(str::to_owned),
                usage,
                step_timing: None,
                body_finished_at: value["time"]["completed"].as_u64(),
                reply_marker: value["time"]["firstToken"].is_number(),
                ..EntryFacts::none()
            },
            created: created.unwrap_or(0),
            finished_at: if assistant {
                value["time"]["completed"].as_u64()
            } else {
                created
            },
            native: delivery["mode"] != "tool_result" && !runner,
            // OpenCode writes a model or folder switch as its own row the model sees as a
            // user turn; nobody took a turn with it.
            turn: !matches!(
                value["type"].as_str(),
                Some("model-switched" | "location-switched")
            ),
            pictures: None,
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

    /// The stored row is the message as OpenCode 2's HTTP API serves it, the row its
    /// compaction mapping reads.
    fn numbered_parts(&self, value: &Value, _mid: &str, _written_at: u64) -> Option<u64> {
        count_numbered_parts(value, &crate::neutral::Known::default())
    }

    /// An OpenCode 2 tool item, by its `state.status`. OpenCode 2 finishes a reply only
    /// once its step's tools have answered, so an item a finished reply left neither
    /// completed nor failed was cut off with its step: one that was running may or may
    /// not have run, and one the model was still writing was never sent to a tool.
    fn length_calls<'a>(&self, value: &'a Value) -> super::LengthCalls<'a> {
        let mut calls = super::LengthCalls::default();
        for item in content(value).iter().filter(|item| item["type"] == "tool") {
            calls.has_tools = true;
            if incomplete_input(item) {
                calls.incomplete.extend(item["id"].as_str());
            }
        }
        calls
    }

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
                    Some("error") if value["finish"] == "length" && incomplete_input(item) => {
                        (CallState::NotExecuted, state.get("error"))
                    }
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

    /// A tool item holds its call and, once it settled, the result.
    fn held_results<'a>(&self, value: &'a Value) -> super::HeldResults<'a> {
        super::HeldResults {
            calls: content(value)
                .iter()
                .filter(|item| {
                    item["type"] == "tool"
                        && matches!(
                            item["state"]["status"].as_str(),
                            Some("completed" | "error")
                        )
                })
                .filter_map(|item| item["id"].as_str())
                .collect(),
            own: true,
        }
    }

    fn exposed(&self, value: &Value, _tag_rendered: bool) -> Value {
        value.clone()
    }

    fn describe(&self, value: &Value, _tag_rendered: bool) -> super::Description {
        let listed = described_parts(value);
        let parts: Vec<(String, &Value)> = listed
            .iter()
            .map(|(key, part)| (key.clone(), part.as_ref()))
            .collect();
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

pub(crate) fn count_numbered_parts(value: &Value, known: &crate::neutral::Known) -> Option<u64> {
    let entry = crate::neutral::opencode2::entry(0, value, 1, known).ok()?;
    Some(entry.as_ref().map_or(0, crate::neutral::numbered_parts))
}

fn incomplete_input(item: &Value) -> bool {
    item["state"]["status"] == "error" && item["state"]["error"]["type"] == "tool.input-incomplete"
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

/// A row's top-level parts as a descriptors read's part digests list them, in message
/// order, each with the JSON value its digest is taken over. The runner contract requires
/// one digest row for every native unit it counts for an OpenCode 2 row (its OpenCode 2
/// parts section, `serializer_profile::top_level_part_count`), and a reader refuses an
/// entry whose rows don't match that count. The keys are the part ids the rest of the
/// runner gives the same parts (`neutral::opencode2`, and the plugin's rendering):
/// - a user row: `skill:<i>` for each skill carrying text, then `text` when its text
///   isn't empty, then `file:<i>` for each attached file;
/// - an assistant row: each `content` item, keyed by its position;
/// - a synthetic, system or skill row: one `text` part, over the row's `text`;
/// - a location-switched row and a foreground shell row: one `text` part, over the text
///   the contract has the model see for it, since the row holds that text in no single
///   member (a malformed row the contract can't project is digested as `null`, keeping
///   the count);
/// - a model-switched row, a background shell row and the rows OpenCode never sends
///   (compaction markers, idle and agent-switch rows): no parts.
///
/// Only reads see this list. The positions [`parts`] gives stay as stored rows were
/// written.
fn described_parts(row: &Value) -> Vec<(String, Cow<'_, Value>)> {
    let text = |value| vec![("text".to_owned(), value)];
    match row["type"].as_str() {
        Some("assistant") => parts(row)
            .into_iter()
            .map(|(key, part)| (key, Cow::Borrowed(part)))
            .collect(),
        Some("user") => {
            let skills = row["skills"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
                .filter(|(_, skill)| skill["text"].is_string())
                .map(|(index, skill)| (format!("skill:{index}"), Cow::Borrowed(skill)));
            let own = row["text"]
                .as_str()
                .filter(|text| !text.is_empty())
                .map(|_| ("text".to_owned(), Cow::Borrowed(&row["text"])));
            let files = parts(row)
                .into_iter()
                .map(|(key, file)| (key, Cow::Borrowed(file)));
            skills.chain(own).chain(files).collect()
        }
        Some("synthetic" | "system" | "skill") => text(Cow::Borrowed(&row["text"])),
        Some("shell") if row["metadata"]["background"] == true => Vec::new(),
        Some("location-switched" | "shell") => text(Cow::Owned(
            cortexkit_role_llm_runner::serializer_profile::opencode_v2_projected_content(row)
                .ok()
                .and_then(|units| units.as_array()?.first().cloned())
                .unwrap_or(Value::Null),
        )),
        _ => Vec::new(),
    }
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
mod described_parts_tests {
    use super::*;
    use cortexkit_role_llm_runner::read::descriptors::PartDigest;
    use cortexkit_role_llm_runner::read::ReadMessage;
    use serde_json::json;

    /// `row` described and served as a descriptors read serves it, checked the way a
    /// provider checks an entry (`check_descriptor_rows` under the OpenCode 2 profile),
    /// with the part rows the record stores, which must be the ones the read serves.
    fn checked(row: &Value) -> Vec<(String, String)> {
        let (described, stored, _) = OpenCode2.describe(row, false).unwrap();
        let served: Vec<(String, String)> = described
            .part_digests
            .iter()
            .map(|part| (part.part.clone(), part.digest.clone()))
            .collect();
        let listed: Vec<(String, String)> = stored
            .iter()
            .map(|part| (part.part.clone(), part.digest.clone()))
            .collect();
        assert_eq!(
            listed, served,
            "the record stores other parts than it serves"
        );
        let mut read =
            ReadMessage::new(1, row["id"].as_str().unwrap(), described.serve(0).unwrap());
        read.digest = Some(described.digest.clone());
        // The descriptor code's part digests, in the contract's own type: both serialize
        // as `{part, digest}`.
        read.part_digests = Some(
            served
                .iter()
                .map(|(part, digest)| {
                    serde_json::from_value(json!({"part": part, "digest": digest})).unwrap()
                })
                .collect(),
        );
        read.check_descriptor_rows(crate::compaction::OPENCODE2_SERIALIZER_PROFILE)
            .unwrap_or_else(|error| panic!("{error}: {row}"));
        served
    }

    fn digests(parts: &[(&str, &Value)]) -> Vec<(String, String)> {
        parts
            .iter()
            .map(|(part, value)| {
                let digest = PartDigest::new(*part, value);
                (digest.part, digest.digest)
            })
            .collect()
    }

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
        assert_eq!(
            checked(&row),
            digests(&[
                ("skill:0", &row["skills"][0]),
                ("text", &row["text"]),
                ("file:0", &row["files"][0]),
            ])
        );

        let mut bare = row.clone();
        bare["text"] = json!("");
        let ids: Vec<String> = checked(&bare).into_iter().map(|(part, _)| part).collect();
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

    /// A user row with only text has that one part; one with none, such as an empty
    /// prompt, has no parts.
    #[test]
    fn a_user_rows_text_alone_is_its_one_part() {
        let row = json!({"id": "msg_u", "type": "user", "time": {"created": 1},
            "text": "Hello."});
        assert_eq!(checked(&row), digests(&[("text", &row["text"])]));
        let empty = json!({"id": "msg_e", "type": "user", "time": {"created": 1}, "text": ""});
        assert_eq!(checked(&empty), []);
    }

    /// A text too large to serve inline is served as a `text_ref`; the part is still
    /// counted and digested over the inline text.
    #[test]
    fn a_large_notice_text_is_still_its_one_part() {
        let row = json!({"id": "msg_s", "type": "synthetic", "time": {"created": 1},
            "text": "x".repeat(300 * 1024)});
        assert_eq!(checked(&row), digests(&[("text", &row["text"])]));
        let (described, _, _) = OpenCode2.describe(&row, false).unwrap();
        assert_eq!(described.serve(0).unwrap()["text"]["type"], "text_ref");
    }

    /// A synthetic row (a template send the model reads as user text) is one `text` part,
    /// over the row's text.
    #[test]
    fn a_synthetic_row_is_one_text_part() {
        let row = json!({"id": "msg_s", "type": "synthetic", "time": {"created": 1},
            "text": "A notice."});
        assert_eq!(checked(&row), digests(&[("text", &row["text"])]));
    }

    /// A system row (OpenCode's instructions notice) is one `text` part, over its text.
    #[test]
    fn a_system_row_is_one_text_part() {
        let row = json!({"id": "msg_y", "type": "system", "time": {"created": 1},
            "text": "<context key=\"k\">\nInstructions.\n</context>",
            "description": "Instructions updated: api/k",
            "metadata": {"notice": "instructions", "instructionSources": ["api/k"]}});
        assert_eq!(checked(&row), digests(&[("text", &row["text"])]));
    }

    /// A skill row (a skill activated in the session) is one `text` part, over its text,
    /// even when that text is empty.
    #[test]
    fn a_skill_row_is_one_text_part() {
        let row = json!({"id": "msg_k", "type": "skill", "time": {"created": 1},
            "skill": "fixture", "name": "fixture", "text": "Skill text."});
        assert_eq!(checked(&row), digests(&[("text", &row["text"])]));
        let mut empty = row.clone();
        empty["text"] = json!("");
        assert_eq!(checked(&empty), digests(&[("text", &json!(""))]));
    }

    /// A location-switched row is one `text` part, over the text the model sees for it:
    /// the row holds the new folder, not the sentence naming it.
    #[test]
    fn a_location_switched_row_is_one_text_part() {
        let row = json!({"id": "msg_l", "type": "location-switched", "time": {"created": 1},
            "location": {"directory": "/work/next"}});
        let seen = json!({"type": "text",
            "text": "The working directory has been changed to /work/next."});
        assert_eq!(checked(&row), digests(&[("text", &seen)]));
    }

    /// A foreground shell row is one `text` part, over the text the model sees for it,
    /// made of the command and its output. A background shell is never sent: no parts.
    #[test]
    fn a_foreground_shell_row_is_one_text_part_and_a_background_one_none() {
        let row = json!({"id": "msg_h", "type": "shell", "time": {"created": 1, "completed": 2},
            "shellID": "sh_1", "command": "echo hi", "status": "exited", "exit": 0,
            "output": {"output": "hi\n", "cursor": 3, "size": 3, "truncated": false}});
        let seen = json!({"type": "text", "text":
            "The following shell command was executed by the user:\n\nCommand:\necho hi\n\nOutput:\nhi\n"});
        assert_eq!(checked(&row), digests(&[("text", &seen)]));
        let mut background = row.clone();
        background["metadata"] = json!({"background": true});
        assert_eq!(checked(&background), []);
    }

    /// A model-switched row is an entry the contract counts no parts for, whatever the
    /// session's model.
    #[test]
    fn a_model_switched_row_has_no_parts() {
        let row = json!({"id": "msg_m", "type": "model-switched", "time": {"created": 1},
            "model": {"id": "m", "providerID": "p"}});
        assert_eq!(checked(&row), []);
    }

    /// An assistant row's parts are its content items by position, every slot counted.
    #[test]
    fn an_assistant_rows_parts_are_its_content_items_by_position() {
        let row = json!({"id": "msg_a", "type": "assistant", "time": {"created": 1, "completed": 2},
            "content": [{"type": "reasoning", "text": "hm"}, {"type": "text", "text": ""},
                {"type": "text", "text": "Done."}]});
        assert_eq!(
            checked(&row),
            digests(&[
                ("0", &row["content"][0]),
                ("1", &row["content"][1]),
                ("2", &row["content"][2]),
            ])
        );
    }
}
