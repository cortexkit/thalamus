//! Temporary Broca `session.read` projection until `session.history` serves display rows.
//! The llm-runner contract's display form will replace this decoder; its current
//! Anthropic/OpenCode projections do not cover Broca entries.
//! Ported from prefrontal-core at a13318fba1581db2776e91f4954744f35dbbbef6
//! (`llm_runner_consumer::{mod,runtime,full_message}`), without runner dependencies.

use std::collections::{HashMap, VecDeque};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::source::{ReadError, Row};

const ARGUMENT_BYTES: usize = 2_048;

#[derive(Deserialize)]
struct Entry {
    mid: String,
    ordinal: Option<u64>,
    message: Message,
    #[serde(
        default,
        alias = "createdAtMs",
        alias = "created_at",
        alias = "createdAt",
        alias = "timestampMs",
        alias = "timestamp_ms"
    )]
    created_at_ms: Option<i64>,
    #[serde(default)]
    written_at: Option<i64>,
    #[serde(default, alias = "completedAtMs", alias = "completed_at")]
    completed_at_ms: Option<i64>,
    #[serde(default)]
    client_message_id: Option<String>,
}

#[derive(Deserialize)]
struct Message {
    role: String,
    #[serde(default)]
    content: Vec<Value>,
    #[serde(
        default,
        alias = "createdAtMs",
        alias = "created_at",
        alias = "createdAt",
        alias = "timestampMs",
        alias = "timestamp_ms"
    )]
    created_at_ms: Option<i64>,
    #[serde(default, alias = "completedAtMs", alias = "completed_at")]
    completed_at_ms: Option<i64>,
    #[serde(default)]
    client_message_id: Option<String>,
}

enum Part {
    Text(String),
    Reasoning(String),
    Injected(String),
    Call { name: String, input: Value },
    Result { content: Value, is_error: bool },
    File { index: usize, raw: Value },
    Unknown(Value),
}

struct Parsed {
    entry: Entry,
    parts: Vec<Part>,
    ids: HashMap<usize, String>,
}

/// Decode a complete observed range before selecting app pages, so a tool result
/// on the following source page can still decorate its issuing call.
pub fn rows(entries: &[Value], full: bool) -> Result<Vec<Row>, ReadError> {
    let mut parsed = Vec::with_capacity(entries.len());
    let mut failures = HashMap::new();
    for (index, raw) in entries.iter().enumerate() {
        match serde_json::from_value::<Entry>(raw.clone()) {
            Ok(entry) if !entry.mid.is_empty() => {
                let mut parts = Vec::new();
                let mut ids = HashMap::new();
                for (part_index, value) in entry.message.content.iter().cloned().enumerate() {
                    let call_id = tool_call_id(&value);
                    if let Some(part) = decode_part(value, part_index) {
                        if matches!(part, Part::Call { .. } | Part::Result { .. }) {
                            if let Some(id) = call_id {
                                ids.insert(parts.len(), id);
                            }
                        }
                        parts.push(part);
                    }
                }
                parsed.push(Some(Parsed { entry, parts, ids }));
            }
            _ => {
                // A broken payload must remain visible, but an identity cannot be invented.
                let mid = raw["mid"]
                    .as_str()
                    .filter(|mid| !mid.is_empty())
                    .ok_or_else(|| {
                        ReadError::new("identity_unsupported", "Broca transcript entry has no mid")
                    })?;
                let ordinal = match raw.get("ordinal") {
                    None | Some(Value::Null) => None,
                    Some(value) => Some(value.as_u64().ok_or_else(|| {
                        ReadError::new(
                            "identity_unsupported",
                            format!("Broca entry {mid} has invalid ordinal {value}; expected u64"),
                        )
                    })?),
                };
                failures.insert(index, Row {
                    mid: mid.into(), ordinal, written_at: timestamp(raw),
                    display: json!({"role":"unknown", "text":"[Unreadable transcript entry]", "unreadable":true,
                        "blockSummaries":[], "parts":[{"type":"text", "text":"[Unreadable transcript entry]"}]}),
                });
                parsed.push(None);
            }
        }
    }
    let outcomes = tool_outcomes(&parsed, full);
    Ok(parsed
        .into_iter()
        .enumerate()
        .map(|(index, message)| match message {
            Some(message) => project(message, index, &outcomes, full),
            None => failures.remove(&index).expect("unreadable row retained"),
        })
        .collect())
}

fn tool_call_id(value: &Value) -> Option<String> {
    value
        .get("tool_call_id")
        .or_else(|| value.get("toolCallId"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

fn decode_part(value: Value, index: usize) -> Option<Part> {
    let text_part = |text: String| {
        if text.trim_start().starts_with("<system-reminder>") {
            Part::Injected(text)
        } else {
            Part::Text(text)
        }
    };
    match value {
        Value::String(text) => Some(text_part(text)),
        Value::Object(map) => {
            let kind = map
                .get("type")
                .or_else(|| map.get("kind"))
                .and_then(Value::as_str);
            let part = match kind {
                Some("text") | None => map
                    .get("text")
                    .and_then(Value::as_str)
                    .map(|text| text_part(text.into()))
                    .unwrap_or_else(|| Part::Unknown(Value::Object(map.clone()))),
                Some("reasoning") => map
                    .get("text")
                    .and_then(Value::as_str)
                    .map(|text| Part::Reasoning(text.into()))
                    .unwrap_or_else(|| Part::Unknown(Value::Object(map.clone()))),
                // Encrypted reasoning is private metadata, never a text fallback.
                Some("redacted_reasoning") => return None,
                Some("injected" | "system-reminder") => Part::Injected(
                    map.get("text")
                        .or_else(|| map.get("content"))
                        .map(body)
                        .unwrap_or_else(|| body(&Value::Object(map.clone()))),
                ),
                Some("file" | "artifact") => Part::File {
                    index,
                    raw: Value::Object(map),
                },
                Some("tool_call") => Part::Call {
                    name: map
                        .get("name")
                        .or_else(|| map.get("tool_name"))
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .into(),
                    input: map.get("input").cloned().unwrap_or(Value::Null),
                },
                Some("tool_result") => Part::Result {
                    content: map
                        .get("content")
                        .or_else(|| map.get("output"))
                        .cloned()
                        .unwrap_or(Value::Null),
                    is_error: map
                        .get("is_error")
                        .or_else(|| map.get("isError"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                },
                Some("turn_end") => return None,
                Some(_) => Part::Unknown(Value::Object(map)),
            };
            Some(part)
        }
        other => Some(Part::Unknown(other)),
    }
}

struct Outcome {
    content: Value,
    is_error: bool,
}

fn tool_outcomes(messages: &[Option<Parsed>], full: bool) -> HashMap<(usize, usize), Outcome> {
    let mut unanswered: VecDeque<(usize, usize, Option<&str>)> = VecDeque::new();
    let mut outcomes = HashMap::new();
    for (index, message) in messages
        .iter()
        .enumerate()
        .filter_map(|(i, m)| m.as_ref().map(|m| (i, m)))
    {
        for (part_index, part) in message.parts.iter().enumerate() {
            let id = message.ids.get(&part_index).map(String::as_str);
            match part {
                Part::Call { .. } => unanswered.push_back((index, part_index, id)),
                Part::Result { content, is_error } => {
                    let slot = match id {
                        Some(id) => unanswered
                            .iter()
                            .position(|(_, _, call)| *call == Some(id))
                            .or_else(|| {
                                (!full)
                                    .then(|| {
                                        unanswered.iter().position(|(_, _, call)| call.is_none())
                                    })
                                    .flatten()
                            }),
                        None => (!unanswered.is_empty()).then_some(0),
                    };
                    if let Some(slot) = slot {
                        let (call_message, call_part, _) =
                            unanswered.remove(slot).expect("pending call");
                        outcomes.insert(
                            (call_message, call_part),
                            Outcome {
                                content: content.clone(),
                                is_error: *is_error,
                            },
                        );
                    }
                }
                _ => {}
            }
        }
    }
    outcomes
}

fn project(
    message: Parsed,
    index: usize,
    outcomes: &HashMap<(usize, usize), Outcome>,
    full: bool,
) -> Row {
    let text = message
        .parts
        .iter()
        .filter_map(|part| match part {
            Part::Text(text) | Part::Injected(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<String>();
    let mut parts = Vec::new();
    let mut calls = Vec::new();
    let mut summaries = Vec::new();
    let mut incomplete = Vec::new();
    for (part_index, part) in message.parts.iter().enumerate() {
        let value = match part {
            Part::Text(text) => json!({"type":"text", "text":text}),
            Part::Reasoning(text) => json!({"type":"reasoning", "text":text}),
            Part::Injected(text) => json!({"type":"injected", "text":text}),
            Part::Call { name, input } => {
                let name = if name.is_empty() && !full {
                    "unknown"
                } else {
                    name
                };
                let serialized = if input.is_null() {
                    "{}".into()
                } else {
                    body(input)
                };
                let arguments = if full {
                    serialized.as_str()
                } else {
                    truncate(&serialized, ARGUMENT_BYTES)
                };
                let truncated = arguments.len() < serialized.len();
                let mut value = json!({"type":"tool", "tool":name, "arguments":arguments, "argumentsTruncated":truncated});
                if full {
                    value["arguments"] = input.clone();
                }
                let mut call =
                    json!({"name":name, "arguments":arguments, "argumentsTruncated":truncated});
                if let Some(outcome) = outcomes.get(&(index, part_index)) {
                    value["outputBytes"] = json!(body(&outcome.content).len());
                    call["outputBytes"] = value["outputBytes"].clone();
                    if outcome.is_error {
                        value["isError"] = json!(true);
                    }
                    if full {
                        value["content"] = json!(result_text(&outcome.content));
                        value["isError"] = json!(outcome.is_error);
                    }
                } else if full {
                    incomplete.push(name.to_string());
                }
                calls.push(call);
                summaries.push(name.to_string());
                value
            }
            Part::Result { content, is_error } if full => {
                json!({"type":"tool", "content":result_text(content), "isError":is_error})
            }
            Part::Result { .. } => continue,
            Part::File { .. } | Part::Unknown(_) if full => continue,
            Part::File { index, raw } => file_part(*index, raw),
            Part::Unknown(raw) => json!({"type":"text", "text":body(raw)}),
        };
        parts.push(value);
    }
    let files: Vec<Value> = parts
        .iter()
        .filter(|part| part["type"] == "file")
        .map(|part| {
            let mut descriptor = part.clone();
            descriptor
                .as_object_mut()
                .expect("file object")
                .remove("type");
            descriptor
        })
        .collect();
    let mut display = json!({"role":message.entry.message.role, "text":text, "blockSummaries":summaries, "parts":parts});
    if !calls.is_empty() {
        display["toolCalls"] = json!(calls);
    }
    if !files.is_empty() {
        display["files"] = json!(files);
    }
    if !incomplete.is_empty() {
        display["fullContentUnavailable"] = json!(format!(
            "matching tool result not retained or not yet recorded for {}",
            incomplete.join(", ")
        ));
    }
    if let Some(at) = message
        .entry
        .completed_at_ms
        .or(message.entry.message.completed_at_ms)
    {
        display["completedAtMs"] = json!(at);
    }
    if let Some(id) = message
        .entry
        .client_message_id
        .or(message.entry.message.client_message_id)
    {
        display["clientMessageId"] = json!(id);
    }
    Row {
        mid: message.entry.mid,
        ordinal: message.entry.ordinal,
        written_at: message
            .entry
            .created_at_ms
            .or(message.entry.message.created_at_ms)
            .or(message.entry.written_at),
        display,
    }
}

fn file_part(index: usize, raw: &Value) -> Value {
    let pointer = raw
        .get("artifact")
        .filter(|value| value.is_object())
        .unwrap_or(raw);
    let mut descriptor = json!({"type":"file", "partIndex":index});
    for (field, snake) in [
        ("mime", "mime"),
        ("filename", "filename"),
        ("attachmentId", "attachment_id"),
        ("artifactId", "artifact_id"),
        ("title", "title"),
    ] {
        if let Some(value) = pointer
            .get(field)
            .or_else(|| pointer.get(snake))
            .or_else(|| raw.get(field))
            .or_else(|| raw.get(snake))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
        {
            descriptor[field] = json!(value);
        }
    }
    for (field, snake) in [
        ("byteCount", "byte_count"),
        ("width", "width"),
        ("height", "height"),
    ] {
        if let Some(value) = pointer
            .get(field)
            .or_else(|| pointer.get(snake))
            .or_else(|| raw.get(field))
            .or_else(|| raw.get(snake))
            .and_then(Value::as_u64)
        {
            descriptor[field] = json!(value);
        }
    }
    if let Some(value) = pointer
        .get("sealed")
        .or_else(|| raw.get("sealed"))
        .and_then(Value::as_bool)
    {
        descriptor["sealed"] = json!(value);
    }
    descriptor
}

fn timestamp(raw: &Value) -> Option<i64> {
    [
        "created_at_ms",
        "createdAtMs",
        "created_at",
        "createdAt",
        "timestampMs",
        "timestamp_ms",
        "written_at",
    ]
    .into_iter()
    .find_map(|key| raw.get(key).and_then(Value::as_i64))
}

fn body(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        _ => value.to_string(),
    }
}

fn result_text(value: &Value) -> String {
    match value {
        Value::Array(blocks) => blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect(),
        other => body(other),
    }
}

fn truncate(value: &str, cap: usize) -> &str {
    let mut end = value.len().min(cap);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(content: Value) -> Value {
        json!({"mid":"m12", "ordinal":12, "message":{"role":"assistant", "content":content}})
    }

    #[test]
    fn broca_tool_call_page_vector_matches_opencode_shape_without_result_bodies() {
        let vector: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/broca/broca-tool-calls-v1.json"
        ))
        .unwrap();
        let mapped = rows(
            vector["brocaSessionRead"]["messages"].as_array().unwrap(),
            false,
        )
        .unwrap();
        let actual: Vec<Value> = mapped
            .into_iter()
            .map(|row| {
                let mut value = row.display;
                value["messageId"] = json!(row.mid);
                value["ordinal"] = json!(row.ordinal);
                value
            })
            .collect();
        assert_eq!(json!(actual), vector["reply"]["messages"]);
        let serialized = json!(actual).to_string();
        assert!(!serialized.contains("RESULT-BODY"));
        assert!(!serialized.contains("\"content\""));
    }

    #[test]
    fn captured_broca_tool_blocks_serve_name_args_and_error_flag_without_body() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/broca/broca-session-read-tool-blocks-live.json"
        ))
        .unwrap();
        let mapped = rows(fixture["response"]["messages"].as_array().unwrap(), false).unwrap();
        let turn = &mapped[0].display;
        assert_eq!(mapped[0].ordinal, Some(8));
        assert_eq!(turn["blockSummaries"], json!(["read"]));
        let part = &turn["parts"][0];
        assert_eq!(part["tool"], "read");
        assert_eq!(part["argumentsTruncated"], false);
        let arguments: Value = serde_json::from_str(part["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(arguments["filePath"], ".");
        assert_eq!(part["isError"], true);
        assert_eq!(
            part["outputBytes"],
            json!({"kind":"error", "message":"tool plane unavailable"})
                .to_string()
                .len()
        );
        assert_eq!(turn["toolCalls"][0]["outputBytes"], part["outputBytes"]);
        assert_eq!(mapped[1].display["parts"], json!([]));
        assert!(
            !json!(mapped.iter().map(|row| &row.display).collect::<Vec<_>>())
                .to_string()
                .contains("tool plane unavailable")
        );
    }

    #[test]
    fn runner_parts_cap_arguments_drop_result_bodies_and_name_unknown_raw_kinds() {
        let large_body = "é".repeat(9_000);
        let mapped = rows(
            &[entry(json!([
                {"type":"tool_call", "name":"search", "input":{"query":"é".repeat(3_000)}},
                {"type":"tool_result", "content":large_body},
                {"type":"tool_result", "content":large_body, "is_error":true},
                {"type":"provider_trace", "trace":"opaque"},
            ]))],
            false,
        )
        .unwrap();
        let turn = &mapped[0].display;
        assert_eq!(turn["blockSummaries"], json!(["search"]));
        let parts = turn["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 2);
        assert!(parts[0]["arguments"].as_str().unwrap().len() <= ARGUMENT_BYTES);
        assert_eq!(parts[0]["argumentsTruncated"], true);
        assert_eq!(parts[0]["outputBytes"], large_body.len());
        assert!(parts[0].get("isError").is_none());
        assert_eq!(turn["toolCalls"][0]["arguments"], parts[0]["arguments"]);
        assert_eq!(
            parts[1],
            json!({"type":"text", "text":"{\"trace\":\"opaque\",\"type\":\"provider_trace\"}"})
        );
        assert!(!turn.to_string().contains(&large_body));
    }

    #[test]
    fn unified_runner_projection_carries_reasoning_tool_file_and_injected_parts() {
        let mapped = rows(&[entry(json!([
            {"type":"text", "text":"visible"}, {"type":"reasoning", "text":"because"},
            {"type":"tool_call", "name":"read", "input":{"filePath":"README.md"}},
            {"type":"tool_result", "content":"ok"},
            {"type":"injected", "text":"<system-reminder>hide me</system-reminder>"},
            {"type":"file", "mime":"image/png", "filename":"proof.png", "byteCount":12, "width":3, "height":2},
            {"type":"redacted_reasoning", "data":"encrypted"},
        ]))], false).unwrap();
        let parts = mapped[0].display["parts"].as_array().unwrap();
        assert_eq!(
            parts
                .iter()
                .map(|part| part["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["text", "reasoning", "tool", "injected", "file"]
        );
        assert_eq!(parts[1]["text"], "because");
        assert_eq!(parts[2]["outputBytes"], 2);
        assert_eq!(parts[4]["width"], 3);
        assert_eq!(mapped[0].display["files"][0]["partIndex"], 5);
        assert!(!mapped[0].display.to_string().contains("encrypted"));
    }

    #[test]
    fn timestamps_client_ids_unreadable_entries_and_missing_identity_are_explicit() {
        let mut raw = entry(json!(["answer"]));
        raw["message"]["createdAtMs"] = json!(700);
        raw["created_at_ms"] = json!(710);
        raw["message"]["completed_at"] = json!(720);
        raw["client_message_id"] = json!("phone-id");
        let mapped = rows(&[raw], false).unwrap();
        assert_eq!(mapped[0].written_at, Some(710));
        assert_eq!(mapped[0].display["completedAtMs"], 720);
        assert_eq!(mapped[0].display["clientMessageId"], "phone-id");
        let broken = json!({"mid":"broken", "ordinal":13, "message":{"content":false}});
        let mapped = rows(&[entry(json!([])), broken], false).unwrap();
        assert_eq!(mapped.len(), 2);
        assert_eq!(mapped[1].mid, "broken");
        assert_eq!(mapped[1].display["unreadable"], true);
        assert_eq!(
            rows(&[json!({"ordinal":14})], false).unwrap_err().code,
            "identity_unsupported"
        );
        let error = rows(&[json!({"mid":"m", "ordinal":"not-an-ordinal"})], false).unwrap_err();
        assert!(error.message.contains("not-an-ordinal") && error.message.contains("u64"));
    }

    #[test]
    fn exact_content_is_not_capped_and_pairs_results_by_id() {
        let input = json!({"query":"é".repeat(3_000)});
        let result = "result".repeat(4_000);
        let mapped = rows(
            &[entry(json!([
                {"type":"tool_call", "tool_call_id":"a", "name":"read", "input":input},
                {"type":"tool_result", "tool_call_id":"a", "output":result, "is_error":true},
            ]))],
            true,
        )
        .unwrap();
        assert_eq!(mapped[0].display["parts"][0]["arguments"], input);
        assert_eq!(mapped[0].display["parts"][0]["argumentsTruncated"], false);
        assert_eq!(mapped[0].display["parts"][0]["content"], result);
        assert_eq!(mapped[0].display["parts"][0]["isError"], true);
    }

    #[test]
    fn exact_arguments_keep_json_null_and_array_results_keep_only_text_blocks() {
        let mapped = rows(&[entry(json!([
            {"type":"tool_call", "name":"read", "input":null},
            {"type":"tool_result", "content":[{"type":"text", "text":"first"}, {"type":"image", "data":"private"}, {"type":"text", "text":"second"}]},
            {"type":"provider_trace", "trace":"unknown"},
            {"type":"file", "artifact_id":"artifact"},
        ]))], true).unwrap();
        let parts = mapped[0].display["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 2);
        assert!(parts[0]["arguments"].is_null());
        assert_eq!(parts[0]["content"], "firstsecond");
        assert_eq!(parts[1]["content"], "firstsecond");
        assert!(mapped[0].display.get("fullContentUnavailable").is_none());
        let missing = rows(&[entry(json!([{"type":"tool_call", "name":"read"}]))], true).unwrap();
        assert!(missing[0].display["fullContentUnavailable"]
            .as_str()
            .unwrap()
            .ends_with("for read"));
    }
}
