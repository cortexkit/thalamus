//! `session.read`, `session.head`, `run.status` and `run.result`, backed by transcript
//! rows and the runner's stored facts about sessions and runs.
//!
//! Each page entry has a runner envelope and a `message` body. The body uses the raw row
//! when no read-time projection applies. A read can also render attachments, suppress
//! Pi image notes, or replace payloads with references.
use super::call_identity::Dispatched;
use super::closed::read::{not_requested, ClosedRows, Form, Members, Span, Start};
use super::harness_move::border::{self, Border, Wanted};
use super::*;
use cortexkit_role_llm_runner::{
    read::{
        descriptors::{PartDigest, DESCRIPTOR_MESSAGE_MAX},
        HeadMeta, LastRunState, MediaMode, ReadMode, ReadRequest, RunAttribution,
        ToolCallAttribution,
    },
    run::{
        FinalMessage, RunError, RunReason, RunResult, RunResultRequest, RunStatus, RunStatusRequest,
    },
};
use serde_json::value::RawValue;
use thalamus_harness::contract::DeliveryId;

mod by_number;
pub(super) mod kept;
mod moved;
mod role;
pub(super) mod sealed;
pub(super) mod sealed_first;

/// The transport frame limit a complete reply must fit, header included.
pub const FRAME_LIMIT: u64 = cortexkit_role_llm_runner::TRANSPORT_FRAME_LIMIT as u64;
pub(super) const FRAME_HEADER: u64 = 21;
pub(super) const DEFAULT_LIMIT: u64 = 50;
pub(super) const MAX_LIMIT: u64 = 500;
/// Room a descriptors page keeps for its own members (`history_version`, `head`,
/// `next_from_ordinal`) beside its entries.
const PAGE_ENVELOPE_ROOM: usize = 64 * 1024;
/// The most stored bytes of entry bodies a descriptors page reads from the harness in
/// one batch, so a page of large entries is never held in memory whole.
const DESCRIBED_BATCH_BYTES: usize = 16 * 1024 * 1024;
/// A page that takes longer than this to build is logged with where the time went.
const SLOW_PAGE: std::time::Duration = std::time::Duration::from_secs(1);

/// The ordinals of a descriptors page's next batch of entries, from `sizes` (each entry's
/// stored size, in page order): the first, then as many more as fit
/// [`DESCRIBED_BATCH_BYTES`] together. It stops before an entry the store no longer holds.
fn described_batch(sizes: &[(u64, Option<usize>)]) -> Vec<u64> {
    let mut batch = Vec::new();
    let mut total = 0usize;
    for &(ordinal, size) in sizes {
        let Some(size) = size else { break };
        if !batch.is_empty() && total + size > DESCRIBED_BATCH_BYTES {
            break;
        }
        batch.push(ordinal);
        total += size;
    }
    batch
}

/// The ordinals of the next batch of a page that serves bodies, from `sizes` (as in
/// [`described_batch`]): as many entries as fit `room` stored bytes together, one at least. An
/// entry too large for a frame ends the batch, or makes it empty: it is read alone.
fn body_batch(sizes: &[(u64, Option<usize>)], room: usize) -> Vec<u64> {
    let mut batch = Vec::new();
    let mut total = 0usize;
    for &(ordinal, size) in sizes {
        let Some(size) = size else { break };
        if size as u64 + FRAME_HEADER > FRAME_LIMIT || (!batch.is_empty() && total + size > room) {
            break;
        }
        batch.push(ordinal);
        total += size;
    }
    batch
}

/// How many stored bytes to read next for a page with room for `left` more served bytes, when
/// its entries so far had `stored` bytes and are served in `served`. A message with pictures is
/// served far smaller than it is stored, so a chat full of them needs many more stored bytes
/// than the page holds.
fn batch_room(left: usize, stored: usize, served: usize) -> usize {
    let shrunk = (stored / served.max(1)).max(1);
    left.saturating_mul(shrunk)
        .min(DESCRIBED_BATCH_BYTES)
        .max(left)
}

/// What the runner reads from one host row; the row's bytes are kept beside it.
#[derive(Clone)]
pub struct Row {
    pub raw: Box<RawValue>,
    pub id: String,
    pub role: String,
    pub parent: Option<String>,
    pub time: Value,
    pub finish: Option<String>,
    pub error: Option<Value>,
    pub completed: bool,
    pub summary: bool,
    /// OpenCode's native compaction record: a summary or the user message carrying a
    /// `compaction` part.
    pub marker: bool,
    pub text: Vec<String>,
    pub tool_calls: Vec<String>,
    /// The reply asked for a tool call the host runs for the model, so the model needs
    /// another step for its result. A call the provider ran itself needs none.
    pub calls_host_tools: bool,
}

pub fn parse_rows(raw: Vec<Box<RawValue>>) -> Vec<Row> {
    raw.into_iter()
        .map(|raw| {
            let value: Value = serde_json::from_str(raw.get()).unwrap_or(Value::Null);
            row_of(raw, &value, String::new())
        })
        .collect()
}

/// `raw`, whose decoded form is `value`, as a row. A body that names its own id keeps it, so a
/// stored body missing its id still shows as one; a body that names none
/// (`EntryCodec::ids_from_index`) takes `id`.
fn row_of(raw: Box<RawValue>, value: &Value, id: String) -> Row {
    if gemini_body(value) {
        return gemini_row(raw, value);
    }
    if anthropic_body(value) {
        return anthropic_row(raw, value, id);
    }
    if value["type"].is_string() {
        // Every Pi journal entry carries its RFC 3339 `timestamp`; an OpenCode 2
        // row carries `time` in epoch milliseconds instead.
        if value["timestamp"].is_string() {
            return pi_row(raw, value);
        }
        return opencode2_row(raw, value);
    }
    // No host's row has any other shape: only OpenCode 1's messages kept their
    // facts under `info`. Such a row reads as nothing at all.
    Row {
        id: String::new(),
        role: String::new(),
        parent: None,
        time: Value::Null,
        finish: None,
        error: None,
        completed: false,
        summary: false,
        marker: false,
        text: Vec::new(),
        tool_calls: Vec::new(),
        calls_host_tools: false,
        raw,
    }
}

/// Whether `value` is an `anthropic-messages` body: a bare `{role, content}` message, with
/// no `type` (Pi, OpenCode 2).
fn anthropic_body(value: &Value) -> bool {
    value.get("type").is_none() && value["role"].is_string() && !gemini_body(value)
}

/// Whether `value` is a `gemini-steps` body: one stored step of Antigravity's agent.
pub(super) fn gemini_body(value: &Value) -> bool {
    value["stepDigest"].is_string() && value["parts"].is_array()
}

fn gemini_row(raw: Box<RawValue>, value: &Value) -> Row {
    let role = match value["role"].as_str().unwrap_or_default() {
        "model" => "assistant",
        role => role,
    };
    let parts = value["parts"].as_array().into_iter().flatten();
    let tool_calls: Vec<_> = parts
        .clone()
        .filter_map(|part| part["functionCall"]["id"].as_str().map(str::to_owned))
        .collect();
    Row {
        id: value["id"].as_str().unwrap_or_default().into(),
        role: role.into(),
        parent: None,
        time: json!({"created":value["createdAt"],"completed":value["finishedAt"]}),
        finish: None,
        error: None,
        completed: value["status"] == 3 && value["finishedAt"].is_u64(),
        summary: false,
        marker: value["kind"] == "checkpoint",
        text: parts
            .filter(|part| part["thought"] != true)
            .filter_map(|part| part["text"].as_str().map(str::to_owned))
            .collect(),
        calls_host_tools: !tool_calls.is_empty(),
        tool_calls,
        raw,
    }
}

#[cfg(test)]
#[test]
fn antigravity_final_text_uses_only_visible_gemini_parts() {
    let body = json!({"id":"step-5","kind":"model","role":"model","stepDigest":"digest",
    "status":3,"finishedAt":2,"parts":[
        {"text":"hidden","thought":true}, {"text":"{\"n\":43}","thoughtSignature":"signed"},
        {"functionCall":{"id":"x","name":"echo"}}
    ]});
    let raw = RawValue::from_string(body.to_string()).unwrap();
    let rows = parse_indexed(vec![("step-5".into(), raw)]);
    let row = &rows[0];
    assert_eq!(row.role, "assistant");
    assert_eq!(row.text, ["{\"n\":43}"]);
}

/// An `anthropic-messages` body as a row. The body names no id, so the row takes `id`,
/// the one the entry is indexed under (empty when the caller has none). Every message in
/// a request was finished when it was sent; how a step ended isn't in the body, so no
/// finish is claimed, and the host reports the run's end itself.
fn anthropic_row(raw: Box<RawValue>, value: &Value, id: String) -> Row {
    let blocks: Vec<Value> = match &value["content"] {
        Value::Array(blocks) => blocks.clone(),
        Value::String(text) => vec![json!({"type": "text", "text": text})],
        _ => Vec::new(),
    };
    Row {
        id,
        role: value["role"].as_str().unwrap_or_default().to_owned(),
        parent: None,
        time: Value::Null,
        finish: None,
        error: None,
        completed: true,
        summary: false,
        marker: false,
        text: blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str().map(str::to_owned))
            .collect(),
        tool_calls: blocks
            .iter()
            .filter(|block| block["type"] == "tool_use")
            .filter_map(|block| block["id"].as_str().map(str::to_owned))
            .collect(),
        // Claude Code runs every `tool_use` block for the model; the provider's own server
        // tools use other block types.
        calls_host_tools: blocks.iter().any(|block| block["type"] == "tool_use"),
        raw,
    }
}

/// Stored entries as rows ([`row_of`]), each with the id it is indexed under.
pub(super) fn parse_indexed(entries: Vec<(String, Box<RawValue>)>) -> Vec<Row> {
    entries
        .into_iter()
        .map(|(mid, raw)| {
            let value: Value = serde_json::from_str(raw.get()).unwrap_or(Value::Null);
            row_of(raw, &value, mid)
        })
        .collect()
}

/// A Pi journal entry as a row. Pi keeps its id at the top level, its role on the
/// message, and how the step ended in `stopReason`, which maps onto OpenCode's finish
/// names so one outcome rule serves both. A Pi entry has no parent user message: the
/// caller that knows the run's newest user entry sets `parent` when this entry
/// answers it.
fn pi_row(raw: Box<RawValue>, value: &Value) -> Row {
    let message = &value["message"];
    let assistant = crate::compaction::pi::role(value) == Some("assistant");
    let stop = assistant.then(|| message["stopReason"].as_str()).flatten();
    let error = match stop {
        Some("aborted") => Some(json!({"name": "MessageAbortedError"})),
        Some("error") => pi_error(
            message["errorMessage"]
                .as_str()
                .unwrap_or("the provider failed"),
        ),
        _ => None,
    };
    let created = pi_entry_time(value);
    let content = message["content"].as_array().cloned().unwrap_or_default();
    Row {
        id: value["id"].as_str().unwrap_or_default().to_owned(),
        role: crate::compaction::pi::model_role(value)
            .unwrap_or_default()
            .to_owned(),
        parent: None,
        time: created.map_or(Value::Null, |created| json!({"created": created})),
        finish: stop.map(|stop| {
            match stop {
                "toolUse" => "tool-calls",
                other => other,
            }
            .to_owned()
        }),
        error,
        completed: stop.is_some(),
        summary: false,
        marker: false,
        text: content
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str().map(str::to_owned))
            .collect(),
        tool_calls: content
            .iter()
            .filter(|block| block["type"] == "toolCall")
            .filter_map(|block| block["id"].as_str().map(str::to_owned))
            .collect(),
        // Pi runs every call its model asks for.
        calls_host_tools: content.iter().any(|block| block["type"] == "toolCall"),
        raw,
    }
}

/// The run error that a Pi reply ending in `message` stands for.
pub fn pi_host_error(message: &str) -> Option<RunError> {
    pi_error(message).as_ref().map(host_error)
}

/// Pi's provider failure in the common error shape [`host_error`] reads. Pi 1.6.0's
/// `AssistantMessage` retains only `errorMessage`, not separate status/type/code fields:
/// `@earendil-works/pi-ai@1.6.0/dist/utils/error-body.js:139-145` writes either
/// `429: <body>` or `OpenAI API error (429): <body>`. The body carries the provider's
/// structured type/code. `utils/provider-retry.js:22-26` writes the only retained retry
/// delay, `Server requested Ns retry delay`, when its cap is exceeded.
fn pi_error(message: &str) -> Option<Value> {
    let mut data = json!({"message": message, "pi_ai_1_6": true});
    if let Some((status, body)) = crate::neutral::content_refusal::pi_ai_error_envelope(message) {
        data["status"] = json!(status);
        // Pi keeps no response body of its own: the envelope's text is the only body there
        // is, and [`host_error`] reads an auth plugin's runner error from it.
        data["response_body"] = json!(body);
        let body: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        let evidence = if body["error"].is_object() {
            &body["error"]
        } else {
            &body
        };
        if let Some(detail) = evidence["type"]
            .as_str()
            .or_else(|| evidence["code"].as_str())
            .filter(|detail| !detail.is_empty())
        {
            data["provider_detail_code"] = json!(detail);
        }
    }
    if let Some(seconds) = message
        .strip_prefix("Server requested ")
        .and_then(|rest| rest.split_once("s retry delay"))
        .and_then(|(seconds, _)| seconds.parse::<u64>().ok())
    {
        data["retry_after_ms"] = json!(seconds.saturating_mul(1_000));
    }
    Some(json!({"name":"ProviderError","data":data}))
}

/// An OpenCode 2 row as served by its API: id, type and time at the top level, an
/// assistant row's `finish` and `error` beside them, and its text and tool calls as
/// `content` items. Its error is put in the shape [`host_error`] reads, keeping the HTTP
/// status and the wait the provider asked for: OpenCode 2 marks an interrupted step
/// `{type: "aborted"}`, which reads as an abort, as OpenCode 1's `MessageAbortedError`
/// does. Like a Pi entry, an OpenCode 2 assistant row names no user row it answers; the
/// caller that knows the run's newest user row sets `parent`.
fn opencode2_row(raw: Box<RawValue>, value: &Value) -> Row {
    let content = value["content"].as_array().cloned().unwrap_or_default();
    let error = value
        .get("error")
        .filter(|error| error.is_object())
        .map(opencode2_error)
        .or_else(|| deadline_cut(value));
    let mut text: Vec<String> = content
        .iter()
        .filter(|item| item["type"] == "text")
        .filter_map(|item| item["text"].as_str().map(str::to_owned))
        .collect();
    if let Some(prompt) = value["text"].as_str() {
        text.insert(0, prompt.to_owned());
    }
    Row {
        id: value["id"].as_str().unwrap_or_default().to_owned(),
        role: crate::runner::store::entry_codec::opencode2::model_role(value)
            .unwrap_or_default()
            .to_owned(),
        parent: None,
        time: value["time"].clone(),
        finish: value["finish"].as_str().map(str::to_owned),
        error,
        completed: value["time"]["completed"].is_number(),
        summary: false,
        marker: value["type"] == "compaction",
        text,
        tool_calls: content
            .iter()
            .filter(|item| item["type"] == "tool")
            .filter_map(|item| item["id"].as_str().map(str::to_owned))
            .collect(),
        // `executed` marks a call the provider ran itself (`providerExecuted`).
        calls_host_tools: content
            .iter()
            .any(|item| item["type"] == "tool" && item["executed"] != true),
        raw,
    }
}

/// OpenCode 2 stores a reply that OpenAI cut at the persistent reasoning deadline as one
/// that stopped by itself, with OpenAI's own word beside it. The run must not pass such a
/// reply off as complete (llm-runner 6.6). One that ends in calls goes on with their results.
fn deadline_cut(value: &Value) -> Option<Value> {
    (value["rawFinish"] == super::persistent::DEADLINE_EXCEEDED && value["finish"] != "tool-calls")
        .then(|| {
            json!({"name": super::persistent::DEADLINE_EXCEEDED,
                "data": {"message": "the provider ended the reply at the reasoning deadline"}})
        })
}

/// Refuse `media: "media_refs"` before any read work when the session's runner doesn't
/// declare the `media_refs` group, as `invalid_params {field: "media"}`. Other modes
/// keep their previous admission, including `blocks` without `attachments`.
pub fn check_media_refs(media: Option<MediaMode>, declared: &[&str]) -> Result<(), Refusal> {
    match media {
        Some(MediaMode::MediaRefs) => MediaMode::MediaRefs
            .check_declared(declared)
            .map_err(Refusal::invalid),
        _ => Ok(()),
    }
}

/// The run each row belongs to. A user row is attributed by its host id, which the
/// receipt ledger recorded when the runner delivered it; an assistant row by its parent
/// user row. A row the runner did not write (a person's own turn, say) has no run, and
/// nor does anything that answers it.
pub(super) fn attribute(rows: &[Row], messages: &BTreeMap<String, String>) -> Vec<Option<String>> {
    let mut current: Option<String> = None;
    rows.iter()
        .map(|row| {
            if row.role == "user" {
                current = messages.get(&row.id).cloned();
                current.clone()
            } else {
                match row.parent.as_ref().and_then(|p| messages.get(p)) {
                    Some(run) => Some(run.clone()),
                    None if row.parent.is_some() => None,
                    None => current.clone(),
                }
            }
        })
        .collect()
}

/// The terminal outcome of the run whose host rows are `rows`, if its last answer has ended:
/// `(state, error)`. `cancelled` says whether a caller asked to cancel it.
pub fn outcome(
    rows: &[&Row],
    cancelled: bool,
    latest_user: Option<&str>,
) -> Option<(String, Option<RunError>)> {
    let last = rows
        .iter()
        .rev()
        .find(|r| r.role == "assistant" && !r.summary && r.completed)?;
    if let Some(error) = &last.error {
        let name = error["name"].as_str().unwrap_or("error");
        if name == "MessageAbortedError" {
            return Some((
                if cancelled {
                    "cancelled"
                } else {
                    "interrupted"
                }
                .into(),
                None,
            ));
        }
        return Some(("error".into(), Some(host_error(error))));
    }
    loop_finished(last, latest_user).then(|| ("completed".into(), None))
}

/// An OpenCode 2 session error (`{type, message, status?, retryAfterMs?}`) in the shape
/// [`host_error`] reads, keeping the HTTP status and the wait the provider asked for.
/// An interrupted step's `{type: "aborted"}` reads as OpenCode 1's `MessageAbortedError`.
/// The provider's raw response body (`response.body`) is kept beside the message, where
/// [`host_error`] looks for a length refusal the message doesn't spell out.
pub fn opencode2_error(error: &Value) -> Value {
    let name = match error["type"].as_str() {
        Some("aborted") => "MessageAbortedError",
        Some(other) => other,
        None => "error",
    };
    let mut data = json!({"message": error["message"].as_str().unwrap_or("the provider failed")});
    if let Some(status) = error["status"].as_u64() {
        data["status"] = json!(status);
    }
    if let Some(wait) = error["retryAfterMs"].as_u64() {
        data["retry_after_ms"] = json!(wait);
    }
    if let Some(body) = error["response"]["body"].as_str() {
        data["response_body"] = json!(body);
    }
    json!({"name": name, "data": data})
}

/// An HTTP refusal as a run error, using the same status mapping on every host. Only
/// deadline and context-overflow failures have a specialized provider code; every other
/// provider failure is `provider_error`, with its retry meaning carried by `class`.
/// `detail` is only the provider's own structured type/code, never a code invented here.
/// `reason` is Claude Code's structured terminal reason, which distinguishes its
/// prompt-length 400 from other invalid requests.
pub fn provider_status_error(
    status: u16,
    message: String,
    detail: Option<String>,
    reason: Option<&str>,
) -> RunError {
    use cortexkit_role_llm_runner::errors::provider_codes as codes;
    let (class, code) = match status {
        429 | 529 => ("transient", codes::PROVIDER_ERROR),
        408 => ("transient", codes::RESPONSE_DEADLINE),
        500..=599 => ("transient", codes::PROVIDER_ERROR),
        401 | 403 => ("auth_required", codes::PROVIDER_ERROR),
        400 if reason == Some("prompt_too_long") => ("permanent", codes::CONTEXT_OVERFLOW),
        400..=499 => ("permanent", codes::PROVIDER_ERROR),
        _ => ("provider", codes::PROVIDER_ERROR),
    };
    let mut error = RunError::new(class, message, code);
    error.status = Some(status);
    error.provider_detail_code = detail;
    error
}

/// A run's error from an error the host reported: its name and, when given, its message.
/// An OpenCode 2 error type gets the class readers decide a retry on and, where the
/// runner contract names one, the provider code callers branch on, with OpenCode's own
/// type kept as the finer diagnostic; any other host error keeps class `provider` and
/// its name as the code.
///
/// A model provider's length refusal, read from the message or the raw response body
/// ([`crate::neutral::length_refusal`]), is `permanent` / `context_overflow` on every
/// host (llm-runner §6, §12.2): the provider's own message is kept as it is, and the
/// host's finer code (OpenCode 2's `provider.invalid-request`, Pi's `ProviderError`)
/// goes in `provider_detail_code`. Short of that, a runner error an auth plugin named in
/// the response body ([`plugin_runner_error`]), or in the whole message of an error its
/// hook threw ([`thrown_runner_error`]), is the run's error.
pub fn host_error(error: &Value) -> RunError {
    use crate::neutral::content_refusal;
    use cortexkit_role_llm_runner::errors::provider_codes as codes;

    let name = error["name"].as_str().unwrap_or("error");
    let message = error["data"]["message"].as_str().unwrap_or(name).to_owned();
    let status = error["data"]["status"]
        .as_u64()
        .and_then(|status| u16::try_from(status).ok());
    let body = error["data"]["response_body"].as_str();
    if matches!(name, "provider.quota" | "provider.rate-limit")
        || (error["data"]["pi_ai_1_6"] == true && status == Some(429))
    {
        if let Some(run) = body.and_then(|body| chatgpt_usage_limit(body, status, &message)) {
            return run;
        }
    }
    if let Some(media) =
        (|| crate::neutral::media_refusal::parse(status?, body.unwrap_or(&message).as_bytes()))()
    {
        let mut run = provider_status_error(media.status, message, Some(name.to_owned()), None);
        media.classify(&mut run);
        return run;
    }
    let found_no_connection = status.is_none() && is_connection_error(name, &message);
    let message = if found_no_connection {
        let fault = super::connection::Fault::named(&message);
        let explained = super::connection::explained(&message);
        let message = explained.map_or(message, str::to_owned);
        if let Some(fault) = fault {
            let mut run = fault.run_error(message);
            run.provider_detail_code = Some(name.to_owned());
            return run;
        }
        message
    } else {
        message
    };
    let length_refused = crate::neutral::length_refusal::parse(&message).is_some()
        || error["data"]["response_body"]
            .as_str()
            .and_then(crate::neutral::length_refusal::parse)
            .is_some();
    if !length_refused {
        if let Some((code, text)) = error["data"]["response_body"]
            .as_str()
            .and_then(plugin_runner_error)
        {
            return RunError::new(runner_error_class(code), text.unwrap_or(message), code);
        }
        if let Some(code) = thrown_runner_error(name, &message) {
            return RunError::new(runner_error_class(code), message, code);
        }
    }
    // Only inspect provider failures that could be refusals of the answer or prompt.
    // A tool failure, quota error or sign-in error can quote any text.
    let content_refused = !length_refused
        && !found_no_connection
        && (name == "ProviderError"
            || matches!(name, "provider.invalid-request" | "provider.unknown"))
        && matches!(status, None | Some(400 | 422))
        && (content_refusal::parse(&message).is_some()
            || body.and_then(content_refusal::provider_body).is_some());
    if !length_refused && !content_refused && error["data"]["pi_ai_1_6"] == true {
        let retry = error["data"]["retry_after_ms"].as_u64();
        if status.is_some() || retry.is_some() {
            let detail = error["data"]["provider_detail_code"]
                .as_str()
                .map(str::to_owned);
            let mut run = match status {
                Some(status) => provider_status_error(status, message, detail, None),
                None => RunError::new("provider", message, name),
            };
            run.retry_after_secs = retry.map(|wait| wait as f64 / 1000.0);
            return run;
        }
    }
    let mut run = if length_refused || content_refused {
        let code = if length_refused {
            codes::CONTEXT_OVERFLOW
        } else {
            codes::CONTENT_FILTER
        };
        let mut run = RunError::new("permanent", message, code);
        run.provider_detail_code = Some(
            error["data"]["provider_detail_code"]
                .as_str()
                .filter(|_| content_refused)
                .unwrap_or(name)
                .to_owned(),
        );
        run
    } else {
        let Some((class, code)) = opencode2_error_kind(name) else {
            return RunError::new("provider", message, name);
        };
        let mut run = RunError::new(class, message, code.unwrap_or(name));
        if code.is_some() {
            run.provider_detail_code = Some(name.to_owned());
        }
        if code == Some(cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_LIMIT_EXHAUSTED)
        {
            run.limit_window = error["data"]["response_body"]
                .as_str()
                .and_then(opencode_go_limit_window)
                .map(str::to_owned);
        }
        run
    };
    run.status = status;
    run.retry_after_secs = error["data"]["retry_after_ms"]
        .as_u64()
        .map(|wait| wait as f64 / 1000.0);
    run
}

/// Whether this is a harness's own error about its connection to the provider: OpenCode 2 has a
/// type for it, and Pi keeps the words "Connection error." of the provider's client in front.
pub(super) fn is_connection_error(name: &str, message: &str) -> bool {
    name == "provider.transport" || message.starts_with("Connection error.")
}

const CHATGPT_USAGE_LIMIT_REACHED: &str = "usage_limit_reached";

pub(crate) fn is_chatgpt_usage_limit(run_error: &Value) -> bool {
    run_error["provider_code"]
        == cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_LIMIT_EXHAUSTED
        && run_error["provider_detail_code"] == CHATGPT_USAGE_LIMIT_REACHED
        && run_error["routing_code"].is_null()
}

#[cfg(test)]
pub(crate) fn recorded_chatgpt_usage_limit() -> Value {
    serde_json::from_str(include_str!(
        "test-fixtures/opencode2-chatgpt-usage-limit-error.json"
    ))
    .unwrap()
}

/// OpenCode can tag a ChatGPT subscription limit as quota (normally spent credit).
/// Pi keeps the same provider body in its HTTP error text. Trust the structured type
/// and absolute reset, not the message, countdown, or the provider's internal pool name.
fn chatgpt_usage_limit(body: &str, status: Option<u16>, message: &str) -> Option<RunError> {
    use cortexkit_role_llm_runner::{errors::provider_codes, run::limit_windows};
    let body: Value = serde_json::from_str(body).ok()?;
    let error = &body["error"];
    if error["type"] != CHATGPT_USAGE_LIMIT_REACHED {
        return None;
    }
    let status = status.or_else(|| u16::try_from(body["status_code"].as_u64()?).ok());
    if status.is_some_and(|status| status != 429) {
        return None;
    }
    let mut run = RunError::new(
        "provider_unavailable",
        error["message"].as_str().unwrap_or(message),
        provider_codes::ACCOUNT_LIMIT_EXHAUSTED,
    );
    run.status = status;
    run.provider_detail_code = Some(CHATGPT_USAGE_LIMIT_REACHED.to_owned());
    run.resets_at_ms = error["resets_at"]
        .as_u64()
        .filter(|&seconds| seconds > 0)
        .and_then(|seconds| seconds.checked_mul(1000));
    run.limit_window = match error["limit_window_minutes"].as_u64() {
        Some(10080) => Some(limit_windows::SEVEN_DAY.to_owned()),
        Some(300) => Some(limit_windows::FIVE_HOUR.to_owned()),
        _ => None,
    };
    Some(run)
}

/// The usage limit an OpenCode Go refusal names: OpenCode Console's error body
/// `{"error":{"type":"GoUsageLimitError",…},"metadata":{"limitName":…}}`, which OpenCode 2
/// keeps as the session error's `response.body` (its `goLimit` in
/// `core/src/session/to-session-error.ts` reads the same member for its message). Only the
/// three names Console uses are mapped (`5 hour`, `weekly` and `monthly`, to `five_hour`,
/// `seven_day` and `monthly`); any other body or name gives none, which readers take as
/// an unknown window.
fn opencode_go_limit_window(body: &str) -> Option<&'static str> {
    use cortexkit_role_llm_runner::run::limit_windows;
    let body: Value = serde_json::from_str(body).ok()?;
    if body["error"]["type"] != "GoUsageLimitError" {
        return None;
    }
    match body["metadata"]["limitName"].as_str()? {
        "5 hour" => Some(limit_windows::FIVE_HOUR),
        "weekly" => Some(limit_windows::SEVEN_DAY),
        "monthly" => Some(limit_windows::MONTHLY),
        _ => None,
    }
}

/// The error type OpenCode 2 gives a turn whose plugin hook threw: no status, no response
/// body, only the thrown message (its `toSessionError` in
/// `core/src/session/to-session-error.ts`). Confirmed by
/// `real_opencode2_a_plugin_that_throws_the_wait_end_text_ends_on_an_account_wait`.
const THROWN_HOOK_ERROR_TYPE: &str = "unknown";

/// The whole messages an auth plugin throws, inside account choice and before anything is
/// sent, to name the run's error where it can return no response: each with the code it
/// names. They mirror `@cortexkit/common-auth/routing-accessor`'s
/// `SELECTION_WAIT_ENDED_MESSAGE` (the plugin's own cap ended its wait for an account) and
/// `SIGN_IN_REQUIRED_MESSAGE` (the account needs a new sign-in). Those change only after
/// this table accepts the new text.
const PLUGIN_THROWN_MESSAGES: &[(&str, &str)] = &[
    (
        "No account is available yet. The wait for an account ended; send the message again to keep waiting.",
        cortexkit_role_llm_runner::errors::ACCOUNT_SELECTION_REFUSED,
    ),
    (
        "The account for this agent needs a new sign-in. Sign in again, then send the message again.",
        crate::routing::AUTH_REQUIRED,
    ),
];

/// The code a thrown hook error names: only under [`THROWN_HOOK_ERROR_TYPE`], and only for
/// a message that is exactly one in [`PLUGIN_THROWN_MESSAGES`], never one that merely
/// contains it (llm-runner §6.1: a recogniser is anchored to the whole message under its
/// error type).
fn thrown_runner_error(name: &str, message: &str) -> Option<&'static str> {
    if name != THROWN_HOOK_ERROR_TYPE {
        return None;
    }
    PLUGIN_THROWN_MESSAGES
        .iter()
        .find(|(text, _)| *text == message)
        .map(|(_, code)| *code)
}

/// The `error.type` an auth plugin puts in the body of a provider response it returns in
/// place of sending the request, to name the run error itself: a host such as OpenCode 2
/// lets a plugin set no `provider_code`, but passes the response's body through.
const RUNNER_ERROR_TYPE: &str = "cortexkit.runner_error";

/// The run error an auth plugin named in a response body
/// `{"type":"error","error":{"type":"cortexkit.runner_error","provider_code","message"}}`:
/// the code and the plugin's message, if it wrote one. Only two codes are taken:
/// `account_selection_refused`, when the plugin's own cap ended its wait for an account,
/// and `auth_required`, when the account needs a new sign-in. Anything else, including a
/// body that isn't JSON, another `error.type` or another code, is no runner error, and
/// every member besides these three is ignored.
fn plugin_runner_error(body: &str) -> Option<(&'static str, Option<String>)> {
    use cortexkit_role_llm_runner::errors::ACCOUNT_SELECTION_REFUSED;
    let body: Value = serde_json::from_str(body).ok()?;
    let error = &body["error"];
    if error["type"] != RUNNER_ERROR_TYPE {
        return None;
    }
    let code = match error["provider_code"].as_str()? {
        ACCOUNT_SELECTION_REFUSED => ACCOUNT_SELECTION_REFUSED,
        crate::routing::AUTH_REQUIRED => crate::routing::AUTH_REQUIRED,
        _ => return None,
    };
    Some((code, error["message"].as_str().map(str::to_owned)))
}

/// The class the llm-runner contract's account table (§12.1) gives a code an auth plugin
/// may name ([`plugin_runner_error`]), as the relay's own account endings use it
/// ([`crate::routing::AccountEvent::run_error`]): a selection refused can clear by
/// waiting, and a sign-in needs the person.
fn runner_error_class(code: &str) -> &'static str {
    if code == crate::routing::AUTH_REQUIRED {
        crate::routing::AUTH_REQUIRED
    } else {
        "transient"
    }
}

/// The class and, where the runner contract names one, the provider code of an OpenCode
/// 2 error type (its `toSessionError` in `core/src/session/to-session-error.ts`, 2.2.3).
/// Classes are open strings: `transient` may clear by itself, `auth_required` needs a
/// sign-in, `provider_unavailable` is a usage or spend limit that lifts at its reset,
/// and `permanent` fails the same way again until something changes. `None` for a name
/// that isn't an OpenCode 2 type.
fn opencode2_error_kind(kind: &str) -> Option<(&'static str, Option<&'static str>)> {
    use cortexkit_role_llm_runner::errors::provider_codes as codes;
    Some(match kind {
        "provider.rate-limit" | "provider.transport" | "provider.internal" => ("transient", None),
        "provider.timeout" => ("transient", Some(codes::RESPONSE_DEADLINE)),
        "provider.auth" => ("auth_required", None),
        "provider.free-limit" | "provider.go-limit" | "provider.chatgpt-limit" => {
            ("provider_unavailable", Some(codes::ACCOUNT_LIMIT_EXHAUSTED))
        }
        "provider.budget-limit" | "provider.model-budget-limit" => {
            ("provider_unavailable", Some(codes::BILLING_EXHAUSTED))
        }
        "provider.quota" => ("permanent", Some(codes::BILLING_EXHAUSTED)),
        "provider.content-filter" => ("permanent", Some(codes::CONTENT_FILTER)),
        super::persistent::DEADLINE_EXCEEDED => ("permanent", Some(codes::REASONING_DEADLINE)),
        "provider.invalid-request"
        | "provider.invalid-output"
        | "provider.unsupported-operation"
        | "provider.no-route"
        | "provider.unknown"
        | "permission.rejected"
        | "tool.execution"
        | "unknown" => ("permanent", None),
        _ => return None,
    })
}

/// Match OpenCode 1.18.35's packages/opencode/src/session/prompt.ts runLoop:
/// tool results and a newer user both require another model step, regardless of
/// a provider's stop reason or a transient idle observation between steps.
pub(super) fn loop_finished(last: &Row, latest_user: Option<&str>) -> bool {
    last.finish
        .as_deref()
        .is_some_and(|finish| !finish.is_empty() && !matches!(finish, "tool-calls" | "unknown"))
        && !super::run_params::requested_tool_call(last)
        && latest_user.is_some_and(|mid| last.parent.as_deref() == Some(mid))
}

/// The messages of a page that no position chooses.
#[derive(Clone, Copy)]
enum Only<'a> {
    /// The row that the caller has read and verified.
    Checked(&'a super::store::entries::Entry),
    /// Exactly these numbers, all of which the chat shows.
    Named(&'a [u64]),
}

/// What a `session.read` asks for beside each entry, never inside its message: the
/// writing run's rich UI stamp (`include_rich_ui`), the assistant's recorded method
/// (`include_reply_method`) and the entry's display facts (`include_display_facts`).
/// `senders` serves the sender and display marks of the send
/// that wrote an entry without the other display facts, as raw `session.history` entries
/// carry them. `marks` serves those display marks alone, for a runner that declares
/// `message_marks` but not `message_senders`. `display_rows` says the
/// entries feed `session.history` display rows, which describe media by refs projected
/// from the stored message. `tool_media_refs` opts in to tool-result media in the body,
/// using omission markers where no reference is available.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadOptions {
    pub neutral_roles: bool,
    pub rich_ui: bool,
    pub reply_method: bool,
    pub turn_end_word: bool,
    pub display_facts: bool,
    pub senders: bool,
    pub marks: bool,
    pub display_rows: bool,
    pub tool_media_refs: bool,
    /// Leave the message itself out of each entry, for a reader that only takes the facts beside
    /// it. Such an entry always fits a frame.
    pub without_body: bool,
    /// For a read that wants the sealed form first: the number up to which another page answers
    /// from sealed files. This page has only later messages, and says so.
    pub sealed_through: Option<u64>,
}

type ReadReplyMethods = std::sync::Mutex<BTreeMap<String, Option<super::reply_method::Recorded>>>;
type ReadTurnEndStamps =
    std::sync::Mutex<BTreeMap<String, Option<super::turn_end_stamp::RunStamp>>>;

/// Each tool call's stored times, in call order (llm-runner `read_display_facts`). An
/// OpenCode tool part keeps its call's start and end in `state.time`, keyed by the
/// provider's `callID` as display rows are. Pi keeps no per-call times, but it stores the
/// reply making a call when the model finishes it, just before running its calls, and
/// each call's result as an entry of its own when it is answered: a Pi call's times are
/// those two entries' own times (`answers`, by call id). A missing time stays absent,
/// never taken from another clock.
/// The display facts of each tool call in `message`, in call order. On OpenCode, which
/// declares `call_identity`, each call also carries its call key (the durable part id
/// once the call was handed to execution) and the schema pin `pin` finds stored for that
/// key, each left out when there is none.
/// When the host recorded an assistant message's finish, in Unix milliseconds: OpenCode's
/// `time.completed`, or a Pi entry's own time once it has a stop reason, since Pi writes
/// an entry only when its message ends. `None` for other roles and for a message the
/// host hasn't finished. `time` is the row's time as the read serves it.
fn completed_at(harness: &str, message: &Value, role: &str, time: &Value) -> Option<u64> {
    if harness == super::host::ANTIGRAVITY {
        return (message["kind"] == "model")
            .then(|| message["finishedAt"].as_u64())
            .flatten();
    }
    if role != "assistant" {
        return None;
    }
    if harness == "pi" {
        return message["message"]["stopReason"]
            .is_string()
            .then(|| time["created"].as_u64())
            .flatten();
    }
    time["completed"].as_u64()
}

/// When the host recorded a message's creation, in Unix milliseconds (llm-runner 0.8.5
/// `created_at`), exactly as the host stored it and never the runner's own write time:
/// OpenCode's `time.created`, or the `timestamp` Pi gives a message when it is made,
/// else the time Pi wrote the entry. `time` is the row's time as the read serves it.
fn created_at(harness: &str, message: &Value, time: &Value) -> Option<u64> {
    if harness == super::host::ANTIGRAVITY {
        return message["createdAt"].as_u64();
    }
    if harness == "pi" {
        if let Some(made) = message["message"]["timestamp"].as_u64() {
            return Some(made);
        }
    }
    time["created"].as_u64()
}

/// The time Pi wrote a journal entry, from its RFC 3339 `timestamp`, in Unix
/// milliseconds.
pub(super) fn pi_entry_time(entry: &Value) -> Option<u64> {
    entry["timestamp"]
        .as_str()
        .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
        .and_then(|stamp| u64::try_from(stamp.unix_timestamp_nanos().div_euclid(1_000_000)).ok())
}

/// Finds the schema pin a call ran under (the digest of the tool definition the plan
/// froze for it), by its served key and its call id.
type PinOf<'a> = &'a dyn Fn(&super::call_identity::Keyed, &str) -> Result<Option<String>, Refusal>;
type TimesOf<'a> =
    &'a dyn Fn(&super::call_identity::Keyed) -> Result<store::call_times::CallTimes, Refusal>;

/// Each tool call's times in `message`, with its key, carrier and schema pin. `served` is
/// each call's served key, in the order the message holds its calls
/// (`call_identity::CallKeys::of_message`); `pin` finds the schema pin a keyed call ran
/// under.
fn tool_times(
    harness: &str,
    message: &Value,
    served: &[(String, Option<super::call_identity::Keyed>)],
    pin: PinOf<'_>,
    times_of: TimesOf<'_>,
) -> Result<Vec<cortexkit_role_llm_runner::read::ToolTime>, Refusal> {
    use cortexkit_role_llm_runner::read::ToolTime;
    let keyed = |mut call: ToolTime,
                 keyed: &Option<super::call_identity::Keyed>,
                 id: &str|
     -> Result<ToolTime, Refusal> {
        if let Some(keyed) = keyed {
            if let Some(pin) = pin(keyed, id)? {
                call = call.with_schema_pin(pin);
            }
            call = call.with_call_key(&keyed.key);
            if let Some(carrier) = &keyed.carrier {
                call = call.with_call_carrier(carrier);
            }
        }
        Ok(call)
    };
    if harness == crate::runner::host::OPENCODE2 {
        return message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|item| item["type"] == "tool")
            .zip(served)
            .filter(|(_, (id, _))| !id.is_empty())
            .map(|(item, (id, served))| {
                let (started, finished) = opencode2_tool_times(item);
                let mut call = ToolTime::new(id);
                if let Some(start) = started {
                    call = call.with_started_at(start);
                }
                if let Some(end) = finished {
                    call = call.with_finished_at(end);
                }
                if let Some(why) = opencode2_unanswered(item) {
                    call = call.with_unanswered(why);
                }
                keyed(call, served, id)
            })
            .collect();
    }
    if harness == crate::runner::host::PI {
        return served
            .iter()
            .filter(|(id, _)| !id.is_empty())
            .map(|(id, served)| {
                let mut call = ToolTime::new(id);
                if let Some(key) = served {
                    let times = times_of(key)?;
                    if let Some(at) = times.dispatched_at {
                        call = call.with_started_at(at);
                    }
                    if let Some(at) = times.answered_at {
                        call = call.with_finished_at(at);
                    }
                }
                keyed(call, served, id)
            })
            .collect();
    }
    // No other host's message records its calls' times in a form read here.
    Ok(Vec::new())
}

/// When OpenCode 2 started running tool item `item` and when the call ended, in Unix
/// milliseconds, as OpenCode stored them on the item: `time.ran` and `time.completed`.
/// Either is absent when OpenCode recorded none, as `completed` is while the call runs.
/// `session.read`'s tool times, display rows and the live tool events of a stored call all
/// take a call's times from here, so they always agree.
pub(super) fn opencode2_tool_times(item: &Value) -> (Option<u64>, Option<u64>) {
    let time = &item["time"];
    (time["ran"].as_u64(), time["completed"].as_u64())
}

/// Why an OpenCode 2 tool call ended without its provider answering it, when the error
/// stored on its item says so: this runner left it unrun because the run's last allowed
/// step asked for it (`not_executed`), or the plugin's gate refused a tool the plan doesn't
/// offer (`denied`). In both, the model gets an error result the runner wrote, and no tool
/// ever ran. Any other failure is the tool's own answer.
pub(super) fn opencode2_unanswered(item: &Value) -> Option<&'static str> {
    if item["state"]["status"] != "error" {
        return None;
    }
    match item["state"]["error"]["message"].as_str()? {
        crate::runner::store::entry_codec::NOT_EXECUTED_AT_STEP_LIMIT
        | "skipped_after_submit"
        | crate::head_tools::NEVER_EXECUTED => {
            Some(cortexkit_role_llm_runner::tool_calls::outcomes::NOT_EXECUTED)
        }
        crate::runner::store::entry_codec::TOOL_NOT_SELECTED => {
            Some(cortexkit_role_llm_runner::live::tool_outcomes::DENIED)
        }
        _ => None,
    }
}

/// What [`Runner::beside`] finds to serve beside an entry.
#[derive(Default)]
pub(super) struct Beside {
    /// The role apps read the entry under, when it isn't the one stored: `user` for
    /// Claude Code's mid-turn message for a steer (`steer_rows`).
    role: Option<&'static str>,
    completed_at: Option<u64>,
    client_message_id: Option<String>,
    sender: Option<String>,
    send_id: Option<String>,
    speaks_for: Option<cortexkit_role_llm_runner::message_marks::SpeaksFor>,
    notice: bool,
    keep: bool,
    pub(super) tool_times: Vec<cortexkit_role_llm_runner::read::ToolTime>,
    /// Why each call that was never sent wasn't, by its id.
    cut_calls: BTreeMap<String, String>,
    notices: Vec<cortexkit_role_llm_runner::read::NoticeFact>,
    host_parts: Vec<cortexkit_role_llm_runner::read::HostPart>,
    model_fallback: Option<cortexkit_role_llm_runner::display::ModelFallback>,
    reply_model: Option<cortexkit_role_llm_runner::read::ReplyModel>,
    host_frame: Option<cortexkit_role_llm_runner::attribution::HostFrame>,
    host_frames: Vec<cortexkit_role_llm_runner::attribution::HostFrame>,
    joined_sends: Vec<cortexkit_role_llm_runner::read::JoinedSend>,
    live_id: Option<String>,
    changed_by: Vec<String>,
}

pub(super) fn claude_denied(call: &crate::bridge::shim_v4::ToolCallFacts) -> bool {
    call.permission_decision.as_ref().is_some_and(|permission| {
        matches!(permission.decision.as_str(), "deny" | "denied" | "reject")
    })
}

#[derive(Serialize)]
pub(super) struct Entry<'a> {
    pub ordinal: u64,
    pub mid: &'a str,
    pub role: &'a str,
    pub time: &'a Value,
    pub written_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivered_as: Option<cortexkit_role_llm_runner::delivery_order::EntryDelivery>,
    pub tool_calls: Vec<ToolCallAttribution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run: Option<RunAttribution>,
    /// The writing run's rich UI stamp, on an assistant entry of a stamped run, served
    /// only when the read asks for it (`include_rich_ui`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rich_ui: Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_method: Option<super::reply_method::ReplyMethod>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_end_word: Option<super::turn_end_stamp::TurnEndStamp>,
    /// The client id a sent user message carried, as on its display row, served only
    /// when the read asks for display facts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    /// The module whose send wrote the message, that send's own `send_id` (llm-runner
    /// `send_ids`) and its display marks, served when the read asks for display facts
    /// and on every raw history entry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speaks_for: Option<cortexkit_role_llm_runner::message_marks::SpeaksFor>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub notice: bool,
    /// The owner marked the notice as carrying the person's own words (llm-runner
    /// `notice_keep`), served beside `notice` wherever it is.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub keep: bool,
    /// The modules that the user allowed to replace text of the message and that did (llm-runner
    /// §11.2). Every read names them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub changed_by: Vec<String>,
    /// The sends that rode this message's tool results, served only when the read asks
    /// for display facts.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notices: Vec<cortexkit_role_llm_runner::read::NoticeFact>,
    /// Each tool call's stored times, served only when the read asks for display facts.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tool_times: Vec<DisplayToolTime>,
    /// Parts the host wrote, served only on a read that asks for display facts.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub host_parts: Vec<cortexkit_role_llm_runner::read::HostPart>,
    /// The model handoff a stored assistant boundary identifies, also on the display row.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_fallback: Option<cortexkit_role_llm_runner::display::ModelFallback>,
    /// The model that wrote a reply, as its harness recorded it. For a reply that came here with a
    /// change of harness it is the model that the other harness named, if it named one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_model: Option<cortexkit_role_llm_runner::read::ReplyModel>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub part_orders: Vec<cortexkit_role_llm_runner::read::PartOrder>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_frame: Option<cortexkit_role_llm_runner::attribution::HostFrame>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub host_frames: Vec<cortexkit_role_llm_runner::attribution::HostFrame>,
    /// Each send of a message that holds several, served only when the read asks for display
    /// facts. The members above name the first one.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) joined_sends: Vec<cortexkit_role_llm_runner::read::JoinedSend>,
    /// The id under which the message's words streamed before its host named it, served only
    /// when the read asks for display facts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner_entry: Option<cortexkit_role_llm_runner::display::RunnerEntry>,
    /// When the host recorded an assistant message's finish, served only when the read
    /// asks for display facts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<u64>,
    /// When the host recorded the message's creation, served only when the read asks
    /// for display facts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<u64>,
    /// The model's reasoning the message itself leaves out ([`super::thinking`]). Served only
    /// when the read asks for display facts. It counts towards the page's bytes, and is left out
    /// of an entry that fits a frame, or a descriptors read's bound, only without it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub display_reasoning: Vec<cortexkit_role_llm_runner::read::DisplayReasoning>,
    /// Kept beside a message that came from another harness or runner. No harness here records
    /// the first two on its own messages, and its own messages hold their files' names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribution: Option<cortexkit_role_llm_runner::attribution::Attribution>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reasoning_summaries: Vec<cortexkit_role_llm_runner::read::ReasoningSummary>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub file_names: Vec<cortexkit_role_llm_runner::read::FileName>,
    pub message: &'a RawValue,
    /// Content digests of the inline message and its parts: sent on descriptors reads,
    /// absent on inline ones, which therefore stay exactly as before.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub part_digests: Option<Vec<PartDigest>>,
}

#[derive(Serialize)]
pub(super) struct DisplayToolTime {
    #[serde(flatten)]
    time: cortexkit_role_llm_runner::read::ToolTime,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

fn display_tool_times(
    mut times: Vec<cortexkit_role_llm_runner::read::ToolTime>,
    cut_calls: &BTreeMap<String, String>,
) -> Vec<DisplayToolTime> {
    for id in cut_calls.keys() {
        if !times.iter().any(|time| &time.tool_call_id == id) {
            times.push(cortexkit_role_llm_runner::read::ToolTime::new(id));
        }
    }
    times
        .into_iter()
        .map(|mut time| {
            let cause = cut_calls.get(&time.tool_call_id);
            if let Some(cause) = cause {
                time.unanswered = Some(store::pre_tool::unanswered(cause).to_owned());
            }
            DisplayToolTime {
                time,
                reason: cause
                    .filter(|cause| super::cut_steps::tells_reason(cause))
                    .cloned(),
            }
        })
        .collect()
}

/// The run fields status, result, head and page readers need: the run record as
/// [`store::Tx::put_run`] keeps it without its tool calls.
#[derive(Clone, Debug, Deserialize)]
pub(super) struct RunMeta {
    #[serde(default)]
    pub requested_tier: super::service_tier::ServiceTier,
    #[serde(default)]
    pub applied_tier: Option<super::service_tier::ServiceTier>,
    #[serde(default)]
    pub temperature: Option<super::temperature::Temperature>,
    #[serde(default)]
    pub persistent: bool,
    #[serde(default)]
    pub(super) restart: Option<super::restart::Restart>,
    pub run_id: String,
    #[serde(default)]
    pub model: Option<thalamus_harness::ledger::RunModel>,
    #[serde(default)]
    pub(super) model_boundaries: Vec<super::model_change::Boundary>,
    #[serde(default, rename = "model_change")]
    pub(super) model_trial: Option<super::model_change::TrialProjection>,
    /// The send that started the run.
    #[serde(default)]
    pub send_id: String,
    /// Native input that owns the run's pushed step checkpoint.
    #[serde(default)]
    pub start_message: Option<String>,
    pub lineage: String,
    pub state: String,
    #[serde(default)]
    pub tag_rendered: bool,
    #[serde(default)]
    pub directives: Vec<cortexkit_role_llm_runner::directives::DirectiveName>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub causes: Option<Value>,
    #[serde(default)]
    ended_at: Option<u64>,
    #[serde(default)]
    pub context_ceiling: Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail>,
    #[serde(default)]
    pub steers: Vec<String>,
    #[serde(default)]
    pub structured_output: Option<Value>,
    #[serde(default)]
    pub structured_request: Option<super::structured::Frozen>,
    #[serde(default)]
    pub rich_ui: Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
    #[serde(default)]
    rich_ui_steps: Vec<super::rich_ui::StepStamp>,
    #[serde(default, deserialize_with = "super::reply_method::decode_optional")]
    reply_method: Option<super::reply_method::ReplyMethod>,
    #[serde(default)]
    reply_method_steps: Vec<super::reply_method::StepStamp>,
}
impl RunMeta {
    pub(super) fn rich_ui_at(
        &self,
        ordinal: u64,
    ) -> Option<&cortexkit_role_llm_runner::rich_ui::RichUiStamp> {
        super::rich_ui::at_step(self.rich_ui.as_ref(), &self.rich_ui_steps, ordinal)
    }

    pub(super) fn terminal(&self) -> bool {
        !matches!(self.state.as_str(), "pending" | "active")
    }

    fn run_error(&self) -> Option<RunError> {
        let error = self
            .plan_pause()
            .map(|plan| &plan.error)
            .or(self.error.as_ref())?;
        serde_json::from_value(super::causes::published_error(error.clone())).ok()
    }

    pub(super) fn ending_awaits(
        &self,
        now: u64,
    ) -> Option<cortexkit_role_llm_runner::awaits::RunAwaits> {
        use cortexkit_role_llm_runner::awaits::AwaitCause;
        if self.state != "error" {
            return None;
        }
        // Anchor relative delays to the stored end, so polling and replay agree.
        let error = self.run_error()?;
        if super::spend_wait::is_wait_error(&error.provider_code) {
            return Some(cortexkit_role_llm_runner::awaits::RunAwaits::new(
                cortexkit_role_llm_runner::awaits::AwaitParty::Caller,
                self.ended_at?,
            ));
        }
        let mut wait = errors::ending_awaits(&error, self.ended_at?);
        wait.next_ms = wait.next_ms.filter(|&next| next > now);
        if error.cause.as_deref() == Some(crate::routing::KEY_REFUSED) {
            wait.person = wait
                .person
                .map(|person| person.with_cause(AwaitCause::KeyRefused));
        }
        Some(wait)
    }

    fn include_indeterminate_calls(&self, answer: &mut Value) {
        if self.terminal() {
            if let Some(restart) = self
                .restart
                .as_ref()
                .filter(|r| !r.indeterminate_tool_calls.is_empty())
            {
                answer["indeterminate_tool_calls"] = json!(restart.indeterminate_tool_calls);
            }
        }
    }
}

/// The attested caller's grant on its next send (the `head_sender` group): every mode
/// with interruption for the owner, the plan's grant for a sender the plan names, and
/// none for anyone else. Only modes the session's runner takes are granted (`declared`,
/// its `delivery_order_modes`), so the turn-note mode granted is the one it declares:
/// `turn_system_cleared` or `turn_system` (`TURN_SYSTEM_CLEARED`).
fn head_sender(
    binding: &Binding,
    session: &SessionRecord,
    declared: &[String],
) -> Option<cortexkit_role_llm_runner::read::HeadSender> {
    use cortexkit_role_llm_runner::read::HeadSender;
    let modes = |idle_start: bool| {
        [
            "tool_result",
            "turn_system",
            "turn_system_cleared",
            "steer",
            "idle_start",
        ]
        .into_iter()
        .filter(|mode| idle_start || *mode != "idle_start")
        .filter(|mode| declared.iter().any(|declared| declared == mode))
        .map(str::to_owned)
        .collect::<Vec<_>>()
    };
    if session.owner.admits(binding) {
        return Some(HeadSender::for_owner(modes(true)));
    }
    let caller = super::delivery::sender(binding).ok()?;
    super::delivery::sender_grant(&session.senders, &caller)
        .map(|sender| HeadSender::new(modes(sender.idle_start), sender.interrupt))
}

/// The head's `last_run_error` for `run`: present only when the run ended in `error`
/// and its own record holds an error `run.status` would serve. Class, timing and the
/// provider code are copied from that record, never derived: the code lets an app tell
/// an account wait from a failure from the head alone. The message and account are left
/// out because the head is served to client apps that only decide what to do next. A
/// retry delay that is negative or not finite is dropped rather than clamped. A run in
/// `error` without a decodable record reports nothing, which readers take as "not
/// reported", not as a permanent failure.
fn last_run_error(run: &RunMeta) -> Option<cortexkit_role_llm_runner::read::LastRunError> {
    use cortexkit_role_llm_runner::read::{LastRunError, RetryAfterSecs};
    if run.state != "error" {
        return None;
    }
    let error = run.run_error()?;
    let mut head = LastRunError::new(error.class).with_provider_code(error.provider_code);
    head.pool_reset = error.pool_reset;
    if let Some(secs) = error.retry_after_secs.and_then(RetryAfterSecs::new) {
        head = head.with_retry_after_secs(secs);
    }
    if let Some(resets_at_ms) = error.resets_at_ms {
        head = head.with_resets_at_ms(resets_at_ms);
    }
    if let Some(window) = error.limit_window {
        head = head.with_limit_window(window);
    }
    if let Some(cause) = error.cause {
        head = head.with_cause(cause);
    }
    head.nothing_ran = error.nothing_ran;
    head.spend_limit = error
        .detail
        .filter(|_| head.provider_code.as_deref() == Some(errors::SPEND_LIMIT_REACHED))
        .and_then(|detail| serde_json::from_value(detail).ok());
    Some(head)
}

/// The `structured_output` result of an ended run that froze the member:
/// the one fixed when a `submit_result` call ended the run, the validated final text of
/// a completed `final_text` run, and `absent` for every other ending. `None` while the
/// run is still going, and for a run admitted without the member.
fn structured_of(
    _session: &SessionRecord,
    run: &RunMeta,
    final_text: Option<&str>,
) -> Option<cortexkit_role_llm_runner::structured_output::StructuredOutputResult> {
    use super::structured::Produced;
    use cortexkit_role_llm_runner::structured_output::Mode;
    let request = run.structured_request.as_ref()?;
    if !run.terminal() {
        return None;
    }
    if let Some(stored) = &run.structured_output {
        return serde_json::from_value(stored.clone()).ok();
    }
    let produced = match (request.mode, run.state.as_str(), final_text) {
        (Mode::FinalText, "completed", Some(text)) => Produced::FinalText(text),
        _ => Produced::Nothing,
    };
    Some(request.result(produced, Vec::new()))
}

/// A page envelope's `delivered_as`, as an entry stores it.
fn encoded(delivery: &cortexkit_role_llm_runner::delivery_order::EntryDelivery) -> String {
    serde_json::to_string(delivery).expect("an entry delivery is JSON")
}

/// How a legacy string send (one without a list) went in, as the contract maps the
/// string onto its list (`delivery_order::legacy_equivalent`): a steer that joined the
/// run in progress as `steer`; a queued send, or a steer that found no run and started
/// one, as `idle_start`. Whether a steer joined is what the runner recorded when it took
/// the send, in the send's delivery id (ending `:join` or `:start`). An interrupt has no list
/// form, so it goes in under its own name. `None` for any other send.
fn legacy_delivery(
    send: &SendRecord,
) -> Option<cortexkit_role_llm_runner::delivery_order::EntryDelivery> {
    use cortexkit_role_llm_runner::delivery_order::{EntryDelivery, Mode};
    match send.delivery.as_str() {
        "steer" if send.delivery_id.ends_with(":join") => Some(EntryDelivery::new(Mode::Steer)),
        "steer" | "queue" => Some(EntryDelivery::new(Mode::IdleStart)),
        "interrupt" => serde_json::from_value(serde_json::json!({"mode": "interrupt"})).ok(),
        _ => None,
    }
}

/// Looks up the rich UI stamp an entry carries from its run, role and ordinal.
/// Returns `None` unless the read asked for stamps.
type EntryStamp<'a> = dyn Fn(
        Option<&String>,
        &str,
        u64,
    ) -> Result<Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>, Refusal>
    + 'a;

impl Runner {
    /// The head of a session this runner holds no record of. It still names a cache
    /// identity: the history version a new record would start at, and an incarnation
    /// that a new record's own replaces.
    pub fn unwritten_head(&self, session_ref: &str) -> HeadMeta {
        let (version, incarnation) = self.unwritten_identity(session_ref);
        let head = HeadMeta::empty(version, incarnation);
        if super::recovery_reads::local_only() {
            head.with_host(cortexkit_role_llm_runner::read::HostState::Unknown)
        } else {
            head
        }
    }

    /// The history version and incarnation a session this runner holds no record of
    /// is served under.
    pub(super) fn unwritten_identity(&self, session_ref: &str) -> (u64, String) {
        use sha2::{Digest, Sha256};
        let floor = self.history_floor(session_ref);
        let digest = Sha256::digest(format!("{session_ref}:{floor}:unwritten"));
        let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
        (floor, format!("inc_{hex}"))
    }
}

impl Runner {
    /// How every delivered send of the session appears on a page, by the message id it
    /// was written under: a send delivered with a tool result as its own entry, and any
    /// other send, ordered or a legacy string, as the message its receipt names. Read only
    /// when the host's messages are first stored, which is when an entry's delivery is
    /// written; an entry already stored keeps the delivery it was stored with.
    pub(super) fn entry_deliveries(
        &self,
        sends: &[SendRecord],
    ) -> Result<BTreeMap<String, String>, &'static str> {
        use cortexkit_role_llm_runner::delivery_order::{EntryDelivery, Mode};
        let ledger = &self.receipts;
        let mut deliveries = BTreeMap::new();
        for send in sends {
            if let Some(landing) = send.ordered.as_ref().and_then(|o| o.tool_result.as_ref()) {
                // A turn note keeps a landing record as a ride does, under its own mode.
                let mode = send
                    .ordered
                    .as_ref()
                    .and_then(|o| o.landed_as)
                    .unwrap_or(Mode::ToolResult);
                deliveries.insert(
                    landing.entry_mid.clone(),
                    encoded(&EntryDelivery::new(mode).with_call_key(&landing.call_key)),
                );
                continue;
            }
            let delivery = match send.ordered.as_ref() {
                Some(ordered) => ordered.landed_as.map(EntryDelivery::new),
                None => legacy_delivery(send),
            };
            if let Some(delivery) = delivery {
                if let Ok(Some(receipt)) = ledger.record(&DeliveryId(send.delivery_id.clone())) {
                    if let Some(meta) = receipt.host_metadata {
                        deliveries.insert(meta.message_id.0, encoded(&delivery));
                    }
                }
            }
        }
        Ok(deliveries)
    }

    /// The current lineage for a read, or the refusal a read of it gets.
    pub(super) async fn readable(
        &self,
        binding: &Binding,
    ) -> Result<Option<SessionRecord>, Refusal> {
        let session_ref = binding.session_ref()?;
        self.observe(&session_ref).await;
        self.readable_snapshot(&session_ref)
    }

    pub(super) fn readable_snapshot(
        &self,
        session_ref: &str,
    ) -> Result<Option<SessionRecord>, Refusal> {
        self.observed(session_ref)?;
        self.unobserved_readable_snapshot(session_ref)
    }

    pub(super) fn unobserved_readable_snapshot(
        &self,
        session_ref: &str,
    ) -> Result<Option<SessionRecord>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        if session.has_session_retention() {
            if session.expired_at.is_some() {
                return Err(Refusal::new(
                    errors::UNKNOWN_SESSION,
                    "the session was deleted",
                    None,
                ));
            }
            return Ok(Some(session));
        }
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(session_ref, &session))
        {
            return Err(Refusal::expired(at));
        }
        Ok(Some(session))
    }

    /// The `session.read` page of closed messages when `mode` starts at or before the chat's
    /// border; `None` when the runner's own messages answer. A caller that didn't ask for
    /// closed rows is refused by name: they have another form than this runner's own.
    /// `limits` are the most messages and the most bytes of the page.
    async fn closed_read_page(
        &self,
        (session_ref, session): (&str, &SessionRecord),
        mode: &ReadMode<'_>,
        limits: (usize, usize),
        asked: sealed_first::Asked,
        border: &Border,
        members: Members,
    ) -> Result<Option<String>, Refusal> {
        let end = self
            .store
            .snapshot(session_ref, |tx| tx.entry_catalog(&session.lineage))?
            .end;
        let start = match mode {
            ReadMode::Tail => Start::Tail,
            ReadMode::Range { from_ordinal } => Start::Ordinal(*from_ordinal),
            ReadMode::After { mid, .. } => Start::After(mid),
        };
        let Some(span) = self
            .closed_start(session_ref, &session.lineage, border, end, start)
            .await?
        else {
            return Ok(None);
        };
        if !asked.include {
            return Err(not_requested(border));
        }
        self.closed_page_of(
            session_ref,
            session,
            border,
            span,
            limits,
            Form::Rows(members),
            |page, answer| {
                if page.next < end {
                    answer["next_from_ordinal"] = json!(page.next);
                }
                if let Some(head) = self.store.last_cursor(session_ref)? {
                    answer["head"] = Value::Object(head.to_head());
                }
                sealed_first::say_in(answer, asked.through(Some(border)));
                Ok(())
            },
        )
        .await
        .map(Some)
    }

    /// The page of closed rows of `span`, with what `finish` adds to it, within the bytes asked
    /// for and small enough for one transport frame. A single row is served over the first
    /// bound and refused over the second.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn closed_page_of(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        border: &Border,
        span: Span<'_>,
        (limit, mut cap): (usize, usize),
        form: Form<'_>,
        finish: impl Fn(&ClosedRows, &mut Value) -> Result<(), Refusal>,
    ) -> Result<String, Refusal> {
        let envelope = |page: &ClosedRows| -> Result<Value, Refusal> {
            let mut answer = json!({
                "history_version": session.history_version,
                "incarnation": session.incarnation(),
            });
            if matches!(form, Form::Rows(_)) {
                answer["row_shape"] = json!("broca");
            }
            finish(page, &mut answer)?;
            answer["messages"] = json!([]);
            Ok(answer)
        };
        // The bytes asked for hold the rows and what is around them. A page in the middle of
        // the closed rows has about the most of that; the numbers in it can still be longer.
        let asked = cap;
        let middle = ClosedRows {
            rows: Vec::new(),
            first: border.ordinal,
            next: border.ordinal,
        };
        cap = cap.saturating_sub(envelope(&middle)?.to_string().len());
        loop {
            let mut page = self
                .closed_rows(session_ref, border, span, (limit, cap), form)
                .await?;
            let mut answer = envelope(&page)?;
            let rows = page.rows.len();
            let ordinal = page.rows.first().map(|row| row["ordinal"].clone());
            answer["messages"] = Value::Array(std::mem::take(&mut page.rows));
            let answer = answer.to_string();
            if rows > 1 && answer.len() > asked {
                cap = cap.saturating_sub(answer.len() - asked);
                continue;
            }
            let framed = crate::runner::reply_frame_bytes(&answer);
            if framed <= FRAME_LIMIT {
                return Ok(answer);
            }
            if rows <= 1 {
                return Err(Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "the message does not fit one transport frame",
                    Some(
                        json!({"bytes": framed, "limit": FRAME_LIMIT, "subject": {"kind": "message", "session": session.session, "ordinal": ordinal}}),
                    ),
                ));
            }
            cap = answer.len().min(cap) / 2;
        }
    }

    pub async fn read(&self, binding: &Binding, params: &Value) -> Result<String, Refusal> {
        // A body carrying `tag` is the call-fixed tag selector (llm-runner `tag_read`),
        // never a page request.
        if super::tag_read::is_selector(params) {
            return self.tag_read(binding, params).await;
        }
        // A caller written for llm-runner 0.7 still names the history line it read from
        // (`lineage_id`); it is ignored, and an `after_mid` without `history_version` is
        // refused like any other stale cursor.
        let mut params = params.clone();
        if let Some(object) = params.as_object_mut() {
            object.remove("lineage_id");
        }
        let (params, asked) = self.sealed_asked(&params)?;
        let params = &params;
        let request: ReadRequest = decode_strict(
            params,
            &[
                "ordinals",
                "from_ordinal",
                "after_mid",
                "history_version",
                "limit",
                "max_bytes",
                "include_originals",
                "view",
                "media",
                "tool_media",
                "include_rich_ui",
                "include_reply_method",
                "include_turn_end_word",
                "include_display_facts",
            ],
        )?;
        let declared = super::groups_for_harness(binding.harness());
        request
            .check_display_facts(declared)
            .map_err(Refusal::invalid)?;
        request
            .check_reply_method(&super::declared_host_groups(binding.harness()))
            .map_err(Refusal::invalid)?;
        request
            .check_turn_end_word(if self.serves_turn_end_stamps() {
                &[cortexkit_role_llm_runner::capabilities::TURN_END_STAMP][..]
            } else {
                &[]
            })
            .map_err(Refusal::invalid)?;
        let tool_media_refs = request.tool_media.is_some();
        if tool_media_refs {
            request
                .check_media(&super::declared_host_groups(binding.harness()))
                .map_err(Refusal::invalid)?;
        } else {
            check_media_refs(request.media, declared)?;
        }
        let named = request.ordinals().map_err(Refusal::invalid)?;
        let mode = match named {
            Some(named) => ReadMode::Range {
                from_ordinal: named[0],
            },
            None => request.mode().map_err(Refusal::invalid)?,
        };
        let session_ref = binding.session_ref()?;
        for _ in 0..=3 {
            let mut _guard = Some(self.lock(&session_ref).await);
            self.observe_locked(&session_ref, &mut _guard).await;
            let Some(session) = self.readable_snapshot(&session_ref)? else {
                // Every page names the history version and incarnation it was read from,
                // including for a session this runner holds no record of.
                let (version, incarnation) = self.unwritten_identity(&session_ref);
                if request
                    .history_version
                    .is_some_and(|bound| bound != version)
                {
                    return Err(Refusal::new(
                        errors::HISTORY_CHANGED,
                        "the session's history changed since the cursor was read",
                        None,
                    ));
                }
                if named.is_some() {
                    return Err(super::history::unknown_ordinal());
                }
                let mut page = json!({
                    "messages": [],
                    "history_version": version,
                    "incarnation": incarnation,
                });
                sealed_first::say_in(&mut page, asked.through(None));
                return Ok(page.to_string());
            };
            // A cursor is bound to the history version it was read under: a cursor after a
            // message always carries one, and any read that names one is held to it.
            if (request.after_mid.is_some() || request.history_version.is_some())
                && request.history_version != Some(session.history_version)
            {
                return Err(Refusal::new(
                    errors::HISTORY_CHANGED,
                    "the session's history changed since the cursor was read",
                    None,
                ));
            }
            let limit = request.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT) as usize;
            let cap = request
                .max_bytes
                .unwrap_or(MAX_BYTES_DEFAULT)
                .min(MAX_BYTES_MAXIMUM) as usize;
            // The snapshot identifies the page's history line, but its native bodies
            // may have to wait for the host. Recheck the identity instead of holding
            // the lock during that I/O, as session.history does.
            drop(_guard.take());
            let members = Members {
                display_facts: request.include_display_facts,
                rich_ui: request.include_rich_ui,
                reply_method: request.include_reply_method,
                turn_end_word: request.include_turn_end_word,
                media: request.media.unwrap_or_default(),
                tool_media: tool_media_refs,
            };
            let first = self
                .store
                .snapshot(&session_ref, |tx| tx.window_first(&session.lineage))?;
            let ends = self.sealed_ends(&session_ref, &session, first, asked)?;
            if let Some(named) = named {
                let behind = ends.last().and_then(Option::as_ref);
                self.check_named(&session_ref, &session, named, first, behind, asked)?;
            }
            let (mut closed, mut sealed_through) = (None, None);
            for (at, border) in ends.iter().enumerate() {
                sealed_through = asked.through(border.as_ref());
                let Some(border) = border else {
                    break;
                };
                let (chat, limits) = ((session_ref.as_str(), &session), (limit, cap));
                let page = match named {
                    Some(named) => {
                        self.closed_named_page(chat, named, cap, asked, border, members)
                            .await
                    }
                    None => {
                        self.closed_read_page(chat, &mode, limits, asked, border, members)
                            .await
                    }
                };
                let harness_can = at + 1 < ends.len();
                match page {
                    Err(refusal) if harness_can && sealed_first::files_failed(&refusal) => {
                        tracing::warn!(target: "closed", session = %session_ref, code = %refusal.code,
                            detail = ?refusal.detail, "a page that the sealed files can't answer comes from the harness");
                    }
                    page => {
                        closed = page.transpose();
                        break;
                    }
                }
            }
            let page = match closed {
                Some(page) => page,
                None => {
                    let media = request.media.unwrap_or_default();
                    let options = ReadOptions {
                        neutral_roles: binding.neutral_roles,
                        rich_ui: request.include_rich_ui,
                        reply_method: request.include_reply_method,
                        turn_end_word: request.include_turn_end_word,
                        display_facts: request.include_display_facts,
                        tool_media_refs,
                        sealed_through,
                        ..ReadOptions::default()
                    };
                    let limit = named.map_or(limit, <[u64]>::len);
                    self.project_page(
                        &session_ref,
                        &session,
                        mode.clone(),
                        limit,
                        cap,
                        media,
                        options,
                        None,
                        named.map(Only::Named),
                    )
                    .await
                }
            };
            let unchanged = self.session(&session_ref)?.is_some_and(|current| {
                current.lineage == session.lineage
                    && current.history_version == session.history_version
            });
            if unchanged {
                return page;
            }
        }
        Err(Refusal::transient("session history is changing; retry"))
    }

    /// One `session.read` page of the current lineage, after observation. It reads the
    /// served entries' bodies (and at most one more, to learn that the next one does not
    /// fit), each entry's stored run and delivery, and for each run on the page its
    /// state and newest ordinal: never the lineage's other entries, sends or runs.
    /// In descriptors mode it reads each served entry's envelope columns and descriptor
    /// record, and its body, which the described form is rebuilt from (see
    /// [`Self::described`]); an entry with no record yet gets one computed from that body
    /// and stored. Either way the bodies the runner doesn't hold are read from the
    /// harness in one batch for the page, with no store connection held while it answers.
    #[allow(clippy::too_many_arguments)]
    pub async fn page(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mode: ReadMode<'_>,
        limit: usize,
        cap: usize,
        media: MediaMode,
        options: ReadOptions,
    ) -> Result<String, Refusal> {
        self.page_with_display(session_ref, session, mode, limit, cap, media, options, None)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn page_with_display(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mode: ReadMode<'_>,
        limit: usize,
        cap: usize,
        media: MediaMode,
        options: ReadOptions,
        display: Option<&mut super::history::DisplayRows<'_>>,
    ) -> Result<String, Refusal> {
        self.project_page(
            session_ref,
            session,
            mode,
            limit,
            cap,
            media,
            options,
            display,
            None,
        )
        .await
    }

    /// Project the envelope of a body the archive producer has already verified. There
    /// is no transport limit here: the archive takes the facts, not the native body.
    pub(super) async fn closed_read_row(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        stored: &super::store::entries::Entry,
        turn_end_word: bool,
    ) -> Result<String, Refusal> {
        self.project_page(
            session_ref,
            session,
            ReadMode::Range {
                from_ordinal: stored.ordinal,
            },
            1,
            0,
            MediaMode::Inline,
            ReadOptions {
                neutral_roles: false,
                rich_ui: true,
                // A harness that records none answers none, except for a message that came from
                // another one.
                reply_method: true,
                turn_end_word,
                display_facts: true,
                // These switches change session.history or the body, not the read facts.
                senders: false,
                marks: false,
                display_rows: false,
                tool_media_refs: false,
                without_body: false,
                sealed_through: None,
            },
            None,
            Some(Only::Checked(stored)),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn project_page(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mode: ReadMode<'_>,
        limit: usize,
        cap: usize,
        media: MediaMode,
        options: ReadOptions,
        mut display: Option<&mut super::history::DisplayRows<'_>>,
        only: Option<Only<'_>>,
    ) -> Result<String, Refusal> {
        let (checked, named) = match only {
            Some(Only::Checked(entry)) => (Some(entry), None),
            Some(Only::Named(ordinals)) => (None, Some(ordinals)),
            None => (None, None),
        };
        let started = std::time::Instant::now();
        // How long the page waited for message bodies the runner doesn't hold, and how long
        // its encoding took: the media records apart from the facts beside each message.
        let mut bodies = std::time::Duration::ZERO;
        let encoding = std::sync::Mutex::new([std::time::Duration::ZERO; 3]);
        let spent = |phase: usize, since: std::time::Instant| {
            encoding.lock().unwrap_or_else(|p| p.into_inner())[phase] += since.elapsed();
        };
        let (head, first, end) = if let Some(checked) = checked {
            // The archive caller has already selected and verified this row by id; there is no
            // cursor or transcript head to build for its envelope.
            (None, checked.ordinal, checked.ordinal)
        } else {
            let head = self.store.last_cursor(session_ref)?;
            let catalog = self
                .store
                .snapshot(session_ref, |tx| tx.entry_catalog(&session.lineage))?;
            (head, catalog.first_ordinal, catalog.end)
        };
        // Reads cover the whole active path from ordinal 1; a read from below its first
        // stored entry (0 aliases the first) starts at that entry. The entries of a chat
        // whose closed messages are sealed start after its border, and starting there
        // unasked would make them look like the start of the chat.
        let border = if checked.is_some() {
            None
        } else {
            self.border_of(session_ref, first)?
        };
        let mode = match mode {
            ReadMode::Range { from_ordinal } if from_ordinal < first => {
                border::closed(border.as_ref(), Wanted::Ordinal(from_ordinal))?;
                ReadMode::Range {
                    from_ordinal: first,
                }
            }
            other => other,
        };
        // A run's entry is marked final when the run has ended and this is the newest
        // entry it owns. Each run on the page is looked up once. The lookups are kept
        // behind mutexes so the page's future can move between threads while it waits
        // for the harness.
        let finals: std::sync::Mutex<BTreeMap<String, Option<u64>>> = Default::default();
        let final_of = |run_id: &str| -> Result<Option<u64>, Refusal> {
            if let Some(found) = finals.lock().unwrap_or_else(|p| p.into_inner()).get(run_id) {
                return Ok(*found);
            }
            let found = self.store.snapshot(session_ref, |tx| {
                // A chat from another computer brought its messages, but no record of the runs
                // that wrote them. Only a chat at rest moves, so all of those runs are over.
                let ended = tx
                    .run_summary::<RunMeta>(run_id)?
                    .is_none_or(|r| r.terminal() && r.lineage == session.lineage);
                if !ended {
                    return Ok(None);
                }
                tx.last_visible_run_ordinal(&session.lineage, run_id, &session.excluded_message_ids)
            })?;
            finals
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(run_id.to_owned(), found);
            Ok(found)
        };
        // Look up each run's start stamp and changes once per page, only when asked for.
        type RunStamps = (
            Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
            Vec<super::rich_ui::StepStamp>,
        );
        let stamps: std::sync::Mutex<BTreeMap<String, RunStamps>> = Default::default();
        let reply_methods = ReadReplyMethods::default();
        let turn_end_stamps = ReadTurnEndStamps::default();
        let stamp_of = |run_id: &str,
                        ordinal: u64|
         -> Result<
            Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
            Refusal,
        > {
            if let Some((start, changes)) =
                stamps.lock().unwrap_or_else(|p| p.into_inner()).get(run_id)
            {
                return Ok(super::rich_ui::at_step(start.as_ref(), changes, ordinal).cloned());
            }
            let (start, changes) = self.store.snapshot(session_ref, |tx| {
                let (start, changes) = tx
                    .run_summary::<RunMeta>(run_id)?
                    .map(|run| (run.rich_ui, run.rich_ui_steps))
                    .unwrap_or_default();
                let start = match start {
                    Some(stamp) => Some(stamp),
                    None => tx.imported_display("rich_ui", run_id)?,
                };
                Ok((start, changes))
            })?;
            let found = super::rich_ui::at_step(start.as_ref(), &changes, ordinal).cloned();
            stamps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(run_id.to_owned(), (start, changes));
            Ok(found)
        };
        // Only the replies a stamped run's model wrote carry its stamp.
        let entry_stamp = |run_id: Option<&String>,
                           role: &str,
                           ordinal: u64|
         -> Result<
            Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
            Refusal,
        > {
            match run_id {
                Some(run_id) if options.rich_ui && role == "assistant" => stamp_of(run_id, ordinal),
                _ => Ok(None),
            }
        };
        // An entry whose stored bytes cannot be read refuses the whole page as retryable.
        let unreadable = |index: usize, problem: &str| {
            tracing::warn!(target: "runner", reason = "read_entry_unreadable", ordinal = index, problem, "session.read page refused");
            Refusal::transient("a transcript entry cannot be read right now")
        };
        let start = match mode {
            ReadMode::Tail => {
                // With nothing after the border, the chat's newest message is the border's.
                if border.is_some() && end == first {
                    border::closed(border.as_ref(), Wanted::Ordinal(end - 1))?;
                }
                None
            }
            ReadMode::Range { from_ordinal } => Some(from_ordinal.min(end) as usize),
            ReadMode::After { mid, .. } => match self
                .store
                .read(session_ref, |tx| tx.entry_ordinal(&session.lineage, mid))?
            {
                Some(index) => Some(index as usize + 1),
                // The page after the border's own message starts at the first entry here.
                None if border.as_ref().is_some_and(|border| border.mid == mid) => {
                    Some(first as usize)
                }
                None => {
                    border::closed(border.as_ref(), Wanted::Message(mid))?;
                    return Err(Refusal::new(
                        errors::UNKNOWN_MID,
                        "no such message in the lineage",
                        None,
                    ));
                }
            },
        };
        let mut ordinals = if let Some(checked) = checked {
            vec![checked.ordinal]
        } else if let Some(named) = named {
            named.to_vec()
        } else {
            self.store.snapshot(session_ref, |tx| {
                tx.page_ordinals(
                    &session.lineage,
                    start.map(|start| start as u64),
                    limit.saturating_add(1),
                    &session.excluded_message_ids,
                )
            })?
        };
        // The newest messages can reach back to sealed ones, which have another form.
        ordinals.retain(|ordinal| {
            options
                .sealed_through
                .is_none_or(|sealed| *ordinal > sealed)
        });
        let cap = cap.saturating_sub(options.sealed_through.map_or(0, |_| sealed_first::MEMBER));
        let block_orders = self.read_block_order_page(
            session_ref,
            session,
            &ordinals[..ordinals.len().min(limit)],
            options.display_facts,
        );
        // What stands beside the page's messages that came from another harness, read at once.
        let moved = self.store.snapshot(session_ref, |tx| match checked {
            Some(checked) => tx.moved_messages(&[&checked.mid]),
            None => tx.moved_messages_at(&session.lineage, &ordinals[..ordinals.len().min(limit)]),
        })?;
        let lists = self.serve_host_frame_lists();
        type Stored = super::store::entries::Entry;
        let mut encode = |stored: &Stored, reasoning: bool| -> Result<String, Refusal> {
            let encode_started = std::time::Instant::now();
            let index = stored.ordinal as usize;
            // A message can be megabytes large, so its text is decoded once.
            let raw = RawValue::from_string(stored.raw.clone())
                .map_err(|_| unreadable(index, "not_json"))?;
            let mut message: Value =
                serde_json::from_str(raw.get()).map_err(|_| unreadable(index, "not_json"))?;
            let row = row_of(raw, &message, stored.mid.clone());
            if row.id.is_empty() {
                return Err(unreadable(index, "message_id_missing"));
            }
            let cleaned = stored.tag_rendered
                && gemini_body(&message)
                && store::entry_codec::clean_gemini_answer(
                    &mut message,
                    session.numbered_reply(stored.ordinal),
                );
            // A Pi photo message shows its sender's words without the image notes Pi added
            // for the model, told apart by the digest of the text its delivery handed Pi.
            // Blocks and descriptors reads identify parts by the digests taken at intake, so
            // they serve the message as stored.
            let shown = match media {
                MediaMode::Inline | MediaMode::MediaRefs
                    if session.harness == crate::runner::host::PI =>
                {
                    store::entry_codec::pi_delivery::without_image_notes(&message, || {
                        self.store
                            .snapshot(session_ref, |tx| tx.message_send_facts(&row.id))
                            .ok()
                            .and_then(|facts| facts.sent_text_sha256())
                    })
                }
                _ => None,
            };
            let message = shown.clone().unwrap_or(message);
            // Inline reads can put attachments in place. Display rows project media
            // references themselves, so the read feeding them skips that inlining.
            let keep_media = options.display_rows;
            let inline_media = || {
                self.host_for(session)
                    .ok()
                    .and_then(|host| host.inline_media(&message))
                    .or_else(|| super::attachments::inline(&message, &session.harness))
            };
            let rendered = match media {
                MediaMode::Inline if !keep_media => inline_media().or(shown),
                // References use the same descriptor record as a descriptors read. Opted-in
                // tool outputs keep their structure, with markers for unindexed media.
                MediaMode::MediaRefs => {
                    let asked = std::time::Instant::now();
                    let mut forced = self.recorded_media(session_ref, session, stored)?;
                    spent(1, asked);
                    let antigravity = session.harness == crate::runner::host::ANTIGRAVITY;
                    if antigravity {
                        forced.extend(self.unrecorded_step_pictures(
                            session_ref,
                            session,
                            &row.id,
                            &message,
                        )?);
                    }
                    let mut rendered =
                        super::attachments::media_refs(&message, &session.harness, &forced)
                            .map_err(|_| unreadable(index, "media_refs_unplaced"))?;
                    // An Antigravity result names its pictures beside its text in every mode
                    // but the plain one, so its text gets no markers here.
                    if !antigravity && (options.tool_media_refs || !keep_media) {
                        let codec = super::store::entry_codec::for_session(session)
                            .map_err(|_| unreadable(index, "entry_codec_missing"))?;
                        if options.tool_media_refs {
                            codec.omit_unindexed_tool_media(&message, &mut rendered);
                        } else {
                            // Plain refs may replace inline payloads, not restore tool
                            // images the inline view has flattened to text.
                            let outputs = codec.tool_output_pointers(&message);
                            if let Some(mut inline) =
                                (!outputs.is_empty()).then(inline_media).flatten()
                            {
                                for pointer in outputs {
                                    if let (Some(from), Some(to)) = (
                                        inline.pointer_mut(&pointer),
                                        rendered.pointer_mut(&pointer),
                                    ) {
                                        *to = from.take();
                                    }
                                }
                            }
                        }
                    }
                    // Most messages have no media, and their stored text is served as it is.
                    (rendered != message).then_some(rendered).or(shown)
                }
                MediaMode::Inline => shown,
                MediaMode::Blocks if super::step_pictures::names_pictures(&message) => {
                    let reader = self.store.snapshot(session_ref, |tx| tx.content_reader())?;
                    Some(super::step_pictures::with_bytes(
                        &message,
                        |place, sha256| {
                            super::attachments::step_picture(
                                reader.as_ref(),
                                &row.id,
                                place,
                                sha256,
                            )
                            .ok()?
                        },
                    ))
                }
                _ => None,
            };
            // Last, since the media above is placed by its block's position.
            let rendered = if matches!(media, MediaMode::Inline | MediaMode::MediaRefs)
                && session.harness == crate::runner::host::PI
                && store::entry_codec::pi_delivery::holds_empty_text(&message)
            {
                let mut served = rendered.unwrap_or_else(|| message.clone());
                store::entry_codec::pi_delivery::drop_empty_text(&message, &mut served);
                Some(served)
            } else {
                rendered
            };
            let exposed = rendered
                .as_ref()
                .or(cleaned.then_some(&message))
                .map(|rendered| {
                    serde_json::value::to_raw_value(rendered)
                        .map_err(|_| unreadable(index, "not_json"))
                })
                .transpose()?;
            let moved = moved.get(&stored.mid).and_then(|row| row.beside.as_ref());
            let run_id = stored.run_id.as_ref().filter(|_| moved.is_none());
            let run = match run_id {
                Some(run_id) => Some(RunAttribution {
                    run_id: run_id.clone(),
                    episode: "1".into(),
                    is_final: final_of(run_id)? == Some(stored.ordinal),
                }),
                None => None,
            };
            let rich_ui = entry_stamp(run_id, &row.role, stored.ordinal)?;
            let asked = std::time::Instant::now();
            let beside = match moved {
                Some(_) => Beside::default(),
                None => self.beside(
                    session_ref,
                    session,
                    stored.ordinal,
                    &row.id,
                    &row.role,
                    &message,
                    stored.run_id.as_deref(),
                    options,
                )?,
            };
            spent(2, asked);
            let reply_method = self.read_reply_method(
                session_ref,
                stored,
                &reply_methods,
                moved.is_none()
                    && (options.reply_method || options.display_rows)
                    && super::reply_method::enabled(&session.harness)
                    && beside.role.unwrap_or(&row.role) == "assistant",
            )?;
            let turn_end_word = self.read_turn_end_stamp(
                session_ref,
                stored,
                &turn_end_stamps,
                options.turn_end_word && beside.role.unwrap_or(&row.role) == "assistant",
                moved.is_some(),
            )?;
            let completed_at = options
                .display_facts
                .then(|| completed_at(&session.harness, &message, &row.role, &row.time))
                .flatten();
            let created_at = options
                .display_facts
                .then(|| created_at(&session.harness, &message, &row.time))
                .flatten();
            let delivered_as = stored
                .delivered_as
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| unreadable(index, "delivery_not_json"))?;
            // Blocks identify the stored message and parts with intake-time digests.
            // Inline keeps its existing envelope and does not load descriptor records.
            let found = if media == MediaMode::Blocks {
                Some(self.stored_description(session_ref, session, stored, false)?)
            } else {
                None
            };
            let mut entry = Entry {
                ordinal: index as u64,
                mid: &row.id,
                role: beside.role.unwrap_or_else(|| {
                    options.envelope_role(&session.harness, &row.role, &message)
                }),
                time: &row.time,
                written_at: stored.written_at,
                delivered_as,
                tool_calls: match moved {
                    Some(_) => Vec::new(),
                    None => self.store.snapshot(session_ref, |tx| {
                        super::call_identity::attribution_for_entry(
                            tx,
                            &super::call_identity::CallKeys::of(session),
                            &message,
                            &row.id,
                        )
                    })?,
                },
                run,
                rich_ui,
                reply_method,
                turn_end_word,
                client_message_id: beside.client_message_id,
                sender: beside.sender,
                send_id: beside.send_id,
                speaks_for: beside.speaks_for,
                notice: beside.notice,
                keep: beside.keep,
                changed_by: beside.changed_by,
                notices: beside.notices,
                tool_times: display_tool_times(beside.tool_times, &beside.cut_calls),
                host_parts: beside.host_parts,
                model_fallback: beside.model_fallback,
                reply_model: beside
                    .reply_model
                    .filter(|_| stored.runner_entry().is_none()),
                part_orders: self.read_part_orders(
                    session_ref,
                    session,
                    &row.id,
                    &row.role,
                    &message,
                    block_orders.as_ref().filter(|_| moved.is_none()),
                ),
                host_frame: beside.host_frame,
                host_frames: beside.host_frames,
                joined_sends: beside.joined_sends,
                live_id: beside.live_id,
                runner_entry: (options.display_facts || options.display_rows)
                    .then(|| stored.runner_entry())
                    .flatten(),
                completed_at: completed_at.or(beside.completed_at),
                created_at,
                display_reasoning: if options.display_facts && reasoning {
                    self.reasoning_beside(session_ref, &message, moved)?
                } else {
                    Vec::new()
                },
                attribution: None,
                reasoning_summaries: Vec::new(),
                file_names: Vec::new(),
                message: if options.without_body {
                    RawValue::NULL
                } else {
                    exposed.as_deref().unwrap_or(&row.raw)
                },
                digest: found.as_ref().map(|found| found.digest.as_str()),
                part_digests: found.as_ref().map(|found| {
                    found
                        .parts
                        .iter()
                        .map(|part| PartDigest {
                            part: part.part.clone(),
                            digest: part.digest.clone(),
                        })
                        .collect()
                }),
            };
            if let Some(moved) = moved {
                moved::answer(&mut entry, moved, options, lists);
            }
            sealed::bind_read(session_ref, &mut entry)?;
            if let Some(display) = display.as_deref_mut() {
                display.project(self, session_ref, session, &entry, message, moved);
            }
            let encoded =
                serde_json::to_string(&entry).map_err(|_| unreadable(index, "entry_not_json"));
            spent(0, encode_started);
            encoded
        };
        let prepared = started.elapsed();
        if let Some(checked) = checked {
            return encode(checked, true);
        }
        let mut picked: Vec<(usize, String)> = Vec::new();
        let mut bytes = 0;
        let fits =
            |bytes: usize, entry: &String, count: usize| count == 0 || bytes + entry.len() < cap;
        let sizes = self.store.snapshot(session_ref, |tx| {
            ordinals
                .iter()
                .take(limit)
                .map(|&ordinal| Ok((ordinal, tx.entry_size(&session.lineage, ordinal)?)))
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        // The bodies of the page's entries come from the harness in batches, and only an entry
        // that no batch covers is read on its own.
        let mut prefetched: std::collections::HashMap<usize, super::store::entries::Entry> =
            Default::default();
        let mut stored_bytes = 0;
        for (position, &index) in ordinals.iter().enumerate() {
            let index = index as usize;
            if picked.len() == limit {
                break;
            }
            let produced = match media {
                MediaMode::Descriptors => {
                    // A described entry is rebuilt from its body, so every entry's body is
                    // read: the rest of the page's in one batch, as large as
                    // `DESCRIBED_BATCH_BYTES` of stored bytes allows, when the loop
                    // reaches one the last batch didn't hold.
                    if !prefetched.contains_key(&index) {
                        let batch = described_batch(sizes.get(position..).unwrap_or_default());
                        let asked = std::time::Instant::now();
                        prefetched.extend(
                            self.page_entries_at(session_ref, &session.lineage, &batch)
                                .await?,
                        );
                        bodies += asked.elapsed();
                    }
                    match prefetched.remove(&index) {
                        Some(stored) => self.described(
                            session_ref,
                            session,
                            &stored,
                            &final_of,
                            &entry_stamp,
                            &reply_methods,
                            &turn_end_stamps,
                            options,
                            block_orders.as_ref(),
                            moved.get(&stored.mid).and_then(|row| row.beside.as_ref()),
                        ),
                        None => Err(unreadable(index, "entry_missing")),
                    }
                }
                _ => {
                    if !prefetched.contains_key(&index) {
                        let room = batch_room(cap.saturating_sub(bytes), stored_bytes, bytes);
                        let batch = body_batch(sizes.get(position..).unwrap_or_default(), room);
                        if named.is_some() {
                            let asked = std::time::Instant::now();
                            prefetched.extend(
                                self.page_entries_at(session_ref, &session.lineage, &batch)
                                    .await?,
                            );
                            bodies += asked.elapsed();
                        } else if let (Some(&low), Some(&high)) =
                            (batch.iter().min(), batch.iter().max())
                        {
                            #[cfg(any(test, feature = "test-seams"))]
                            super::tests_sweep_cost::count("a batch of bodies", 1);
                            let asked = std::time::Instant::now();
                            let page = self
                                .store
                                .entry_page_later(
                                    session_ref,
                                    &session.lineage,
                                    low,
                                    (high - low + 1) as usize,
                                    super::store::entries::MAX_ENTRY_BYTES,
                                )
                                .await?;
                            bodies += asked.elapsed();
                            let entries = page.entries.into_iter();
                            prefetched.extend(entries.map(|entry| (entry.ordinal as usize, entry)));
                        }
                    }
                    let size = sizes.get(position).and_then(|(_, size)| *size);
                    stored_bytes += size.unwrap_or(0);
                    match self
                        .fetch(session_ref, session, media, index, size, &mut prefetched)
                        .await
                    {
                        Ok(stored) => self
                            .store
                            .with_one_connection(|| encode(&stored, true))
                            .map_err(Refusal::from)
                            .and_then(|encoded| encoded),
                        Err(error) => Err(error),
                    }
                }
            };
            let entry = match produced {
                Ok(entry) => entry,
                Err(error) if error.code == errors::REPLY_TOO_LARGE && !picked.is_empty() => break,
                Err(error) => return Err(error),
            };
            if !fits(bytes, &entry, picked.len()) {
                break;
            }
            // Each described entry fits its fixed budget, so a descriptors page stops
            // before an entry that would take the complete page past the frame instead
            // of refusing the page.
            if media == MediaMode::Descriptors
                && !picked.is_empty()
                && (bytes + entry.len() + PAGE_ENVELOPE_ROOM) as u64 + FRAME_HEADER > FRAME_LIMIT
            {
                break;
            }
            bytes += entry.len() + 1;
            picked.push((index, entry));
        }
        if start.is_none() {
            picked.reverse();
        }
        // The page is measured as the frame carries it: wrapped in the reply envelope,
        // encoded again, with the frame header. A page over the frame drops its entry
        // farthest from where the read started (a tail read keeps its newest entries)
        // until it fits; a single entry that still does not fit is refused, unless it fits
        // without the reasoning beside its message.
        let mut with_reasoning = options.display_facts && media != MediaMode::Descriptors;
        loop {
            // Only a message that a page can serve is a reason to read on: behind the last one,
            // a reply left out of the chat (stopped, or cut off by a pause) can still have a row.
            let next = match named {
                Some(named) => named.get(picked.len()).map(|next| *next as usize),
                None => picked
                    .last()
                    .map(|(index, _)| index + 1)
                    .or(start)
                    .filter(|next| {
                        start.is_some() && ordinals.iter().any(|at| *at >= *next as u64)
                    }),
            };
            let mut page = format!(
                "{{\"history_version\":{},\"incarnation\":{},\"messages\":[{}]",
                session.history_version,
                json!(session.incarnation()),
                picked
                    .iter()
                    .map(|(_, e)| e.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            );
            if let Some(next) = next {
                let member = named.map_or("next_from_ordinal", |_| by_number::NEXT);
                page.push_str(&format!(",\"{member}\":{next}"));
            }
            if let Some(head) = &head {
                page.push_str(&format!(",\"head\":{}", Value::Object(head.to_head())));
            }
            page.push('}');
            sealed_first::say(&mut page, options.sealed_through);
            let framed = crate::runner::reply_frame_bytes(&page);
            if framed <= FRAME_LIMIT {
                let took = started.elapsed();
                if took >= SLOW_PAGE {
                    let [encode, media_records, beside] =
                        *encoding.lock().unwrap_or_else(|p| p.into_inner());
                    tracing::info!(target: "runner", session = %session_ref,
                        messages = picked.len(), bytes = page.len(), media = ?media,
                        elapsed_ms = took.as_millis() as u64,
                        prepare_ms = prepared.as_millis() as u64,
                        bodies_ms = bodies.as_millis() as u64,
                        encode_ms = encode.as_millis() as u64,
                        media_records_ms = media_records.as_millis() as u64,
                        beside_ms = beside.as_millis() as u64,
                        "a page of session messages was slow to build");
                }
                return Ok(page);
            }
            if picked.len() == 1 && std::mem::take(&mut with_reasoning) {
                let (index, entry) = &mut picked[0];
                let stored = self
                    .fetch(session_ref, session, media, *index, None, &mut prefetched)
                    .await?;
                *entry = encode(&stored, false)?;
                continue;
            }
            if picked.len() <= 1 {
                let ordinal = picked.first().map_or(0, |(i, _)| *i as u64);
                return Err(Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "the message does not fit one transport frame",
                    Some(
                        json!({"bytes": framed, "limit": FRAME_LIMIT, "subject": {"kind": "message", "session": session.session, "ordinal": ordinal}}),
                    ),
                ));
            }
            if start.is_none() {
                picked.remove(0);
            } else {
                picked.pop();
            }
        }
    }

    /// The entry at `index` with its body, for a page that serves bodies (not
    /// descriptors): from the page's batch (`prefetched`) when it holds the entry, else
    /// read on its own, with no store connection held while the harness answers. An entry
    /// too large for one transport frame is refused, unless an inline or media_refs page
    /// can serve it with its media replaced by markers or references. `size` is its stored
    /// size where the caller has it.
    async fn fetch(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        media: MediaMode,
        index: usize,
        size: Option<usize>,
        prefetched: &mut std::collections::HashMap<usize, super::store::entries::Entry>,
    ) -> Result<super::store::entries::Entry, Refusal> {
        let unreadable = |problem: &str| {
            tracing::warn!(target: "runner", reason = "read_entry_unreadable", ordinal = index, problem, "session.read page refused");
            Refusal::transient("a transcript entry cannot be read right now")
        };
        // A page asked for all its sizes at once: another read for each message made a page of
        // 100 wait up to a second for the store on a busy computer.
        let size = match size {
            Some(size) => size,
            None => {
                #[cfg(any(test, feature = "test-seams"))]
                super::tests_sweep_cost::count("one message's size", 1);
                self.store
                    .read(session_ref, |tx| {
                        tx.entry_size(&session.lineage, index as u64)
                    })?
                    .ok_or_else(|| unreadable("entry_missing"))?
            }
        };
        let mut entry = prefetched.remove(&index);
        if size as u64 + FRAME_HEADER > FRAME_LIMIT {
            // A marker read, and a media_refs read, is bounded by the rendered bytes, not a
            // photo's stored data URL. The descriptor record identifies those rows without
            // loading an oversized text-only body just to reject it. Legacy rows without a
            // record must be rendered to learn their size.
            let marker_read = matches!(media, MediaMode::Inline | MediaMode::MediaRefs)
                && if self.store.snapshot(session_ref, |tx| {
                    tx.has_entry_description(&session.lineage, index as u64)
                })? {
                    if entry.is_none() {
                        entry = self.entry_alone(session_ref, session, index).await?;
                    }
                    let stored = entry.as_ref().ok_or_else(|| unreadable("entry_missing"))?;
                    let pictured = session.harness == crate::runner::host::ANTIGRAVITY
                        && serde_json::from_str(&stored.raw).is_ok_and(|step: Value| {
                            super::step_pictures::inline_data(&step).next().is_some()
                        });
                    pictured
                        || self
                            .store
                            .snapshot(session_ref, |tx| {
                                tx.described_entry(
                                    super::store::entry_codec::for_session(session)?,
                                    &session.lineage,
                                    index as u64,
                                    true,
                                    Some(stored),
                                )
                            })?
                            .is_none_or(|described| {
                                super::attachments::has_media_refs(&described.described.base)
                            })
                } else {
                    true
                };
            if !marker_read {
                return Err(Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "the message does not fit one transport frame",
                    Some(
                        json!({"bytes":size as u64 + FRAME_HEADER,"limit":FRAME_LIMIT,"subject":{"kind":"message","session":session.session,"ordinal":index}}),
                    ),
                ));
            }
        }
        match entry {
            Some(entry) => Ok(entry),
            None => self
                .entry_alone(session_ref, session, index)
                .await?
                .ok_or_else(|| unreadable("entry_missing")),
        }
    }

    /// The entry at `index` of the session's lineage with its body, read on its own.
    async fn entry_alone(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        index: usize,
    ) -> Result<Option<super::store::entries::Entry>, Refusal> {
        #[cfg(any(test, feature = "test-seams"))]
        super::tests_sweep_cost::count("one message's body", 1);
        Ok(self
            .store
            .entry_page_later(
                session_ref,
                &session.lineage,
                index as u64,
                1,
                super::store::entries::MAX_ENTRY_BYTES,
            )
            .await?
            .entries
            .into_iter()
            .next())
    }

    /// The entries at `ordinals` of `lineage` with their bodies, by ordinal: their index
    /// rows in one snapshot, then the bodies the runner doesn't hold from the harness, in
    /// runs of neighbouring messages, with no store connection held while it answers.
    async fn page_entries_at(
        &self,
        session_ref: &str,
        lineage: &str,
        ordinals: &[u64],
    ) -> Result<std::collections::HashMap<usize, super::store::entries::Entry>, Refusal> {
        let ((), found) = self
            .store
            .entries_runs_later(session_ref, lineage, false, |tx| {
                Ok(((), tx.entry_indexes_at(lineage, ordinals)?))
            })
            .await?;
        Ok(found
            .into_iter()
            .map(|entry| (entry.ordinal as usize, entry))
            .collect())
    }

    /// The payloads that the descriptor record of `stored` names, each with its place in the
    /// message: its media among them.
    fn recorded_media(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        stored: &super::store::entries::Entry,
    ) -> Result<Vec<super::descriptor::Payload>, Refusal> {
        // Antigravity's steps are described from what they hold now.
        if session.harness != crate::runner::host::ANTIGRAVITY {
            let recorded = self.store.snapshot(session_ref, |tx| {
                tx.recorded_media(&session.lineage, stored.ordinal)
            })?;
            if let Some(recorded) = recorded {
                return Ok(recorded);
            }
        }
        let found = self.stored_description(session_ref, session, stored, true)?;
        Ok(found.described.forced)
    }

    /// Load the descriptor record for `stored`, backfilling it when absent. `rebuild`
    /// also reconstructs the described message from the entry body. A cleaned reply whose
    /// record still describes its old body is described afresh (see `described_entry`).
    fn stored_description(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        stored: &super::store::entries::Entry,
        rebuild: bool,
    ) -> Result<super::store::media::DescribedEntry, Refusal> {
        let lineage = &session.lineage;
        let ordinal = stored.ordinal;
        let codec = super::store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("a transcript entry cannot be read right now"))?;
        // The native seal also verifies checkpoint restoration. Do not change it
        // to the reader's digest, or replay would mistake a cleaned answer for an edit.
        if codec.profile() == crate::compaction::GEMINI_SERIALIZER_PROFILE
            && (stored.tag_rendered || stored.role == "user")
        {
            let mut message: Value = serde_json::from_str(&stored.raw)
                .map_err(|_| Refusal::transient("the stored reply is not JSON"))?;
            if super::step_pictures::names_pictures(&message) {
                let unreadable =
                    || Refusal::transient("the step's pictures cannot be described right now");
                let pictures = self
                    .store
                    .snapshot(session_ref, |tx| {
                        tx.step_pictures(&stored.mid, &stored.entry_digest)
                    })?
                    .ok_or_else(unreadable)?;
                let (described, parts) = pictures.describe(&message).map_err(|error| {
                    tracing::warn!(target: "runner", ordinal, %error, "a step's pictures can't be described");
                    unreadable()
                })?;
                return Ok(store::media::DescribedEntry {
                    ordinal,
                    written_at: stored.written_at,
                    run_id: stored.run_id.clone(),
                    delivered_as: stored.delivered_as.clone(),
                    digest: described.digest.clone(),
                    parts,
                    described,
                });
            }
            let shown_otherwise = if stored.role == "assistant" {
                store::entry_codec::clean_gemini_answer(
                    &mut message,
                    session.numbered_reply(ordinal),
                )
            } else {
                // A tool result is read without the notes it was stored with.
                message["kind"] == "tool"
                    && !store::harness_content::is_digest_of(&message, &stored.entry_digest)
            };
            if shown_otherwise {
                let (described, parts, _) = codec
                    .describe(&message, true)
                    .map_err(|_| Refusal::transient("the cleaned reply cannot be described"))?;
                return Ok(store::media::DescribedEntry {
                    ordinal,
                    written_at: stored.written_at,
                    run_id: stored.run_id.clone(),
                    delivered_as: stored.delivered_as.clone(),
                    digest: described.digest.clone(),
                    parts,
                    described,
                });
            }
        }
        match self.store.snapshot(session_ref, |tx| {
            tx.described_entry(codec, lineage, ordinal, rebuild, Some(stored))
        })? {
            Some(found) => Ok(found),
            None => self
                .store
                .write(session_ref, |tx| {
                    // The record is computed from the body read before this transaction,
                    // only while the entry at `ordinal` is still that same message with
                    // the same digest.
                    if tx
                        .entry_identity(lineage, ordinal)?
                        .is_some_and(|(mid, digest)| {
                            mid == stored.mid && digest == stored.entry_digest
                        })
                    {
                        tracing::info!(target: "runner", reason = "entry_descriptors_backfilled", ordinal, "descriptor record computed for an older entry");
                        tx.describe_entry(
                            lineage,
                            ordinal,
                            &stored.mid,
                            &stored.raw,
                            stored.tag_rendered,
                        );
                    }
                    tx.described_entry(codec, lineage, ordinal, rebuild, Some(stored))
                })?
                .ok_or_else(|| {
                    tracing::warn!(target: "runner", reason = "read_entry_unreadable", ordinal, problem = "entry_descriptors_missing", "session.read page refused");
                    Refusal::transient("a transcript entry cannot be read right now")
                }),
        }
    }

    /// References to the pictures that step `mid` holds with their bytes: a move wrote them there
    /// before the runner kept rows of pictures ([`super::step_pictures`]). The media index gets
    /// them too, so that the reference can be read.
    fn unrecorded_step_pictures(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
        message: &Value,
    ) -> Result<Vec<super::descriptor::Payload>, Refusal> {
        let mut payloads = Vec::new();
        let mut index = Vec::new();
        for (at, part) in message["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            let data = &part["inlineData"];
            let Some((mime, bytes)) = data["mimeType"].as_str().zip(
                data["data"]
                    .as_str()
                    .and_then(super::descriptor::base64_bytes),
            ) else {
                continue;
            };
            payloads.push(super::descriptor::media(
                format!("/parts/{at}/inlineData"),
                None,
                mime,
                &bytes,
            ));
            index.push(super::media::MediaPart {
                sha256: cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes),
                path: format!("$.parts[{at}].inlineData.data"),
                mime: mime.to_owned(),
                size: bytes.len() as u64,
            });
        }
        let known = |part: &super::media::MediaPart| {
            self.store
                .snapshot(session_ref, |tx| {
                    tx.indexed_media(&session.lineage, &part.sha256)
                })
                .is_ok_and(|found| found.is_some())
        };
        if !index.iter().all(known) {
            self.store.write(session_ref, |tx| {
                tx.put_media_index(&session.lineage, mid, &index)
            })?;
        }
        Ok(payloads)
    }

    fn read_reply_method(
        &self,
        reference: &str,
        entry: &super::store::entries::Entry,
        methods: &ReadReplyMethods,
        requested: bool,
    ) -> Result<Option<super::reply_method::ReplyMethod>, Refusal> {
        if !requested || entry.origin != "host" || entry.role != "assistant" {
            return Ok(None);
        }
        // A moved reply belongs to the source message. Never fall back to a
        // destination run when the source explicitly recorded a method we don't know.
        if let Some(method) = self.store.snapshot(reference, |tx| {
            tx.imported_display::<String>("reply_method", &entry.mid)
        })? {
            return Ok(super::reply_method::known(&method));
        }
        let Some(run_id) = &entry.run_id else {
            return Ok(None);
        };
        if let Some(found) = methods
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(run_id)
        {
            return Ok(found.as_ref().and_then(|run| run.at(entry.ordinal)));
        }
        let run = self.store.snapshot(reference, |tx| {
            tx.run_summary::<super::reply_method::Recorded>(run_id)
        })?;
        let found = run.as_ref().and_then(|run| run.at(entry.ordinal));
        methods
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(run_id.clone(), run);
        Ok(found)
    }

    fn read_turn_end_stamp(
        &self,
        reference: &str,
        entry: &super::store::entries::Entry,
        stamps: &ReadTurnEndStamps,
        requested: bool,
        moved: bool,
    ) -> Result<Option<super::turn_end_stamp::TurnEndStamp>, Refusal> {
        if !requested || entry.origin != "host" || entry.role != "assistant" {
            return Ok(None);
        }
        if let Some(value) = self.store.snapshot(reference, |tx| {
            tx.imported_display::<Value>("turn_end_word", &entry.mid)
        })? {
            return Ok(super::turn_end_stamp::decode(value));
        }
        if moved {
            return Ok(None);
        }
        let Some(run_id) = &entry.run_id else {
            return Ok(None);
        };
        let mut stamps = stamps.lock().unwrap_or_else(|p| p.into_inner());
        if !stamps.contains_key(run_id) {
            let run = self
                .store
                .snapshot(reference, |tx| tx.run_summary(run_id))?;
            stamps.insert(run_id.clone(), run);
        }
        Ok(stamps[run_id]
            .as_ref()
            .and_then(|run| run.at(entry.ordinal))
            .cloned())
    }

    /// The facts a read serves beside the entry at `ordinal` (message `mid`, of `role`,
    /// written by run `run_id`), never inside it, as `options` asks. These come from the
    /// stored message and runner records such as send, call dispatch and timing records, and
    /// for a call that a change of harness brought here from what was kept of it.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn beside(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinal: u64,
        mid: &str,
        role: &str,
        message: &Value,
        run_id: Option<&str>,
        options: ReadOptions,
    ) -> Result<Beside, Refusal> {
        if options.display_facts {
            if let Some(moved) = self
                .store
                .snapshot(session_ref, |tx| tx.moved_beside(mid))?
            {
                let mut facts = Beside::default();
                for time in moved::tool_times(&moved, moved.facts.tool_times.clone()) {
                    if let Some(reason) = time.reason {
                        facts
                            .cut_calls
                            .insert(time.time.tool_call_id.clone(), reason);
                    }
                    facts.tool_times.push(time.time);
                }
                return Ok(facts);
            }
        }
        let mut beside = self.own_beside(
            session_ref,
            session,
            ordinal,
            mid,
            role,
            message,
            run_id,
            options,
        )?;
        if options.display_facts && beside.role.unwrap_or(role) == "assistant" {
            beside.keep_times(self.store.snapshot(session_ref, |tx| tx.kept_calls(mid))?);
        }
        Ok(beside)
    }

    /// [`Self::beside`] from the stored message and this session's own records alone.
    #[allow(clippy::too_many_arguments)]
    fn own_beside(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinal: u64,
        mid: &str,
        role: &str,
        message: &Value,
        run_id: Option<&str>,
        options: ReadOptions,
    ) -> Result<Beside, Refusal> {
        let mut beside = Beside::default();
        let mut sent = false;
        // A recorded steer reads as its sender's own message even without display facts.
        let steer = self.steer_row(session_ref, session, mid, message)?;
        if options.display_facts && super::declares_group(&session.harness, groups::LIVE_IDS) {
            beside.live_id = self.store.snapshot(session_ref, |tx| tx.live_id_of(mid))?;
        }
        if let Some(steer) = &steer {
            beside.role = Some("user");
            if options.display_facts {
                beside.joined_sends.clone_from(&steer.joined);
                let codec = super::store::entry_codec::for_session(session)
                    .map_err(|_| Refusal::transient("host display projection unavailable"))?;
                let row = steer.project(codec.profile(), message, None)?;
                beside.host_parts = super::steer_rows::SteerRow::host_parts(&row);
                beside.host_frame = row.host_frame;
                beside.host_frames = row.host_frames.unwrap_or_default();
            }
        }
        if (options.display_facts || options.senders || options.marks)
            && (role == "user" || steer.is_some())
        {
            let facts = match steer {
                Some(steer) => steer.facts,
                None if options.display_facts => {
                    let (facts, joined) = self.sent_beside(session_ref, session, mid, message)?;
                    beside.joined_sends = joined;
                    facts
                }
                None => self
                    .store
                    .snapshot(session_ref, |tx| tx.message_send_facts(mid))?
                    .or_own_prompt(&session.harness, message),
            };
            sent = facts.wrote_message;
            if options.display_facts && facts.reminder {
                beside.host_parts = super::answer_check::host_parts(session, message)?;
            }
            if options.display_facts {
                beside.client_message_id = facts.client_message_id;
            }
            if options.display_facts || options.senders {
                beside.sender = facts.sender;
                beside.send_id = facts.send_id;
            }
            beside.speaks_for = facts.marks.speaks_for;
            beside.notice = facts.marks.notice;
            beside.keep = facts.marks.keep;
            beside.changed_by = facts.changed_by;
        } else if session.changed_messages && (role == "user" || steer.is_some()) {
            let facts = self
                .store
                .snapshot(session_ref, |tx| tx.message_send_facts(mid))?;
            beside.changed_by = facts.changed_by;
        }
        if !options.display_facts {
            return Ok(beside);
        }
        if role == "assistant" {
            if let Some(run) = run_id {
                beside.cut_calls = self
                    .store
                    .snapshot(session_ref, |tx| {
                        let mut calls = tx.cut_calls_of(run, Some(mid))?;
                        let imported: Option<Vec<crate::runner_snapshot::display::CutCall>> =
                            tx.imported_display("cut_calls", mid)?;
                        for call in imported
                            .into_iter()
                            .flatten()
                            .filter(|call| call.run == run)
                        {
                            calls
                                .entry((mid.to_owned(), call.call))
                                .or_insert(call.cause);
                        }
                        Ok(calls)
                    })?
                    .into_iter()
                    .map(|((_, id), cause)| (id, cause))
                    .collect();
            }
        }
        if beside.role.unwrap_or(role) == "assistant" {
            let facts = self.stored_server_fallback_facts(session_ref, session, role, message)?;
            beside.host_parts = facts.host_parts;
            beside.model_fallback = facts.model_fallback;
            beside.reply_model = self.reply_model(
                session_ref,
                session,
                mid,
                message,
                run_id,
                beside.model_fallback.as_ref(),
            )?;
        } else if beside.host_frame.is_none()
            && beside.host_frames.is_empty()
            && beside.host_parts.is_empty()
        {
            beside.host_parts =
                self.host_parts_of(session_ref, session, mid, role, message, sent)?;
        }
        // The calls that the plan's checks refused, with the reason.
        let refused = std::cell::RefCell::new(BTreeMap::new());
        let names = super::model_names::ModelNames::for_session(session);
        if session.harness == super::host::ANTIGRAVITY {
            // Each call has the same key as its attribution and display row,
            // and carries the tool definition version and the times the lane recorded
            // at dispatch and settlement. A call the lane never ran (one of the
            // agent's own tools) has its key and nothing else.
            let keys = super::call_identity::CallKeys::of(session);
            beside.tool_times = self.store.snapshot(session_ref, |tx| {
                message["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|part| {
                        let call = &part["functionCall"];
                        Some((call["id"].as_str()?, call["name"].as_str()))
                    })
                    .map(|(id, name)| {
                        let keyed = keys.step_call(tx, mid, id)?;
                        let times = keyed.times(tx)?;
                        let mut call = cortexkit_role_llm_runner::read::ToolTime::new(id);
                        call.started_at = times.dispatched_at;
                        call.finished_at = times.answered_at;
                        // A plan tool is stored under the agent's prefixed name; live frames
                        // name it by its plan name, so the page names it the same way.
                        if let Some(plan) =
                            name.and_then(crate::neutral::antigravity::plan_tool_name)
                        {
                            call =
                                call.with_name(names.of_call(plan, || {
                                    keyed.recorded(|key| tx.recorded_tool(key))
                                })?);
                        }
                        match super::call_identity::dispatch_or_refusal_of(tx, &keyed, id, false)? {
                            Some(Dispatched::To(_, pin)) => call = call.with_schema_pin(pin),
                            Some(Dispatched::Refused(why)) => {
                                refused.borrow_mut().insert(id.to_owned(), why);
                            }
                            None => {}
                        }
                        if let Some(carrier) = &keyed.carrier {
                            call = call.with_call_carrier(carrier);
                        }
                        Ok(call.with_call_key(keyed.key))
                    })
                    .collect::<rusqlite::Result<_>>()
            })?;
            beside.cut_calls.append(&mut refused.into_inner());
            beside.notices = self.notices_on(session_ref, session, ordinal, message)?;
            return Ok(beside);
        }
        if session.harness == crate::runner::host::CLAUDE_CODE {
            let facts = self.claude_display_facts(session_ref, mid)?;
            let unanswered = self.claude_unanswered(session_ref, mid, &facts)?;
            beside.completed_at = facts.completed_at_ms;
            let keys = super::call_identity::CallKeys::of(session);
            beside.tool_times = facts
                .tool_calls
                .iter()
                .filter(|call| call.started_at_ms.is_some())
                .map(|call| {
                    let own = format!("{mid}/{}", call.call_id);
                    // A call a moved session imported is served under the key its previous
                    // runner gave it, naming that runner as its carrier.
                    let keyed = if session.imported_calls.is_empty() {
                        super::call_identity::Keyed::own(own.clone())
                    } else {
                        self.store.snapshot(session_ref, |tx| {
                            keys.claude_code(
                                &super::call_identity::index_of(tx),
                                mid,
                                &call.call_id,
                            )
                        })?
                    };
                    let mut time = cortexkit_role_llm_runner::read::ToolTime::new(&call.call_id);
                    if let Some(name) = message["content"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|block| block["type"] == "tool_use" && block["id"] == call.call_id)
                        .and_then(|block| block["name"].as_str())
                    {
                        let bare = super::output_refs::claude_code_tool_name(name);
                        let plan = self.store.snapshot(session_ref, |tx| {
                            names.of_keyed_call(tx, bare, Some(&own))
                        })?;
                        if plan != name {
                            time = time.with_name(plan);
                        }
                    }
                    let pin = match self.claude_call_pin(session_ref, &keyed.key)? {
                        None if keyed.key != own => self.claude_call_pin(session_ref, &own)?,
                        pin => pin,
                    };
                    if let Some(pin) = pin {
                        time = time.with_schema_pin(pin);
                    }
                    if let Some(carrier) = &keyed.carrier {
                        time = time.with_call_carrier(carrier);
                    }
                    let times = self
                        .store
                        .snapshot(session_ref, |tx| tx.call_times(&keyed.key))?;
                    time = time.with_call_key(keyed.key);
                    if let Some(at) = times.dispatched_at {
                        time = time.with_started_at(at);
                    }
                    if let Some(at) = times.answered_at {
                        time = time.with_finished_at(at);
                    }
                    if let Some(why) = unanswered.get(&call.call_id) {
                        time = time.with_unanswered(*why);
                    }
                    if let Some(why) = times.refused {
                        refused.borrow_mut().insert(call.call_id.clone(), why);
                    }
                    Ok(time)
                })
                .collect::<Result<_, Refusal>>()?;
            beside.cut_calls.append(&mut refused.into_inner());
            self.mark_stopped(session_ref, run_id, &mut beside.tool_times)?;
            if super::declares_group(&session.harness, groups::NOTICES) {
                beside.notices = self.notices_on(session_ref, session, ordinal, message)?;
            }
            return Ok(beside);
        }
        let keys = super::call_identity::CallKeys::of(session);
        let served = self.store.snapshot(session_ref, |tx| {
            keys.of_message(&super::call_identity::index_of(tx), message)
        })?;
        let pi = session.harness == crate::runner::host::PI;
        beside.tool_times = tool_times(
            &session.harness,
            message,
            &served,
            &|keyed, id| {
                let dispatched = self.store.snapshot(session_ref, |tx| {
                    super::call_identity::dispatch_or_refusal_of(tx, keyed, id, pi)
                })?;
                Ok(match dispatched {
                    Some(Dispatched::To(_, pin)) => Some(pin),
                    Some(Dispatched::Refused(why)) => {
                        refused.borrow_mut().insert(id.to_owned(), why);
                        None
                    }
                    None => None,
                })
            },
            &|keyed| Ok(self.store.snapshot(session_ref, |tx| keyed.times(tx))?),
        )?;
        let in_message: BTreeMap<_, _> = if pi {
            super::call_identity::pi_calls(message)
                .filter_map(|call| Some((call["id"].as_str()?, call["name"].as_str()?)))
                .collect()
        } else {
            message["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|item| item["type"] == "tool")
                .filter_map(|item| Some((item["id"].as_str()?, item["name"].as_str()?)))
                .collect()
        };
        if !in_message.is_empty() {
            self.store.snapshot(session_ref, |tx| {
                for time in &mut beside.tool_times {
                    let Some(&name) = in_message.get(time.tool_call_id.as_str()) else {
                        continue;
                    };
                    let plan = names.of_keyed_call(tx, name, time.call_key.as_deref())?;
                    if plan != name {
                        time.name = Some(plan);
                    }
                }
                Ok(())
            })?;
        }
        beside.cut_calls.append(&mut refused.into_inner());
        if session.harness == crate::runner::host::OPENCODE2 {
            self.mark_stopped(session_ref, run_id, &mut beside.tool_times)?;
        }
        if super::declares_group(&session.harness, groups::NOTICES) {
            beside.notices = self.notices_on(session_ref, session, ordinal, message)?;
        }
        Ok(beside)
    }

    /// Mark each of `times` whose call a caller's stop of run `run` cut off before its
    /// provider answered it `unanswered: cancelled`
    /// ([`super::call_records::unanswered_by_stop`]). A time already naming why its call
    /// went unanswered keeps that.
    fn mark_stopped(
        &self,
        session_ref: &str,
        run: Option<&str>,
        times: &mut [cortexkit_role_llm_runner::read::ToolTime],
    ) -> Result<(), Refusal> {
        if run.is_none() || times.is_empty() {
            return Ok(());
        }
        self.store.snapshot(session_ref, |tx| {
            for time in times.iter_mut().filter(|time| time.unanswered.is_none()) {
                if let Some(key) = time.call_key.as_deref() {
                    if super::call_records::unanswered_by_stop(tx, key, run)? {
                        time.unanswered = Some(
                            cortexkit_role_llm_runner::live::tool_outcomes::CANCELLED.to_owned(),
                        );
                    }
                }
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Read row-only facts through the persisted content locator, even without a host.
    pub(super) fn claude_display_facts(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<crate::bridge::shim_v4::StepFacts, Refusal> {
        let reader = self.store.snapshot(session_ref, |tx| tx.content_reader())?;
        reader
            .entry_facts(&[mid])
            .map(|mut facts| facts.remove(mid).unwrap_or_default())
            .map_err(|why| {
                Refusal::from(Box::new(rusqlite::Error::InvalidParameterName(why)) as crate::Error)
            })
    }

    /// Why each call of Claude Code answer `mid` that `facts` name ended with no tool
    /// answering it, by call id, from what Claude Code stored for the call: `denied` when
    /// its permission was refused, else the gate's own refusal its stored result holds
    /// ([`super::tool_calls::gate_refusal`]): `not_executed` for the call the run's last
    /// allowed step made, `denied` for a tool the plan doesn't name. These are the marks an
    /// OpenCode 2 call carries for the same cases ([`opencode2_unanswered`]). A call that
    /// ran, or has no result yet, is absent.
    pub(super) fn claude_unanswered(
        &self,
        session_ref: &str,
        mid: &str,
        facts: &crate::bridge::shim_v4::StepFacts,
    ) -> Result<BTreeMap<String, &'static str>, Refusal> {
        let mut unanswered = BTreeMap::new();
        let mut asked = Vec::new();
        for call in facts
            .tool_calls
            .iter()
            .filter(|call| call.started_at_ms.is_some())
        {
            if claude_denied(call) {
                unanswered.insert(
                    call.call_id.clone(),
                    cortexkit_role_llm_runner::live::tool_outcomes::DENIED,
                );
            } else {
                asked.push(call.call_id.as_str());
            }
        }
        if asked.is_empty() {
            return Ok(unanswered);
        }
        let reader = self.store.snapshot(session_ref, |tx| tx.content_reader())?;
        let results = reader
            .call_results(mid, &asked)
            .map_err(|why| Box::new(rusqlite::Error::InvalidParameterName(why)) as crate::Error)?;
        for (call, result) in &results {
            if let Some(why) = super::tool_calls::gate_refusal(result) {
                unanswered.insert(call.clone(), why);
            }
        }
        Ok(unanswered)
    }

    /// One descriptors-mode page entry, from the entry's envelope columns and its
    /// descriptor record: the message with media and large payloads already replaced at
    /// intake, the fixed-budget fallback applied with references hashed at intake, and
    /// the stored content digests. The described message is rebuilt from `stored`, the
    /// entry read with its body; an entry with no record yet gets one computed from that
    /// body and stored once.
    #[allow(clippy::too_many_arguments)]
    fn described(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        stored: &super::store::entries::Entry,
        final_of: &dyn Fn(&str) -> Result<Option<u64>, Refusal>,
        entry_stamp: &EntryStamp<'_>,
        reply_methods: &ReadReplyMethods,
        turn_end_stamps: &ReadTurnEndStamps,
        options: ReadOptions,
        block_orders: Option<&super::block_order::ReadOrders>,
        moved: Option<&store::moved_messages::Beside>,
    ) -> Result<String, Refusal> {
        let ordinal = stored.ordinal;
        let display_facts = options.display_facts;
        let unreadable = |problem: &str| {
            tracing::warn!(target: "runner", reason = "read_entry_unreadable", ordinal, problem, "session.read page refused");
            Refusal::transient("a transcript entry cannot be read right now")
        };
        let found = self.stored_description(session_ref, session, stored, true)?;
        let base = &found.described.base;
        // A profile whose bodies name no id of their own (an `anthropic-messages` body is a
        // bare Messages API message) takes the entry's id from the index, as every other
        // read path does; any other profile's body names its own.
        let ids_from_index = super::store::entry_codec::for_session(session)
            .map_err(|_| unreadable("unsupported_serializer_profile"))?
            .ids_from_index();
        let mid = if ids_from_index {
            Some(stored.mid.as_str())
        } else {
            base["id"].as_str()
        }
        .filter(|id| !id.is_empty())
        .ok_or_else(|| unreadable("message_id_missing"))?;
        let run_id = found.run_id.as_ref().filter(|_| moved.is_none());
        let run = match run_id {
            Some(run_id) => Some(RunAttribution {
                run_id: run_id.clone(),
                episode: "1".into(),
                is_final: final_of(run_id)? == Some(found.ordinal),
            }),
            None => None,
        };
        let delivered_as = found
            .delivered_as
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| unreadable("delivery_not_json"))?;
        let placeholder = RawValue::from_string("null".into()).expect("null is JSON");
        let role = match session.harness.as_str() {
            "pi" => crate::compaction::pi::role(base),
            crate::runner::host::OPENCODE2 => {
                crate::runner::store::entry_codec::opencode2::model_role(base)
            }
            crate::runner::host::CLAUDE_CODE => base["role"].as_str(),
            _ if gemini_body(base) => Some(stored.role.as_str()),
            // Only these hosts' sessions have an entry codec, which this read needed.
            _ => None,
        }
        .unwrap_or_default();
        let rich_ui = entry_stamp(run_id, role, found.ordinal)?;
        // The described message keeps each tool part's times and call ids: intake
        // replaces only media and large strings.
        let beside = match moved {
            Some(_) => Beside::default(),
            None => self.beside(
                session_ref,
                session,
                found.ordinal,
                mid,
                role,
                base,
                found.run_id.as_deref(),
                options,
            )?,
        };
        let reply_method = self.read_reply_method(
            session_ref,
            stored,
            reply_methods,
            moved.is_none()
                && options.reply_method
                && super::reply_method::enabled(&session.harness)
                && beside.role.unwrap_or(role) == "assistant",
        )?;
        let turn_end_word = self.read_turn_end_stamp(
            session_ref,
            stored,
            turn_end_stamps,
            options.turn_end_word && beside.role.unwrap_or(role) == "assistant",
            moved.is_some(),
        )?;
        // OpenCode 2 keeps a message's time at the top level; a Pi entry's is the time Pi
        // wrote it, from its own `timestamp`. A Messages API message has none.
        let pi_time = (session.harness == "pi").then(|| {
            pi_entry_time(base).map_or(Value::Null, |created| json!({"created": created}))
        });
        let time = match session.harness.as_str() {
            "pi" => pi_time.as_ref().unwrap_or(&Value::Null),
            crate::runner::host::OPENCODE2 => &base["time"],
            _ => &Value::Null,
        };
        let completed_at = display_facts
            .then(|| completed_at(&session.harness, base, role, time))
            .flatten();
        let created_at = display_facts
            .then(|| created_at(&session.harness, base, time))
            .flatten();
        let mut entry = Entry {
            ordinal: found.ordinal,
            mid,
            role: beside
                .role
                .unwrap_or_else(|| options.envelope_role(&session.harness, role, base)),
            time,
            written_at: found.written_at,
            delivered_as,
            tool_calls: match moved {
                Some(_) => Vec::new(),
                None => self.store.snapshot(session_ref, |tx| {
                    super::call_identity::attribution_for_entry(
                        tx,
                        &super::call_identity::CallKeys::of(session),
                        base,
                        mid,
                    )
                })?,
            },
            run,
            rich_ui,
            reply_method,
            turn_end_word,
            client_message_id: beside.client_message_id,
            sender: beside.sender,
            send_id: beside.send_id,
            speaks_for: beside.speaks_for,
            notice: beside.notice,
            keep: beside.keep,
            changed_by: beside.changed_by,
            notices: beside.notices,
            tool_times: display_tool_times(beside.tool_times, &beside.cut_calls),
            host_parts: beside.host_parts,
            model_fallback: beside.model_fallback,
            reply_model: beside
                .reply_model
                .filter(|_| stored.runner_entry().is_none()),
            part_orders: self.read_part_orders(
                session_ref,
                session,
                mid,
                role,
                base,
                block_orders.filter(|_| moved.is_none()),
            ),
            host_frame: beside.host_frame,
            host_frames: beside.host_frames,
            joined_sends: beside.joined_sends,
            live_id: beside.live_id,
            runner_entry: (display_facts || options.display_rows)
                .then(|| stored.runner_entry())
                .flatten(),
            completed_at: completed_at.or(beside.completed_at),
            created_at,
            display_reasoning: Vec::new(),
            attribution: None,
            reasoning_summaries: Vec::new(),
            file_names: Vec::new(),
            message: &placeholder,
            digest: Some(&found.digest),
            part_digests: Some(
                found
                    .parts
                    .iter()
                    .map(|part| PartDigest {
                        part: part.part.clone(),
                        digest: part.digest.clone(),
                    })
                    .collect(),
            ),
        };
        if let Some(moved) = moved {
            moved::answer(&mut entry, moved, options, self.serve_host_frame_lists());
        }
        sealed::bind_read(session_ref, &mut entry)?;
        let encoded = |entry: &Entry<'_>| {
            serde_json::to_string(entry).map_err(|_| unreadable("entry_not_json"))
        };
        // Everything in the entry but the message counts against the message's budget.
        let envelope = encoded(&entry)?.len() - "null".len();
        let served = found.described.serve(envelope).map_err(|_| {
            Refusal::new(
                errors::REPLY_TOO_LARGE,
                "the message's structure does not fit the descriptor budget",
                Some(json!({"limit": DESCRIPTOR_MESSAGE_MAX, "subject": {"kind": "message", "session": session.session, "ordinal": ordinal}})),
            )
        })?;
        // OpenCode keeps a person's words in `text`, every other harness in `content`.
        let shortened = ["content", "text"]
            .iter()
            .any(|name| served[*name] != base[*name]);
        if entry.host_frame.is_some() && shortened {
            // A descriptor can replace an oversized text part. Its bytes no longer
            // prove the wrapper, so don't publish a frame or its derived host keys.
            entry.host_frame = None;
            entry.host_parts.clear();
        }
        if !entry.host_frames.is_empty() && shortened {
            // A descriptor can replace one oversized text without replacing its
            // neighbors. Reproject against the served bytes to keep only valid frames.
            let codec = super::store::entry_codec::for_session(session)
                .map_err(|_| unreadable("entry_codec_unavailable"))?;
            let row = cortexkit_role_llm_runner::display::project_with_facts(
                codec.profile(),
                &served,
                None,
                &cortexkit_role_llm_runner::display::ProjectionFacts::default()
                    .with_host_frames(&entry.host_frames),
            )
            .map_err(|_| unreadable("entry_unprojectable"))?;
            entry.host_parts = super::steer_rows::SteerRow::host_parts(&row);
            entry.host_frames = row.host_frames.unwrap_or_default();
        }
        let message =
            serde_json::value::to_raw_value(&served).map_err(|_| unreadable("entry_not_json"))?;
        entry.message = &message;
        let answer = encoded(&entry)?;
        if !display_facts {
            return Ok(answer);
        }
        // The message is served the same with and without the reasoning beside it, so its budget
        // was computed before. The reasoning goes along only where the whole entry still fits.
        entry.display_reasoning = self.reasoning_beside(session_ref, base, moved)?;
        if entry.display_reasoning.is_empty() {
            return Ok(answer);
        }
        let whole = encoded(&entry)?;
        Ok(if whole.len() <= DESCRIPTOR_MESSAGE_MAX {
            whole
        } else {
            answer
        })
    }

    /// `session.head` for the attested caller: lineage, cut, last run, the session's
    /// spend (`session_usage`), the next turn's model, and the caller's own send grant
    /// (`head_sender`).
    pub async fn head(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        strict_empty(params)?;
        let session_ref = binding.session_ref()?;
        let mut _guard = Some(self.lock(&session_ref).await);
        if !self
            .store
            .snapshot(&session_ref, |tx| tx.window_is_open())?
        {
            self.observe_locked(&session_ref, &mut _guard).await;
        }
        let Some(session) = self.readable_snapshot(&session_ref)? else {
            let _gate = self.folder_barrier(&session_ref, binding, None)?;
            return Ok(
                serde_json::to_value(self.unwritten_head(&session_ref)).expect("head is JSON")
            );
        };
        let session = self
            .awaken_for_read(&session_ref, &mut _guard)
            .await?
            .unwrap_or(session);
        drop(_guard.take());
        let input = self
            .model_input_cached(&session, session.host_model.as_ref())
            .await?;
        _guard = Some(self.lock(&session_ref).await);
        let Some(current) = self.readable_snapshot(&session_ref)? else {
            let _gate = self.folder_barrier(&session_ref, binding, None)?;
            return Ok(
                serde_json::to_value(self.unwritten_head(&session_ref)).expect("head is JSON")
            );
        };
        // Model metadata is host-specific, not lineage-specific. A cut does not
        // invalidate it, but a replaced host or model must not inherit it.
        let input = if current.host.as_ref().map(|h| &h.id) == session.host.as_ref().map(|h| &h.id)
            && current.host_model == session.host_model
        {
            input
        } else {
            cortexkit_role_llm_runner::read::HeadInput::new("unknown")
        };
        let (head, waiting) = {
            let _gate = self.folder_barrier(&session_ref, binding, Some(&current))?;
            self.project_head(binding, &session_ref, &current, input)?
        };
        let mut model_change = Value::Null;
        self.put_model_change(&session_ref, &current, None, &mut model_change)?;
        drop(_guard.take());
        Ok(self
            .whole_head(
                &session_ref,
                head.with_kept_parts(self.kept_part_count(&session_ref, &current.incarnation())),
                waiting,
                model_change,
            )
            .await)
    }

    /// The projected `head` with everything a head names beside it, some of which is read
    /// without the session's lock.
    pub(super) async fn whole_head(
        &self,
        session_ref: &str,
        head: HeadMeta,
        waiting: Option<Value>,
        model_change: Value,
    ) -> Value {
        let mut reply = json!(match self.sealed_formats(session_ref).await {
            Some(formats) => head.with_sealed_formats(formats),
            None => head,
        });
        if let Some(waiting) = waiting {
            reply[super::plan_wait::WAITING_SEND] = waiting;
        }
        super::model_change::merge_model_change(&mut reply, model_change);
        if let Some(through) = self.sealed_through(session_ref) {
            reply["sealed_through"] = json!(through);
        }
        if let Some(blocked) = self.seal_blocked(session_ref).await {
            reply["seal_blocked"] = json!(blocked);
        }
        reply
    }

    /// Project the current runner facts while holding the session lock, without
    /// observing, awakening or asking the host for metadata.
    pub(super) fn project_head(
        &self,
        binding: &Binding,
        session_ref: &str,
        session: &SessionRecord,
        input: cortexkit_role_llm_runner::read::HeadInput,
    ) -> Result<(HeadMeta, Option<Value>), Refusal> {
        // Also while the intake waits in line, or for its host: a reader takes a head that
        // doesn't say so for complete, and would count the rest as new messages later.
        let intake = session.history_intake_open;
        let catalog = self
            .store
            .read(session_ref, |tx| tx.entry_catalog(&session.lineage))?;
        let (cut, waiting, backup) = self.store.snapshot(session_ref, |tx| {
            let waiting = if session.hold.as_ref().is_some_and(|hold| hold.on) {
                None
            } else {
                super::plan_wait::waiting_head(tx)?
            };
            let backup =
                if self.move_cover.get().is_some() && crate::agent_streams::backs_up(session) {
                    tx.head_backup()?
                } else {
                    None
                };
            Ok((tx.window_cut(&session.lineage)?, waiting, backup))
        })?;
        // Where the host's newest marker starts what the model sees; without a marker that is
        // the chat's first message. It isn't the first message stored here: a chat that came
        // from another harness begins here after the messages that stayed in sealed files.
        let first_ordinal = if cut.is_some() {
            catalog.first_ordinal
        } else {
            1
        };
        let mut meta = HeadMeta::new(
            session.history_version,
            session.incarnation(),
            first_ordinal,
            session.last_activity,
        );
        if let Some(status) = backup {
            meta.updated_at = Some(session.last_activity.max(status.updated_at));
            if let Some(backup) = status.backup {
                meta = meta.with_backup(backup);
            }
        }
        if self.serves_turn_end_stamps() {
            if let Some(reply) = super::turn_end_stamp::plan_reply(session) {
                meta = meta.with_plan_reply(reply);
            }
        }
        if let Some(policy) = session.reported_policy() {
            meta = policy.report(meta);
        }
        if let Some(mut released) = session.released {
            released.delete_after_ms = released.delete_after_ms.max(session.last_activity);
            meta = meta.with_released(released);
        }
        if super::recovery_reads::local_only() {
            meta = meta.with_host(cortexkit_role_llm_runner::read::HostState::Unknown);
        }
        meta = meta.with_input(input);
        if let Some(cut) = cut {
            if let Some(head) = cut.head.as_ref() {
                meta = meta.with_cut(cortexkit_role_llm_runner::read::HeadCut::new(
                    &head.mid,
                    &head.digest,
                    head.written_at,
                ));
            } else {
                let written_at = match cut.marker_written_at {
                    Some(written_at) => written_at,
                    None => {
                        self.store
                            .snapshot(session_ref, |tx| tx.message_assignment(&cut.first_mid))?
                            .ok_or_else(|| {
                                Refusal::new(
                                    "cut_unreadable",
                                    "window cut has no durable assignment",
                                    None,
                                )
                            })?
                            .written_at
                    }
                };
                meta = meta.with_cut(cortexkit_role_llm_runner::read::HeadCut::new(
                    cut.mid, cut.digest, written_at,
                ));
            }
        }
        // Also a chat whose messages all stayed in sealed files has a newest one.
        if catalog.end > 1 {
            meta = meta.with_last_ordinal(catalog.end - 1);
        }
        if let Some(head) = self.store.last_cursor(session_ref)? {
            meta = meta.with_head(head.to_head());
        }
        // The most recent run has started or is waiting for its first spending check.
        // A run whose own send the host already has (handed over, landed or in doubt)
        // has started even while
        // its record still says `pending`, as its send's reply and `run.status` answer:
        // `active`. Only a run still waiting in the ledger behind another is skipped.
        // Without this, a run whose landing observation has not caught up (a window
        // session's head does not observe the host) would let an earlier, finished run
        // stand for it, so a turn waiting on a held call would read as completed.
        // Runs are read one at a time from the newest, so a session's long run history
        // is never loaded; only the runs still queued behind another are passed over.
        let mut before = None;
        while let Some((seq, run)) = self.store.read(session_ref, |tx| {
            tx.newest_run_summary::<RunMeta>(&session.lineage, before)
        })? {
            before = Some(seq);
            let state = if run.state == "pending" {
                if !run
                    .restart
                    .as_ref()
                    .is_some_and(|restart| restart.preflight_spend.is_some())
                {
                    let send: Option<SendRecord> =
                        self.store.read(session_ref, |tx| tx.send(&run.send_id))?;
                    if !send.is_some_and(|send| self.handed(&send)) {
                        continue;
                    }
                }
                cortexkit_role_llm_runner::run::states::ACTIVE.to_owned()
            } else {
                run.state.clone()
            };
            let (paused, reason, wait, causes) = if run.terminal() {
                (
                    false,
                    run.reason.clone(),
                    run.ending_awaits(self.now()),
                    super::causes::told(run.error.as_ref(), run.causes.as_ref()).cloned(),
                )
            } else {
                let live = self.live_run(session_ref, &run)?;
                let causes = super::causes::of_wait(self, session_ref, &run, &live)?;
                let reason = live.reason.map(String::from);
                (
                    live.paused,
                    reason.or_else(|| run.reason.clone()),
                    live.awaits,
                    causes,
                )
            };
            meta = meta.with_last_run_state(LastRunState {
                run_id: run.run_id.clone(),
                state: if paused { "paused".to_owned() } else { state },
                reason,
                resume_not_before_ms: run.plan_pause().and_then(|plan| plan.resume_floor()),
                awaits: wait,
            });
            if let Some(detail) = run.spend_limit() {
                meta = meta.with_last_run_spend_limit(detail.clone());
            }
            if let Some(error) = last_run_error(&run) {
                meta = meta.with_last_run_error(error);
            }
            if let Some(stamp) = super::rich_ui::latest(run.rich_ui.as_ref(), &run.rich_ui_steps) {
                meta = meta.with_last_run_rich_ui(stamp.clone());
            }
            if let Some(method) =
                super::reply_method::latest(run.reply_method, &run.reply_method_steps)
                    .filter(|_| super::reply_method::enabled(&session.harness))
            {
                meta = meta.with_last_run_reply_method(method);
            }
            if let Some(causes) = causes {
                meta = meta.with_last_run_causes(causes);
            }
            break;
        }
        if let Some(usage) = self.store.snapshot(session_ref, |tx| tx.session_usage())? {
            meta = meta.with_usage(usage);
        }
        if let Some(model) = self.head_model(session)? {
            meta = meta.with_model(model);
        }
        if self
            .delivery_describe(&session.harness)
            .declares(groups::SERVICE_TIER)
        {
            meta = meta.with_service_tier(session.head_selection.default_tier().as_str());
        }
        let declared = self
            .delivery_describe(&session.harness)
            .delivery_order_modes
            .unwrap_or_default();
        if let Some(sender) = head_sender(binding, session, &declared) {
            meta = meta.with_sender(sender);
        }
        // Until a moved head's first history intake is complete, `last_ordinal` names only
        // what is stored so far (`history_intake`).
        if intake {
            meta = meta.with_history_intake_running();
        }
        debug_assert!(meta.snapshot_consistent(), "{meta:?}");
        Ok((meta, waiting))
    }

    /// The model the session's next turn uses (`session.head.model`). On a harness with
    /// head selection, the session's selection, once a plan or the host recorded one: a
    /// send that names no model runs under it. Otherwise the model the session froze. (A
    /// user message naming its own model was OpenCode 1's; no host's stored row names one.)
    fn head_model(
        &self,
        session: &SessionRecord,
    ) -> Result<Option<cortexkit_role_llm_runner::read::HeadModel>, Refusal> {
        use cortexkit_role_llm_runner::read::HeadModel;
        if let Some(choice) = &session.head_selection.current {
            let head = HeadModel::new(choice.provider.clone(), choice.model.clone());
            return Ok(Some(match &choice.variant {
                Some(variant) => head.with_variant(variant.clone()),
                None => head,
            }));
        }
        let text = |value: &Value| {
            value
                .as_str()
                .filter(|text| !text.is_empty())
                .map(str::to_owned)
        };
        let frozen = session.frozen.get("model").unwrap_or(&Value::Null);
        Ok(match (text(&frozen["provider"]), text(&frozen["model"])) {
            (Some(provider), Some(model)) => {
                let mut head = HeadModel::new(provider, model);
                if let Some(variant) = text(&frozen["variant"]) {
                    head = head.with_variant(variant);
                }
                Some(head)
            }
            _ => None,
        })
    }

    fn run_in(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run_id: &str,
    ) -> Result<Option<RunMeta>, Refusal> {
        let run: Option<RunMeta> = self.store.read(session_ref, |tx| tx.run_summary(run_id))?;
        Ok(run.filter(|r| r.lineage == session.lineage && r.state != "retracted"))
    }

    /// The run's stored summary in the current lineage; a run with no entry yet has an
    /// empty one.
    fn run_facts(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run_id: &str,
    ) -> Result<super::store::projections::RunFacts, Refusal> {
        Ok(self
            .store
            .snapshot(session_ref, |tx| tx.run_facts(&session.lineage, run_id))?
            .unwrap_or_default())
    }

    /// One stored entry, parsed: the only transcript body status and result ever read. The
    /// body is read from the harness with no store connection held.
    async fn entry_row(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinal: u64,
    ) -> Result<Row, Refusal> {
        let stored = self
            .store
            .entry_later(session_ref, false, |tx| {
                tx.entry_index_at(&session.lineage, ordinal)
            })
            .await?
            .ok_or_else(|| Refusal::transient("a transcript entry cannot be read right now"))?;
        let numbered = stored.tag_rendered.then(|| session.numbered_reply(ordinal));
        let raw = as_messages_show(stored.raw, numbered)
            .and_then(RawValue::from_string)
            .map_err(|_| Refusal::transient("invalid ingested history"))?;
        parse_indexed(vec![(stored.mid, raw)])
            .pop()
            .ok_or_else(|| Refusal::transient("invalid ingested history"))
    }

    pub(super) async fn run_status(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: RunStatusRequest = decode_strict(params, &["run_id"])?;
        let session_ref = binding.session_ref()?;
        let Some(session) = self.readable(binding).await? else {
            // An installed import that nobody has started has no records of a session yet, so
            // no turn of it can be running.
            let never_started =
                request.run_id.is_none() && self.unadopted_import(&session_ref)?.is_some();
            return Ok(json!({"state": if never_started { "idle" } else { "unknown" }}));
        };
        let Some(run_id) = request.run_id else {
            // The optional session-level form, in this runner's own schema.
            let state = match &session.host {
                Some(_) if session.parked => "idle",
                Some(host) => match self.host_for(&session)?.state(&session.key, &host.id).await {
                    Ok((host::HostState::Idle, _)) => "idle",
                    Ok((host::HostState::Busy, _)) => "busy",
                    Ok((host::HostState::Ended, _)) => "ended",
                    _ => "unknown",
                },
                None => "unknown",
            };
            let mut answer = json!({"state": state});
            self.put_model_change(&session_ref, &session, None, &mut answer)?;
            return Ok(answer);
        };
        let Some(run) = self.run_in(&session_ref, &session, &run_id)? else {
            return Ok(json!({"state": "unknown"}));
        };
        self.run_status_of(&session_ref, &session, &run).await
    }

    /// The `run.status` answer for `run`, from its stored record and summary. It reads no
    /// transcript body unless the run asked for wake directives and completed, when it
    /// reads the run's final answer to parse them.
    pub(super) async fn run_status_of(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: &RunMeta,
    ) -> Result<Value, Refusal> {
        let state = if run.state == "pending" {
            "active"
        } else {
            run.state.as_str()
        };
        let mut status = RunStatus::new(state);
        status.context_ceiling = run.context_ceiling.clone();
        if let Some(reason) = &run.reason {
            status = status.with_reason(RunReason::from(reason.clone()));
        }
        let live = if run.terminal() {
            None
        } else {
            Some(self.live_run(session_ref, run)?)
        };
        if let Some(wait) = run.ending_awaits(self.now()) {
            status = status.with_awaits(wait);
        }
        if let Some(live) = &live {
            if live.paused {
                status.state = "paused".into();
            }
            if let Some(deadline) = live.deadline_ms() {
                status = status.with_deadline_ms(deadline);
            }
            if let Some(reason) = live.reason.clone() {
                status = status.with_reason(reason);
            }
            if let Some(wait) = live.awaits.clone() {
                status = status.with_awaits(wait);
            }
            if let Some(detail) = run.spend_limit() {
                status = status.with_spend_limit(detail.clone());
            }
            status.resume_not_before_ms = run.plan_pause().and_then(|plan| plan.resume_floor());
            status = status.with_held_calls(live.held_calls.clone());
        }
        if let Some(error) = run.run_error() {
            status = status.with_error(error);
        }
        if run.terminal() {
            // Only the steers' own delivery results are read, never the session's sends.
            let undelivered = self.store.snapshot(session_ref, |tx| {
                let mut undelivered = Vec::new();
                for id in &run.steers {
                    let delivered: Option<cortexkit_role_llm_runner::send::Delivered> =
                        tx.send_delivered(id)?;
                    if !delivered.is_some_and(|d| d.is_delivered()) {
                        undelivered.push(id.clone());
                    }
                }
                Ok(undelivered)
            })?;
            status = status.with_undelivered_steers(undelivered);
        }
        let facts = self.run_facts(session_ref, session, &run.run_id)?;
        // `run.result` reads the same stored summary, so a run's status and its result
        // always report identical token counts.
        status = status.with_usage(super::service_tier::run_usage(
            facts.usage.clone(),
            run.last_answering_tier().unwrap_or_default(),
        ));
        let final_row = match facts.final_assistant {
            Some(ordinal) if super::directives::wants_final_row(run) => {
                Some(self.entry_row(session_ref, session, ordinal).await?)
            }
            _ => None,
        };
        status.directives = super::directives::evaluate(run, || Ok(final_row))?;
        if run.terminal() {
            if let Some(finish) = normalized_finish(session, &facts) {
                status = status.with_finish(finish);
            }
        }
        let mut value = serde_json::to_value(status).expect("run status is JSON");
        run.omit_mixed_model_tiers(&mut value);
        if !run.terminal() {
            self.put_model_change(session_ref, session, Some(&run.run_id), &mut value)?;
        }
        super::causes::project_run_causes(run.causes.as_ref(), &mut value);
        if let Some(live) = &live {
            super::causes::tell_wait(self, session_ref, run, live, &mut value)?;
        }
        run.include_indeterminate_calls(&mut value);
        if run.terminal() {
            if let Some(finish) = &facts.final_finish {
                value["final_step_finish_reason"] = json!(finish);
            }
            // The same result `run.result` serves, read from it so the two always agree.
            if run.structured_request.is_some() {
                let result = self.run_result_of(session_ref, session, run).await?;
                if let Some(structured) = result.get("structured_output") {
                    value["structured_output"] = structured.clone();
                }
            }
        }
        Ok(value)
    }

    pub(super) async fn run_result(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: RunResultRequest = decode_strict(params, &["run_id"])?;
        let unknown = || Refusal::new(errors::UNKNOWN_RUN, "the session has no such run", None);
        let session = self.readable(binding).await?.ok_or_else(unknown)?;
        let session_ref = binding.session_ref()?;
        let run = self
            .run_in(&session_ref, &session, &request.run_id)?
            .ok_or_else(unknown)?;
        self.run_result_of(&session_ref, &session, &run).await
    }

    /// The `run.result` answer for `run`, from its stored record and summary. The only
    /// transcript body it reads is the final message of a completed run.
    pub(super) async fn run_result_of(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: &RunMeta,
    ) -> Result<Value, Refusal> {
        let live = if run.terminal() {
            None
        } else {
            Some(self.live_run(session_ref, run)?)
        };
        let pause = live.as_ref().filter(|live| live.paused);
        let plan_wait = pause
            .filter(|_| run.plan_pause().is_some())
            .and_then(|pause| pause.awaits.clone());
        let state = if pause.is_some() {
            "paused"
        } else if run.state == "pending" {
            "active"
        } else {
            run.state.as_str()
        };
        let mut result = RunResult::new(&run.run_id, state);
        result.context_ceiling = run.context_ceiling.clone();
        if let Some(reason) = pause.and_then(|pause| pause.reason.clone()) {
            result = result.with_reason(String::from(reason));
            if let Some(detail) = run.spend_limit() {
                result = result.with_spend_limit(detail.clone());
            }
        } else if let Some(reason) = &run.reason {
            result = result.with_reason(reason);
        }
        if let Some(error) = run.run_error() {
            result = result.with_error(error);
        }
        if let Some(wait) = plan_wait.or_else(|| run.ending_awaits(self.now())) {
            result = result.with_awaits(wait);
        }
        let facts = self.run_facts(session_ref, session, &run.run_id)?;
        result = result.with_usage(super::service_tier::run_usage(
            facts.usage.clone(),
            run.last_answering_tier().unwrap_or_default(),
        ));
        if run.terminal() {
            if let Some(finish) = normalized_finish(session, &facts) {
                result = result.with_finish(finish);
            }
        }
        // Completed runs name their last model step's assistant entry: sealing records an
        // empty one when the host stored none. A run completed before that entry was
        // recorded has none, and keeps the historical OpenCode 2/Pi fallback rather than
        // turn a result readers decode today into a malformed one.
        let index = facts.final_assistant.or_else(|| {
            (session.harness != crate::runner::host::CLAUDE_CODE)
                .then_some(facts.last_entry)
                .flatten()
        });
        let final_row = match (run.state == "completed", index) {
            (true, Some(index)) => {
                Some((index, self.entry_row(session_ref, session, index).await?))
            }
            _ => None,
        };
        result.directives = super::directives::evaluate(run, || {
            Ok(final_row
                .as_ref()
                .filter(|_| facts.final_assistant.is_some())
                .map(|(_, row)| row.clone()))
        })?;
        let mut final_text = None;
        if let Some((index, row)) = final_row {
            let text = if row.role == "assistant" {
                // The final text as every exposure shows it: cleaned of tag notation
                // when this run rendered tags, as written otherwise, and never cleaned
                // when it is a structured output's final text.
                let clean = run.tag_rendered
                    && !run.structured_request.as_ref().is_some_and(|r| {
                        r.mode == cortexkit_role_llm_runner::structured_output::Mode::FinalText
                    });
                let parts: Vec<String> = row
                    .text
                    .iter()
                    .map(|text| {
                        if clean {
                            Cleaning::CopiedNumbers.clean(text)
                        } else {
                            text.clone()
                        }
                    })
                    .collect();
                cortexkit_role_llm_runner::run::join_text_parts(&parts)
            } else {
                String::new()
            };
            final_text = Some(text.clone());
            result = result.with_final_message(FinalMessage {
                ordinal: index,
                mid: row.id.clone(),
                text,
            });
        }
        if let Some(structured) = structured_of(session, run, final_text.as_deref()) {
            result = result.with_structured_output(structured);
        }
        let mut answer = serde_json::to_value(result).expect("run result is JSON");
        run.omit_mixed_model_tiers(&mut answer);
        super::causes::project_run_causes(run.causes.as_ref(), &mut answer);
        if let Some(live) = &live {
            super::causes::tell_wait(self, session_ref, run, live, &mut answer)?;
        }
        run.include_indeterminate_calls(&mut answer);
        Ok(answer)
    }
}

/// The stored message `raw` as `session.read` serves it. Only an Antigravity reply is stored
/// with the message numbers its model repeated, which `numbered` takes out of a reply whose
/// request showed them; other hosts' replies are cleaned before they get here.
fn as_messages_show(raw: String, numbered: Option<Cleaning>) -> Result<String, serde_json::Error> {
    let Some(cleaning) = numbered else {
        return Ok(raw);
    };
    let mut message: Value = serde_json::from_str(&raw)?;
    if gemini_body(&message) && store::entry_codec::clean_gemini_answer(&mut message, cleaning) {
        return Ok(message.to_string());
    }
    Ok(raw)
}

/// The normalized reason the run's last model step finished with (llm-runner §6.6):
/// the newest assistant entry's recorded reason, read through the session harness's
/// source. Absent when no model step ran, the step recorded no reason, or the harness
/// has no contract source. Tool calls aren't passed as emitted: the AI SDK's reason
/// already says `tool-calls` for a step that ended with them.
pub(super) fn normalized_finish(
    session: &SessionRecord,
    facts: &store::projections::RunFacts,
) -> Option<cortexkit_role_llm_runner::finish::Finish> {
    let source = store::entry_codec::for_session(session)
        .ok()?
        .finish_source()?;
    cortexkit_role_llm_runner::finish::normalize(source, facts.final_finish.as_deref(), false)
        .ok()
        .flatten()
}

#[cfg(test)]
mod loop_tests;
