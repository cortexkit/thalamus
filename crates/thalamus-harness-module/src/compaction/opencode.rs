//! What the asynchronous compaction engine needs to know about OpenCode 1 messages:
//! which parts carry text and tags, which reasoning a provider signs, how a plan
//! becomes edits the thin shim applies, how large a request is, and what a
//! provider's "prompt too long" error states.
//!
//! The engine in runner-core never decodes host bytes; everything OpenCode-shaped
//! lives here.
use crate::bridge::shim::{Edit as ShimEdit, Field, InsertPosition};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use thalamus_runner_core::compaction::{Edit, Harness, Part, Plan, Transcript};
use thalamus_runner_core::PartKind;

/// A message OpenCode will not change in a way the model sees: a user message, or an
/// assistant message whose step has finished.
pub fn finished(message: &Value) -> bool {
    message["info"]["role"] == "user"
        || (message["info"]["role"] == "assistant"
            && message["info"]["time"]["completed"].is_number())
}

/// OpenCode's native compaction records: the user message carrying a `compaction`
/// part and the assistant summary answering it. The runner writes them as host
/// bookkeeping; they are never transcript entries, read entries or tagged parts.
pub fn marker(message: &Value) -> bool {
    message["info"]["summary"] == true
        || message["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "compaction"))
}

/// The `info` member that marks a transcript entry the runner wrote itself: a send
/// delivered with a tool result. OpenCode never stores such an entry; its text reached
/// the model appended to that tool result's output, so the host's message array has no
/// message with its id.
pub const DELIVERED_SEND: &str = "thalamus_delivery";

/// Whether `message` is a runner-written entry for a send delivered with a tool
/// result (see [`DELIVERED_SEND`]) rather than a host message.
pub fn delivered_send(message: &Value) -> bool {
    message["info"][DELIVERED_SEND].is_object()
}

/// The tagged text of a part and its ledger kind: a text part's text, or a finished
/// tool call's output. Empty text renders unchanged, so it carries no tag.
pub fn taggable(part: &Value) -> Option<(PartKind, &str)> {
    let (kind, text) = match part["type"].as_str()? {
        "text" => (PartKind::TEXT, part["text"].as_str()?),
        "tool" if part["state"]["status"] == "completed" => {
            (PartKind::TOOL_RESULT, part["state"]["output"].as_str()?)
        }
        _ => return None,
    };
    (!text.is_empty()).then(|| (PartKind::new(kind).expect("nonempty kind"), text))
}

/// The field of a part a tag or text edit changes: a tool's output, else `text`.
fn field(part: &Value) -> Field {
    if part["type"] == "tool" {
        Field::Output
    } else {
        Field::Text
    }
}

/// OpenCode's part predicates for the views engine. Every reasoning part that carries
/// provider metadata is treated as signed: OpenCode keeps a provider's signature or
/// encrypted content there, and changing anything before it invalidates it.
pub struct OpenCode;

impl Harness for OpenCode {
    fn is_signed_reasoning(&self, part: &Part) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(&part.bytes) else {
            return false;
        };
        value["type"] == "reasoning"
            && value["metadata"]
                .as_object()
                .is_some_and(|metadata| !metadata.is_empty())
    }
    fn is_text(&self, part: &Part) -> bool {
        serde_json::from_str::<Value>(&part.bytes)
            .ok()
            .is_some_and(|value| taggable(&value).is_some())
    }
    /// A tool call and its result are one OpenCode part, so no edit can separate them.
    fn tool_pair_split(&self, _: &[Transcript], _: &Plan) -> bool {
        false
    }
    /// OpenCode 1.18.35 keeps the provider's metadata for a text part in the part's
    /// `metadata` (`TextPart`, `packages/schema/src/v1/session.ts:102-115`, filled from
    /// the stream's `providerMetadata` in `session/processor.ts:500-544`) and sends it
    /// back with the text as `providerMetadata` (`session/message-v2.ts:288-294`). A
    /// text part with any metadata therefore carries provider state.
    fn carries_provider_state(&self, part: &Part) -> bool {
        serde_json::from_str::<Value>(&part.bytes).is_ok_and(|value| {
            value["type"] == "text"
                && value["metadata"]
                    .as_object()
                    .is_some_and(|metadata| !metadata.is_empty())
        })
    }
}

/// The engine's view of the stored entries, in ordinal order. `entries` holds each
/// entry's first-seen host message. A turn is complete once a later user message
/// exists or the last assistant message ended without asking for tools.
pub fn transcript(entries: &[(u64, Value)]) -> Vec<Transcript> {
    // A send delivered with a tool result is a user entry inside a running turn; it
    // does not complete the turn before it the way a new user message does.
    let last_user = entries
        .iter()
        .rposition(|(_, message)| message["info"]["role"] == "user" && !delivered_send(message));
    let settled = entries.last().is_some_and(|(_, message)| {
        let info = &message["info"];
        info["role"] == "assistant"
            && info["error"].is_null()
            && info["finish"]
                .as_str()
                .is_some_and(|finish| !matches!(finish, "tool-calls" | "unknown"))
    });
    entries
        .iter()
        .enumerate()
        .map(|(index, (ordinal, message))| Transcript {
            ordinal: *ordinal,
            mid: message["info"]["id"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            role: message["info"]["role"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            parts: message["parts"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default()
                .iter()
                .enumerate()
                .map(|(i, part)| Part {
                    key: i.to_string(),
                    bytes: part.to_string(),
                })
                .collect(),
            completed_turn: settled || last_user.is_some_and(|user| index < user),
        })
        .collect()
}

/// The `provider/model` name of the step: the newest user message's model.
pub fn model_of(entries: &[(u64, Value)]) -> Option<(String, String)> {
    entries.iter().rev().find_map(|(_, message)| {
        let info = &message["info"];
        (info["role"] == "user").then_some(())?;
        let provider = info["model"]["providerID"].as_str()?;
        let model = info["model"]["modelID"].as_str()?;
        Some((provider.to_owned(), format!("{provider}/{model}")))
    })
}

/// The whole request one assistant message measured, in tokens: OpenCode 1.18.35
/// stores `tokens.input` as the provider's input minus cache reads and cache writes
/// (`packages/opencode/src/session/session.ts:361-377`: AI SDK v6's `inputTokens`
/// includes cached tokens for every provider), so the request is
/// `input + cache.read + cache.write`. OpenCode records absent usage as 0, and aborted
/// or failed steps carry all-zero tokens, so a total of 0 is no reading: `None`.
fn request_tokens(message: &Value) -> Option<u64> {
    let info = &message["info"];
    (info["role"] == "assistant").then_some(())?;
    let tokens = &info["tokens"];
    let total = tokens["input"]
        .as_u64()?
        .checked_add(tokens["cache"]["read"].as_u64()?)?
        .checked_add(tokens["cache"]["write"].as_u64()?)?;
    (total > 0).then_some(total)
}

/// The newest finished assistant's measured usage, as `(input, cache_read,
/// cache_write, output)`, from the newest message that holds a reading (see
/// [`request_tokens`]). `None` unless that message records all four counts: a missing
/// count is not a measured zero.
pub fn last_usage(entries: &[(u64, Value)]) -> Option<(u64, u64, u64, u64)> {
    let (_, message) = entries
        .iter()
        .rev()
        .find(|(_, message)| request_tokens(message).is_some())?;
    let tokens = &message["info"]["tokens"];
    Some((
        tokens["input"].as_u64()?,
        tokens["cache"]["read"].as_u64()?,
        tokens["cache"]["write"].as_u64()?,
        tokens["output"].as_u64()?,
    ))
}

/// The newest real reading of a whole request at or after ordinal `from`, as
/// `(ordinal, tokens)`. Rows without a reading are skipped, so an aborted step's
/// all-zero row never hides an earlier real one.
pub fn measured_input(entries: &[(u64, Value)], from: u64) -> Option<(u64, u64)> {
    entries
        .iter()
        .rev()
        .take_while(|(ordinal, _)| *ordinal >= from)
        .find_map(|(ordinal, message)| Some((*ordinal, request_tokens(message)?)))
}

/// What a context-overflow error stated. `limit` is set only when the provider's own
/// text names the window it enforced; it is never taken from a model catalog.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Overflow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
}

/// OpenCode 1.18.35 records a provider's "prompt too long" refusal as an assistant
/// message whose `error.name` is `ContextOverflowError`, with the provider's text in
/// `error.data.message` and its raw body in `error.data.responseBody`.
pub fn overflow(message: &Value) -> Option<Overflow> {
    let error = &message["info"]["error"];
    if message["info"]["role"] != "assistant" || error["name"] != "ContextOverflowError" {
        return None;
    }
    let texts = [
        error["data"]["message"].as_str().unwrap_or_default(),
        error["data"]["responseBody"].as_str().unwrap_or_default(),
    ];
    Some(Overflow {
        limit: texts.iter().find_map(|text| stated_limit(text)),
    })
}

/// The limit a provider's overflow text states, in the phrasings providers use:
/// Anthropic's `N tokens > M maximum`, OpenAI's `maximum context length is M tokens`,
/// and `exceeds the context window of M tokens`.
fn stated_limit(text: &str) -> Option<u64> {
    let number_before = |rest: &str| -> Option<u64> {
        let digits: String = rest
            .trim_start()
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == ',')
            .filter(char::is_ascii_digit)
            .collect();
        digits.parse().ok()
    };
    if let Some(at) = text.find(" maximum") {
        // `... 210000 tokens > 200000 maximum`
        let head = &text[..at];
        let start = head
            .rfind(|c: char| !(c.is_ascii_digit() || c == ','))
            .map_or(0, |i| i + 1);
        if head[..start].trim_end().ends_with('>') {
            return number_before(&head[start..]);
        }
    }
    for marker in [
        "maximum context length is",
        "context window of",
        "context length of",
    ] {
        if let Some(at) = text.find(marker) {
            if let Some(limit) = number_before(&text[at + marker.len()..]) {
                return Some(limit);
            }
        }
    }
    None
}

/// A rough token count of what the model reads for one part: its text, a tool's
/// input and output, or a reasoning block. Host bookkeeping such as ids and
/// timestamps never reaches the model, so it is not counted.
fn part_chars(part: &Value) -> usize {
    match part["type"].as_str() {
        Some("text" | "reasoning") => part["text"].as_str().map_or(0, str::len),
        Some("tool") => {
            part["state"]["input"].to_string().len()
                + part["state"]["output"].as_str().map_or(0, str::len)
        }
        Some("file") => part["url"].as_str().map_or(0, str::len),
        _ => 0,
    }
}

fn message_chars(message: &Value) -> usize {
    message["parts"]
        .as_array()
        .map_or(0, |parts| parts.iter().map(part_chars).sum())
}

/// The estimated input tokens of the next request under `plan`: four characters
/// per token over the text the model reads, with replacement messages counted in
/// place of the ranges they replace and dropped parts left out.
pub fn estimate(entries: &[(u64, Value)], plan: &Plan) -> u64 {
    let mut chars = 0usize;
    let mut covered = Vec::new();
    let mut removed = std::collections::HashSet::new();
    let mut replaced = std::collections::HashMap::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => {
                covered.push((*from, *to));
                if let Ok(Value::Array(messages)) = serde_json::from_str::<Value>(bytes) {
                    chars += messages.iter().map(message_chars).sum::<usize>();
                }
            }
            Edit::RemovePart { mid, part } => {
                removed.insert((mid.as_str(), part.as_str()));
            }
            Edit::ReplacePart { mid, part, bytes } => {
                let value: Value = serde_json::from_str(bytes).unwrap_or(Value::Null);
                replaced.insert((mid.as_str(), part.as_str()), part_chars(&value));
            }
            Edit::ReplaceText { mid, part, text } => {
                replaced.insert((mid.as_str(), part.as_str()), text.len());
            }
            Edit::PrependTag { text, .. } => chars += text.len(),
        }
    }
    for (ordinal, message) in entries {
        if covered
            .iter()
            .any(|(from, to)| from <= ordinal && ordinal < to)
        {
            continue;
        }
        let mid = message["info"]["id"].as_str().unwrap_or_default();
        for (index, part) in message["parts"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .enumerate()
        {
            let key = index.to_string();
            if removed.contains(&(mid, key.as_str())) {
                continue;
            }
            chars += replaced
                .get(&(mid, key.as_str()))
                .copied()
                .unwrap_or_else(|| part_chars(part));
        }
    }
    (chars as u64).div_ceil(4)
}

/// Where OpenCode's native compaction marker for an applied cut sits. Once written,
/// OpenCode itself leaves every message through the cut out of the array it hands
/// the shim, puts the marker pair first, and keeps the tail from `tail_mid` on.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WrittenMarker {
    pub through_ordinal: u64,
    pub compaction_mid: String,
    pub summary_mid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_mid: Option<String>,
}

/// A stable id for a message the compaction provider wrote: the same content at the
/// same place gets the same id on every step, so OpenCode's request bytes, and the
/// prompt cache behind them, do not change between steps.
fn authored_id(from: u64, to: u64, index: usize, message: &Value) -> String {
    let digest = Sha256::digest(format!("{from}:{to}:{index}:{message}"));
    let hex: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
    format!("msg_ckmc{hex}")
}

/// Fill the ids OpenCode needs on provider-authored messages, keeping any the
/// provider chose.
fn authored(from: u64, to: u64, bytes: &str) -> Result<Vec<Value>, &'static str> {
    let Ok(Value::Array(mut messages)) = serde_json::from_str::<Value>(bytes) else {
        return Err("replacement_not_array");
    };
    for (index, message) in messages.iter_mut().enumerate() {
        if !message.is_object() || !message["parts"].is_array() {
            return Err("replacement_message");
        }
        let id = match message["info"]["id"].as_str() {
            Some(id) if !id.is_empty() => id.to_owned(),
            _ => authored_id(from, to, index, message),
        };
        if !message["info"].is_object() {
            message["info"] = json!({});
        }
        message["info"]["id"] = json!(id);
        for (at, part) in message["parts"]
            .as_array_mut()
            .expect("checked array")
            .iter_mut()
            .enumerate()
        {
            if part.is_object() {
                if part["id"].as_str().is_none_or(str::is_empty) {
                    part["id"] = json!(format!("prt_{}_{at}", &id[4..]));
                }
                part["messageID"] = json!(id);
            }
        }
    }
    Ok(messages)
}

/// Translate an engine plan into the shim's edits. Messages are addressed by id and
/// parts by index. After the native marker is written, OpenCode no longer hands the
/// shim the messages through its cut, so replacements of those messages go in front
/// of the retained tail, and the marker pair itself is dropped from the request.
pub fn render(
    plan: &Plan,
    entries: &[Transcript],
    marker: Option<&WrittenMarker>,
) -> Result<Vec<ShimEdit>, &'static str> {
    let at = |ordinal: u64| thalamus_runner_core::compaction::plan::entry_at(entries, ordinal);
    let part_of = |mid: &str, key: &str| -> Option<(u32, Value)> {
        let entry = entries.iter().rev().find(|e| e.mid == mid)?;
        let index: u32 = key.parse().ok()?;
        let part = entry.parts.get(index as usize)?;
        Some((index, serde_json::from_str(&part.bytes).ok()?))
    };
    let hidden = |ordinal: u64| marker.is_some_and(|m| ordinal <= m.through_ordinal);
    let front = || -> Option<(String, InsertPosition)> {
        let marker = marker?;
        Some(match &marker.tail_mid {
            Some(tail) => (tail.clone(), InsertPosition::Before),
            None => (marker.summary_mid.clone(), InsertPosition::After),
        })
    };
    let mut out = Vec::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => {
                let messages = authored(*from, *to, bytes)?;
                let insert = |anchor: String, position| ShimEdit::Insert {
                    anchor_mid: anchor,
                    position,
                    messages: messages.clone(),
                };
                if from < to {
                    if hidden(to - 1) {
                        let (anchor, position) = front().ok_or("marker_anchor")?;
                        out.push(insert(anchor, position));
                    } else {
                        let first = at(*from).ok_or("range_start")?;
                        let last = at(to - 1).ok_or("range_end")?;
                        out.push(ShimEdit::Replace {
                            from_mid: first.mid.clone(),
                            through_mid: last.mid.clone(),
                            messages,
                        });
                    }
                } else if messages.is_empty() {
                    continue;
                } else if let Some(entry) = at(*to).filter(|_| !hidden(*to)) {
                    out.push(insert(entry.mid.clone(), InsertPosition::Before));
                } else if let Some((anchor, position)) = front().filter(|_| hidden(*to)) {
                    out.push(insert(anchor, position));
                } else if let Some(last) = entries.last().filter(|e| e.ordinal + 1 == *to) {
                    out.push(insert(last.mid.clone(), InsertPosition::After));
                } else {
                    return Err("insert_anchor");
                }
            }
            Edit::PrependTag { mid, part, text } => {
                let (index, value) = part_of(mid, part).ok_or("tag_part")?;
                out.push(ShimEdit::Prepend {
                    mid: mid.clone(),
                    part: index,
                    text: text.clone(),
                    field: field(&value),
                });
            }
            Edit::RemovePart { mid, part } => {
                let (index, _) = part_of(mid, part).ok_or("remove_part")?;
                out.push(ShimEdit::RemovePart {
                    mid: mid.clone(),
                    part: index,
                });
            }
            Edit::ReplaceText { mid, part, text } => {
                let (index, value) = part_of(mid, part).ok_or("replace_text")?;
                out.push(ShimEdit::ReplaceText {
                    mid: mid.clone(),
                    part: index,
                    text: text.clone(),
                    field: field(&value),
                });
            }
            Edit::ReplacePart { mid, part, bytes } => {
                let (index, _) = part_of(mid, part).ok_or("replace_part")?;
                let value: Value = serde_json::from_str(bytes).map_err(|_| "replace_part_json")?;
                if !value.is_object() {
                    return Err("replace_part_json");
                }
                out.push(ShimEdit::ReplacePart {
                    mid: mid.clone(),
                    part: index,
                    value,
                });
            }
        }
    }
    if let Some(marker) = marker {
        out.push(ShimEdit::Drop {
            from_mid: marker.compaction_mid.clone(),
            through_mid: marker.summary_mid.clone(),
        });
    }
    Ok(out)
}

#[cfg(test)]
#[path = "opencode_tests.rs"]
mod tests;

/// An id in OpenCode's ascending format, `msg_`/`prt_` plus twelve hex digits of the
/// creation time and a counter, then random letters: written now, it sorts after every
/// message already stored, which is where OpenCode looks for its newest compaction.
fn ascending(prefix: &str, now_ms: u64, counter: u64) -> String {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let stamp = (now_ms.wrapping_mul(0x1000).wrapping_add(counter)) & 0xffff_ffff_ffff;
    let random: String = uuid::Uuid::new_v4()
        .as_bytes()
        .iter()
        .take(14)
        .map(|b| ALPHABET[*b as usize % ALPHABET.len()] as char)
        .collect();
    format!("{prefix}_{stamp:012x}{random}")
}

/// OpenCode's native compaction pair for an applied cut: a user message carrying a
/// `compaction` part, and the finished, error-free assistant summary answering it.
/// OpenCode then hands the shim only the pair and the messages after the cut. The
/// tail pointer names the first message after the cut, so that tail stays in the
/// array; without one OpenCode would drop it too. The pair is attributed to the newest
/// user message's agent and model and the newest recorded working path; `None` when
/// the transcript names none of them.
pub fn marker_pair(
    entries: &[(u64, Value)],
    native_session: &str,
    tail: Option<&str>,
    now_ms: u64,
) -> Option<(Value, Value)> {
    let user = entries
        .iter()
        .rev()
        .find(|(_, m)| m["info"]["role"] == "user" && m["info"]["model"].is_object());
    // OpenCode records the agent on every user message and the working path on every
    // assistant message. A transcript without them gets no marker rather than an
    // invented agent or path.
    let (_, user) = user?;
    let agent = user["info"]["agent"].as_str()?;
    let model = &user["info"]["model"];
    let path = entries.iter().rev().find_map(|(_, m)| {
        m["info"]["path"]
            .is_object()
            .then(|| m["info"]["path"].clone())
    })?;
    let compaction_id = ascending("msg", now_ms, 1);
    let summary_id = ascending("msg", now_ms, 2);
    let mut part = json!({
        "id": ascending("prt", now_ms, 1), "sessionID": native_session,
        "messageID": compaction_id, "type": "compaction", "auto": false,
    });
    if let Some(tail) = tail {
        part["tail_start_id"] = json!(tail);
    }
    let compaction = json!({
        "info": {"id": compaction_id, "sessionID": native_session, "role": "user",
                 "time": {"created": now_ms}, "agent": agent, "model": model},
        "parts": [part],
    });
    let summary = json!({
        "info": {"id": summary_id, "sessionID": native_session, "role": "assistant",
                 "parentID": compaction_id, "time": {"created": now_ms, "completed": now_ms},
                 "modelID": model["modelID"], "providerID": model["providerID"],
                 "mode": agent, "agent": agent, "path": path, "cost": 0,
                 "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
                 "summary": true, "finish": "stop"},
        "parts": [{
            "id": ascending("prt", now_ms, 2), "sessionID": native_session,
            "messageID": summary_id, "type": "text",
            "text": "Earlier conversation is carried by the session's compaction provider.",
        }],
    });
    Some((compaction, summary))
}

/// Store messages in OpenCode 1.x's own tables the way its projector does: each
/// message row's `data` is the message without `id` and `sessionID`, and each part
/// row's `data` the part without `id`, `messageID` and `sessionID`. One transaction,
/// so OpenCode never reads the compaction message without its summary.
pub fn store_messages(database: &std::path::Path, messages: &[Value]) -> Result<(), crate::Error> {
    let mut conn = rusqlite::Connection::open(database)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx = conn.transaction()?;
    for message in messages {
        let info = &message["info"];
        let mut data = info.clone();
        let object = data.as_object_mut().ok_or("marker_message")?;
        let id = object.remove("id").ok_or("marker_message")?;
        let session = object.remove("sessionID").ok_or("marker_message")?;
        let created = info["time"]["created"].as_u64().ok_or("marker_message")?;
        tx.execute(
            "INSERT INTO message (id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?3,?4)",
            rusqlite::params![id.as_str(), session.as_str(), created as i64, data.to_string()],
        )?;
        for part in message["parts"].as_array().ok_or("marker_message")? {
            let mut data = part.clone();
            let object = data.as_object_mut().ok_or("marker_part")?;
            let part_id = object.remove("id").ok_or("marker_part")?;
            object.remove("messageID");
            object.remove("sessionID");
            tx.execute(
                "INSERT INTO part (id, message_id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?4,?4,?5)",
                rusqlite::params![part_id.as_str(), id.as_str(), session.as_str(), created as i64, data.to_string()],
            )?;
        }
    }
    tx.commit()?;
    Ok(())
}
