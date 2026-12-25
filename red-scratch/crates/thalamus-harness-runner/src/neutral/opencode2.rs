//! OpenCode 2's stored messages as contract entries.
//!
//! Rule ids such as W4.2 name rules of the compaction contract; the `neutral` module's doc
//! says where they are defined.
//!
//! A row is the message as OpenCode 2 decodes it from its `session_message` table: `id`,
//! `type`, `time.created`, the type's own fields, and for an assistant row its `content`
//! with the `session_part` rows joined in ordinal order (`SessionHistory.withParts`).
//! Rows come in `seq` order.
//!
//! Which rows are entries, and which of their parts the model sees, follow OpenCode
//! 2.2.3's model-message conversion (`packages/core/src/session/runner/to-llm-message.ts`)
//! and the contract's OpenCode 2 row of W4.2:
//!
//! - Entries: `user`, `synthetic`, `skill`, `system` and `assistant` rows;
//!   `location-switched` and a foreground `shell` row, each one text part; and a
//!   `model-switched` row with no parts, since whether OpenCode renders it depends on the
//!   request's model.
//! - Not entries: `compaction` rows (the host's markers), and `idle`, `agent-switched`
//!   and background `shell` rows, which OpenCode never renders.
//! - A user row's skills, text and files are its parts in that order. A `text/plain` or
//!   directory file is sent as text, an image or PDF as media, any other file not at all.
//! - An assistant row's text, reasoning and tool items are its parts. A text item stored
//!   empty is not a part (it carries nothing). A dead step, with no content, is an entry
//!   with no parts.
//!
//! Part ids: a user row's parts are `skill:<i>`, `text` and `file:<i>`; an assistant
//! row's are the item's position in its content. Content order never changes once the
//! row is written, so the ids are stable.

use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, OutputFormat, Part, PartBody, Seal, ToolPart,
    ToolStatus, Transport,
};
use cortexkit_role_compaction::read::{Entry, Role, StepUsage};
use serde_json::Value;

use super::session::fill::{answering_prompt, Fill, StepFills};
use super::session::mapped::{tool_parts, InputsRef};
use super::{Known, Unreadable};

pub(crate) mod omitted;

/// The text OpenCode sends for a `location-switched` row, after the new directory.
const LOCATION_PREFIX: &str = "The working directory has been changed to ";

/// How a reasoning item's `native.signature` starts on a step whose usage sums more than
/// one run of its request (a server-side fallback reran it on another model): the item is
/// one the provider's plugin adds, hidden from the model, and after this prefix the
/// signature holds those runs' own counts as JSON, `{"iterations": [...]}`
/// ([`answering_prompt`]). Every step answered from such a rerun carries one, the first
/// and every later one still sent to the fallback model.
const SUMMED_USAGE_SIGNATURE: &str = "cortexkit-server-fallback-usage-v1:";

/// How the signature starts on the hidden reasoning item that marks the step where a
/// request was first rerun on another model. Its usage is summed too, but this item
/// carries no counts, and later steps still sent to that model carry no such item.
const FALLBACK_STARTED_SIGNATURE: &str = "cortexkit-server-fallback-v1:";

/// Map `rows`, a session's rows in `seq` order, to entries. The first entry takes ordinal
/// `first_ordinal`. Parts carry no numbers yet: numbering needs the latest marker's cut
/// ([`super::number`]).
pub fn entries<R: std::borrow::Borrow<Value>>(
    rows: &[R],
    first_ordinal: u64,
    known: &Known,
) -> Result<Vec<Entry>, Unreadable> {
    let mut out = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        if let Some(entry) = entry(index, row.borrow(), first_ordinal + out.len() as u64, known)? {
            out.push(entry);
        }
    }
    Ok(out)
}

/// Map `row`, the session's row at `index` of the rows being mapped, to the entry that
/// takes ordinal `ordinal`; `None` for a row that is no entry. What it reads besides the
/// row is what [`inputs`] lists, so an entry kept from an earlier mapping is reused only
/// while those are unchanged (`super::session::mapped`): a fact read here must be listed
/// there too.
pub fn entry(
    index: usize,
    row: &Value,
    ordinal: u64,
    known: &Known,
) -> Result<Option<Entry>, Unreadable> {
    let id = row["id"].as_str().ok_or_else(|| Unreadable {
        message: format!("#{index}"),
        reason: "message has no id",
    })?;
    let unreadable = |reason| Unreadable {
        message: id.to_owned(),
        reason,
    };
    let Some(kind) = row["type"].as_str() else {
        return Err(unreadable("message has no type"));
    };
    let (role, parts) = match kind {
        "compaction" | "idle" | "agent-switched" => return Ok(None),
        "shell" if row["metadata"]["background"] == true => return Ok(None),
        "user" => (Role::User, user_parts(row, known.media_sizes.contains(id))),
        "synthetic" | "skill" => (Role::User, text_part("text", row["text"].as_str())),
        "system" => (Role::System, text_part("text", row["text"].as_str())),
        "location-switched" => {
            let directory = row["location"]["directory"]
                .as_str()
                .ok_or_else(|| unreadable("location switch has no directory"))?;
            (
                Role::User,
                text_part("text", Some(&format!("{LOCATION_PREFIX}{directory}."))),
            )
        }
        "shell" => (Role::User, text_part("text", Some(&shell_text(row)))),
        "model-switched" => (Role::User, Vec::new()),
        "assistant" => (Role::Assistant, assistant_parts(row, known)),
        _ => return Err(unreadable("message type this runner doesn't know")),
    };
    // Parts the host leaves out of its requests: unrun calls of a cut reply, and every
    // part of a message a restart left behind (`Known::omitted`).
    let mut parts = parts;
    if let Some(omitted) = known.omitted.get(id) {
        for part in &mut parts {
            part.omitted = omitted.contains(&part.id);
        }
    }
    let written_at = row["time"]["created"]
        .as_u64()
        .ok_or_else(|| unreadable("message has no creation time"))?;
    let mut entry = Entry::new(ordinal, id, role, known.written_at(id, written_at), parts);
    match kind {
        "user" | "synthetic" => {
            if let Some(notice) = known.notices.get(id) {
                entry = entry.with_notice(notice.clone());
            }
            entry.speaks_for = known.speaks_for.get(id).cloned();
            if !known.sent.contains(id) {
                // The module's own prompt after a restart is nobody's words.
                if entry.notice.is_none()
                    && crate::runner::store::entry_codec::opencode2::is_resume_prompt(row)
                {
                    entry = entry.with_notice(cortexkit_role_compaction::read::NoticeOrigin::new(
                        crate::MODULE_ID,
                    ));
                }
                if let Some(code) = crate::runner::store::entry_codec::opencode2::host_text(row) {
                    let part = cortexkit_role_compaction::read::HostPart::new("text");
                    entry.host_parts = vec![match code {
                        Some(code) => part.with_host_code(code),
                        None => part,
                    }];
                }
            }
        }
        "assistant" => {
            if let Some(usage) = usage(&row["tokens"]) {
                entry = entry.with_usage(usage);
            }
            if let Some(view) = known.generated_under.get(id) {
                entry = entry.with_generated_under(view.clone());
            }
        }
        _ => {}
    }
    Ok(Some(entry))
}

/// What mapping message `mid` to `entry` read from `known`: its notice origin, the agent
/// it speaks for and the view its reply was written under, and the sends delivered with
/// each tool call's result, by the key [`tool`] reads them under.
pub fn inputs<'a>(mid: &str, entry: Option<&Entry>, known: &'a Known) -> InputsRef<'a> {
    InputsRef {
        written_at: known.written_at.get(mid).copied(),
        media_sizes: known.media_sizes.contains(mid),
        pi_encrypted: false,
        omitted: known.omitted.get(mid),
        host_parts: None,
        host_frames: None,
        sent: known.sent.contains(mid),
        notice: known.notices.get(mid),
        speaks_for: known.speaks_for.get(mid),
        generated_under: known.generated_under.get(mid),
        calls: tool_parts(entry)
            .map(|(_, call_id)| (known.delivered.get(&call_key(mid, call_id)), None))
            .collect(),
    }
}

/// The key a tool call's delivered sends are known under: OpenCode 2 keeps no id of its
/// own for a call and lets a model reuse a call id in a later step, so the call's
/// message id goes with it.
fn call_key(mid: &str, call_id: &str) -> String {
    format!("{mid}/{call_id}")
}

/// One text part with id `id`, or none when the text is absent or empty.
fn text_part(id: &str, text: Option<&str>) -> Vec<Part> {
    match text {
        Some(text) if !text.is_empty() => vec![Part::new(id, PartBody::Text { text: text.into() })],
        _ => Vec::new(),
    }
}

/// The user text OpenCode sends for a foreground shell row.
fn shell_text(row: &Value) -> String {
    format!(
        "The following shell command was executed by the user:\n\nCommand:\n{}\n\nOutput:\n{}",
        row["command"].as_str().unwrap_or_default(),
        row["output"]["output"].as_str().unwrap_or_default()
    )
}

fn user_parts(row: &Value, media_sizes: bool) -> Vec<Part> {
    let mut out = Vec::new();
    for (index, skill) in array(&row["skills"]).iter().enumerate() {
        if let Some(text) = skill["text"].as_str() {
            out.push(Part::new(
                format!("skill:{index}"),
                PartBody::Text { text: text.into() },
            ));
        }
    }
    out.extend(text_part("text", row["text"].as_str()));
    for (index, file) in array(&row["files"]).iter().enumerate() {
        let mime = file["mime"].as_str().unwrap_or_default();
        let body = match mime {
            "text/plain" | "application/x-directory" => PartBody::Text {
                text: attachment_text(file).into(),
            },
            _ if mime.starts_with("image/") || mime == "application/pdf" => {
                PartBody::File(media(file, media_sizes))
            }
            _ => continue,
        };
        out.push(Part::new(format!("file:{index}"), body));
    }
    out
}

/// The text OpenCode sends for a text or directory attachment (`textAttachment` and
/// `directoryAttachment` in `to-llm-message.ts`).
fn attachment_text(file: &Value) -> String {
    let directory = file["mime"] == "application/x-directory";
    let uri = file["source"]["uri"].as_str();
    let name = file["name"].as_str();
    let data = file["data"].as_str().unwrap_or_default();
    let mut lines = vec![if directory {
        format!(
            "Attached directory: {}",
            name.or(uri).unwrap_or("directory")
        )
    } else {
        format!(
            "Attached file: {}",
            name.or(uri).unwrap_or("inline attachment")
        )
    }];
    if let Some(description) = file["description"].as_str() {
        lines.push(format!("Description: {description}"));
    }
    if !(directory && data.is_empty()) {
        lines.push(String::new());
        lines.push(decode_base64_text(data));
    }
    format!("\n\n{}", lines.join("\n"))
}

fn decode_base64_text(data: &str) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(data)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default()
}

fn media(file: &Value, media_sizes: bool) -> FileMedia {
    let data = file["data"].as_str().unwrap_or_default();
    let inline = file["source"]["type"] == "inline" || !data.is_empty();
    let size = inline
        .then(|| (data.len() as u64 / 4) * 3)
        .and_then(|n| n.checked_sub(padding(data)));
    let mut media = FileMedia::inline(file["mime"].as_str().unwrap_or_default(), size);
    media.name = file["name"].as_str().map(str::to_owned);
    if !inline {
        media.transport = Transport::Reference;
    }
    if media_sizes && inline {
        super::media::describe(&mut media, Some(data));
    }
    media
}

fn padding(base64: &str) -> u64 {
    base64.bytes().rev().take_while(|&b| b == b'=').count() as u64
}

fn assistant_parts(row: &Value, known: &Known) -> Vec<Part> {
    let mut out = Vec::new();
    for (index, item) in array(&row["content"]).iter().enumerate() {
        let body = match item["type"].as_str() {
            // A reply is mapped cleaned of tag notation (contract W4.6). A text item
            // stored empty carries nothing and takes no number.
            Some("text") => {
                let text = item["text"].as_str().unwrap_or_default();
                if text.is_empty() {
                    continue;
                }
                PartBody::Text {
                    text: cortexkit_compaction_view::clean::clean_reply(text)
                        .text
                        .into(),
                }
            }
            Some("reasoning") => {
                let text = item["text"].as_str().unwrap_or_default();
                PartBody::Reasoning {
                    text: (!text.is_empty()).then(|| text.into()),
                    text_bytes: Some(text.len() as u64),
                }
            }
            Some("tool") => {
                PartBody::Tool(tool(row["id"].as_str().unwrap_or_default(), item, known))
            }
            _ => continue,
        };
        let id = index.to_string();
        out.push(Part::new(id, body).with_seal(seal(&item["native"])));
    }
    out
}

/// What the model provider checks when the part is sent back (contract W4.3). OpenCode 2
/// keeps the provider's replay data in `native`: Anthropic's thinking `signature` or
/// `redactedData` and Gemini's `thoughtSignature` bind the part to the history before it;
/// OpenAI's `reasoningEncryptedContent` is an opaque replay token. The serving model's
/// rules decide whether it binds to earlier history.
fn seal(native: &Value) -> Seal {
    if !native["signature"].is_null()
        || !native["redactedData"].is_null()
        || !native["thoughtSignature"].is_null()
    {
        Seal::Signed
    } else if !native["reasoningEncryptedContent"].is_null() {
        Seal::Encrypted
    } else {
        Seal::None
    }
}

fn tool(mid: &str, item: &Value, known: &Known) -> ToolPart {
    let state = &item["state"];
    let call_id = item["id"].as_str().unwrap_or_default().to_owned();
    let call_key = call_key(mid, &call_id);
    let content = array(&state["content"]);
    let (status, output) = match state["status"].as_str() {
        Some("completed") => (ToolStatus::Completed, Some(content_text(content))),
        Some("error") => (ToolStatus::Error, Some(error_text(&state["error"]))),
        // Streaming or running: the call has no result yet.
        _ => (ToolStatus::Running, None),
    };
    // A streaming call's input is still JSON text; OpenCode sends it parsed when it parses.
    let input = match &state["input"] {
        Value::String(text) => {
            serde_json::from_str(text).unwrap_or_else(|_| state["input"].clone())
        }
        input => input.clone(),
    };
    let mut part = ToolPart::new(
        call_id.clone(),
        item["name"].as_str().unwrap_or_default(),
        input,
        status,
    )
    .with_provider_executed(item["executed"] == true)
    .with_attachments(attachments(content, known.media_sizes.contains(mid)))
    .with_delivered(known.delivered.get(&call_key).cloned().unwrap_or_default());
    if let Some(output) = output {
        part = part
            .with_output_bytes(output.len() as u64)
            .with_output(output)
            .with_output_format(OutputFormat::Text);
    }
    part
}

/// A result's text: its text blocks, joined in order.
fn content_text(content: &[Value]) -> String {
    content
        .iter()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

/// A failed call's error text: its message, or the error as stored.
fn error_text(error: &Value) -> String {
    error["message"]
        .as_str()
        .or_else(|| error.as_str())
        .map_or_else(|| error.to_string(), str::to_owned)
}

/// A result's media blocks, which the model is sent beside its text.
fn attachments(content: &[Value], media_sizes: bool) -> Vec<Attachment> {
    content
        .iter()
        .enumerate()
        .filter(|(_, block)| block["type"] != "text")
        .map(|(index, block)| {
            let mime = block["mime"]
                .as_str()
                .or_else(|| block["mediaType"].as_str())
                .unwrap_or_default();
            let mut media = FileMedia::inline(mime, None);
            if media_sizes {
                let uri = block["uri"].as_str().filter(|uri| uri.starts_with("data:"));
                super::media::describe(&mut media, uri.or_else(|| block["data"].as_str()));
            }
            Attachment::new(index.to_string(), AttachmentItem::File(media))
        })
        .collect()
}

/// The counts OpenCode stored for an assistant step. It stores 0 for a count the provider
/// didn't report, so a 0 is left out as unknown. These are the billed
/// counts: a step answered from a rerun on another model reports both runs summed
/// ([`fill`] says how full the window was).
fn usage(tokens: &Value) -> Option<StepUsage> {
    let read = |value: &Value| value.as_u64().unwrap_or(0);
    let known = |n: u64| Some(n).filter(|&n| n > 0);
    let (input, cache_read, cache_write) = (
        read(&tokens["input"]),
        read(&tokens["cache"]["read"]),
        read(&tokens["cache"]["write"]),
    );
    let (output, reasoning) = (read(&tokens["output"]), read(&tokens["reasoning"]));
    let mut usage = StepUsage::new();
    usage.prompt_tokens = known(input + cache_read + cache_write);
    usage.cache_read_tokens = known(cache_read);
    usage.cache_write_tokens = known(cache_write);
    usage.output_tokens = known(output + reasoning);
    usage.reasoning_tokens = known(reasoning);
    (usage != StepUsage::default()).then_some(usage)
}

fn array(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

/// How full the window was at assistant row `row`'s step, where its usage doesn't say
/// ([`Fill`]). A step with a summed-usage item ([`SUMMED_USAGE_SIGNATURE`]) is the
/// answering run's prompt size, or unmeasured when that item's counts don't parse or
/// name no answering run; one with only the item marking the rerun's start
/// ([`FALLBACK_STARTED_SIGNATURE`]) is unmeasured; any other reads its usage. OpenCode
/// keeps a reasoning item's provider data, the signature among it, in `native`.
pub fn fill(row: &Value) -> Fill {
    let mut fill = Fill::Usage;
    for item in array(&row["content"]) {
        if item["type"] != "reasoning" {
            continue;
        }
        let Some(signature) = item["native"]["signature"].as_str() else {
            continue;
        };
        if let Some(counts) = signature.strip_prefix(SUMMED_USAGE_SIGNATURE) {
            return serde_json::from_str::<Value>(counts)
                .ok()
                .and_then(|counts| answering_prompt(&counts["iterations"]))
                .map_or(Fill::Unmeasured, Fill::Answered);
        }
        if signature.starts_with(FALLBACK_STARTED_SIGNATURE) {
            fill = Fill::Unmeasured;
        }
    }
    fill
}

/// The fill of each assistant step among `rows` whose usage isn't how full the window was
/// ([`fill`]).
pub fn fills<R: std::borrow::Borrow<Value>>(rows: &[R]) -> StepFills {
    let mut fills = StepFills::default();
    for row in rows {
        let row = row.borrow();
        if row["type"] != "assistant" {
            continue;
        }
        if let Some(mid) = row["id"].as_str() {
            fills.insert(mid, fill(row));
        }
    }
    fills
}

#[cfg(test)]
mod tests;
