//! Pi's journal rows as contract entries (W4.2).
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! The rows are served rows, already carrying any `context_edit` on the active path
//! (llm-runner's `pi_served_body`), in active-path order. Every `message` row is an
//! entry, and so are an extension message (`custom_message`) and a branch summary, which
//! Pi sends the model as user text. A `compaction` row is Pi's marker, and control rows
//! (model and thinking-level changes, context edits, labels) are not entries.
//!
//! Pi stores a tool's result in its own `toolResult` row after the assistant row that
//! called it. That row is an entry with no parts: its result is folded into the call's
//! tool part (contract P3), which stays `running` until the result row is stored. A call
//! Pi will never answer is closed the way Pi closes it when it sends the history to the
//! model: once a later assistant row or a row Pi sends as a user message follows the
//! call before any result for it, Pi sends the model `No result provided` as the call's
//! error result, and the call's part carries that result ([`results_in_runs`]).
//! Content blocks come from llm-runner's Pi projection, so a shell run and a branch
//! summary carry the text Pi sends for them.

use std::collections::HashMap;

use super::reply_text::Cleaning;
use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, Opaque, OutputFormat, Part, PartBody, Seal, ToolPart,
    ToolStatus,
};
use cortexkit_role_compaction::read::{Entry, Role, StepUsage};
use serde_json::Value;

use super::session::mapped::{tool_parts, InputsRef};
use super::{Known, Unreadable};
use crate::compaction::pi as journal;

pub(crate) fn has_encrypted_reasoning_api(row: &Value) -> bool {
    journal::role(row) == Some("assistant")
        && matches!(
            row["message"]["api"].as_str(),
            Some("openai-responses" | "openai-codex-responses")
        )
        && row["message"]["content"]
            .as_array()
            .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "thinking"))
}

/// Map `rows`, a session's served rows on Pi's active path in order, to entries. The
/// first entry takes ordinal `first_ordinal`. Parts carry no numbers yet (see
/// [`super::number`]).
pub fn entries<R: std::borrow::Borrow<Value>>(
    rows: &[R],
    first_ordinal: u64,
    known: &Known,
) -> Result<Vec<Entry>, Unreadable> {
    let results = results(rows);
    let mut out = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        if let Some(entry) = entry(
            index,
            row.borrow(),
            first_ordinal + out.len() as u64,
            known,
            &results,
        )? {
            out.push(entry);
        }
    }
    Ok(out)
}

/// Results keyed by the assistant message and its call id: Pi can reuse an id in a later
/// model step.
pub type Results<'a> = HashMap<(&'a str, &'a str), &'a Value>;

/// The results of the calls among `rows`, a contiguous stretch of a session's rows on
/// Pi's active path in order. See [`results_in_runs`].
pub fn results<R: std::borrow::Borrow<Value>>(rows: &[R]) -> Results<'_> {
    results_in_runs([rows])
}

/// The result Pi sends the model for a call it closed without one: its own words and an
/// error, as Pi's `transformMessages` writes it.
fn no_result() -> &'static Value {
    static NO_RESULT: std::sync::OnceLock<Value> = std::sync::OnceLock::new();
    NO_RESULT.get_or_init(|| {
        serde_json::json!({
            "role": "toolResult",
            "content": [{"type": "text", "text": "No result provided"}],
            "isError": true,
        })
    })
}

/// The results of the calls among `runs`, each a contiguous stretch of a session's rows
/// on Pi's active path, the runs in path order with rows possibly left out between them.
///
/// A call's result is the `toolResult` row Pi stored for it. Pi sends the model a
/// history in which every call is answered: walking it in order, the calls of an
/// assistant row wait for their results, and when the next assistant row or the next row
/// it sends as a user message comes first, each call still waiting is answered with
/// `No result provided`, as an error. So a call that such a row follows before any result
/// for it is closed and takes that answer, and a result stored after that point is not
/// its result: Pi doesn't count it either. An assistant row Pi leaves out of the history
/// (stopped by an error or an abort) closes the calls before it too, and its own calls
/// are closed the same way. A system row closes nothing.
///
/// Whether a call is closed is decided only within the run holding its row: rows left
/// out after a run may hold its result or what closes it, so a call still waiting at the
/// end of its run has no answer here, and a result in a later run isn't taken for it.
/// A result with no owning assistant in the run has no call part to attach to. When a
/// `session.entries` page selects an assistant, the runner also reads enough messages
/// after it to find its results or what closes its calls.
pub fn results_in_runs<'a, R: std::borrow::Borrow<Value> + 'a>(
    runs: impl IntoIterator<Item = &'a [R]>,
) -> Results<'a> {
    let mut answers = Results::new();
    for run in runs {
        let mut waiting = HashMap::new();
        for row in run.iter().map(std::borrow::Borrow::borrow) {
            match journal::role(row) {
                Some("toolResult") => {
                    let Some(id) = row["message"]["toolCallId"].as_str() else {
                        continue;
                    };
                    if let Some((call, mid)) = waiting.remove_entry(id) {
                        answers.insert((mid, call), &row["message"]);
                    }
                }
                Some("assistant") => {
                    close(&mut waiting, &mut answers);
                    if let Some(mid) = row["id"].as_str() {
                        waiting.extend(calls(row).map(|call| (call, mid)));
                    }
                }
                Some("user" | "custom" | "branchSummary" | "bashExecution") => {
                    close(&mut waiting, &mut answers);
                }
                _ => {}
            }
        }
    }
    answers
}

/// Answer each of `waiting`, calls Pi closed without a result, with [`no_result`].
fn close<'a>(waiting: &mut HashMap<&'a str, &'a str>, answers: &mut Results<'a>) {
    for (call, mid) in waiting.drain() {
        answers.insert((mid, call), no_result());
    }
}

/// The ids of the calls assistant row `row` makes.
fn calls(row: &Value) -> impl Iterator<Item = &str> {
    row["message"]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "toolCall")
        .filter_map(|block| block["id"].as_str())
}

/// Map `row`, the row at `index` of the rows being mapped, to the entry that takes
/// ordinal `ordinal`; `None` for a row that is no entry. `results` are those rows'
/// results ([`results`]). What it reads besides the row is what [`inputs`] lists, so an
/// entry kept from an earlier mapping is reused only while those are unchanged
/// (`super::session::mapped`): a fact read here must be listed there too.
pub fn entry(
    index: usize,
    row: &Value,
    ordinal: u64,
    known: &Known,
    results: &Results<'_>,
) -> Result<Option<Entry>, Unreadable> {
    let Some(host_role) = journal::role(row) else {
        return Ok(None);
    };
    let mid = row["id"].as_str().ok_or_else(|| Unreadable {
        message: format!("#{index}"),
        reason: "row has no id",
    })?;
    let unreadable = |reason| Unreadable {
        message: mid.to_owned(),
        reason,
    };
    let role = match host_role {
        "assistant" => Role::Assistant,
        "system" => Role::System,
        "user" | "toolResult" | "custom" | "branchSummary" | "bashExecution" => Role::User,
        _ => return Err(unreadable("row has a role Pi doesn't send")),
    };
    let written_at = row["timestamp"]
        .as_str()
        .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
        .and_then(|stamp| u64::try_from(stamp.unix_timestamp_nanos().div_euclid(1_000_000)).ok())
        .ok_or_else(|| unreadable("row has no readable timestamp"))?;
    let mut parts = if host_role == "toolResult" {
        Vec::new()
    } else {
        let blocks = journal::parts(row).map_err(|_| unreadable("row content is malformed"))?;
        let cleaning = match role {
            Role::Assistant => known.reply(ordinal),
            _ => Cleaning::AsWritten,
        };
        blocks
            .iter()
            .filter_map(|(key, block)| part(cleaning, mid, key, block, results, known))
            .collect()
    };
    // Parts the extension leaves out of every request: those of a reply a restart left
    // behind (`Known::omitted`).
    if let Some(omitted) = known.omitted.get(mid) {
        for part in &mut parts {
            part.omitted = omitted.contains(&part.id);
        }
    }
    let notice = match role {
        Role::User => known.notices.get(mid).cloned(),
        _ => None,
    };
    let speaks_for = match role {
        Role::User => known.speaks_for.get(mid).cloned(),
        _ => None,
    };
    let (usage, generated_under) = match role {
        Role::Assistant => (
            usage(&row["message"]),
            known.generated_under.get(mid).cloned(),
        ),
        _ => (None, None),
    };
    let mut entry = Entry::new(ordinal, mid, role, known.written_at(mid, written_at), parts);
    if let Some(notice) = notice {
        entry = entry.with_notice(notice);
    }
    entry.speaks_for = speaks_for;
    if let Some(usage) = usage {
        entry = entry.with_usage(usage);
    }
    if let Some(view) = generated_under {
        entry = entry.with_generated_under(view);
    }
    Ok(Some(entry))
}

/// What mapping row `mid` to `entry` read besides the row: its notice origin, the agent
/// it speaks for and the view its reply was written under from `known`, and for each
/// tool call, the sends delivered with its result and the result itself from `results`,
/// under the ids [`part`] and [`tool`] read them by: a tool part's id is the call's
/// result id, and its call id the key of its delivered sends.
pub fn inputs<'a>(
    mid: &str,
    entry: Option<&Entry>,
    known: &'a Known,
    results: &Results<'a>,
) -> InputsRef<'a> {
    InputsRef {
        written_at: known.written_at.get(mid).copied(),
        media_sizes: known.media_sizes.contains(mid),
        omitted: known.omitted.get(mid),
        host_parts: None,
        host_frames: None,
        sent: false,
        pi_encrypted: known.pi_encrypted.contains(mid),
        notice: known.notices.get(mid),
        speaks_for: known.speaks_for.get(mid),
        generated_under: known.generated_under.get(mid),
        calls: tool_parts(entry)
            .map(|(id, call_id)| {
                (
                    known.delivered.get(call_id),
                    results.get(&(mid, id)).copied(),
                )
            })
            .collect(),
    }
}

/// The part a content block is, or `None` for a text block stored empty: it carries
/// nothing, so it is not a part and takes no number.
fn part(
    cleaning: Cleaning,
    mid: &str,
    key: &str,
    block: &Value,
    results: &Results<'_>,
    known: &Known,
) -> Option<Part> {
    let text = |text: &str| {
        (!text.is_empty()).then(|| PartBody::Text {
            text: cleaning.clean(text).into(),
        })
    };
    if let Some(string) = block.as_str() {
        return Some(Part::new(key, text(string)?));
    }
    let (id, seal, body) = match block["type"].as_str().unwrap_or_default() {
        "text" => (
            key.to_owned(),
            Seal::None,
            text(block["text"].as_str().unwrap_or_default())?,
        ),
        "image" => (
            key.to_owned(),
            Seal::None,
            PartBody::File(image(block, known.media_sizes.contains(mid))),
        ),
        "thinking" => {
            let visible = block["thinking"].as_str().unwrap_or_default();
            // The seal is part of the entry digest the compaction provider keeps. Only
            // messages at or after the session's seal boundary use their API's actual
            // seal, so older entries keep their digests and an unchanged view keeps
            // its bytes.
            let signed = block["thinkingSignature"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
                || block["redacted"] == true;
            (
                key.to_owned(),
                if !signed {
                    Seal::None
                } else if known.pi_encrypted.contains(mid) {
                    Seal::Encrypted
                } else {
                    Seal::Signed
                },
                PartBody::Reasoning {
                    text: (!visible.is_empty()).then(|| visible.into()),
                    text_bytes: Some(visible.len() as u64),
                },
            )
        }
        "toolCall" => {
            let call_id = block["id"].as_str().unwrap_or(key).to_owned();
            let tool = tool(
                block,
                results.get(&(mid, call_id.as_str())).copied(),
                known,
                known.media_sizes.contains(mid),
            );
            (call_id, Seal::None, PartBody::Tool(tool))
        }
        other => (
            key.to_owned(),
            Seal::None,
            PartBody::Opaque(Opaque::new(format!("pi.{other}"))),
        ),
    };
    Some(Part::new(id, body).with_seal(seal))
}

/// A tool call with its result, from the `toolResult` row Pi stored for it or the
/// answer Pi gives a call it closed without one ([`results_in_runs`]), when there is one
/// yet. Pi sends the result's text blocks and images; the text blocks are joined
/// into the output with a newline between them.
fn tool(call: &Value, result: Option<&Value>, known: &Known, media_sizes: bool) -> ToolPart {
    let call_id = call["id"].as_str().unwrap_or_default().to_owned();
    let (status, output, attachments) = match result {
        None => (ToolStatus::Running, None, Vec::new()),
        Some(result) => {
            let blocks = result["content"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let output = match &result["content"] {
                Value::String(text) => text.clone(),
                _ => blocks
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .filter_map(|block| block["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n"),
            };
            let attachments = blocks
                .iter()
                .enumerate()
                .filter(|(_, block)| block["type"] == "image")
                .map(|(index, block)| {
                    Attachment::new(
                        index.to_string(),
                        AttachmentItem::File(image(block, media_sizes)),
                    )
                })
                .collect();
            let status = if result["isError"] == true {
                ToolStatus::Error
            } else {
                ToolStatus::Completed
            };
            (status, Some(output), attachments)
        }
    };
    let delivered = known.delivered.get(&call_id).cloned().unwrap_or_default();
    let mut tool = ToolPart::new(
        call_id,
        call["name"].as_str().unwrap_or_default(),
        call["arguments"].clone(),
        status,
    )
    .with_output_format(OutputFormat::Text)
    .with_attachments(attachments)
    .with_delivered(delivered);
    if let Some(output) = output {
        tool = tool
            .with_output_bytes(output.len() as u64)
            .with_output(output);
    }
    tool
}

/// An image block, which Pi carries as base64 bytes.
fn image(block: &Value, media_sizes: bool) -> FileMedia {
    let data = block["data"].as_str().unwrap_or_default();
    let padding = data.bytes().rev().take_while(|&b| b == b'=').count() as u64;
    let size = (data.len() as u64 / 4 * 3).checked_sub(padding);
    let mut media = FileMedia::inline(block["mimeType"].as_str().unwrap_or_default(), size);
    if media_sizes {
        super::media::describe(&mut media, Some(data));
    }
    media
}

/// The counts Pi stored for an assistant step. Pi stores all four as 0 when the provider
/// reported none, so all-zero counts are unknown (contract W3.7).
fn usage(message: &Value) -> Option<StepUsage> {
    let counts = &message["usage"];
    let read = |key: &str| counts[key].as_u64().unwrap_or(0);
    let (input, cache_read, cache_write, output) = (
        read("input"),
        read("cacheRead"),
        read("cacheWrite"),
        read("output"),
    );
    if input + cache_read + cache_write + output == 0 {
        return None;
    }
    let known = |n: u64| Some(n).filter(|&n| n > 0);
    let mut usage = StepUsage::new();
    let sent = input + cache_read + cache_write;
    usage.prompt_tokens = known(sent);
    usage.cache_read_tokens = known(cache_read);
    usage.cache_write_tokens = known(cache_write);
    // A provider that runs the tool loop itself reports one reply with the counts of all its
    // requests added up. The size of the conversation, reply included, then stands beside them.
    // Some providers work that number out from a configured limit, so it counts only when it
    // came from the server. The reply is taken off, because readers add `output_tokens`, unless
    // that leaves less than half: `output` is added up, too, and holds thinking that the
    // conversation doesn't keep.
    let from_server = match &counts["contextTokensSource"] {
        Value::Null => message["api"] == "antigravity-acp",
        source => source == "server",
    };
    let request = known(read("contextTokens"))
        .filter(|_| from_server)
        .map(|whole| match whole.saturating_sub(output) {
            request if request >= whole / 2 => request,
            _ => whole,
        });
    if request.is_some_and(|request| request < sent) {
        usage.prompt_tokens = request;
        usage.cache_read_tokens = None;
        usage.cache_write_tokens = None;
    }
    usage.output_tokens = known(output);
    usage.reasoning_tokens = known(read("reasoning"));
    Some(usage)
}

#[cfg(test)]
mod tests;
