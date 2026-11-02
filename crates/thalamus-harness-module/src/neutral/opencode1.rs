//! OpenCode 1's stored messages (`{info, parts}`) as contract entries.
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! Which rows are entries, and which of their parts the model sees, follow OpenCode
//! 1.18.35's own `filterCompacted` and `toModelMessagesEffect`
//! (`packages/opencode/src/session/message-v2.ts`):
//!
//! - A compaction pair is the host's marker, and neither of its rows is an entry, but only
//!   once its summary completed: an assistant row with `summary`, a `finish`, and no
//!   `error`, answering the user row that carries the `compaction` part. Until then
//!   OpenCode sends both rows to the model like any other.
//! - A user row's text is sent unless it is `ignored` or empty; its files are sent except
//!   `text/plain` and directories, whose content OpenCode already added as text. A
//!   `compaction` part is sent as `What did we do so far?`, a `subtask` part as `The
//!   following tool was executed by the user`.
//! - An assistant row that ended in an error is not sent, unless the error is an abort
//!   and the row holds something other than step markers and reasoning.
//! - A tool call that never finished is sent as an error saying it was interrupted. A
//!   failed call marked `interrupted` with output is sent with that output as its result.
//!
//! Step markers, snapshots, patches, retries and empty assistant text are bookkeeping or
//! separators, not content, so they are not parts; the host renderer keeps them with
//! their row.

use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, OutputFormat, Part, PartBody, Seal, ToolPart,
    ToolStatus, Transport,
};
use cortexkit_role_compaction::read::{Entry, Role, StepUsage};
use serde_json::Value;

use super::{Known, Unreadable};

/// The user text OpenCode sends for a `compaction` part.
pub const COMPACTION_PROMPT: &str = "What did we do so far?";
/// The user text OpenCode sends for a `subtask` part.
pub const SUBTASK_PROMPT: &str = "The following tool was executed by the user";
/// The error text OpenCode sends for a tool call that never finished.
pub const INTERRUPTED_CALL: &str = "[Tool execution was interrupted]";
/// The text OpenCode sends for a tool result its pruning cleared.
pub const CLEARED_RESULT: &str = "[Old tool result content cleared]";

/// Map `messages`, a session's rows in OpenCode's order (`time_created`, then id), to
/// entries. The first entry takes ordinal `first_ordinal`. Parts carry no numbers yet:
/// numbering needs the latest marker's cut ([`super::number`]).
pub fn entries(
    messages: &[Value],
    first_ordinal: u64,
    known: &Known,
) -> Result<Vec<Entry>, Unreadable> {
    // A pair completes when its summary does, and the summary is stored after the row it
    // answers, so the completed openers are known only once every row was seen.
    let completed: std::collections::HashSet<&str> = messages
        .iter()
        .filter(|message| completed_summary(&message["info"]))
        .filter_map(|message| message["info"]["parentID"].as_str())
        .collect();
    let mut out = Vec::with_capacity(messages.len());
    for (index, message) in messages.iter().enumerate() {
        let info = &message["info"];
        let mid = info["id"].as_str().ok_or_else(|| Unreadable {
            message: format!("#{index}"),
            reason: "message has no id",
        })?;
        if completed_summary(info) || (completed.contains(mid) && has_compaction_part(message)) {
            continue;
        }
        let unreadable = |reason| Unreadable {
            message: mid.to_owned(),
            reason,
        };
        let role = match info["role"].as_str() {
            Some("user") => Role::User,
            Some("assistant") => Role::Assistant,
            _ => return Err(unreadable("message role is neither user nor assistant")),
        };
        let written_at = info["time"]["created"]
            .as_u64()
            .ok_or_else(|| unreadable("message has no creation time"))?;
        let parts = match role {
            Role::User => user_parts(message),
            _ => assistant_parts(message, known),
        };
        let notice = match role {
            Role::User => known.notices.get(mid).cloned(),
            _ => None,
        };
        let (usage, generated_under) = match role {
            Role::Assistant => (usage(info), known.generated_under.get(mid).cloned()),
            _ => (None, None),
        };
        let mut entry = Entry::new(
            first_ordinal + out.len() as u64,
            mid,
            role,
            written_at,
            parts,
        );
        if let Some(notice) = notice {
            entry = entry.with_notice(notice);
        }
        if let Some(usage) = usage {
            entry = entry.with_usage(usage);
        }
        if let Some(view) = generated_under {
            entry = entry.with_generated_under(view);
        }
        out.push(entry);
    }
    Ok(out)
}

/// A compaction summary that completed, which makes its pair a marker.
fn completed_summary(info: &Value) -> bool {
    info["role"] == "assistant"
        && info["summary"] == true
        && truthy(&info["finish"])
        && !truthy(&info["error"])
}

/// JavaScript truthiness of a stored value, as OpenCode tests these fields.
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::String(s) => !s.is_empty(),
        Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        _ => true,
    }
}

fn has_compaction_part(message: &Value) -> bool {
    parts_of(message)
        .iter()
        .any(|part| part["type"] == "compaction")
}

fn parts_of(message: &Value) -> &[Value] {
    message["parts"].as_array().map_or(&[], Vec::as_slice)
}

fn part_id(part: &Value, index: usize) -> String {
    part["id"]
        .as_str()
        .map_or_else(|| format!("#{index}"), str::to_owned)
}

fn user_parts(message: &Value) -> Vec<Part> {
    let mut out = Vec::new();
    for (index, part) in parts_of(message).iter().enumerate() {
        let body = match part["type"].as_str() {
            Some("text") => {
                let text = part["text"].as_str().unwrap_or_default();
                if part["ignored"] == true || text.is_empty() {
                    continue;
                }
                PartBody::Text {
                    text: text.to_owned(),
                }
            }
            Some("file") => {
                let mime = part["mime"].as_str().unwrap_or_default();
                if mime == "text/plain" || mime == "application/x-directory" {
                    continue;
                }
                PartBody::File(file(part))
            }
            Some("compaction") => PartBody::Text {
                text: COMPACTION_PROMPT.to_owned(),
            },
            Some("subtask") => PartBody::Text {
                text: SUBTASK_PROMPT.to_owned(),
            },
            _ => continue,
        };
        out.push(Part::new(part_id(part, index), body));
    }
    out
}

fn assistant_parts(message: &Value, known: &Known) -> Vec<Part> {
    let parts = parts_of(message);
    let error = &message["info"]["error"];
    if truthy(error) {
        let aborted = error["name"] == "MessageAbortedError";
        let content = parts
            .iter()
            .any(|part| part["type"] != "step-start" && part["type"] != "reasoning");
        if !(aborted && content) {
            return Vec::new();
        }
    }
    let mut out = Vec::new();
    for (index, part) in parts.iter().enumerate() {
        let body = match part["type"].as_str() {
            // A reply is mapped cleaned of tag notation (contract W4.6): its own leading
            // number and any number it wrote as a delimiter. A text part stored empty
            // carries nothing (OpenCode keeps one as a separator between signed thinking
            // blocks), so it is not a part and takes no number; the host renderer keeps
            // it with its row.
            Some("text") => {
                let text = part["text"].as_str().unwrap_or_default();
                if text.is_empty() {
                    continue;
                }
                PartBody::Text {
                    text: cortexkit_compaction_view::clean::clean_reply(text).text,
                }
            }
            Some("reasoning") => {
                let text = part["text"].as_str().unwrap_or_default();
                PartBody::Reasoning {
                    text: (!text.is_empty()).then(|| text.to_owned()),
                    text_bytes: Some(text.len() as u64),
                }
            }
            Some("tool") => PartBody::Tool(tool(part, known)),
            _ => continue,
        };
        out.push(Part::new(part_id(part, index), body).with_seal(seal(part)));
    }
    out
}

/// What the model provider checks when the part is sent back (contract W4.3):
/// Anthropic's thinking signature or redacted data and Gemini's thought signature bind a
/// part to the history before it; OpenAI's encrypted reasoning does not.
fn seal(part: &Value) -> Seal {
    let metadata = &part["metadata"];
    if !metadata["anthropic"]["signature"].is_null()
        || !metadata["anthropic"]["redactedData"].is_null()
        || !metadata["google"]["thoughtSignature"].is_null()
    {
        Seal::Signed
    } else if !metadata["openai"]["reasoningEncryptedContent"].is_null() {
        Seal::Encrypted
    } else {
        Seal::None
    }
}

fn tool(part: &Value, known: &Known) -> ToolPart {
    let state = &part["state"];
    let call_id = part["callID"].as_str().unwrap_or_default().to_owned();
    let (status, output, attachments) = match state["status"].as_str() {
        Some("completed") => {
            let cleared = truthy(&state["time"]["compacted"]);
            let output = if cleared {
                CLEARED_RESULT.to_owned()
            } else {
                state["output"].as_str().unwrap_or_default().to_owned()
            };
            let attachments = if cleared {
                Vec::new()
            } else {
                attachments(&state["attachments"])
            };
            (ToolStatus::Completed, output, attachments)
        }
        Some("error") => match state["metadata"]["output"].as_str() {
            Some(output) if state["metadata"]["interrupted"] == true => {
                (ToolStatus::Completed, output.to_owned(), Vec::new())
            }
            _ => (
                ToolStatus::Error,
                state["error"].as_str().unwrap_or_default().to_owned(),
                Vec::new(),
            ),
        },
        // A stored row is finished, so a call still pending or running in it never ran
        // to the end; OpenCode sends it as interrupted.
        _ => (ToolStatus::Error, INTERRUPTED_CALL.to_owned(), Vec::new()),
    };
    let delivered = known.delivered.get(&call_id).cloned().unwrap_or_default();
    ToolPart::new(
        call_id,
        part["tool"].as_str().unwrap_or_default(),
        state["input"].clone(),
        status,
    )
    .with_provider_executed(part["metadata"]["providerExecuted"] == true)
    .with_output_bytes(output.len() as u64)
    .with_output(output)
    .with_output_format(OutputFormat::Text)
    .with_attachments(attachments)
    .with_delivered(delivered)
}

/// A finished call's attachments the model is sent: OpenCode sends only files carried
/// inline as a `data:` URL.
fn attachments(value: &Value) -> Vec<Attachment> {
    value
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .enumerate()
        .filter(|(_, file)| {
            file["url"]
                .as_str()
                .is_some_and(|url| url.starts_with("data:") && url.contains(','))
        })
        .map(|(index, attached)| {
            Attachment::new(
                part_id(attached, index),
                AttachmentItem::File(file(attached)),
            )
        })
        .collect()
}

fn file(part: &Value) -> FileMedia {
    let url = part["url"].as_str().unwrap_or_default();
    let (transport, size) = match url.split_once(',') {
        Some((head, data)) if url.starts_with("data:") => (
            Transport::Inline,
            head.ends_with(";base64")
                .then(|| (data.len() as u64 / 4) * 3 - padding(data)),
        ),
        _ if url.starts_with("http://") || url.starts_with("https://") => (Transport::Url, None),
        _ => (Transport::Reference, None),
    };
    let mut media = FileMedia::inline(part["mime"].as_str().unwrap_or_default(), size);
    media.name = part["filename"].as_str().map(str::to_owned);
    media.transport = transport;
    media
}

fn padding(base64: &str) -> u64 {
    base64.bytes().rev().take_while(|&b| b == b'=').count() as u64
}

/// The counts OpenCode stored for an assistant step (its `getUsage`, `session.ts`).
/// OpenCode stores the uncached input and the reply without its reasoning, so the
/// contract's whole prompt and whole reply are sums. It stores 0 for a count the provider
/// didn't report, so a 0 is left out as unknown (contract W3.7).
fn usage(info: &Value) -> Option<StepUsage> {
    let tokens = &info["tokens"];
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

#[cfg(test)]
mod tests;
