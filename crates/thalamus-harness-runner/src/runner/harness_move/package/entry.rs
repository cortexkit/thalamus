//! One message in use as the package's entry.
//!
//! The content is the neutral message as `session.entries` serves it in full, and `facts`
//! ([`super::facts`]) what `session.read` serves beside it: who sent it, call keys and times, the
//! marks of its parts. The package's form has no place for token counts and usage, `§N§` numbers
//! and the view a reply was written under. The compaction provider keeps what it needs of these.

use super::facts;
use super::signatures::{self, Sealed};
use crate::neutral::antigravity::reader_tool_name;
use crate::runner::closed::{message_refusal, InUse};
use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2};
use crate::runner::move_hosts::MoveHosts;
use crate::runner::notices::caller_send_id;
use crate::runner::Refusal;
use cortexkit_role_compaction::part::{self as neutral, AttachmentItem, FileMedia, PartBody};
use cortexkit_role_compaction::read::Role as NeutralRole;
use cortexkit_role_llm_runner::harness_move::{
    Approval, Attachment, Delivered, Entry, FileAttachment, FilePart, MediaRef, OpaqueAttachment,
    OpaquePart, OutputFormat, Part, ReasoningPart, ResultSlot, Role, Seal, TextPart, ToolPart,
    ToolStatus,
};
use serde_json::Value;
use std::collections::HashSet;
use thalamus_harness_archive::Medium;

/// The plan's own name of the tool that `harness` calls `name`. A harness that gets the
/// plan's tools through a tool server puts a prefix of its own before each name. The prefix
/// means nothing elsewhere, and the destination adds its own.
pub(super) fn plan_name<'a>(harness: &str, name: &'a str, hosts: &dyn MoveHosts) -> &'a str {
    match harness {
        CLAUDE_CODE => hosts.claude_model_tool_name(name).unwrap_or(name),
        ANTIGRAVITY => reader_tool_name(name),
        _ => name,
    }
}

/// `keep` stores the bytes of a photo or file and answers the package's reference to them.
pub(super) fn entry(
    harness: &str,
    message: &InUse,
    plan_name: &dyn Fn(&str) -> String,
    mut keep: impl FnMut(&Medium) -> Result<MediaRef, Refusal>,
) -> Result<Entry, Refusal> {
    let source = &message.message.entry;
    let refuse = |why: &str| message_refusal(source.ordinal, &source.mid, why);
    let role = match &source.role {
        NeutralRole::User => Role::User,
        NeutralRole::Assistant => Role::Assistant,
        NeutralRole::System => Role::System,
        _ => return Err(refuse("the move package has no role for this message")),
    };
    let mut sealed = match role {
        Role::Assistant => signatures::of(harness, &message.native),
        _ => Default::default(),
    };
    let host_written = host_written(harness, message);
    let mut file = |part: &str, attachment: Option<&str>, file: &FileMedia| -> Result<_, Refusal> {
        let medium = message
            .message
            .media
            .iter()
            .find(|medium| medium.part == part && medium.attachment.as_deref() == attachment)
            .ok_or_else(|| refuse("the message's media bytes are not available"))?;
        let mut media = keep(medium)?;
        media.name = file.name.clone();
        media.width = file.width;
        media.height = file.height;
        media.duration_ms = file.duration_ms;
        media.reasoning = file.reasoning;
        Ok(media)
    };
    let mut parts = Vec::with_capacity(source.parts.len());
    for part in &source.parts {
        let seal = match &part.seal {
            neutral::Seal::None => Seal::None,
            neutral::Seal::Signed => Seal::Signed,
            neutral::Seal::Encrypted => Seal::Encrypted,
            _ => return Err(refuse("the move package has no such seal")),
        };
        let id = part.id.clone();
        let Sealed {
            signature,
            redacted,
            text: stored,
        } = sealed.remove(&id).unwrap_or_default();
        parts.push(match &part.body {
            PartBody::Text { text } => {
                let mut out = TextPart::new(id, text.to_string());
                (out.seal, out.omitted) = (seal, part.omitted);
                // A reply is served without the tag notation the model copied into it. The
                // signature covers the text with it.
                out.signature = signature.filter(|_| stored.as_deref() == Some(&out.text));
                out.host_written = host_written.contains(&out.id);
                Part::Text(out)
            }
            PartBody::Reasoning { text, text_bytes } => {
                let mut out = ReasoningPart::new(id);
                (out.seal, out.omitted, out.signature) = (seal, part.omitted, signature);
                if !redacted {
                    out.text = text.as_ref().map(ToString::to_string);
                    out.text_bytes = *text_bytes;
                }
                Part::Reasoning(out)
            }
            PartBody::File(media) => {
                let mut out = FilePart::new(id, file(&part.id, None, media)?);
                (out.seal, out.omitted) = (seal, part.omitted);
                Part::File(out)
            }
            PartBody::Tool(tool) => {
                let mut out = self::tool(tool, id, &plan_name(&tool.name)).map_err(refuse)?;
                (out.seal, out.omitted, out.signature) = (seal, part.omitted, signature);
                let mut attachments = Vec::new();
                for attachment in tool.attachments() {
                    let id = attachment.id.clone();
                    attachments.push(match &attachment.item {
                        AttachmentItem::File(media) => {
                            let media = file(&part.id, Some(&attachment.id), media)?;
                            Attachment::File(FileAttachment::new(id, media))
                        }
                        AttachmentItem::Opaque(opaque) => {
                            let mut out = OpaqueAttachment::new(id, opaque.provider_kind.clone());
                            out.size = opaque.size;
                            Attachment::Opaque(out)
                        }
                        _ => {
                            return Err(refuse("a tool result holds an item of an unknown kind"));
                        }
                    });
                }
                out.attachments = (!attachments.is_empty()).then_some(attachments);
                let later = message.later.iter().find(|later| later.part == part.id);
                out.set_result_slot(
                    later.map(|later| ResultSlot::new(later.ordinal, later.slot as u64)),
                );
                out.cut = message.cuts.get(&part.id).copied();
                Part::Tool(Box::new(out))
            }
            // The destination decides what it does with a block that only the provider reads.
            PartBody::Opaque(opaque) => {
                let mut out = OpaquePart::new(id, opaque.provider_kind.clone());
                (out.seal, out.omitted, out.signature) = (seal, part.omitted, signature);
                out.size = opaque.size;
                Part::Opaque(out)
            }
            _ => return Err(refuse("the message has a part of an unknown kind")),
        });
    }
    let mut entry = Entry::new(source.ordinal, source.mid.clone(), role, parts);
    entry.at_ms = stored_at(harness, message);
    entry.run = message
        .message
        .facts
        .get("run")
        .and_then(|run| run["run_id"].as_str())
        .map(str::to_owned);
    entry.facts = facts::of(&message.message)?;
    Ok(entry)
}

fn tool(tool: &neutral::ToolPart, id: String, name: &str) -> Result<ToolPart, &'static str> {
    let status = match &tool.status {
        neutral::ToolStatus::Running => ToolStatus::Running,
        neutral::ToolStatus::Completed => ToolStatus::Completed,
        neutral::ToolStatus::Error => ToolStatus::Error,
        neutral::ToolStatus::Denied => ToolStatus::Denied,
        _ => return Err("the move package has no such tool status"),
    };
    let mut out = ToolPart::new(
        id,
        tool.call_id.clone(),
        name.to_owned(),
        tool.input.parse(),
        status,
    );
    out.provider_executed = tool.provider_executed;
    if let Some(output) = &tool.output {
        out.output_format = Some(match &tool.output_format {
            neutral::OutputFormat::Text => OutputFormat::Text,
            neutral::OutputFormat::Json => OutputFormat::Json,
            _ => return Err("the move package has no such tool output format"),
        });
        out.output_bytes = Some(output.len() as u64);
        out.output = Some(output.to_string());
    }
    out.approval = tool.approval().map(|given| {
        let mut approval = Approval::new(given.approved);
        approval.reason = given.reason.clone();
        approval
    });
    for sent in tool.delivered().unwrap_or_default() {
        let text = sent
            .text
            .as_ref()
            .ok_or("a send delivered with a tool result has no text")?;
        let mut delivered = Delivered::new(sent.sender.clone(), text.to_string());
        delivered.template = sent.template.clone();
        // The runner's own key has the sender in it. The notice beside the result names the send
        // as its sender did, and a reader that finds two names shows the note twice.
        delivered.send_id = sent.send_id.as_deref().map(caller_send_id);
        delivered.forms = match &sent.forms {
            Some(forms) => {
                let forms = serde_json::to_value(forms).and_then(serde_json::from_value);
                Some(forms.map_err(|_| "a delivered send's forms can't be written")?)
            }
            None => None,
        };
        out.delivered.push(delivered);
    }
    Ok(out)
}

/// When the harness stored the message. Every harness but Antigravity always records it, and
/// a neutral entry without it says 0.
fn stored_at(harness: &str, message: &InUse) -> Option<i64> {
    let at = match harness {
        ANTIGRAVITY => message.native["createdAt"].as_u64()?,
        _ => message.message.entry.written_at,
    };
    i64::try_from(at).ok()
}

/// The parts whose text the host wrote, not the person.
fn host_written(harness: &str, message: &InUse) -> HashSet<String> {
    let facts = message.message.facts.get("host_parts");
    let read = facts
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|fact| fact["part"].as_str())
        .map(|part| {
            // A read names the one text of OpenCode's own message by its place on the
            // display row, the neutral entry by its stored key.
            if harness == OPENCODE2 && message.native["type"] == "synthetic" {
                "text"
            } else {
                part
            }
        });
    let entry = &message.message.entry;
    read.chain(entry.host_parts.iter().map(|fact| fact.part.as_str()))
        .map(str::to_owned)
        .collect()
}
