//! Pi journal content in the shared tagger's terms. The caller supplies the served,
//! already-edited row; this adapter never applies journal context edits.
use crate::bridge::shim::{Edit as ShimEdit, Field};
use cortexkit_role_llm_runner::{
    serializer_profile::{pi_projected_content, top_level_part_count},
    tags::{self, PartKind, ToolResultBlock},
};
use serde_json::Value;
use thalamus_runner_core::compaction::{Edit, Harness, Part, Plan, Transcript};
use thalamus_runner_core::computed::{self, Content, Counted, PartRef};

pub(crate) fn role(row: &Value) -> Option<&str> {
    match row["type"].as_str()? {
        "message" => row["message"]["role"].as_str(),
        "custom_message" => Some("custom"),
        "branch_summary" => Some("branchSummary"),
        _ => None,
    }
}

/// The role a Pi row has in a model request. Pi sends an extension message, a branch
/// summary and a shell run to the model as user text (its `convertToLlm`), so run
/// tracking treats each as user input: a template send stored as an extension message
/// is the prompt its run answers.
pub(crate) fn model_role(row: &Value) -> Option<&str> {
    match role(row)? {
        "custom" | "branchSummary" | "bashExecution" => Some("user"),
        other => Some(other),
    }
}

/// The model-visible content the contract synthesizes for a shell run or a branch
/// summary, from the served row. The row is already edited; edits belong to ingest.
pub(crate) fn synthesized_content(row: &Value) -> Result<Value, String> {
    pi_projected_content(row).map_err(|error| error.to_string())
}

/// Keys and cardinality come from the contract. `details` is metadata, never a
/// source of parts, even when it contains members named `content` or `type`.
pub(crate) fn parts(row: &Value) -> Result<Vec<(String, Value)>, String> {
    let count = top_level_part_count("pi", row)?;
    let synthesized;
    let content = match row["type"].as_str() {
        Some("custom_message") => &row["content"],
        Some("branch_summary") => {
            synthesized = synthesized_content(row)?;
            &synthesized
        }
        _ if role(row) == Some("bashExecution") => {
            synthesized = synthesized_content(row)?;
            &synthesized
        }
        _ => &row["message"]["content"],
    };
    Ok((0..count)
        .map(|index| {
            let part = content.as_array().map_or(content, |parts| &parts[index]);
            (index.to_string(), part.clone())
        })
        .collect())
}

fn text(part: &Value) -> Option<&str> {
    part.as_str().or_else(|| {
        (part["type"] == "text")
            .then(|| part["text"].as_str())
            .flatten()
    })
}

fn content(role: &str, part: &Value) -> Content {
    if role == "system" {
        return Content::Other(PartKind::TurnSystem);
    }
    if let Some(text) = text(part) {
        return if role == "assistant" {
            Content::AssistantText(text.to_owned())
        } else {
            Content::UserText(text.to_owned())
        };
    }
    Content::Other(match part["type"].as_str() {
        Some("thinking" | "redacted") => PartKind::Reasoning,
        Some("toolCall") => PartKind::ToolCall,
        Some("image" | "media_ref") => PartKind::UserAttachment,
        _ => PartKind::EmptyText,
    })
}

pub(crate) fn kinds(
    role: &str,
    parts: &[(String, Value)],
    tag_rendered: bool,
) -> Vec<Option<PartKind>> {
    contents(role, parts)
        .into_iter()
        .map(|content| {
            let kind = computed::classify(content, computed::writer(tag_rendered)).kind;
            tags::counts(kind).then_some(kind)
        })
        .collect()
}

/// Each part's content in the tagger's terms. A tool result's blocks share one carrier,
/// so the whole message decides each block's answer.
fn contents(role: &str, parts: &[(String, Value)]) -> Vec<Content> {
    let mut contents: Vec<_> = parts.iter().map(|(_, part)| content(role, part)).collect();
    if role == "toolResult" {
        // A tool result counts once as a whole, on the carrier chosen by the
        // contract, not once for every text or image in its content array.
        let blocks: Vec<_> = parts
            .iter()
            .map(|(_, part)| {
                text(part).map_or_else(
                    || match part["type"].as_str() {
                        Some("image") => ToolResultBlock::Image,
                        Some("media_ref") => ToolResultBlock::Media,
                        _ => ToolResultBlock::Text(""),
                    },
                    ToolResultBlock::Text,
                )
            })
            .collect();
        contents.fill(Content::Other(PartKind::EmptyText));
        let carrier = tags::numbered_block_index(&blocks).or_else(|| {
            blocks
                .iter()
                .position(|block| match tags::tool_result_kind(&blocks) {
                    PartKind::ToolResultImageOnly => matches!(block, ToolResultBlock::Image),
                    PartKind::ToolResultMediaOnly => matches!(block, ToolResultBlock::Media),
                    _ => false,
                })
        });
        if let Some(index) = carrier {
            contents[index] = computed::tool_result(&blocks);
        }
    }
    contents
}

/// A row's parts, or none when the row is not one the contract counts parts for.
fn row_parts(row: &Value) -> Vec<(String, Value)> {
    parts(row).unwrap_or_default()
}

/// For each part of a Pi row, in key order: whether it is a tool result's output (as
/// opposed to text), and the characters the estimator counts for it.
pub(crate) fn part_shapes(row: &Value) -> super::opencode::PartShapes {
    let tool = role(row) == Some("toolResult");
    row_parts(row)
        .iter()
        .map(|(_, part)| (tool, super::opencode::part_chars(part) as u64))
        .collect()
}

/// The characters the estimator counts for a whole Pi row under an empty plan.
pub(crate) fn chars(row: &Value) -> u64 {
    part_shapes(row).iter().map(|(_, chars)| chars).sum()
}

/// The numbering parts of one served Pi row, keyed `(entry id, block index)` as the
/// engine's transcript keys them. Every block renders where it is stored.
pub(crate) fn counted(row: &Value, tag_rendered: bool, at: u64) -> Vec<Counted> {
    let mid = row["id"].as_str().unwrap_or_default();
    let parts = row_parts(&exposed(row, tag_rendered));
    let writer = computed::writer(tag_rendered);
    contents(role(row).unwrap_or_default(), &parts)
        .into_iter()
        .zip(&parts)
        .enumerate()
        .map(|(offset, (content, (key, part)))| Counted {
            id: PartRef::new(mid, key.clone()),
            digest: super::contract::digest::content_digest(part),
            kind: computed::classify(content, writer).kind,
            rendered_at: at + offset as u64,
        })
        .collect()
}

/// One served Pi row as the engine sees it. `completed_turn` and `keep_signed` depend on
/// later entries, so the caller decides them.
pub(crate) fn transcript_entry(
    ordinal: u64,
    row: &Value,
    completed_turn: bool,
    keep_signed: bool,
    tag_rendered: bool,
) -> Transcript {
    Transcript {
        ordinal,
        mid: row["id"].as_str().unwrap_or_default().to_owned(),
        role: role(row).unwrap_or_default().to_owned(),
        parts: row_parts(row)
            .into_iter()
            .map(|(key, part)| Part {
                key,
                bytes: part.to_string(),
            })
            .collect(),
        completed_turn,
        keep_signed,
        tag_rendered,
    }
}

/// Pi's part predicates for the views engine. A thinking block that carries a
/// signature, and a redacted one, is provider-signed: changing anything before it
/// invalidates it.
///
/// A Pi tool result is its own `toolResult` row, naming its call in `toolCallId`,
/// which is not one of its parts. The source records each result row's call id here
/// as it builds the row's transcript entry, so the pairing check can see it.
#[derive(Default)]
pub struct Pi {
    result_calls: std::sync::Mutex<std::collections::HashMap<String, String>>,
}

impl Pi {
    /// Record the call a `toolResult` row answers.
    pub(crate) fn note_row(&self, row: &Value) {
        if role(row) != Some("toolResult") {
            return;
        }
        if let (Some(mid), Some(call)) = (row["id"].as_str(), row["message"]["toolCallId"].as_str())
        {
            self.result_calls
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(mid.to_owned(), call.to_owned());
        }
    }
}

impl Harness for Pi {
    fn is_signed_reasoning(&self, part: &Part) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(&part.bytes) else {
            return false;
        };
        value["type"] == "redacted"
            || (value["type"] == "thinking"
                && value["thinkingSignature"]
                    .as_str()
                    .is_some_and(|signature| !signature.is_empty()))
    }
    fn content(&self, entry: &Transcript, part: &Part) -> Content {
        let parts: Vec<(String, Value)> = entry
            .parts
            .iter()
            .map(|p| {
                (
                    p.key.clone(),
                    serde_json::from_str(&p.bytes).unwrap_or(Value::Null),
                )
            })
            .collect();
        contents(&entry.role, &parts)
            .into_iter()
            .zip(&entry.parts)
            .find(|(_, p)| p.key == part.key)
            .map_or(Content::Other(PartKind::EmptyText), |(content, _)| content)
    }
    /// On Pi a tool call sits in the assistant's message and its result in a later
    /// `toolResult` message, so a plan splits a pair when it keeps one and not the other.
    fn tool_pair_split(&self, transcript: &[Transcript], plan: &Plan) -> bool {
        let results = self.result_calls.lock().unwrap_or_else(|p| p.into_inner());
        tool_pair_split(transcript, plan, &results)
    }
}

/// The harness a step's plan is checked against, chosen by the session's source.
pub enum StepHarness<'a> {
    OpenCode,
    Pi(&'a Pi),
}

impl Harness for StepHarness<'_> {
    fn unwritten_prefix_binding(&self) -> bool {
        match self {
            Self::OpenCode => super::opencode::OpenCode.unwritten_prefix_binding(),
            Self::Pi(pi) => pi.unwritten_prefix_binding(),
        }
    }
    fn is_signed_reasoning(&self, part: &Part) -> bool {
        match self {
            Self::OpenCode => super::opencode::OpenCode.is_signed_reasoning(part),
            Self::Pi(pi) => pi.is_signed_reasoning(part),
        }
    }
    fn content(&self, entry: &Transcript, part: &Part) -> Content {
        match self {
            Self::OpenCode => super::opencode::OpenCode.content(entry, part),
            Self::Pi(pi) => pi.content(entry, part),
        }
    }
    fn tool_pair_split(&self, transcript: &[Transcript], plan: &Plan) -> bool {
        match self {
            Self::OpenCode => super::opencode::OpenCode.tool_pair_split(transcript, plan),
            Self::Pi(pi) => pi.tool_pair_split(transcript, plan),
        }
    }
    fn role_order_broken(&self, transcript: &[Transcript], plan: &Plan) -> bool {
        match self {
            Self::OpenCode => super::opencode::OpenCode.role_order_broken(transcript, plan),
            Self::Pi(pi) => pi.role_order_broken(transcript, plan),
        }
    }
    fn provider_constraint_broken(&self, transcript: &[Transcript], plan: &Plan) -> bool {
        match self {
            Self::OpenCode => {
                super::opencode::OpenCode.provider_constraint_broken(transcript, plan)
            }
            Self::Pi(pi) => pi.provider_constraint_broken(transcript, plan),
        }
    }
}

/// Whether a stored row is a Pi journal entry rather than an OpenCode message: Pi rows
/// carry a top-level `type` and no `info`.
pub(crate) fn is_row(value: &Value) -> bool {
    value.get("info").is_none() && value["type"].is_string()
}

/// Whether `plan` removes a tool call while keeping its result row, or removes the
/// result row while keeping its call. Dropping blocks of a result's output keeps the
/// row, so it is no split. A result row whose call id was never recorded is treated
/// as split: the view is refused rather than risk an orphaned result.
fn tool_pair_split(
    transcript: &[Transcript],
    plan: &Plan,
    results: &std::collections::HashMap<String, String>,
) -> bool {
    use std::collections::{HashMap, HashSet};
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    let mut removed: HashSet<(&str, &str)> = HashSet::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, .. } => ranges.push((*from, *to)),
            Edit::RemovePart { mid, part } => {
                removed.insert((mid.as_str(), part.as_str()));
            }
            _ => {}
        }
    }
    let gone = |entry: &Transcript| {
        ranges
            .iter()
            .any(|(from, to)| *from <= entry.ordinal && entry.ordinal < *to)
    };
    // For each call id seen: whether its call is kept, and whether its result row is.
    let mut pairs: HashMap<String, (Option<bool>, Option<bool>)> = HashMap::new();
    for entry in transcript {
        let whole_gone = gone(entry);
        match entry.role.as_str() {
            "assistant" => {
                for part in &entry.parts {
                    let Ok(value) = serde_json::from_str::<Value>(&part.bytes) else {
                        continue;
                    };
                    if value["type"] != "toolCall" {
                        continue;
                    }
                    let Some(id) = value["id"].as_str() else {
                        continue;
                    };
                    let kept =
                        !whole_gone && !removed.contains(&(entry.mid.as_str(), part.key.as_str()));
                    pairs.entry(id.to_owned()).or_default().0 = Some(kept);
                }
            }
            "toolResult" => {
                let Some(call) = results.get(&entry.mid) else {
                    return true;
                };
                pairs.entry(call.clone()).or_default().1 = Some(!whole_gone);
            }
            _ => {}
        }
    }
    pairs
        .values()
        .any(|pair| matches!(pair, (Some(call), Some(result)) if call != result))
}

/// The plan's edits in the Pi extension's terms. Part keys are block indexes. A tag
/// prefix is rendered by the extension itself, so the core's tag edits are left out.
pub(crate) fn render(plan: &Plan) -> Result<Vec<ShimEdit>, &'static str> {
    let index = |part: &str| -> Result<u32, &'static str> {
        part.parse::<u32>()
            .ok()
            .filter(|index| index.to_string() == part)
            .ok_or("part_key")
    };
    let mut out = Vec::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => {
                let messages: Vec<Value> =
                    serde_json::from_str(bytes).map_err(|_| "replace_range_json")?;
                if messages.iter().any(|entry| {
                    entry["id"].as_str().is_none_or(str::is_empty) || !entry["type"].is_string()
                }) {
                    return Err("replace_range_entry");
                }
                if messages.is_empty() {
                    if from < to {
                        out.push(ShimEdit::Drop {
                            from: *from,
                            to: *to,
                        });
                    }
                } else {
                    out.push(ShimEdit::Replace {
                        from: *from,
                        to: *to,
                        messages,
                    });
                }
            }
            Edit::PrependTag { .. } => {}
            Edit::RemovePart { mid, part } => out.push(ShimEdit::RemovePart {
                mid: mid.clone(),
                part: index(part)?,
            }),
            Edit::ReplaceText { mid, part, text } => out.push(ShimEdit::ReplaceText {
                mid: mid.clone(),
                part: index(part)?,
                text: text.clone(),
                field: Field::Text,
            }),
            Edit::ReplacePart { mid, part, bytes } => {
                let value: Value = serde_json::from_str(bytes).map_err(|_| "replace_part_json")?;
                if !value["type"].is_string() {
                    return Err("replace_part_json");
                }
                out.push(ShimEdit::ReplacePart {
                    mid: mid.clone(),
                    part: index(part)?,
                    value,
                });
            }
        }
    }
    Ok(out)
}

/// One part of a served Pi row, by its block key, as numbering classifies it (a tool
/// result's carrier block stands for the whole result): its content, and the block
/// itself for a part with no exposed text.
pub(crate) fn part_content(row: &Value, key: &str, tag_rendered: bool) -> Option<(Content, Value)> {
    let parts = row_parts(&exposed(row, tag_rendered));
    let index = parts.iter().position(|(at, _)| at == key)?;
    let content = contents(role(row).unwrap_or_default(), &parts)
        .into_iter()
        .nth(index)?;
    Some((content, parts[index].1.clone()))
}

/// Only assistant text written by a tag-rendering run is cleaned. Pi keeps its
/// signatures and all other metadata beside that text unchanged.
pub(crate) fn exposed(row: &Value, tag_rendered: bool) -> Value {
    let mut exposed = row.clone();
    if role(row) == Some("assistant") {
        let clean = |value: &mut Value| {
            if let Some(text) = value.as_str() {
                *value = Value::String(
                    tags::exposed_model_text(computed::writer(tag_rendered), text).into_owned(),
                );
            }
        };
        let content = &mut exposed["message"]["content"];
        if let Some(parts) = content.as_array_mut() {
            for part in parts {
                if part["type"] == "text" {
                    clean(&mut part["text"]);
                }
            }
        } else {
            clean(content);
        }
    }
    exposed
}

#[cfg(test)]
#[path = "pi_tests.rs"]
mod tests;
