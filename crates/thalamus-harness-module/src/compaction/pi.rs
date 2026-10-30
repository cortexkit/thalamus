//! Pi journal content in the shared tagger's terms. The caller supplies the served,
//! already-edited row; this adapter never applies journal context edits.
use cortexkit_role_llm_runner::{
    serializer_profile::{pi_session_projection, top_level_part_count},
    tags::{self, PartKind, ToolResultBlock},
};
use serde_json::Value;
use thalamus_runner_core::computed::{self, Content};

pub(crate) fn role(row: &Value) -> Option<&str> {
    match row["type"].as_str()? {
        "message" => row["message"]["role"].as_str(),
        "custom_message" => Some("custom"),
        "branch_summary" => Some("branchSummary"),
        _ => None,
    }
}

/// Stand-in for a public projected-content helper: only shell and branch-summary
/// text needs synthesis. Re-root a copy for the contract's per-row conversion and
/// read only `projected_content`, never `served_body`; edits belong to ingest.
pub(crate) fn synthesized_content(row: &Value) -> Result<Value, String> {
    let mut root = row.clone();
    root["parentId"] = Value::Null;
    pi_session_projection(&[root])
        .map_err(|error| error.to_string())?
        .entries
        .into_iter()
        .next()
        .map(|entry| entry.projected_content)
        .ok_or_else(|| "pi entry has no projected content".into())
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
        .into_iter()
        .map(|content| {
            let kind = computed::classify(content, computed::writer(tag_rendered)).kind;
            tags::counts(kind).then_some(kind)
        })
        .collect()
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
