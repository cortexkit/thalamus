//! What the runner needs to know about stored Pi journal rows: their role, their
//! top-level parts as the llm-runner contract counts them, and their size.
use cortexkit_role_llm_runner::serializer_profile::{pi_projected_content, top_level_part_count};
use serde_json::Value;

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

/// Whether a stored row is a Pi journal entry rather than an OpenCode message: Pi rows
/// carry a top-level `type` and no `info`.
pub(crate) fn is_row(value: &Value) -> bool {
    value.get("info").is_none() && value["type"].is_string()
}
