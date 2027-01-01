//! What the conformance adapter reads from a Claude Code session's own files, as Claude
//! Code itself would: the module runs one headless `claude` per session in a private
//! folder under its data root (`claude-code/sessions/<session id>`), named by the
//! session's id in the runner's session record.
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::user_commands::FrozenUserCommand;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::ErrorKind,
    path::{Path, PathBuf},
};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

/// The private folder the module runs kit session `name`'s Claude Code in.
fn session_folder(root: &Path, name: &str) -> Result<PathBuf, HarnessError> {
    let record = super::native::session(root, name)?;
    let folder = recorded_session_folder(root, &record)
        .ok_or_else(|| error("the session has no Claude Code session yet"))?;
    if !folder.is_dir() {
        return Err(error(format!(
            "the session's Claude Code folder {} doesn't exist",
            folder.display()
        )));
    }
    Ok(folder)
}

fn recorded_session_folder(root: &Path, record: &Value) -> Option<PathBuf> {
    let id = record["host"]["native_id"].as_str()?;
    Some(
        root.join("data/cortexkit/thalamus-harness/claude-code/sessions")
            .join(id),
    )
}

/// The custom commands Claude Code would list in its menu from `dir`: each Markdown file,
/// named by its path below `dir` with `:` between folders, as Claude Code names them.
fn command_files(dir: &Path, prefix: &str, names: &mut Vec<String>) -> Result<(), HarnessError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(error(format!("{}: {e}", dir.display()))),
    };
    for entry in entries {
        let entry = entry.map_err(error)?;
        let path = entry.path();
        let stem = path
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_default();
        if entry.file_type().map_err(error)?.is_dir() {
            command_files(&path, &format!("{prefix}{stem}:"), names)?;
        } else if path.extension().is_some_and(|extension| extension == "md") {
            names.push(format!("{prefix}{stem}"));
        }
    }
    Ok(())
}

/// The names in kit session `name`'s Claude Code command menu that the runner registered.
/// Claude Code builds its menu of custom commands from Markdown files in its config
/// folder's `commands`, the project's `.claude/commands` and its plugins' `commands`;
/// those are read here, and counted as the runner's by the same rule as OpenCode 2's menu
/// ([`super::native::runner_command_names`]). A folder that can't be read is an error,
/// never an empty menu.
pub fn runner_commands(
    root: &Path,
    name: &str,
    frozen: &[FrozenUserCommand],
    plugin: &Path,
) -> Result<Vec<String>, HarnessError> {
    let folder = session_folder(root, name)?;
    let mut names = Vec::new();
    for dir in [
        folder.join("config/commands"),
        root.join("project/.claude/commands"),
        plugin.join("commands"),
    ] {
        command_files(&dir, "", &mut names)?;
    }
    let menu = Value::Array(
        names
            .into_iter()
            .map(|name| json!({ "name": name }))
            .collect(),
    );
    super::native::runner_command_names(&menu, frozen)
}

/// Claude Code writes `<config>/projects/<project slug>/<session id>.jsonl` in its
/// private folder once it has conversation rows to record.
fn session_file(folder: &Path) -> Result<Option<PathBuf>, HarnessError> {
    let id = folder
        .file_name()
        .map(|id| format!("{}.jsonl", id.to_string_lossy()))
        .ok_or_else(|| error("the session folder has no name"))?;
    let projects = folder.join("config/projects");
    let entries = match std::fs::read_dir(&projects) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(error(format!("{}: {e}", projects.display()))),
    };
    for project in entries {
        let file = project.map_err(error)?.path().join(&id);
        if file.is_file() {
            return Ok(Some(file));
        }
    }
    Ok(None)
}

pub(super) fn execution_workdir(root: &Path, name: &str) -> Result<String, HarnessError> {
    let folder = session_folder(root, name)?;
    let id = folder
        .file_name()
        .ok_or_else(|| error("Claude Code session has no id"))?;
    let filename = format!("{}.jsonl", id.to_string_lossy());
    let mut latest = None;
    // A folder move can leave the journal linked in both native project directories.
    for project in std::fs::read_dir(folder.join("config/projects")).map_err(error)? {
        let file = project.map_err(error)?.path().join(&filename);
        if !file.is_file() {
            continue;
        }
        for line in std::fs::read_to_string(file).map_err(error)?.lines() {
            let row: Value = serde_json::from_str(line).map_err(error)?;
            if !matches!(row["type"].as_str(), Some("user" | "assistant")) {
                continue;
            }
            if let Some((at, cwd)) = row["timestamp"].as_str().zip(row["cwd"].as_str()) {
                let observed = (at.to_owned(), cwd.to_owned());
                latest = latest.into_iter().chain([observed]).max();
            }
        }
    }
    latest
        .map(|(_, cwd)| cwd)
        .ok_or_else(|| error("Claude Code did not record a working directory"))
}

/// Stage the actual journal in the receiving project's native folder. Only the
/// host file moves; adoption builds the runner's history index.
pub(super) fn stage_moved_journal(from: &Path, to: &Path, name: &str) -> Result<(), HarnessError> {
    let folder = session_folder(from, name)?;
    let journal = session_file(&folder)?.ok_or_else(|| error("Claude Code wrote no journal"))?;
    let id = folder
        .file_name()
        .and_then(|id| id.to_str())
        .ok_or_else(|| error("Claude Code session has no native id"))?;
    let target = thalamus_harness_module::claude_code::process::session_file(
        &to.join("data/cortexkit/thalamus-harness/claude-code/sessions")
            .join(id),
        &to.join("project"),
        id.parse().map_err(error)?,
    );
    super::rig::private_dir(
        target
            .parent()
            .ok_or_else(|| error("journal has no folder"))?,
    )?;
    std::fs::copy(journal, target).map_err(error)?;
    Ok(())
}

/// Claude Code stores the delivery's stdin UUID on its user row. Match that UUID,
/// not the order or contents of other user prompts or gateway request records.
pub(super) fn delivered_notice_texts(
    root: &Path,
    record: &Value,
    deliveries: &[&str],
) -> Result<BTreeMap<String, String>, HarnessError> {
    use thalamus_harness_module::claude_code::host::delivery_uuid;

    let mut result = BTreeMap::new();
    let Some(folder) = recorded_session_folder(root, record) else {
        return Ok(result);
    };
    let Some(file) = session_file(&folder)? else {
        return Ok(result);
    };
    let mut by_uuid = BTreeMap::new();
    for &id in deliveries {
        let delivery = serde_json::from_value(Value::String(id.to_owned())).map_err(error)?;
        by_uuid.insert(delivery_uuid(&delivery), id);
    }
    let raw =
        std::fs::read_to_string(&file).map_err(|e| error(format!("{}: {e}", file.display())))?;
    // The writer may still be appending the last row.
    for line in raw
        .split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
    {
        let row: Value = serde_json::from_str(line).map_err(error)?;
        // A notice that joins a running turn is stored as that turn's queued command.
        let (uuid, content) = if row["attachment"]["type"] == "queued_command" {
            (
                &row["attachment"]["source_uuid"],
                &row["attachment"]["prompt"],
            )
        } else if row["type"] == "user" && row["message"]["role"] == "user" {
            (&row["uuid"], &row["message"]["content"])
        } else {
            continue;
        };
        if let Some(id) = uuid.as_str().and_then(|uuid| by_uuid.get(uuid)) {
            result.insert((*id).to_owned(), super::native::content_text(content));
        }
    }
    Ok(result)
}

/// The message `mid` of kit session `name`, as the module's journal reader reads it from
/// Claude Code's session file.
pub(super) fn stored_message(root: &Path, name: &str, mid: &str) -> Result<Value, HarnessError> {
    use thalamus_harness_module::claude_code::journal::Journal;
    let file = session_file(&session_folder(root, name)?)?
        .ok_or_else(|| error("Claude Code wrote no session file"))?;
    let mut journal = Journal::new(file);
    journal.refresh().map_err(error)?;
    let mut bodies = journal.bodies(&[mid]).map_err(error)?;
    bodies
        .remove(mid)
        .ok_or_else(|| error(format!("Claude Code's session file holds no message {mid}")))
}

/// Whether Claude Code has written a compaction boundary into kit session `name`'s file.
pub(super) fn compacted(root: &Path, name: &str) -> Result<bool, HarnessError> {
    let Some(file) = session_file(&session_folder(root, name)?)? else {
        return Ok(false);
    };
    let raw =
        std::fs::read_to_string(&file).map_err(|e| error(format!("{}: {e}", file.display())))?;
    Ok(raw
        .lines()
        // The writer may still be appending the last row.
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .any(|row| row["subtype"] == "compact_boundary"))
}

/// A notice is a module's message the runner delivers with a tool call's result (it
/// "rides" the result) rather than as a message of its own. This reads that carrying
/// result from Claude Code's own session file: the message holding the result of the call
/// made with `arguments`, the result's block index in it, the call's key (`<answer's
/// provider message id>/<tool_use id>`), and the result's text as Claude Code stored it.
/// The module adds a riding notice's text only to the requests it forwards, never to this
/// file, so the text is the tool's own output. Message ids are the module's ids for Claude
/// Code's messages, which its journal reader derives from this file alone.
pub fn notices_stored_output(
    root: &Path,
    name: &str,
    arguments: &Value,
) -> Result<(String, u32, String, String), HarnessError> {
    use thalamus_harness_module::claude_code::journal::Journal;
    let folder = session_folder(root, name)?;
    let file = session_file(&folder)?.ok_or_else(|| {
        error(format!(
            "Claude Code wrote no session file in {}",
            folder.display()
        ))
    })?;
    let mut journal = Journal::new(file);
    journal.refresh().map_err(error)?;
    let entries = journal.entries(true).map_err(error)?;
    let mids: Vec<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    let bodies = journal.bodies(&mids).map_err(error)?;
    let blocks = |mid: &str| -> Vec<Value> {
        bodies
            .get(mid)
            .and_then(|body| body["content"].as_array().cloned())
            .unwrap_or_default()
    };
    let tool_use = mids
        .iter()
        .flat_map(|mid| blocks(mid))
        .find(|block| block["type"] == "tool_use" && block["input"] == *arguments)
        .and_then(|block| block["id"].as_str().map(str::to_owned))
        .ok_or_else(|| error("no stored tool call was made with those arguments"))?;
    let answer = match journal.tool_use_holders(&tool_use).as_slice() {
        [answer] => answer.clone(),
        holders => {
            return Err(error(format!(
                "call {tool_use} is held by {} answers, not one",
                holders.len()
            )))
        }
    };
    let stored = journal
        .result_block(&answer, &tool_use)
        .map_err(error)?
        .ok_or_else(|| error(format!("Claude Code stored no result for call {tool_use}")))?;
    let text = match &stored["content"] {
        Value::String(text) => text.clone(),
        blocks => blocks
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect(),
    };
    for mid in &mids {
        if let Some(part) = blocks(mid).iter().position(|block| {
            block["type"] == "tool_result" && block["tool_use_id"] == tool_use.as_str()
        }) {
            return Ok((
                (*mid).to_owned(),
                u32::try_from(part).map_err(error)?,
                format!("{answer}/{tool_use}"),
                text,
            ));
        }
    }
    Err(error(format!(
        "no message of the session holds the result of call {tool_use}"
    )))
}
