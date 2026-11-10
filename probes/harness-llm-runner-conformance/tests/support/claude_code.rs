//! What the conformance adapter reads from a Claude Code session's own files, as Claude
//! Code itself would: the module runs one headless `claude` per session in a private
//! folder under its data root (`claude-code/sessions/<session id>`), named by the
//! session's id in the runner's session record.
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::user_commands::FrozenUserCommand;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

/// The private folder the module runs kit session `name`'s Claude Code in.
fn session_folder(root: &Path, name: &str) -> Result<PathBuf, HarnessError> {
    let record = super::native::session(root, name)?;
    let id = record["host"]["native_id"]
        .as_str()
        .ok_or_else(|| error("the session has no Claude Code session yet"))?;
    let folder = root
        .join("data/cortexkit/thalamus-harness/claude-code/sessions")
        .join(id);
    if !folder.is_dir() {
        return Err(error(format!(
            "the session's Claude Code folder {} doesn't exist",
            folder.display()
        )));
    }
    Ok(folder)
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

/// Claude Code's session file for kit session `name`: `<config>/projects/<project slug>/
/// <session id>.jsonl` in its private folder.
fn session_file(root: &Path, name: &str) -> Result<PathBuf, HarnessError> {
    let folder = session_folder(root, name)?;
    let id = folder
        .file_name()
        .map(|id| format!("{}.jsonl", id.to_string_lossy()))
        .ok_or_else(|| error("the session folder has no name"))?;
    let projects = folder.join("config/projects");
    for project in
        std::fs::read_dir(&projects).map_err(|e| error(format!("{}: {e}", projects.display())))?
    {
        let file = project.map_err(error)?.path().join(&id);
        if file.is_file() {
            return Ok(file);
        }
    }
    Err(error(format!(
        "Claude Code wrote no session file {id} under {}",
        projects.display()
    )))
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
    let mut journal = Journal::new(session_file(root, name)?);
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
