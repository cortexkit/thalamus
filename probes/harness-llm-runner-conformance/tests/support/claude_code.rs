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

/// The tool result a notice rode, read from Claude Code's own session file: not read yet.
pub fn notices_stored_output(
    _root: &Path,
    _name: &str,
    _arguments: &Value,
) -> Result<(String, u32, String, String), HarnessError> {
    Err(error(
        "reading a notice's carrying result from Claude Code's session file is not implemented",
    ))
}
