use std::path::{Path, PathBuf};

/// Claude Code's config folder inside a session's private folder.
pub fn config_dir(folder: &Path) -> PathBuf {
    folder.join("config")
}

/// The private folder of the session whose Claude Code session file is `file`, when `file`
/// has the layout the host writes: `<folder>/config/projects/<project>/<id>.jsonl`.
pub fn session_folder(file: &Path) -> Option<PathBuf> {
    let projects = file.parent()?.parent()?;
    let config = projects.parent()?;
    let laid_out = file.extension()? == "jsonl"
        && projects.file_name()? == "projects"
        && config_dir(config.parent()?) == config;
    laid_out.then(|| config.parent().map(Path::to_path_buf))?
}
