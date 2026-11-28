//! The private folder every module-launched OpenCode session is served from.
//!
//! OpenCode 1.18.35 reads configuration, plugin code, agents, commands and skills from every
//! `.opencode` directory between the directory a session is opened in and that directory's
//! project root, and its core configuration layer does so whatever
//! `OPENCODE_DISABLE_PROJECT_CONFIG` says (`fs.up` from `location.directory` to
//! `location.project.directory` in packages/core/src/config.ts:177-185; every
//! `{plugin,plugins}/*.{ts,js}` found there is imported by the always-registered
//! `ConfigExternalPlugin`, packages/core/src/plugin/internal.ts:119 and
//! packages/core/src/config/plugin/external.ts:58-88). A session is therefore never opened in
//! the caller's project. It is opened in this folder, inside the host's durable state
//! directory, and the folder is made its own project root so the walk cannot leave it.
//!
//! OpenCode takes the project root of a directory from `Git.repo.discover`: the nearest
//! `.git` at or above the directory, accepted when `git rev-parse --git-dir` and
//! `--git-common-dir` succeed there, whose worktree (`--show-toplevel`) becomes the root
//! (packages/core/src/git.ts:184-203, used by `Project.resolve` in
//! packages/core/src/project.ts:110-121 and by `Location` in packages/core/src/location.ts:22-29).
//! Without a repository the root is the filesystem root, so the walk would reach every parent,
//! including the operator's `~/.opencode`. The folder therefore holds its own empty git
//! repository, which git accepts as a repository with this folder as its worktree.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::fs;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::io;
use std::path::{Path, PathBuf};

#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::{private_dir, private_file, HostError};

/// The folder's name inside a host's state directory. It is also the host process's working
/// directory.
pub(super) const SESSION_DIR: &str = "work";

/// The private folder of the host whose state directory is `state_dir`.
pub fn session_directory(state_dir: &Path) -> PathBuf {
    state_dir.join(SESSION_DIR)
}

/// The files of the empty repository, relative to its `.git`: git accepts a directory as a
/// repository when it has `HEAD`, `objects` and `refs`; the configuration makes the folder
/// above `.git` its worktree.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const HEAD: &str = "ref: refs/heads/main\n";
#[cfg(any(target_os = "linux", target_os = "macos"))]
const CONFIG: &str = "[core]\n\trepositoryformatversion = 0\n\tbare = false\n";

/// Creates the private folder of `state_dir` as its own project root, or checks the one an
/// earlier launch of the same host created, so a resumed session reopens the same folder.
/// Nothing is ever written outside the folder.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn prepare(state_dir: &Path) -> Result<PathBuf, HostError> {
    let folder = session_directory(state_dir);
    private_dir(&folder)?;
    let git = folder.join(".git");
    match fs::symlink_metadata(&git) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
        Ok(_) => {
            return Err(HostError::InvalidRecord(
                "session folder's .git is not a real directory".into(),
            ))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => private_dir(&git)?,
        Err(e) => return Err(e.into()),
    }
    for name in ["objects", "refs", "refs/heads", "refs/tags"] {
        private_dir(&git.join(name))?;
    }
    for (name, contents) in [("HEAD", HEAD), ("config", CONFIG)] {
        let path = git.join(name);
        if fs::read(&path).is_ok_and(|bytes| bytes == contents.as_bytes()) {
            continue;
        }
        let _ = fs::remove_file(&path);
        let mut file = private_file(&path)?;
        // No fsync: a launch rewrites a missing or partial file, so durability adds
        // nothing but startup latency.
        io::Write::write_all(&mut file, contents.as_bytes())?;
    }
    Ok(folder)
}
