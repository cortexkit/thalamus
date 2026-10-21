//! Keeps the host's private session folder out of the system text a model sees.
//!
//! A module-launched OpenCode 1 session is served from the host's private session folder,
//! so OpenCode's own system text names that folder: its environment block reads
//! `Working directory: <folder>` and `Workspace root folder: <folder>`
//! (`SystemPrompt.environment`, packages/opencode/src/session/system.ts:74-84). The
//! session's tools all bind to the plan's root instead, and a model must be given one
//! working directory, not two. So before the runner freezes the host text, every
//! occurrence of the folder's path becomes the plan's root, a path below the folder
//! becomes the same path below the root, and the environment block's git line reports
//! whether the root, not the folder, is a git repository.

use std::path::{Path, PathBuf};
use std::process::Command;

/// The environment block's git line (system.ts:81), without its leading indentation.
const GIT_LINE: &str = "Is directory a git repo: ";

/// The host's session folder, in every spelling OpenCode may print, and the plan's root
/// that replaces it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionPaths {
    /// The folder as the module created it and as the filesystem resolves it (on macOS a
    /// temporary folder under `/var` resolves to `/private/var`), longest first.
    folder: Vec<String>,
    root: String,
    root_is_git: bool,
}

impl SessionPaths {
    /// The paths for `folder` and `root`, with the root's git status found as OpenCode
    /// finds a repository.
    pub fn new(folder: &Path, root: &Path) -> Self {
        Self::with_git_status(folder, root, is_git_repository(root))
    }

    /// The paths for `folder` and `root` with a known git status for the root.
    pub fn with_git_status(folder: &Path, root: &Path, root_is_git: bool) -> Self {
        let mut spellings = vec![folder.to_string_lossy().into_owned()];
        if let Ok(canonical) = std::fs::canonicalize(folder) {
            spellings.push(canonical.to_string_lossy().into_owned());
        }
        spellings.retain(|spelling| !spelling.is_empty());
        spellings.sort_by_key(|spelling| std::cmp::Reverse(spelling.len()));
        spellings.dedup();
        Self {
            folder: spellings,
            root: root.to_string_lossy().into_owned(),
            root_is_git,
        }
    }

    /// `text` with every occurrence of the folder, in any of its spellings, replaced by the
    /// root, and the environment block's git line, when present, reporting the root.
    pub fn rewrite(&self, text: &str) -> String {
        let mut text = text.to_owned();
        for spelling in &self.folder {
            text = replace_path(&text, spelling, &self.root);
        }
        let answer = if self.root_is_git { "yes" } else { "no" };
        let lines: Vec<String> = text
            .split('\n')
            .map(|line| {
                let body = line.trim_start();
                let indent = &line[..line.len() - body.len()];
                match body.strip_prefix(GIT_LINE) {
                    Some("yes" | "no") => format!("{indent}{GIT_LINE}{answer}"),
                    _ => line.to_owned(),
                }
            })
            .collect();
        lines.join("\n")
    }
}

/// Whether `c` can continue a path component, so a match ending or starting next to it
/// is part of a longer, different path.
fn path_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '.' | '_' | '-' | '~' | '+' | '@')
}

/// `text` with each occurrence of `path` replaced by `root`, where the occurrence is a
/// whole path or the start of one: what follows it must end the path or begin a deeper
/// component, and what precedes it must not continue an earlier component.
fn replace_path(text: &str, path: &str, root: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(path) {
        let before = rest[..at].chars().next_back();
        let after = rest[at + path.len()..].chars().next();
        out.push_str(&rest[..at]);
        let whole =
            !before.is_some_and(|c| path_char(c) || c == '/') && !after.is_some_and(path_char);
        out.push_str(if whole { root } else { path });
        rest = &rest[at + path.len()..];
    }
    out.push_str(rest);
    out
}

/// Whether OpenCode 1.18.35 would find a git repository at `root`: the nearest `.git` at
/// or above it, accepted when `git rev-parse --git-dir` and `--git-common-dir` succeed in
/// the directory holding it (`Git.repo.discover`, packages/core/src/git.ts:184-203).
fn is_git_repository(root: &Path) -> bool {
    let Some(holder) = root
        .ancestors()
        .find(|dir| dir.join(".git").exists())
        .map(PathBuf::from)
    else {
        return false;
    };
    ["--git-dir", "--git-common-dir"].iter().all(|query| {
        Command::new("git")
            .args(["rev-parse", query])
            .current_dir(&holder)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .output()
            .is_ok_and(|output| output.status.success())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_session_folder_becomes_the_plan_root_in_both_spellings_and_the_git_line_follows_the_root(
    ) {
        let scratch = std::env::temp_dir().join(format!("host-text-{}", std::process::id()));
        let folder = scratch.join("launch-a/work");
        std::fs::create_dir_all(&folder).unwrap();
        let canonical = std::fs::canonicalize(&folder).unwrap();
        let root = Path::new("/projects/repo");
        let paths = SessionPaths::with_git_status(&folder, root, false);
        // A link to the folder stands in for macOS's `/var` and `/private/var`: the created
        // spelling and the resolved one differ.
        let link = scratch.join("linked");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(scratch.join("launch-a"), &link).unwrap();
        let linked_folder = link.join("work");
        let linked = SessionPaths::with_git_status(&linked_folder, root, true);
        let text = format!(
            "Here is some useful information about the environment you are running in:\n<env>\n  Working directory: {created}\n  Workspace root folder: {resolved}\n  Is directory a git repo: yes\n  Platform: linux\n</env>\nSee {created}/src/lib.rs and {created}-old and {created}x.\nA quoted Is directory a git repo: yes, maybe",
            created = linked_folder.display(),
            resolved = canonical.display(),
        );
        let rewritten = linked.rewrite(&text);
        assert!(rewritten.contains("  Working directory: /projects/repo\n"));
        assert!(rewritten.contains("  Workspace root folder: /projects/repo\n"));
        assert!(rewritten.contains("See /projects/repo/src/lib.rs and "));
        assert!(rewritten.contains("  Is directory a git repo: yes\n"));
        // A longer name that only starts with the folder's path is another directory.
        assert!(rewritten.contains(&format!("{}-old", linked_folder.display())));
        assert!(rewritten.contains(&format!("{}x.", linked_folder.display())));
        // Only the exact git line changes.
        assert!(rewritten.ends_with("A quoted Is directory a git repo: yes, maybe"));
        assert!(!rewritten.contains(&canonical.display().to_string()));

        let rewritten = paths.rewrite(&text.replace(
            &linked_folder.display().to_string(),
            &canonical.display().to_string(),
        ));
        assert!(rewritten.contains("  Working directory: /projects/repo\n"));
        assert!(rewritten.contains("  Workspace root folder: /projects/repo\n"));
        assert!(rewritten.contains("See /projects/repo/src/lib.rs and "));
        assert!(rewritten.contains("  Is directory a git repo: no\n"));
        // Only the longer names that merely start with the folder's path keep it.
        assert_eq!(
            rewritten.matches(&canonical.display().to_string()).count(),
            2,
            "{rewritten}"
        );
        // Text without the folder or the git line is left byte for byte.
        let plain = "No paths here.\n  Platform: linux";
        assert_eq!(paths.rewrite(plain), plain);
        std::fs::remove_dir_all(&scratch).unwrap();
    }

    #[test]
    fn a_root_is_a_git_repository_when_git_finds_one_at_or_above_it() {
        let scratch = std::env::temp_dir().join(format!("host-text-git-{}", std::process::id()));
        let repo = scratch.join("repo");
        let below = repo.join("nested");
        std::fs::create_dir_all(&below).unwrap();
        let plain = scratch.join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        assert!(
            !is_git_repository(&plain)
                || plain.ancestors().skip(1).any(|d| d.join(".git").exists())
        );
        let init = Command::new("git")
            .args(["init", "-q"])
            .current_dir(&repo)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .status()
            .expect("git must be installed");
        assert!(init.success());
        assert!(is_git_repository(&repo));
        assert!(is_git_repository(&below));
        std::fs::remove_dir_all(&scratch).unwrap();
    }
}
