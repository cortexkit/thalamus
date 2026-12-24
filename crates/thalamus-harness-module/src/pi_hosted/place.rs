//! Whether two paths name the same file or folder, however each is spelled.
//!
//! The module starts a Pi with canonical paths, on Windows `\\?\C:\work`. Pi reports its
//! folder in the spelling of its session file's header, or in the system's: `C:\work`, or
//! `C:\WORK~1`. On every system, a path through a link is one more spelling.

use std::path::{Path, PathBuf};

/// Whether `reported` names what the module knows as `ours`. The disk is asked only when the
/// spellings differ.
pub(crate) fn same(ours: &Path, reported: &Path) -> bool {
    ours == reported || real(reported).is_some_and(|reported| real(ours) == Some(reported))
}

/// The canonical spelling of an absolute path. A session file that Pi hasn't written yet is
/// named by its folder's.
pub(crate) fn real(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let folder = || Some(path.parent()?.canonicalize().ok()?.join(path.file_name()?));
    path.canonicalize().ok().or_else(folder)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_session_file_that_does_not_exist_yet_is_compared_by_its_folder() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        for folder in ["one", "two"] {
            std::fs::create_dir(root.join(folder)).unwrap();
        }
        let ours = root.join("one/session.jsonl");
        assert!(same(&ours, &root.join("two/../one/session.jsonl")));
        assert!(!same(&ours, &root.join("one/other.jsonl")));
        assert!(!same(&ours, &root.join("two/session.jsonl")));
        assert!(!same(&ours, &root.join("gone/session.jsonl")));
        assert!(!same(&ours, Path::new("session.jsonl")));
        assert!(!same(&ours, Path::new("")));
    }

    /// The spellings Pi reports on Windows for a folder the module canonicalized.
    #[cfg(windows)]
    #[test]
    fn a_windows_path_is_the_same_with_and_without_the_canonical_prefix() {
        let root = tempfile::tempdir().unwrap();
        let ours = root.path().canonicalize().unwrap();
        let ordinary = ours.to_str().unwrap().strip_prefix(r"\\?\").unwrap();
        assert!(same(&ours, Path::new(ordinary)));
        assert!(same(&ours, Path::new(&ordinary.to_uppercase())));
        assert!(same(&ours, Path::new(&ordinary.replace('\\', "/"))));
        let file = format!(r"{ordinary}\session.jsonl");
        assert!(same(&ours.join("session.jsonl"), Path::new(&file)));
        assert!(!same(&ours, Path::new(&file)));
    }
}
