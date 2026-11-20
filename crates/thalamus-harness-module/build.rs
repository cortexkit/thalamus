//! Record the source revision and tracked-tree state used to build the binary.
//!
//! HEAD is resolved by reading `.git` directly, so no `git` binary is needed for the
//! revision. Whether the tree is clean needs git's index and ignore rules, so that one
//! question goes to `git status`; when no git answers, the state is recorded as
//! unknown rather than guessed clean, since a commit claimed for a dirty tree would
//! not describe the bytes that were built.
use std::path::{Path, PathBuf};

#[derive(Debug)]
struct HeadResolution {
    revision: String,
    ref_path: Option<PathBuf>,
}

fn main() {
    let manifest_dir =
        PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("Cargo sets CARGO_MANIFEST_DIR"));
    // Resolve links first, so the revision and tree state describe the checkout the
    // sources live in. The conformance kit builds this crate through a mirror whose
    // entries link to the real checkout but which holds no `.git` of its own.
    let manifest_dir = manifest_dir.canonicalize().unwrap_or(manifest_dir);
    let root = manifest_dir
        .ancestors()
        .find(|path| path.join("Cargo.lock").is_file())
        .unwrap_or(&manifest_dir);
    let dot_git = root.join(".git");
    println!("cargo:rerun-if-changed=build.rs");
    // Editing a tracked file does not rerun a build script by itself, so every path
    // that can turn a clean tree dirty is declared: the whole crates directory (an
    // edit in a sibling crate changes the workspace tree state) and the workspace manifests.
    for input in ["crates", "Cargo.toml", "Cargo.lock"] {
        println!("cargo:rerun-if-changed={}", root.join(input).display());
    }
    let has_git_dir = dot_git.exists();
    let git_dir = resolve_git_dir(&dot_git);
    let head = git_dir.as_deref().and_then(resolve_head);
    if let Some(dir) = git_dir.as_deref() {
        println!("cargo:rerun-if-changed={}", dir.join("HEAD").display());
        println!("cargo:rerun-if-changed={}", dir.join("index").display());
        if let Some(common) = common_git_dir(dir) {
            let packed_refs = common.join("packed-refs");
            // Cargo treats a missing watched file as always dirty. Do not watch the
            // common directory instead: Cargo would recursively scan Git's objects,
            // logs and other worktrees. If pack-refs later removes the active loose
            // ref, its existing watch below reruns us and resolves the packed ref.
            // Keeping the loose ref (or a detached HEAD) leaves provenance unchanged.
            if packed_refs.exists() {
                println!("cargo:rerun-if-changed={}", packed_refs.display());
            }
        }
    }
    if let Some(reference) = head.as_ref().and_then(|h| h.ref_path.as_ref()) {
        println!("cargo:rerun-if-changed={}", reference.display());
    }
    let (revision, state) = if !has_git_dir {
        (String::new(), "no_git_dir")
    } else {
        match head {
            None => (String::new(), "unknown"),
            Some(head) => match git_tree_state(root) {
                Some(true) => (head.revision, "clean"),
                Some(false) => (head.revision, "dirty"),
                None => (String::new(), "unknown"),
            },
        }
    };
    println!("cargo:rustc-env=CK_THALAMUS_HARNESS_BUILD_GIT_SHA={revision}");
    println!("cargo:rustc-env=CK_THALAMUS_HARNESS_BUILD_TREE_STATE={state}");
}

fn git_tree_state(root: &Path) -> Option<bool> {
    let output = std::process::Command::new("git")
        .args(["status", "--porcelain", "--untracked-files=no"])
        .current_dir(root)
        .output()
        .ok()?;
    output.status.success().then_some(output.stdout.is_empty())
}

fn resolve_git_dir(dot_git: &Path) -> Option<PathBuf> {
    if dot_git.is_dir() {
        return Some(dot_git.to_path_buf());
    }
    let marker = std::fs::read_to_string(dot_git).ok()?;
    let target = PathBuf::from(marker.trim().strip_prefix("gitdir:")?.trim());
    Some(if target.is_absolute() {
        target
    } else {
        dot_git.parent()?.join(target)
    })
}

fn common_git_dir(git_dir: &Path) -> Option<PathBuf> {
    let value = std::fs::read_to_string(git_dir.join("commondir")).ok()?;
    let path = PathBuf::from(value.trim());
    Some(if path.is_absolute() {
        path
    } else {
        git_dir.join(path)
    })
}

fn resolve_head(git_dir: &Path) -> Option<HeadResolution> {
    let head_path = git_dir.join("HEAD");
    let value = std::fs::read_to_string(&head_path).ok()?;
    let value = value.trim();
    if !value.starts_with("ref: ") {
        return Some(HeadResolution {
            revision: canonical_sha(value)?,
            ref_path: None,
        });
    }
    let reference = value.strip_prefix("ref: ")?;
    let common = common_git_dir(git_dir).unwrap_or_else(|| git_dir.to_path_buf());
    for path in [git_dir.join(reference), common.join(reference)] {
        if let Some(revision) = read_sha(&path) {
            return Some(HeadResolution {
                revision,
                ref_path: Some(path),
            });
        }
    }
    for path in [git_dir.join("packed-refs"), common.join("packed-refs")] {
        if let Ok(contents) = std::fs::read_to_string(&path) {
            for line in contents.lines() {
                let mut fields = line.split_whitespace();
                if fields.next().is_some() && fields.next() == Some(reference) {
                    let revision = canonical_sha(line.split_whitespace().next()?)?;
                    return Some(HeadResolution {
                        revision,
                        ref_path: Some(path),
                    });
                }
            }
        }
    }
    None
}

fn read_sha(path: &Path) -> Option<String> {
    canonical_sha(std::fs::read_to_string(path).ok()?.trim())
}
fn canonical_sha(value: &str) -> Option<String> {
    (value.len() == 40
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()))
    .then(|| value.to_string())
}
