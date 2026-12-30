//! Record build provenance and embed the runtime plugin trees.
//!
//! HEAD is resolved by reading `.git` directly, so no `git` binary is needed for the
//! revision. Whether the tree is clean needs git's index and ignore rules, so that one
//! question goes to `git status`; when no git answers, the state is recorded as
//! unknown rather than guessed clean, since a commit claimed for a dirty tree would
//! not describe the bytes that were built.
use cortexkit_windows_program_info::{embed, module_name, Program};
use std::{
    collections::BTreeSet,
    fs, io,
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};

const HOST_TREES: [(&str, &str); 3] = [
    ("OPENCODE2", "opencode2-plugin/thalamus"),
    ("PI", "pi-extension/thalamus"),
    ("CLAUDE_CODE", "claude-code-plugin/thalamus"),
];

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
    // Windows gives a program's first thread 1 MiB of stack where macOS and Linux give 8. The
    // module's start runs on that thread and needs more than 1 MiB without optimization.
    if std::env::var("CARGO_CFG_TARGET_ENV").is_ok_and(|env| env == "msvc") {
        println!("cargo:rustc-link-arg-bins=/STACK:{}", 8 << 20);
    }
    // What Windows calls the program, in the Task Manager for example.
    embed(&Program {
        file: "ck-thalamus-harness",
        description: module_name("thalamus-harness"),
        version: env!("CARGO_PKG_VERSION"),
    });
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
    embed_trees(root, has_git_dir).expect("embed the runtime plugin trees");
}

fn embed_trees(root: &Path, has_git_dir: bool) -> io::Result<()> {
    let tracked = has_git_dir
        .then(|| {
            // A new file that isn't in Git yet belongs to the tree too. Left out, the plugin
            // would miss an import and nobody would hear of it before an app loads it.
            Command::new("git")
                .args([
                    "ls-files",
                    "--cached",
                    "--others",
                    "--exclude-standard",
                    "-z",
                    "--",
                ])
                .args(HOST_TREES.map(|(_, tree)| tree))
                .current_dir(root)
                .output()
                .ok()
                .filter(|output| output.status.success())
        })
        .flatten();
    let tracked = tracked
        .as_ref()
        .map(|output| std::str::from_utf8(&output.stdout))
        .transpose()
        .map_err(io::Error::other)?;
    if tracked.is_none() {
        println!("cargo:warning=Git runtime tree inventory unavailable; using source directories");
        for (_, tree) in HOST_TREES {
            println!("cargo:rerun-if-changed={}", root.join(tree).display());
        }
    }

    let out = PathBuf::from(std::env::var_os("OUT_DIR").expect("Cargo sets OUT_DIR"));
    let mut generated = fs::File::create(out.join("runtime_trees.rs"))?;
    for (name, tree) in HOST_TREES {
        let paths = match tracked {
            Some(tracked) => {
                let prefix = format!("{tree}/");
                tracked
                    .split('\0')
                    .filter_map(|path| path.strip_prefix(&prefix))
                    .filter(|path| !path.split('/').any(excluded))
                    .map(str::to_owned)
                    .collect()
            }
            None => {
                let mut paths = BTreeSet::new();
                walk_sources(&root.join(tree), "", &mut paths)?;
                paths
            }
        };
        if paths.is_empty() {
            return Err(io::Error::other(format!("empty runtime tree: {tree}")));
        }
        writeln!(generated, "const {name}: &[EmbeddedFile] = &[")?;
        for path in paths {
            // Check every component before include_bytes! reads it. In a dirty checkout,
            // a tracked directory or file could have been replaced with a link.
            let source = source_file(root, tree, &path)?;
            // Watch the embedded files, not their folder: an edit to a plugin's tests or
            // its node_modules must not rebuild this crate. A file added to the tree
            // changes Git's index, which is watched already.
            if tracked.is_some() {
                println!("cargo:rerun-if-changed={}", source.display());
            }
            let source = source
                .to_str()
                .ok_or_else(|| io::Error::other("non-UTF-8 source path"))?;
            writeln!(
                generated,
                "    EmbeddedFile {{ path: {path:?}, bytes: include_bytes!({source:?}) }},"
            )?;
        }
        writeln!(generated, "];")?;
    }
    Ok(())
}

fn excluded(name: &str) -> bool {
    matches!(name, "test" | "tests" | "node_modules")
}

fn walk_sources(dir: &Path, prefix: &str, paths: &mut BTreeSet<String>) -> io::Result<()> {
    if !fs::symlink_metadata(dir)?.is_dir() {
        return Err(io::Error::other(format!(
            "not a source directory: {}",
            dir.display()
        )));
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| io::Error::other("non-UTF-8 runtime tree entry"))?;
        if excluded(&name) {
            continue;
        }
        let relative = format!("{prefix}{name}");
        if entry.file_type()?.is_dir() {
            walk_sources(&entry.path(), &format!("{relative}/"), paths)?;
        } else {
            paths.insert(relative);
        }
    }
    Ok(())
}

fn source_file(root: &Path, tree: &str, relative: &str) -> io::Result<PathBuf> {
    let mut path = root.to_owned();
    let mut parts = tree.split('/').chain(relative.split('/')).peekable();
    while let Some(part) = parts.next() {
        if matches!(part, "" | "." | "..") || part.contains(['\\', ':']) {
            return Err(io::Error::other(format!(
                "invalid runtime tree path: {tree}/{relative}"
            )));
        }
        path.push(part);
        let metadata = fs::symlink_metadata(&path)?;
        let expected = if parts.peek().is_some() {
            metadata.is_dir()
        } else {
            metadata.is_file()
        };
        if !expected {
            return Err(io::Error::other(format!(
                "not a regular runtime tree path: {}",
                path.display()
            )));
        }
    }
    Ok(path)
}

fn git_tree_state(root: &Path) -> Option<bool> {
    // A plain `git status` rewrites the index of a fresh checkout. This script watches the index,
    // so Cargo would take it for changed and compile the whole crate again at its next command.
    let output = Command::new("git")
        .args([
            "--no-optional-locks",
            "status",
            "--porcelain",
            "--untracked-files=no",
        ])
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
