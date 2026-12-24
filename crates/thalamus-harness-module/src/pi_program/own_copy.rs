//! CortexKit's own copy of the person's Pi, which its Pis run from. An update of theirs
//! replaces files in place, and a running Pi loads parts of itself only when it needs them.
//!
//! The copy holds what a program can load and leaves out the rest of the packages: type
//! declarations, source maps, TypeScript sources and documents. For Pi 1.11.0 that is 53 of
//! 125 MB and 5,800 of 16,300 files. [`fs::copy`] clones each file where the file system
//! can (APFS, Btrfs, XFS), so there a copy takes no space of its own.
//!
//! Their Node isn't copied. Pi is one Node process for its whole life, and no system lets an
//! update change the program of a running one:
//! - Linux refuses to write to a running program (`ETXTBSY`), so every installer puts a new
//!   file in its place, and the process keeps the old one until it ends.
//! - macOS keeps a replaced file the same way. One written over in place would lose its valid
//!   signature and be stopped, which is why Homebrew, Node's installer and the version
//!   managers all write new files too. The libraries Homebrew's Node loads are mapped when
//!   it starts.
//! - Windows refuses to change or delete a running program.
//!
//! What an update can take away is the Node that commands started by Pi find in `PATH`; they
//! then fail with "not found", and the next Pi gets the new one.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs, io,
    path::{Component, Path, PathBuf},
    time::UNIX_EPOCH,
};

use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::find::Package;

const PREFIX: &str = "own-";

/// What a copy of a Pi is made of, and what tells it from every other.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Plan {
    /// The copy's folder name: `own-<version>-<digest>`.
    pub name: String,
    /// The folder that all of it lies in. The copy has the same shape below its own.
    root: PathBuf,
    /// The packages, by their place below `root`. None lies inside another.
    folders: BTreeSet<PathBuf>,
    /// Links below `root` through which a package finds another, and where they lead. Only
    /// pnpm and a source checkout have them.
    links: BTreeMap<PathBuf, PathBuf>,
    /// Pi's script, below `root`.
    pub entry: PathBuf,
}

#[derive(Default, Deserialize)]
struct Needs {
    #[serde(default)]
    dependencies: BTreeMap<String, serde_json::Value>,
    #[serde(default, rename = "optionalDependencies")]
    optional: BTreeMap<String, serde_json::Value>,
    #[serde(default, rename = "peerDependencies")]
    peers: BTreeMap<String, serde_json::Value>,
}

fn at(path: &Path, why: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("{}: {why}", path.display()))
}

impl Plan {
    /// Look up `package` and every package it needs, the way Node finds them.
    ///
    /// The digest in the name covers the `package.json` and the place of each of these
    /// packages (some hundred small files), and the name, size and time of each file of Pi's
    /// own program. A package manager never changes a package without one of them, so no
    /// start has to read thousands of files. Files changed by hand elsewhere in the package
    /// aren't noticed.
    pub fn of(package: &Package) -> io::Result<Self> {
        let mut manifests = BTreeMap::new();
        let mut links = BTreeMap::new();
        let mut waiting = VecDeque::from([package.folder.clone()]);
        while let Some(folder) = waiting.pop_front() {
            if manifests.contains_key(&folder) {
                continue;
            }
            let file = folder.join("package.json");
            let bytes = fs::read(&file).map_err(|error| at(&file, error))?;
            let needs: Needs = serde_json::from_slice(&bytes).map_err(|error| at(&file, error))?;
            manifests.insert(folder.clone(), bytes);
            for name in needs.dependencies.keys() {
                // npm lists an optional package among the needed ones as well.
                let found = resolve(&folder, name);
                if found.is_none() && !needs.optional.contains_key(name) {
                    return Err(at(&folder, format!("it needs {name}, which isn't there")));
                }
                waiting.extend(found.map(|found| found.note(&mut links)));
            }
            for name in needs.optional.keys().chain(needs.peers.keys()) {
                waiting.extend(resolve(&folder, name).map(|found| found.note(&mut links)));
            }
        }
        let root = root_of(manifests.keys().chain(links.keys()));
        let below = |path: &Path| {
            path.strip_prefix(&root)
                .expect("the root holds every package")
                .to_owned()
        };
        let mut digest = Sha256::new();
        let mut line = |kind: &str, path: &Path, content: &[u8]| {
            let path = path.to_string_lossy();
            digest.update(format!("{kind} {} {}\n{path}", path.len(), content.len()));
            digest.update(content);
        };
        for (folder, manifest) in &manifests {
            line("package", &below(folder), manifest);
        }
        let links: BTreeMap<_, _> = links
            .iter()
            .map(|(link, to)| (below(link), below(to)))
            .collect();
        for (link, to) in &links {
            line("link", link, to.to_string_lossy().as_bytes());
        }
        let program = package.entry.parent().expect("a file has a folder");
        for (path, stamp) in stamps(program)? {
            line("file", &path, stamp.as_bytes());
        }
        let entry = below(&package.entry);
        line("entry", &entry, &[]);
        let digest = format!("{:x}", digest.finalize());
        let mut folders: BTreeSet<PathBuf> = BTreeSet::new();
        // In the order of their paths, so that a package comes before those inside it.
        for folder in manifests.keys().map(|folder| below(folder)) {
            if !folder.ancestors().any(|outer| folders.contains(outer)) {
                folders.insert(folder);
            }
        }
        Ok(Self {
            name: format!("{PREFIX}{}-{}", package.version, &digest[..12]),
            root,
            folders,
            links,
            entry,
        })
    }

    /// Write the copy to `to`, an empty folder.
    pub fn write(&self, to: &Path) -> io::Result<()> {
        if cfg!(windows) && !self.links.is_empty() {
            return Err(at(
                &self.root,
                "its packages are linked together, which can't be copied on Windows; install Pi with npm",
            ));
        }
        for folder in &self.folders {
            copy_folder(&self.root.join(folder), &to.join(folder), true)?;
        }
        #[cfg(unix)]
        for (link, target) in &self.links {
            let place = to.join(link);
            let parent = place.parent().expect("a link has a folder");
            fs::create_dir_all(parent)?;
            let up: PathBuf = parent
                .strip_prefix(to)
                .expect("the link is in the copy")
                .components()
                .map(|_| Component::ParentDir)
                .collect();
            std::os::unix::fs::symlink(up.join(target), &place)
                .map_err(|error| at(&place, error))?;
        }
        Ok(())
    }
}

/// Whether `name` is one this module gives its copies.
pub(super) fn is_copy(name: &str) -> bool {
    name.strip_prefix(PREFIX)
        .and_then(|rest| rest.rsplit_once('-'))
        .is_some_and(|(version, digest)| {
            !version.is_empty()
                && digest.len() == 12
                && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
}

struct Resolved {
    /// Where Node finds it, and the folder that leads to.
    place: PathBuf,
    folder: PathBuf,
}

impl Resolved {
    /// Note the link when Node finds the package through one, and answer its folder.
    fn note(self, links: &mut BTreeMap<PathBuf, PathBuf>) -> PathBuf {
        if self.place != self.folder {
            links.insert(self.place, self.folder.clone());
        }
        self.folder
    }
}

/// The package `name` as Node finds it from a file in `folder`, whose path has no links.
fn resolve(folder: &Path, name: &str) -> Option<Resolved> {
    folder
        .ancestors()
        .filter(|dir| dir.file_name().is_none_or(|own| own != "node_modules"))
        .map(|dir| dir.join("node_modules").join(name))
        .find(|place| place.join("package.json").is_file())
        .and_then(|place| {
            Some(Resolved {
                folder: place.canonicalize().ok()?,
                place,
            })
        })
}

/// The folder that holds all of `paths`, and every `node_modules` in which one is found.
fn root_of<'a>(mut paths: impl Iterator<Item = &'a PathBuf>) -> PathBuf {
    let mut root = paths.next().expect("Pi's own package").clone();
    for path in paths {
        while !path.starts_with(&root) {
            root.pop();
        }
    }
    root.ancestors()
        .filter(|dir| dir.file_name().is_some_and(|name| name == "node_modules"))
        .last()
        .and_then(Path::parent)
        .map(Path::to_owned)
        .unwrap_or(root)
}

/// Each file in `folder` and below, with what changes when it is written again.
fn stamps(folder: &Path) -> io::Result<BTreeMap<PathBuf, String>> {
    let mut found = BTreeMap::new();
    let mut waiting = vec![folder.to_owned()];
    while let Some(dir) = waiting.pop() {
        for entry in fs::read_dir(&dir).map_err(|error| at(&dir, error))? {
            let path = entry?.path();
            let metadata = fs::symlink_metadata(&path).map_err(|error| at(&path, error))?;
            if metadata.is_dir() {
                waiting.push(path);
                continue;
            }
            let written = metadata
                .modified()?
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos());
            let name = path.strip_prefix(folder).expect("a file of the folder");
            found.insert(name.to_owned(), format!("{} {written}", metadata.len()));
        }
    }
    Ok(found)
}

/// Whether no program loads the file `name`: type declarations, source maps, TypeScript
/// sources (Node loads none from a package) and texts for people.
fn unused_file(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    [".map", ".ts", ".mts", ".cts", ".tsx", ".md", ".markdown"]
        .iter()
        .any(|end| name.ends_with(end))
}

/// Copy a package without what nothing loads. `package` is whether `from` is the package's
/// own folder, whose documents and examples stay behind.
fn copy_folder(from: &Path, to: &Path, package: bool) -> io::Result<()> {
    fs::create_dir_all(to).map_err(|error| at(to, error))?;
    for entry in fs::read_dir(from).map_err(|error| at(from, error))? {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        let (path, place) = (entry.path(), to.join(&name));
        let kind = entry.file_type()?;
        if kind.is_dir() {
            // `.bin` holds commands for a shell, `.git` a checkout's history.
            let unused = matches!(&*text, ".bin" | ".git")
                || package && matches!(&*text, "docs" | "examples");
            if !unused {
                copy_folder(&path, &place, inside_modules(from, &text))?;
            }
        } else if kind.is_file() {
            if !unused_file(&text) {
                fs::copy(&path, &place).map_err(|error| at(&path, error))?;
            }
        }
        // A link to another package is written from the plan, and no other is needed.
    }
    Ok(())
}

/// Whether the folder `name` in `from` is a package: directly in `node_modules`, or in a
/// scope there.
fn inside_modules(from: &Path, name: &str) -> bool {
    let is_modules = |dir: &Path| dir.file_name().is_some_and(|own| own == "node_modules");
    let is_scope = |name: &str| name.starts_with('@');
    is_modules(from) && !is_scope(name)
        || from.parent().is_some_and(is_modules)
            && from
                .file_name()
                .is_some_and(|scope| is_scope(&scope.to_string_lossy()))
}

#[cfg(all(test, unix))]
mod tests;
