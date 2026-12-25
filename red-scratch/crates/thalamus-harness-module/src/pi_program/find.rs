//! From the `pi` that a person starts to the package behind it and the Node that runs it.
//!
//! A script found on the way is read, never run: it can do anything before it starts Pi, and
//! it hands Pi the person's own environment. Pi is always started as `node <entry>`, with an
//! environment made for it.

use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
};

use serde::Deserialize;

use crate::{
    harness_discovery::{SearchPaths, SearchPlatform, Unusable},
    harness_install::FailureCause,
    harness_versions::{in_range, pi_refusal, safe_version_component},
};

pub(crate) const PACKAGE: &str = "@earendil-works/pi-coding-agent";
/// How a person gets the form of Pi that runs here.
const INSTALL: &str = "npm install -g @earendil-works/pi-coding-agent";
/// More than any launcher script has.
const SCRIPT_BYTES: u64 = 64 * 1024;

/// Pi's npm package, wherever it was installed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Package {
    /// Its folder, with no link in the path.
    pub folder: PathBuf,
    /// The program that Node runs, inside `folder`.
    pub entry: PathBuf,
    pub version: String,
    /// The versions of Node it runs on, as npm's range.
    engine: Option<String>,
    /// Pi's own installer put it there, with a Node of its own when there was none.
    by_installer: bool,
}

#[derive(Deserialize)]
struct Manifest {
    name: String,
    version: String,
    #[serde(default)]
    bin: Bin,
    #[serde(default)]
    engines: Engines,
}

#[derive(Default, Deserialize)]
struct Bin {
    pi: Option<String>,
}

#[derive(Default, Deserialize)]
struct Engines {
    node: Option<String>,
}

fn unusable(reason: impl Into<String>) -> Unusable {
    Unusable::new(FailureCause::DoesntStart, reason)
}

/// The package that `pi`, a file in one of the searched folders, starts. Reads files only.
pub(crate) fn package(pi: &Path) -> Result<Package, Unusable> {
    let file = pi
        .canonicalize()
        .map_err(|error| unusable(format!("{}: {error}", pi.display())))?;
    if let Some(found) = around(&file)? {
        return Ok(found);
    }
    let start = beginning(&file).map_err(|error| unusable(format!("{}: {error}", pi.display())))?;
    if start.contains(&0) {
        // Bun's launcher on Windows is a program too, with the script it starts beside it.
        if file.with_extension("bunx").is_file() {
            if let Some(found) = file
                .parent()
                .and_then(Path::parent)
                .map(|bun| bun.join("install/global/node_modules").join(PACKAGE))
            {
                return read(&found, false);
            }
        }
        return Err(unusable(format!(
            "{} is Pi as one finished program. CortexKit needs Pi's npm package: {INSTALL}",
            pi.display()
        )));
    }
    if let Some(found) = by_installer(&file)? {
        return Ok(found);
    }
    for script in scripts_named_in(&String::from_utf8_lossy(&start)) {
        let script = file.parent().unwrap_or(Path::new("/")).join(script);
        if let Ok(script) = script.canonicalize() {
            if let Some(found) = around(&script)? {
                return Ok(found);
            }
        }
    }
    Err(unusable(format!(
        "{} leads to no Pi package. CortexKit needs Pi's npm package: {INSTALL}",
        pi.display()
    )))
}

fn beginning(file: &Path) -> std::io::Result<Vec<u8>> {
    let mut start = Vec::new();
    fs::File::open(file)?
        .take(SCRIPT_BYTES)
        .read_to_end(&mut start)?;
    Ok(start)
}

/// The package whose file `script` is.
fn around(script: &Path) -> Result<Option<Package>, Unusable> {
    if script.extension().is_none_or(|kind| kind != "js") {
        return Ok(None);
    }
    script
        .ancestors()
        .skip(1)
        .find(|folder| folder.ends_with(PACKAGE) || folder.join("package.json").is_file())
        .filter(|folder| named_pi(folder))
        .map(|folder| read(folder, installer_root(folder)))
        .transpose()
}

fn named_pi(folder: &Path) -> bool {
    fs::read(folder.join("package.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Manifest>(&bytes).ok())
        .is_some_and(|manifest| manifest.name == PACKAGE)
}

/// Whether Pi's installer owns the release that `folder` belongs to:
/// `install/releases/<version>/node_modules/<the package>`.
fn installer_root(folder: &Path) -> bool {
    folder
        .ancestors()
        .nth(4)
        .is_some_and(|releases| releases.ends_with("install/releases"))
}

/// The release that Pi's own installer started last. Its launcher, `<agent>/bin/pi` (on
/// Windows `pi.cmd`), reads the version from the folder beside it at each start.
fn by_installer(launcher: &Path) -> Result<Option<Package>, Unusable> {
    let Some(install) = launcher
        .parent()
        .filter(|bin| bin.ends_with("bin"))
        .and_then(Path::parent)
        .map(|agent| agent.join("install"))
    else {
        return Ok(None);
    };
    let current = install.join("current-version");
    let Ok(version) = fs::read_to_string(&current) else {
        return Ok(None);
    };
    let version = version.lines().next().unwrap_or_default().trim();
    if !safe_version_component(version) {
        return Err(unusable(format!(
            "{} names no version of Pi",
            current.display()
        )));
    }
    let folder = install
        .join("releases")
        .join(version)
        .join("node_modules")
        .join(PACKAGE);
    read(&folder, true).map(Some)
}

/// The scripts of Pi's package that a package manager's launcher names, relative to the
/// launcher's folder or absolute. npm writes `"%dp0%\node_modules\…"` for Windows and
/// `"$basedir/node_modules/…"` for a shell, and the other package managers follow it.
fn scripts_named_in(launcher: &str) -> Vec<PathBuf> {
    let inside = format!("{PACKAGE}/dist/");
    launcher
        .replace('\\', "/")
        .split('"')
        .filter(|text| text.contains(&inside) && text.ends_with(".js"))
        .map(|text| {
            let relative = ["%dp0%/", "%~dp0/", "%~dp0", "$basedir/"]
                .iter()
                .find_map(|base| text.strip_prefix(base));
            PathBuf::from(relative.unwrap_or(text))
        })
        .collect()
}

fn read(folder: &Path, by_installer: bool) -> Result<Package, Unusable> {
    let at = |path: &Path, why: &dyn std::fmt::Display| {
        unusable(format!(
            "the Pi package {} is incomplete: {why}",
            path.display()
        ))
    };
    let folder = folder.canonicalize().map_err(|error| at(folder, &error))?;
    let manifest = folder.join("package.json");
    let bytes =
        fs::read(&manifest).map_err(|error| at(&folder, &format!("package.json: {error}")))?;
    let manifest: Manifest = serde_json::from_slice(&bytes)
        .map_err(|error| at(&folder, &format!("package.json: {error}")))?;
    if manifest.name != PACKAGE {
        return Err(at(&folder, &"it is another package"));
    }
    let bin = manifest.bin.pi.as_deref().unwrap_or("dist/bundle/cli.js");
    let entry = folder
        .join(bin)
        .canonicalize()
        .map_err(|error| at(&folder, &format!("{bin}: {error}")))?;
    if !entry.starts_with(&folder) || !entry.is_file() {
        return Err(at(&folder, &format!("{bin} is not a file of the package")));
    }
    Ok(Package {
        entry,
        version: manifest.version,
        engine: manifest.engines.node,
        by_installer,
        folder,
    })
}

impl Package {
    /// Why this version of Pi doesn't run.
    pub fn refusal(&self) -> Option<Unusable> {
        pi_refusal(&self.version).map(unusable)
    }

    /// The Nodes that may run this Pi, the one that belongs to it first. `pi` is where the
    /// person's command stands. None is looked at yet.
    pub fn nodes(&self, pi: &Path, paths: &SearchPaths<'_>) -> Vec<PathBuf> {
        let windows = paths.platform == SearchPlatform::Windows;
        let name = if windows { "node.exe" } else { "node" };
        let installers = if windows {
            paths
                .local_app_data
                .map(|data| data.join("pi-node/current"))
        } else {
            paths
                .data_home
                .map(Path::to_owned)
                .or_else(|| Some(paths.home?.join(".local/share")))
                .map(|data| data.join("pi-node/current/bin"))
        };
        // npm's global packages lie in `<prefix>/lib/node_modules`, on Windows in
        // `<prefix>\node_modules`, and the Node of that prefix in its `bin`.
        let prefix = self
            .folder
            .ancestors()
            .nth(3)
            .and_then(|modules| match windows {
                true => Some(modules.to_owned()),
                false if modules.ends_with("lib") => Some(modules.parent()?.join("bin")),
                false => None,
            });
        let mut found: Vec<PathBuf> = Vec::new();
        let folders = installers
            .clone()
            .filter(|_| self.by_installer)
            .into_iter()
            .chain(prefix)
            .chain(pi.parent().map(Path::to_owned))
            .chain(paths.pi_and_path_folders())
            .chain(paths.program_files.map(|files| files.join("nodejs")))
            .chain(installers);
        for folder in folders.filter(|folder| folder.is_absolute()) {
            let node = folder.join(name);
            if !found.contains(&node) {
                found.push(node);
            }
        }
        found
    }

    /// Whether this Pi runs on Node `version`. A range that can't be read refuses nothing:
    /// the version probe then shows whether Pi starts.
    pub fn runs_on(&self, version: &str) -> bool {
        self.engine
            .as_deref()
            .and_then(|range| in_range(version, range))
            .unwrap_or(true)
    }

    /// `too_old` is the version of the first Node found, when there was one.
    pub fn without_node(&self, too_old: Option<&str>) -> Unusable {
        let engine = self.engine.as_deref().unwrap_or("*");
        let newer = match engine.strip_prefix(">=") {
            Some(oldest) => format!("Node.js {} or newer", oldest.trim()),
            None => format!("Node.js {engine}"),
        };
        unusable(match too_old {
            Some(version) => format!(
                "Pi {} needs {newer}, and this computer has Node.js {}.",
                self.version,
                version.trim_start_matches('v')
            ),
            None => format!(
                "Pi {} needs {newer}, and no Node.js was found on this computer.",
                self.version
            ),
        })
    }
}

/// The folder to put first in Pi's `PATH`, in which the shebang line of Pi and the commands
/// it runs find this `node`.
///
/// The way to it can lead through a link that an update moves, so the folder behind the link
/// is taken where the program has its usual name there.
pub(crate) fn node_folder(node: &Path) -> Option<PathBuf> {
    let real = node
        .canonicalize()
        .ok()
        .filter(|real| real.file_name() == node.file_name())
        .unwrap_or_else(|| node.to_owned());
    // The path becomes part of a list whose separator it can't contain.
    let folder = real.parent()?.to_owned();
    let separator = if cfg!(windows) { ';' } else { ':' };
    (!folder.to_str()?.contains(separator)).then_some(folder)
}

#[cfg(all(test, unix))]
mod tests;
