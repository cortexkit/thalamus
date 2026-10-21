//! Keeps OpenCode 1.x from running a network `npm install` before a private host can serve.
//!
//! On every start OpenCode 1.x calls `Npm.install(dir, {add: [@opencode-ai/plugin@<version>]})`
//! for each of its configuration directories, and when any plugin is configured (the bridge
//! always is) plugin loading waits for every one of those installs. `Npm.install` does nothing
//! when `dir/node_modules` exists and every package named in `dir/package.json`, plus the added
//! one, appears in the root entry of `dir/package-lock.json`. Otherwise it runs a registry
//! install, which can outlast the whole startup budget. Each configuration directory inside the
//! launch directory is therefore seeded with exactly that state before the host starts.
//!
//! Measured against the OpenCode 1.18.35 source: `Npm.install` in `packages/core/src/npm.ts`,
//! the per-directory install and `.gitignore` write in `packages/opencode/src/config/config.ts`,
//! and `ConfigPaths.directories` in `packages/opencode/src/config/paths.ts`.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use super::{private_dir, private_file, HostError};

/// The package OpenCode adds to every configuration directory's install.
pub(super) const PLUGIN_PACKAGE: &str = "@opencode-ai/plugin";

/// The `.gitignore` OpenCode writes into a configuration directory that has none. Writing it
/// first means OpenCode itself creates nothing in a seeded directory.
pub(super) const GITIGNORE: &str =
    "node_modules\npackage.json\npackage-lock.json\nbun.lock\n.gitignore";

/// The value `command`'s child will see for `key`: a setting or removal made on the command
/// wins over this process's own environment. The command must not have used `env_clear`,
/// which this lookup cannot observe.
fn child_env(command: &Command, key: &str) -> Option<OsString> {
    match command
        .get_envs()
        .find(|(name, _)| *name == OsStr::new(key))
    {
        Some((_, value)) => value.map(OsStr::to_owned),
        None => std::env::var_os(key),
    }
}

fn non_empty(value: Option<OsString>) -> Option<OsString> {
    value.filter(|value| !value.is_empty())
}

/// OpenCode's flag test: `true` or `1`, ignoring case.
fn truthy(value: Option<OsString>) -> bool {
    value.is_some_and(|value| {
        let value = value.to_string_lossy().to_ascii_lowercase();
        value == "true" || value == "1"
    })
}

/// The directories OpenCode 1.18.35's `ConfigPaths.directories` yields for the child `command`
/// starts, computed from that child's environment and working directory before it exists:
///
/// - the global configuration directory, `$XDG_CONFIG_HOME/opencode`, or
///   `$HOME/.config/opencode` when `XDG_CONFIG_HOME` is unset or empty;
/// - unless `OPENCODE_DISABLE_PROJECT_CONFIG` is `true` or `1` (ignoring case), every existing
///   `.opencode` from the working directory upward. OpenCode stops at the git worktree root,
///   or at `/` outside a repository; walking to `/` here yields a superset;
/// - an existing `.opencode` in the home directory (`OPENCODE_TEST_HOME`, else `HOME`);
/// - `OPENCODE_CONFIG_DIR`, when set.
///
/// A private host launch sets `OPENCODE_DISABLE_PROJECT_CONFIG` and removes every inherited
/// `OPENCODE_*` variable, so for its child this is only the launch's own global configuration
/// directory and, when a tool run has created it, the private home's `.opencode`. No project
/// or operator directory is in the set, whichever project a session is served in.
pub(super) fn config_directories(command: &Command) -> io::Result<Vec<PathBuf>> {
    let home = non_empty(child_env(command, "HOME"))
        .map(PathBuf::from)
        .ok_or_else(|| io::Error::other("the OpenCode child has no HOME"))?;
    let config_home = non_empty(child_env(command, "XDG_CONFIG_HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".config"));
    let mut found = vec![config_home.join("opencode")];
    if !truthy(child_env(command, "OPENCODE_DISABLE_PROJECT_CONFIG")) {
        let start = match command.get_current_dir() {
            Some(directory) => directory.to_path_buf(),
            None => std::env::current_dir()?,
        };
        found.extend(
            start
                .ancestors()
                .map(|ancestor| ancestor.join(".opencode"))
                .filter(|candidate| candidate.exists()),
        );
    }
    let opencode_home = child_env(command, "OPENCODE_TEST_HOME")
        .map(PathBuf::from)
        .unwrap_or(home);
    found.extend(Some(opencode_home.join(".opencode")).filter(|candidate| candidate.exists()));
    found.extend(non_empty(child_env(command, "OPENCODE_CONFIG_DIR")).map(PathBuf::from));
    let mut directories = Vec::new();
    for directory in found {
        if !directories.contains(&directory) {
            directories.push(directory);
        }
    }
    Ok(directories)
}

/// Seeds each configuration directory the child of `command` will use whose path starts with
/// `state_dir` and has no `..` component, so OpenCode's install there returns at once. Directories outside the launch
/// directory are never written: they belong to the operator or to a project.
pub(super) fn seed_owned(
    command: &Command,
    state_dir: &Path,
    version: &str,
) -> Result<(), HostError> {
    for directory in config_directories(command)? {
        // A `..` component could lead out of the launch directory while still matching its
        // prefix, so such a path is never treated as owned.
        let plain = directory
            .components()
            .all(|component| matches!(component, Component::RootDir | Component::Normal(_)));
        if plain && directory.starts_with(state_dir) {
            seed_config_dir(&directory, version)?;
        }
    }
    Ok(())
}

/// Leaves `directory` in the state where `Npm.install` does nothing: an empty `node_modules`,
/// a `package.json` declaring the plugin package at `version`, a `package-lock.json` whose root
/// entry locks it, and OpenCode's own `.gitignore`. Each file is owner-only and replaced
/// atomically, so a relaunch on the same directory rewrites the same state.
pub(super) fn seed_config_dir(directory: &Path, version: &str) -> Result<(), HostError> {
    private_dir(directory)?;
    private_dir(&directory.join("node_modules"))?;
    let mut dependencies = serde_json::Map::new();
    dependencies.insert(PLUGIN_PACKAGE.into(), version.into());
    let manifest = serde_json::json!({ "dependencies": dependencies });
    let lock = serde_json::json!({
        "lockfileVersion": 3,
        "requires": true,
        "packages": { "": { "dependencies": dependencies } },
    });
    for (name, value) in [("package.json", manifest), ("package-lock.json", lock)] {
        let mut contents =
            serde_json::to_vec_pretty(&value).map_err(|e| HostError::Health(e.to_string()))?;
        contents.push(b'\n');
        replace_file(directory, name, &contents)?;
    }
    replace_file(directory, ".gitignore", GITIGNORE.as_bytes())?;
    fs::File::open(directory)?.sync_all()?;
    Ok(())
}

/// Writes `contents` to a fresh owner-only file beside `name`, then renames it over `name`.
/// A temporary file left by an interrupted earlier launch is removed first.
fn replace_file(directory: &Path, name: &str, contents: &[u8]) -> io::Result<()> {
    let temporary = directory.join(format!(".{name}.thalamus-pending"));
    match fs::remove_file(&temporary) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let mut file = private_file(&temporary)?;
    file.write_all(contents)?;
    file.sync_all()?;
    fs::rename(&temporary, directory.join(name))
}
