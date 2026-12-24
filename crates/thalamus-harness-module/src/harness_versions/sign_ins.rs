//! The sign-in plugins that are installed with an OpenCode version, as the signed list names
//! them. Their owners can so ship a new version without a new build of this module.

use std::collections::BTreeSet;

use serde::Deserialize;

use super::{document::download_size, safe_version_component, valid_version_token};

/// The list level from which on an entry may name sign-in plugins.
pub(super) const LEVEL: u64 = 2;

/// Every plugin, by the id under which the vault relay knows it. All of them are installed
/// with each OpenCode version, whichever sign-ins the person has.
const PLUGINS: [&str; 4] = [
    "anthropic-auth",
    "openai-auth",
    "antigravity-auth",
    "claustrum-auth",
];

/// One set of the plugins, each with the packages it loads.
#[derive(Debug, Clone, Deserialize)]
pub struct SignIns {
    revision: String,
    plugins: Vec<SignIn>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SignIn {
    pub plugin: String,
    /// The path of the plugin's own package among `packages`.
    pub folder: String,
    pub packages: Vec<Package>,
}

/// npm's own tarball of one package.
#[derive(Debug, Clone, Deserialize)]
pub struct Package {
    /// Where its files go, below the plugin's own folder: `node_modules/<name>`, or the same
    /// inside another package that needs a version of its own.
    pub path: String,
    pub url: String,
    pub sha256: String,
    /// The size of the download.
    #[serde(deserialize_with = "download_size")]
    pub bytes: u64,
}

impl SignIns {
    pub(super) fn read(listed: serde_json::Value, version: &str) -> Result<Self, String> {
        let sign_ins: Self =
            serde_path_to_error::deserialize(listed).map_err(|why| format!("sign_ins: {why}"))?;
        sign_ins
            .check(version)
            .map_err(|why| format!("sign_ins: {why}"))?;
        Ok(sign_ins)
    }

    pub fn plugins(&self) -> &[SignIn] {
        &self.plugins
    }

    /// The folder of `version` with this set.
    pub(super) fn folder(&self, version: &str) -> String {
        format!("{version}+{}", self.revision)
    }

    fn check(&self, version: &str) -> Result<(), String> {
        // The last plus sign in a folder's name separates the two, so that no two pairs share
        // a folder.
        if !valid_version_token(&self.revision)
            || self.revision.contains('+')
            || !safe_version_component(&self.folder(version))
        {
            return Err(format!("unsafe revision {:?}", self.revision));
        }
        let named: BTreeSet<_> = self.plugins.iter().map(|it| it.plugin.as_str()).collect();
        if named != BTreeSet::from(PLUGINS) || self.plugins.len() != PLUGINS.len() {
            return Err(format!("must name each of {} once", PLUGINS.join(", ")));
        }
        self.plugins.iter().try_for_each(|plugin| {
            plugin
                .check()
                .map_err(|why| format!("{}: {why}", plugin.plugin))
        })
    }
}

impl SignIn {
    fn check(&self) -> Result<(), String> {
        let mut paths = BTreeSet::new();
        for package in &self.packages {
            if package.name().is_none() {
                return Err(format!("not a package's path: {:?}", package.path));
            }
            if !paths.insert(package.path.as_str()) {
                return Err(format!("two packages at {:?}", package.path));
            }
        }
        for package in &self.packages {
            let inside = package.path.rsplit_once("/node_modules/");
            if inside.is_some_and(|(outer, _)| !paths.contains(outer)) {
                return Err(format!("{:?} is inside no package", package.path));
            }
        }
        // The id in the folder decides which logins the vault relay shows the plugin, so one
        // plugin's files must never lie under another's id.
        if self.folder != format!("node_modules/@cortexkit/opencode-{}", self.plugin)
            || !paths.contains(self.folder.as_str())
        {
            return Err(format!("not the plugin's own package: {:?}", self.folder));
        }
        Ok(())
    }
}

impl Package {
    /// The package's name, which its path ends with. `None` for a path that isn't one of a
    /// package, or that isn't the same folder on every system.
    pub fn name(&self) -> Option<&str> {
        let mut parts = self.path.split('/');
        let mut start = 0;
        loop {
            if parts.next()? != "node_modules" {
                return None;
            }
            start += "node_modules/".len();
            let name = parts.next()?;
            let mut length = name.len();
            if let Some(scope) = name.strip_prefix('@') {
                let name = parts.next()?;
                length += 1 + name.len();
                if !is_name(scope) || !is_name(name) {
                    return None;
                }
            } else if !is_name(name) {
                return None;
            }
            let name = &self.path[start..start + length];
            start += length + 1;
            if start > self.path.len() {
                return Some(name);
            }
        }
    }
}

/// One part of a package's name. The relay finds a plugin's id among the parts of its
/// folder's path, so no package may be called like one.
fn is_name(part: &str) -> bool {
    safe_version_component(part)
        && part.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_.".contains(&byte)
        })
        && part != "node_modules"
        && !PLUGINS.contains(&part)
}
