//! The sign-in plugins that OpenCode and Pi load, as the signed list names them. Their owners
//! can so ship a new version without a new build of this module.
//!
//! OpenCode's belong to one version of OpenCode and are installed with it. Pi is the person's
//! own, in whatever version, so its plugins are listed beside its versions ([`PiSignIns`]).

use std::collections::BTreeSet;

use serde::Deserialize;

use super::{document::download_size, safe_version_component, valid_version_token};

/// The list level from which on an entry may name sign-in plugins.
pub(super) const LEVEL: u64 = 2;

/// The list level from which on `pi` may name sign-in plugins.
const PI_LEVEL: u64 = 3;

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
            .check(version, "opencode")
            .map_err(|why| format!("sign_ins: {why}"))?;
        Ok(sign_ins)
    }

    pub fn revision(&self) -> &str {
        &self.revision
    }

    pub fn plugins(&self) -> &[SignIn] {
        &self.plugins
    }

    /// The folder of `version` with this set.
    pub(super) fn folder(&self, version: &str) -> String {
        format!("{version}+{}", self.revision)
    }

    /// `host` is what the plugins' packages are named for.
    fn check(&self, version: &str, host: &str) -> Result<(), String> {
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
                .check(host)
                .map_err(|why| format!("{}: {why}", plugin.plugin))
        })
    }
}

/// The list's `sign_ins` of `pi`: `[{"min_level": 3, "revision": …, "plugins": …}, …]`, with
/// the plugins as OpenCode's. It stands beside Pi's `versions` and belongs to none of them,
/// because CortexKit doesn't install Pi and the person can have any version from 1.6.0 on.
///
/// These are the sets that this build can read, in the list's order. The first one that the
/// person's Pi can load is taken, so a set that needs a newer CortexKit can stand before the
/// one that older builds go on using.
#[derive(Debug, Clone, Default)]
pub struct PiSignIns(Vec<SignIns>);

impl PiSignIns {
    pub fn sets(&self) -> &[SignIns] {
        &self.0
    }

    pub(super) fn read(listed: serde_json::Value, level: u64) -> Result<Self, String> {
        #[derive(Deserialize)]
        struct Leveled {
            min_level: u64,
            // Read only once the level is known: a later one may have another form.
            #[serde(flatten)]
            set: serde_json::Value,
        }
        let listed: Vec<Leveled> =
            serde_path_to_error::deserialize(listed).map_err(|why| format!("sign_ins: {why}"))?;
        let mut sets: Vec<SignIns> = Vec::new();
        for listed in listed {
            if listed.min_level > level {
                continue;
            }
            if listed.min_level < PI_LEVEL {
                return Err(format!("names sign_ins below min_level {PI_LEVEL}"));
            }
            let set: SignIns = serde_path_to_error::deserialize(listed.set)
                .map_err(|why| format!("sign_ins: {why}"))?;
            set.check("pi", "pi")
                .map_err(|why| format!("sign_ins: {why}"))?;
            if sets.iter().any(|known| known.revision == set.revision) {
                return Err(format!("names sign_ins {:?} twice", set.revision));
            }
            sets.push(set);
        }
        Ok(Self(sets))
    }
}

impl SignIn {
    fn check(&self, host: &str) -> Result<(), String> {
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
        if self.folder != format!("node_modules/@cortexkit/{host}-{}", self.plugin)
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
