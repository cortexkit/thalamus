use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;

use crate::runtime_trees::RuntimeTree;
use crate::settings::{self, pointer, Env, FileProblem, Problem, Settings};

pub(crate) const fn default_drain_max_minutes() -> u32 {
    10
}

pub(crate) fn host_drain_max(minutes: u32) -> Duration {
    Duration::from_secs(u64::from(minutes) * 60)
}

/// The deployment file. Its override never changes the user settings path.
pub(crate) fn config_path(root: &Path) -> PathBuf {
    std::env::var_os("THALAMUS_HARNESS_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("config.json"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PiConfig {
    pub fork_tools: bool,
    pub hosted_heads: Option<HostedHeadsConfig>,
    pub drain_max_minutes: u32,
    pub sessions_max: u32,
    pub idle_stop_minutes: u32,
}

impl Default for PiConfig {
    fn default() -> Self {
        let settings = crate::settings::Pi::default();
        Self {
            fork_tools: settings.fork_tools,
            hosted_heads: None,
            drain_max_minutes: settings.drain_max_minutes,
            sessions_max: settings.sessions_max,
            idle_stop_minutes: settings.idle_stop_minutes,
        }
    }
}

/// Deployment facts for the Pi heads listed with `ck-thalamus-harness pi-head add`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostedHeadsConfig {
    pub pi: PathBuf,
    pub node: PathBuf,
    pub loader: Option<PathBuf>,
    #[serde(default)]
    pub env: Env,
    #[serde(default)]
    pub cache_policy: Vec<String>,
    /// Resolved from `pi.plugins`, not from the nested `hosted_heads` object.
    #[serde(skip)]
    pub plugins: Option<Vec<PathBuf>>,
    /// `config.json` has no section for Pi: the paths here are the ones of the person's Pi,
    /// once it is set up (`crate::pi_program`), and empty before.
    #[serde(skip)]
    pub found: Option<FoundPi>,
    #[serde(skip)]
    pub(crate) extension_choice: PiExtension,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum PiExtension {
    #[default]
    LookUp,
    Bundled,
    Placed(PathBuf),
}

/// What a Pi without a section gets instead of the files that belong to a deployment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FoundPi {
    /// The folder of the person's settings file.
    pub user_folder: PathBuf,
    /// This build's own extension.
    pub extension: PathBuf,
    /// Where the Claude sign-in keeps its state.
    pub auth_file: PathBuf,
}

pub(crate) struct HeadLaunchEnv;

/// Pi's fixed environment and the variables the module supplies for each head.
pub(crate) const HEAD_LAUNCH_ENV: HeadLaunchEnv = HeadLaunchEnv;

impl HeadLaunchEnv {
    pub(crate) const AUTH_FILE: &'static str = "PI_ANTHROPIC_AUTH_FILE";

    pub(crate) fn owns(&self, name: &str) -> bool {
        #[cfg(windows)]
        let upper = name.to_ascii_uppercase();
        #[cfg(windows)]
        let name = upper.as_str();
        thalamus_harness_pi::host::owns_head_env(name)
            || name == Self::AUTH_FILE
            || name.starts_with("THALAMUS_")
    }
}

/// The providers whose sign-in plugin for Pi reads a session's cache policy.
const PI_CACHE_POLICY: [&str; 1] = ["anthropic"];

impl HostedHeadsConfig {
    /// A Pi that `config.json` doesn't name.
    fn found(env: Env) -> Self {
        Self {
            env,
            cache_policy: PI_CACHE_POLICY.map(String::from).to_vec(),
            plugins: Some(Vec::new()),
            found: Some(FoundPi::default()),
            ..Default::default()
        }
    }

    /// The same extension supplies both the session and the model catalog.
    pub(crate) fn extension(&self, data: &Path, commit: Option<&str>) -> Result<PathBuf, String> {
        if let Some(found) = &self.found {
            return Ok(found.extension.clone());
        }
        if let Some(placed) = self.placed_extension(data, commit) {
            return Ok(placed);
        }
        RuntimeTree::Pi
            .prepare(data)
            .map_err(|error| format!("Pi's bundled extension can't be prepared: {error}"))
    }

    /// An offline compatibility check measures the bundled files without writing the
    /// new build's extension into the running module's data folder.
    pub(crate) fn plugin_digest(
        &self,
        data: &Path,
        commit: Option<&str>,
    ) -> Result<String, String> {
        let folder = self
            .loader
            .clone()
            .or_else(|| self.found.as_ref().map(|found| found.extension.clone()))
            .or_else(|| self.placed_extension(data, commit));
        let Some(folder) = folder else {
            return Ok(RuntimeTree::Pi.content_digest().into());
        };
        crate::holder_launch::digest::content_digest(&folder)
            .map_err(|error| format!("the extension folder {}: {error}", folder.display()))
    }

    fn placed_extension(&self, data: &Path, commit: Option<&str>) -> Option<PathBuf> {
        match &self.extension_choice {
            PiExtension::LookUp => {
                pi_override(data, commit).filter(|path| pi_extension_complete(path))
            }
            PiExtension::Bundled => None,
            PiExtension::Placed(path) => Some(path.clone()),
        }
    }

    fn select_extension(&mut self, data: &Path, notes: &mut BTreeMap<&'static str, String>) {
        // Keep preflight, the loader and fresh launches on the same extension, even if a
        // deployment adds a placed folder between those steps.
        let placed = pi_override(data, crate::pi_hosted::build_commit().as_deref());
        if let Some(path) = placed {
            if pi_extension_complete(&path) {
                self.extension_choice = PiExtension::Placed(path);
                return;
            }
            notes.insert(
                "pi_plugin",
                format!(
                    "{} lacks index.ts or catalog.ts; using the bundled extension",
                    path.display()
                ),
            );
        }
        self.extension_choice = PiExtension::Bundled;
    }

    /// The file that the Claude sign-in's settings and state are in, for a person whose home
    /// folder is `home`.
    pub(crate) fn auth_file(&self, home: &Path) -> PathBuf {
        match &self.found {
            Some(found) => found.auth_file.clone(),
            None => home.join(".pi/agent/anthropic-auth.json"),
        }
    }

    fn check(&self) -> Result<(), Problem> {
        for (field, path) in [("pi", &self.pi), ("node", &self.node)]
            .into_iter()
            .chain(self.loader.as_ref().map(|loader| ("loader", loader)))
        {
            if !path.is_absolute() {
                return Err(Problem::new(
                    format!("/pi/hosted_heads/{field}"),
                    "path must be absolute",
                ));
            }
        }
        #[cfg(windows)]
        if !thalamus_harness_pi::host::is_windows_pi_entry(&self.pi) {
            return Err(Problem::new(
                "/pi/hosted_heads/pi",
                thalamus_harness_pi::host::WINDOWS_PI_ENTRY_HINT,
            ));
        }
        for name in self.env.keys() {
            let reason = if name.is_empty() || name.contains(['=', '\0']) {
                "invalid variable name"
            } else if HEAD_LAUNCH_ENV.owns(name) {
                "variable belongs to the host launcher"
            } else {
                continue;
            };
            return Err(Problem::new(pointer("/pi/hosted_heads/env", name), reason));
        }
        Ok(())
    }
}

fn pi_override(data: &Path, commit: Option<&str>) -> Option<PathBuf> {
    commit.map(|commit| data.join(format!("pi-extension-{commit}")))
}

fn pi_extension_complete(path: &Path) -> bool {
    path.join("index.ts").is_file() && path.join("catalog.ts").is_file()
}

// Keep reporting malformed or unreadable overrides rather than masking them as absence.
fn folder_missing(path: &Path) -> bool {
    std::fs::metadata(path).is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

fn uses_override(tree: RuntimeTree, path: &Path) -> bool {
    // Keep an invalid Claude Code path so the host can report that it must be absolute.
    (tree == RuntimeTree::ClaudeCode && !path.is_absolute()) || !folder_missing(path)
}

fn deployment_plugin(
    plugin: Option<PathBuf>,
    tree: RuntimeTree,
    data: &Path,
    component: &'static str,
    notes: &mut BTreeMap<&'static str, String>,
) -> PathBuf {
    if let Some(plugin) = plugin {
        if uses_override(tree, &plugin) {
            return plugin;
        }
        notes.insert(
            component,
            format!("{} is missing; using the bundled plugin", plugin.display()),
        );
    }
    tree.folder(data)
}

/// Only deployment facts belong in format 2; runtime configuration is assembled separately.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Deployment {
    format: u32,
    #[serde(default)]
    model_facts: ModelFactsDeployment,
    // Accept old deployment files without asking owners to edit them before a rollback.
    #[serde(default, rename = "closed_history")]
    _closed_history: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    personal_chats: PersonalChats,
    #[serde(default, deserialize_with = "present")]
    opencode2: Option<OpenCodeDeployment>,
    #[serde(default, deserialize_with = "present")]
    pi: Option<PiDeployment>,
    #[serde(default, deserialize_with = "present")]
    claude_code: Option<ClaudeDeployment>,
    #[serde(default, deserialize_with = "present")]
    antigravity: Option<AntigravityDeployment>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelFactsDeployment {
    #[serde(default)]
    enabled: bool,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersonalChats {
    #[serde(default)]
    enabled: Option<bool>,
}

fn present<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OpenCodeDeployment {
    pub executable: PathBuf,
    #[serde(default, deserialize_with = "present")]
    pub plugin: Option<PathBuf>,
    pub loader: Option<PathBuf>,
    #[serde(default)]
    pub providers: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub hosts: OpenCodeHosts,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OpenCodeHosts {
    #[serde(default)]
    pub plugins: Vec<PathBuf>,
    #[serde(default)]
    pub env: Env,
    #[serde(default)]
    pub logins: Vec<thalamus_harness_opencode::host::Login>,
    #[serde(default)]
    pub cache_policy: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PiDeployment {
    hosted_heads: Option<HostedHeadsConfig>,
    #[serde(default, deserialize_with = "present")]
    plugins: Option<Vec<PathBuf>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClaudeDeployment {
    executable: PathBuf,
    plugin: Option<PathBuf>,
    version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AntigravityDeployment {
    executable: PathBuf,
    version: String,
    #[serde(default)]
    enabled: bool,
}

/// Paths in the deployment file, before disabled sections are filtered out for sessions.
pub(crate) struct HarnessPaths {
    pub claude_code: Option<PathBuf>,
    pub antigravity: Option<PathBuf>,
    pub opencode: Option<PathBuf>,
    pub pi: Option<Option<PiProbePaths>>,
}

pub(crate) struct PiProbePaths {
    pub entry: PathBuf,
    pub node: PathBuf,
}

impl HarnessPaths {
    pub(crate) fn read(path: &Path) -> Result<Self, FileProblem> {
        let deployment = Deployment::read_with(path, Deployment::for_doctor)?;
        Ok(Self {
            claude_code: deployment.claude_code.map(|section| section.executable),
            antigravity: deployment.antigravity.map(|section| section.executable),
            opencode: deployment.opencode2.map(|section| section.executable),
            pi: deployment.pi.map(|section| {
                section.hosted_heads.map(|heads| PiProbePaths {
                    entry: heads.pi,
                    node: heads.node,
                })
            }),
        })
    }
}

impl Deployment {
    pub(crate) fn read(path: &Path) -> Result<Self, FileProblem> {
        Self::read_with(path, Self::parse)
    }

    fn read_with(
        path: &Path,
        parse: impl FnOnce(&[u8]) -> Result<Self, Problem>,
    ) -> Result<Self, FileProblem> {
        let result = match std::fs::read(path) {
            Ok(bytes) => parse(&bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(_) => Err(Problem::new("", "cannot read deployment file")),
        };
        result.map_err(|problem| FileProblem::new(path, problem))
    }

    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, Problem> {
        let deployment = Self::decode(bytes)?;
        deployment.validate(true)?;
        Ok(deployment)
    }

    /// Doctor distinguishes unsupported releases from other deployment errors.
    pub(crate) fn for_doctor(bytes: &[u8]) -> Result<Self, Problem> {
        let deployment = Self::decode(bytes)?;
        deployment.validate(false)?;
        Ok(deployment)
    }

    fn decode(bytes: &[u8]) -> Result<Self, Problem> {
        let json: serde_json::Value = serde_json::from_slice(bytes)
            .map_err(|_| Problem::new("", "invalid deployment JSON"))?;
        deployment_objects(&json)?;
        // Deserialize the original bytes to keep duplicate fields visible.
        let mut deserializer = serde_json::Deserializer::from_slice(bytes);
        let deployment: Self =
            serde_path_to_error::deserialize(&mut deserializer).map_err(|error| {
                use serde_path_to_error::Segment;
                let at = error
                    .path()
                    .iter()
                    .fold(String::new(), |at, part| match part {
                        Segment::Map { key } => pointer(&at, key),
                        Segment::Seq { index } => format!("{at}/{index}"),
                        _ => at,
                    });
                if error.inner().is_syntax() || error.inner().is_eof() {
                    Problem::new("", "invalid deployment JSON")
                } else {
                    Problem::new(at, "unknown, missing, repeated or invalid deployment field")
                }
            })?;
        deserializer
            .end()
            .map_err(|_| Problem::new("", "invalid deployment JSON"))?;
        if deployment.format != 2 {
            return Err(Problem::new("/format", "deployment format must be 2"));
        }
        Ok(deployment)
    }

    fn validate(&self, check_versions: bool) -> Result<(), Problem> {
        if let Some(hosted) = self.pi.as_ref().and_then(|pi| pi.hosted_heads.as_ref()) {
            hosted.check()?;
        }
        if let Some(plugins) = self.pi.as_ref().and_then(|pi| pi.plugins.as_ref()) {
            for (index, path) in plugins.iter().enumerate() {
                if !path.is_absolute() {
                    return Err(Problem::new(
                        format!("/pi/plugins/{index}"),
                        "path must be absolute",
                    ));
                }
            }
        }
        if let Some(claude) = &self.claude_code {
            if check_versions && !claude.accepted() {
                return Err(Problem::new(
                    "/claude_code/version",
                    "Claude Code release is not supported",
                ));
            }
            if !claude.executable.is_absolute() {
                return Err(Problem::new(
                    "/claude_code/executable",
                    "path must be absolute",
                ));
            }
        }
        if let Some(antigravity) = &self.antigravity {
            if check_versions && !antigravity.accepted() {
                return Err(Problem::new(
                    "/antigravity/version",
                    "Antigravity release is not supported",
                ));
            }
            if !antigravity.executable.is_absolute() {
                return Err(Problem::new(
                    "/antigravity/executable",
                    "path must be absolute",
                ));
            }
        }
        if let Some(opencode) = &self.opencode2 {
            if opencode.providers.contains_key("enabled_providers") {
                return Err(Problem::new(
                    "/opencode2/providers/enabled_providers",
                    "enabled providers belong in user settings",
                ));
            }
            for (index, login) in opencode.hosts.logins.iter().enumerate() {
                if login
                    .plugin
                    .as_deref()
                    .is_some_and(|id| crate::vault_relay::share::Plugin::from_id(id).is_none())
                {
                    return Err(Problem::new(
                        format!("/opencode2/hosts/logins/{index}/plugin"),
                        "unknown vault relay plugin",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn unsupported_versions(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.claude_code
            .iter()
            .filter(|host| !host.accepted())
            .map(|host| ("claude-code", host.version.as_str()))
            .chain(
                self.antigravity
                    .iter()
                    .filter(|host| !host.accepted())
                    .map(|host| ("antigravity", host.version.as_str())),
            )
    }

    /// Check named folders even when the deployment is disabled, except an absent
    /// override that would not be used.
    pub(crate) fn artifact_folders(&self) -> BTreeSet<&Path> {
        let mut paths = BTreeSet::new();
        if let Some(host) = &self.opencode2 {
            paths.extend(
                host.plugin
                    .as_deref()
                    .filter(|path| uses_override(RuntimeTree::OpenCode2, path)),
            );
            paths.extend(host.loader.as_deref());
            paths.extend(host.hosts.plugins.iter().map(PathBuf::as_path));
        }
        if let Some(host) = &self.pi {
            paths.extend(
                host.hosted_heads
                    .as_ref()
                    .and_then(|head| head.loader.as_deref()),
            );
            paths.extend(host.plugins.iter().flatten().map(PathBuf::as_path));
        }
        if let Some(host) = &self.claude_code {
            paths.extend(
                host.plugin
                    .as_deref()
                    .filter(|path| uses_override(RuntimeTree::ClaudeCode, path)),
            );
        }
        paths
    }
}

impl ClaudeDeployment {
    fn accepted(&self) -> bool {
        crate::claude_code::process::SUPPORTED_VERSIONS.contains(&self.version.as_str())
    }
}

impl AntigravityDeployment {
    fn accepted(&self) -> bool {
        crate::antigravity::supports_version(&self.version)
    }
}

fn deployment_objects(json: &serde_json::Value) -> Result<(), Problem> {
    // Serde structs also accept positional arrays; deployment sections are keyed objects.
    for at in [
        "",
        "/opencode2",
        "/opencode2/hosts",
        "/pi",
        "/pi/hosted_heads",
        "/claude_code",
        "/antigravity",
        "/model_facts",
        "/personal_chats",
    ] {
        let Some(value) = json.pointer(at) else {
            continue;
        };
        if !(value.is_object() || at == "/pi/hosted_heads" && value.is_null()) {
            return Err(Problem::new(at, "deployment section must be an object"));
        }
    }
    let at = "/opencode2/hosts/logins";
    if let Some(logins) = json.pointer(at).and_then(serde_json::Value::as_array) {
        for (index, login) in logins.iter().enumerate() {
            if !login.is_object() {
                return Err(Problem::new(
                    format!("{at}/{index}"),
                    "login must be an object",
                ));
            }
        }
    }
    Ok(())
}

/// Resolve the inputs once per module start so the compatibility check for a carried host
/// compares its record against the same variables the next process will get.
#[derive(Clone, Default)]
pub(crate) struct LaunchConfig {
    pub settings: Settings,
    /// The part of the settings that applies while the module runs. In `settings` it stays as
    /// it was at the start.
    pub personal: settings::personal::Choices,
    pub model_facts_enabled: bool,
    /// Whether chats in a person's own apps are served. `None` opens their store when they are
    /// first asked for.
    pub personal_chats: Option<bool>,
    /// The OpenCode 2 that `config.json` names, while it is switched on. In the copy that
    /// [`Self::with_installed`] makes, also the installed one.
    pub opencode2: Option<crate::opencode2::Config>,
    /// OpenCode is switched on and `config.json` has no section for it: its servers run the
    /// installed program (`crate::opencode2::installed`).
    pub finds_opencode2: bool,
    /// The folder of the person's settings file, for an OpenCode without a section.
    pub user_folder: PathBuf,
    pub pi: Option<PiConfig>,
    /// The program `config.json` names for Claude Code, while it is switched on.
    pub claude_code: Option<crate::claude_code::Config>,
    /// Claude Code is switched on and `config.json` has no section for it: its host looks
    /// for the program on this computer (`crate::harness_programs`).
    pub finds_claude_code: bool,
    /// The program `config.json` names for Antigravity, while both switch it on.
    pub antigravity: Option<crate::antigravity::Config>,
    /// The same as `finds_claude_code`, for Antigravity.
    pub finds_antigravity: bool,
    pub warnings: Vec<Problem>,
    pub plugin_fallbacks: BTreeMap<&'static str, String>,
}

impl LaunchConfig {
    /// Whether this start has an OpenCode 2 host, wherever its program comes from.
    pub(crate) fn hosts_opencode2(&self) -> bool {
        self.opencode2.is_some() || self.finds_opencode2
    }

    /// The person's settings file is `user`.
    pub(crate) fn beside(mut self, user: &Path) -> Self {
        self.user_folder = user.parent().map(Path::to_owned).unwrap_or_default();
        if let Some(found) = self.found_pi() {
            found.user_folder = user.parent().map(Path::to_owned).unwrap_or_default();
        }
        self
    }

    /// What an OpenCode 2 server started without a section in `config.json` gets, but for the
    /// program and the sign-in plugins, which each start looks up. `None` with a section.
    pub(crate) fn found_opencode2(&self, root: &Path) -> Option<crate::opencode2::Config> {
        self.finds_opencode2.then(|| {
            let mut section = crate::opencode2::installed::section(root, &self.user_folder);
            let plugin = section.plugin.take().expect("installed plugin path");
            resolve_opencode2(section, plugin, &self.settings, &mut Vec::new())
        })
    }

    /// This configuration with the OpenCode installed in the module's data folder `root` now,
    /// and the Pi set up there, in place of missing sections, to judge running hosts by.
    /// Without an installed OpenCode, it names none.
    pub(crate) fn with_installed(&self, root: &Path) -> Self {
        let mut located = self.clone();
        if self.finds_opencode2 {
            located.opencode2 = self
                .found_opencode2(root)
                .zip(crate::opencode2::installed::recorded(root))
                .and_then(|(config, program)| config.with_program(program).ok());
        }
        if self.finds_pi() {
            // One that isn't set up keeps its empty paths, which nothing can be started from.
            let hosted = located.pi.as_mut().and_then(|pi| pi.hosted_heads.as_mut());
            if let Some(hosted) = hosted {
                if let Some(set_up) = crate::pi_program::located(root, hosted) {
                    *hosted = set_up;
                }
            }
        }
        located
    }

    fn found_pi(&mut self) -> Option<&mut FoundPi> {
        self.pi.as_mut()?.hosted_heads.as_mut()?.found.as_mut()
    }

    /// Whether Pi is switched on and `config.json` has no section for it: its heads run the
    /// person's Pi (`crate::pi_program`).
    pub(crate) fn finds_pi(&self) -> bool {
        let hosted = self.pi.as_ref().and_then(|pi| pi.hosted_heads.as_ref());
        hosted.is_some_and(|hosted| hosted.found.is_some())
    }

    /// Whether this start has a Claude Code host, wherever its program comes from.
    pub(crate) fn hosts_claude_code(&self) -> bool {
        self.claude_code.is_some() || self.finds_claude_code
    }

    /// Whether this start has an Antigravity host, wherever its program comes from.
    pub(crate) fn hosts_antigravity(&self) -> bool {
        self.antigravity.is_some() || self.finds_antigravity
    }

    /// Pi's part without the place of the settings file, which is no setting.
    #[cfg(not(windows))]
    fn pi_settings(&self) -> Option<PiConfig> {
        let mut config = self.clone();
        if let Some(found) = config.found_pi() {
            found.user_folder = PathBuf::new();
        }
        config.pi
    }

    #[cfg(not(windows))]
    pub(crate) fn same_settings(&self, other: &Self) -> bool {
        !self.settings.needs_a_start_for(&other.settings)
            && self.opencode2 == other.opencode2
            && self.finds_opencode2 == other.finds_opencode2
            && self.pi_settings() == other.pi_settings()
            && self.claude_code == other.claude_code
            && self.finds_claude_code == other.finds_claude_code
            && self.antigravity == other.antigravity
            && self.finds_antigravity == other.finds_antigravity
            && self.model_facts_enabled == other.model_facts_enabled
            && self.personal_chats == other.personal_chats
    }

    pub(crate) fn read(data: &Path, deployment: &Path, user: &Path) -> Result<Self, FileProblem> {
        let deployment = Deployment::read(deployment)?;
        let (settings, left_out) = settings::read_known(user)?;
        let mut config = Self::resolve(data, deployment, settings).beside(user);
        config.warnings.extend(left_out);
        Ok(config)
    }

    /// Measure what startup would use without converting either file on disk.
    pub(crate) fn read_for_offline(
        data: &Path,
        deployment: &Path,
        user: &Path,
    ) -> Result<Self, FileProblem> {
        let (deployment, settings) = converter::preview(deployment, user)?;
        Ok(Self::resolve(data, deployment, settings).beside(user))
    }

    pub(crate) fn resolve(data: &Path, deployment: Deployment, settings: Settings) -> Self {
        let mut warnings = Vec::new();
        let mut plugin_fallbacks = BTreeMap::new();
        let finds_opencode2 = settings.opencode2.enabled && deployment.opencode2.is_none();
        if finds_opencode2 {
            // Its paths come with the program; what the settings add is checked here, once.
            let mut nowhere = crate::opencode2::installed::section(Path::new(""), Path::new(""));
            let plugin = nowhere.plugin.take().expect("installed plugin path");
            resolve_opencode2(nowhere, plugin, &settings, &mut warnings);
        }
        let opencode2 = deployment
            .opencode2
            .map(|mut section| {
                let plugin = deployment_plugin(
                    section.plugin.take(),
                    RuntimeTree::OpenCode2,
                    data,
                    "opencode2_plugin",
                    &mut plugin_fallbacks,
                );
                resolve_opencode2(section, plugin, &settings, &mut warnings)
            })
            .filter(|_| settings.opencode2.enabled);
        if opencode2.is_none() {
            plugin_fallbacks.remove("opencode2_plugin");
        }
        let pi_with = |hosted_heads| PiConfig {
            fork_tools: settings.pi.fork_tools,
            drain_max_minutes: settings.pi.drain_max_minutes,
            sessions_max: settings.pi.sessions_max,
            idle_stop_minutes: settings.pi.idle_stop_minutes,
            hosted_heads,
        };
        let pi = settings.pi.enabled.then(|| match deployment.pi {
            Some(config) => pi_with(config.hosted_heads.map(|mut hosted| {
                hosted.plugins = config.plugins;
                hosted.select_extension(data, &mut plugin_fallbacks);
                hosted.env = join_env("/pi/env", &settings.pi.env, hosted.env, &mut warnings);
                hosted
            })),
            None => {
                let env = join_env("/pi/env", &settings.pi.env, Env::new(), &mut warnings);
                pi_with(Some(HostedHeadsConfig::found(env)))
            }
        });
        let finds_claude_code = settings.claude_code.enabled && deployment.claude_code.is_none();
        let claude_code = deployment
            .claude_code
            .filter(|_| settings.claude_code.enabled)
            .map(|config| crate::claude_code::Config {
                executable: config.executable,
                plugin: Some(deployment_plugin(
                    config.plugin,
                    RuntimeTree::ClaudeCode,
                    data,
                    "claude_code_plugin",
                    &mut plugin_fallbacks,
                )),
                version: config.version,
                fork_tools: settings.claude_code.fork_tools,
            });
        // A section that switches it off keeps it off.
        let finds_antigravity = settings.antigravity.enabled && deployment.antigravity.is_none();
        let antigravity = deployment
            .antigravity
            .filter(|config| config.enabled && settings.antigravity.enabled)
            .map(|config| crate::antigravity::Config {
                executable: config.executable,
                version: config.version,
                gateway: true,
            });
        Self {
            personal: settings::personal::Choices::new(settings.personal_apps.clone()),
            settings,
            // An installed OpenCode has no model list of its own.
            model_facts_enabled: deployment.model_facts.enabled || finds_opencode2,
            personal_chats: deployment.personal_chats.enabled,
            opencode2,
            finds_opencode2,
            user_folder: PathBuf::new(),
            pi,
            claude_code,
            finds_claude_code,
            antigravity,
            finds_antigravity,
            warnings,
            plugin_fallbacks,
        }
    }

    pub(crate) fn with_model_paths(&self, paths: &crate::model_facts::Paths) -> Self {
        let mut applied = self.clone();
        if let Some(opencode) = applied.opencode2.as_mut() {
            paths.apply(&mut opencode.hosts.env);
        }
        if let Some(pi) = applied.pi.as_mut().and_then(|pi| pi.hosted_heads.as_mut()) {
            paths.apply(&mut pi.env);
        }
        applied
    }

    pub(crate) fn cached_model_paths(
        &self,
        root: &Path,
        trust: &crate::catalog_trust::Checker,
    ) -> Option<crate::model_facts::Paths> {
        self.model_facts_enabled
            .then(|| crate::model_facts::cached(root, trust))
            .flatten()
    }
}

/// A server's configuration, from what names the program and the plugins (the deployment
/// file, or [`crate::opencode2::installed::section`]) and the person's settings.
fn resolve_opencode2(
    config: OpenCodeDeployment,
    plugin: PathBuf,
    settings: &Settings,
    warnings: &mut Vec<Problem>,
) -> crate::opencode2::Config {
    let mut seen = BTreeSet::new();
    let offered: Vec<_> = config
        .hosts
        .logins
        .iter()
        .map(|login| login.provider.as_str())
        .filter(|provider| seen.insert(*provider))
        .collect();
    let mut providers = config.providers;
    match &settings.opencode2.enabled_providers {
        Some(listed) => {
            for (index, provider) in listed.iter().enumerate() {
                if !seen.contains(provider.as_str()) {
                    warnings.push(Problem::new(
                        format!("/opencode2/enabled_providers/{index}"),
                        "no installed login names this provider",
                    ));
                }
            }
            providers.insert("enabled_providers".into(), json!(listed));
        }
        None if !offered.is_empty() => {
            providers.insert("enabled_providers".into(), json!(offered));
        }
        None => {}
    }
    crate::opencode2::Config {
        executable: config.executable,
        plugin,
        loader: config.loader,
        providers: serde_json::Value::Object(providers),
        hosts: crate::opencode2::Hosts {
            plugins: config.hosts.plugins,
            env: join_env(
                "/opencode2/env",
                &settings.opencode2.env,
                config.hosts.env,
                warnings,
            ),
            logins: config.hosts.logins,
            cache_policy: config.hosts.cache_policy,
            ..Default::default()
        },
        fork_tools: settings.opencode2.fork_tools,
        worker_server: settings.opencode2.worker_server,
        drain_max_minutes: settings.opencode2.drain_max_minutes,
    }
}

fn join_env(at: &str, user: &Env, mut card: Env, warnings: &mut Vec<Problem>) -> Env {
    for (name, value) in user {
        match card.entry(name.clone()) {
            std::collections::btree_map::Entry::Occupied(_) => warnings.push(Problem::new(
                pointer(at, name),
                "user variable unused because the card supplies it",
            )),
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(value.clone());
            }
        }
    }
    card.retain(|name, _| !crate::vault_relay::is_vault_connection(name));
    for name in [
        crate::model_facts::MARKER,
        crate::catalog_trust::FILE_ENV,
        crate::catalog_trust::ID_ENV,
    ] {
        card.remove(name);
    }
    card
}

#[cfg(test)]
pub(crate) mod tests;

pub(crate) mod converter;

#[test]
fn worker_server_resolves_from_old_and_new_approved_views() {
    let mut view = json!({
        "carry_containment": true,
        "payer": {"declare": ["claude_code", "opencode", "pi"]},
        "opencode2": {"enabled": true, "fork_tools": true, "drain_max_minutes": 10, "env": {}},
        "pi": {"enabled": true, "fork_tools": true, "drain_max_minutes": 10,
            "sessions_max": 6, "idle_stop_minutes": 2, "env": {}},
        "claude_code": {"enabled": true, "fork_tools": true}
    });
    let resolve = |view: &serde_json::Value| {
        let deployment = Deployment::parse(
            br#"{"format":2,"opencode2":{"executable":"/bin/opencode","plugin":"/plugin"}}"#,
        )
        .unwrap();
        let settings = crate::settings::from_effective(view).unwrap();
        assert_eq!(
            serde_json::to_value(&settings).unwrap()["opencode2"]["worker_server"],
            view["opencode2"]
                .get("worker_server")
                .cloned()
                .unwrap_or(json!(false)),
        );
        LaunchConfig::resolve(Path::new(""), deployment, settings)
            .opencode2
            .unwrap()
            .worker_server
    };
    // A view approved before the setting existed gets its default.
    assert!(!resolve(&view));
    view["opencode2"]["worker_server"] = json!(false);
    assert!(!resolve(&view));
    view["opencode2"]["worker_server"] = json!(true);
    assert!(resolve(&view));
}
