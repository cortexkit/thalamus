use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(crate) const fn default_drain_max_minutes() -> u32 {
    10
}

pub(crate) fn host_drain_max(minutes: u32) -> Duration {
    Duration::from_secs(u64::from(minutes) * 60)
}

/// The module's configuration file: the file `THALAMUS_HARNESS_CONFIG` names, or
/// `config.json` in the data folder `root`. Each section is read where it is used.
pub(crate) fn config_path(root: &Path) -> PathBuf {
    std::env::var_os("THALAMUS_HARNESS_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("config.json"))
}

/// The `pi` section of the module's configuration file. With it, the module hosts Pi
/// heads: it registers the Pi host, listens on the Pi attach endpoint and runs the
/// hosted-head supervisor. Without it, none of those start. `{}` hosts Pi heads that
/// attach by themselves and starts no listed head.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PiConfig {
    /// Let quick questions run the head's read-only tools when the caller opts in.
    #[serde(default)]
    pub fork_tools: bool,
    /// How listed heads are started. Without it no hosted head starts.
    #[serde(default)]
    pub hosted_heads: Option<HostedHeadsConfig>,
    /// How long a held head can finish its turn before a planned host update.
    /// Zero replaces immediately.
    #[serde(default = "default_drain_max_minutes")]
    pub drain_max_minutes: u32,
}

impl Default for PiConfig {
    fn default() -> Self {
        Self {
            fork_tools: false,
            hosted_heads: None,
            drain_max_minutes: default_drain_max_minutes(),
        }
    }
}

/// What the module needs to start the Pi heads listed with
/// `ck-thalamus-harness pi-head add`. Each head's Pi gets an environment built from
/// nothing, so everything it needs from outside its own folders is named here.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostedHeadsConfig {
    /// The Pi executable, such as a release's `node_modules/.bin/pi`.
    pub pi: PathBuf,
    /// The folder holding the Node binary Pi runs on: the first `PATH` entry.
    pub node: PathBuf,
    /// Fixed loader folder; without it Pi loads the build's extension directly.
    #[serde(default)]
    pub loader: Option<PathBuf>,
    /// Variables for the extensions Pi loads, such as the ones anthropic-auth reads to
    /// reach the vault, as `opencode2.hosts.env` gives them to the OpenCode 2 server's
    /// plugins.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// The providers whose auth plugin in a hosted Pi reads the session's cache policy
    /// through the routing handle's `cache()` (llm-runner `cache_policy`), as
    /// `opencode2.hosts.cache_policy` names them for OpenCode 2. The module declares the
    /// group for Pi sessions only while this names at least one. Empty by default.
    #[serde(default)]
    pub cache_policy: Vec<String>,
}

/// Variables a hosted head's launch sets itself, which `hosted_heads.env` may not replace.
/// `thalamus_harness_pi::host::HEAD_FIXED_ENV` names the first three for the launcher, and
/// the launcher refuses them too; the last two are what the module gives every head.
const HEAD_LAUNCH_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "PI_CODING_AGENT_DIR",
    "THALAMUS_HEAD_DISCOVERY_FILE",
    "PI_ANTHROPIC_AUTH_FILE",
];
/// Prefixes the Thalamus extension reads as a module launch's descriptor: a head given one
/// would take that path instead of attaching (`pi-extension/thalamus/index.ts`).
const EXTENSION_LAUNCH_PREFIXES: &[&str] = &["THALAMUS_BRIDGE_", "THALAMUS_PI_"];

impl PiConfig {
    /// The `pi` section of the module's configuration file in `root`, or `None` when the
    /// file or the section is missing. Other sections are not read here.
    pub fn configured(root: &Path) -> Result<Option<Self>, crate::Error> {
        Self::read_file(&config_path(root))
    }

    /// Read the `pi` section of `path`, refusing a field this build doesn't know, a
    /// relative `pi` or `node`, and an `env` name the launch sets itself, each by name.
    pub fn read_file(path: &Path) -> Result<Option<Self>, crate::Error> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("module config {}: {error}", path.display()).into()),
        };
        let file: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| format!("module config {}: {error}", path.display()))?;
        let section = match file.get("pi") {
            None | Some(serde_json::Value::Null) => return Ok(None),
            Some(section) => section,
        };
        let config: Self = serde_json::from_value(section.clone())
            .map_err(|error| format!("module config {}: pi: {error}", path.display()))?;
        if let Some(hosted) = &config.hosted_heads {
            hosted.check()?;
        }
        Ok(Some(config))
    }
}

impl HostedHeadsConfig {
    fn check(&self) -> Result<(), String> {
        for (field, path) in [("pi", &self.pi), ("node", &self.node)]
            .into_iter()
            .chain(self.loader.as_ref().map(|loader| ("loader", loader)))
        {
            if !path.is_absolute() {
                return Err(format!(
                    "module config: pi.hosted_heads.{field} must be an absolute path, not {}",
                    path.display()
                ));
            }
        }
        for name in self.env.keys() {
            if name.is_empty() || name.contains(['=', '\0']) {
                return Err(format!(
                    "module config: pi.hosted_heads.env has {name:?}, which isn't a variable name"
                ));
            }
            if HEAD_LAUNCH_ENV.contains(&name.as_str()) {
                return Err(format!(
                    "module config: pi.hosted_heads.env may not set {name}; the launch sets it"
                ));
            }
            if EXTENSION_LAUNCH_PREFIXES
                .iter()
                .any(|prefix| name.starts_with(prefix))
            {
                return Err(format!(
                    "module config: pi.hosted_heads.env may not set {name}; the Thalamus extension would take its module-launched path instead of attaching"
                ));
            }
        }
        Ok(())
    }
}

/// The `vault_relay` section of thalamus-harness's configuration file: whether the auth
/// plugins in the hosts this module starts reach the vault through the module
/// ([`crate::vault_relay`]). A missing file, a missing section and `{}` all leave it off.
/// It may only be turned on together with auth plugin releases that read the relay: a
/// plugin that doesn't is cut off from the vault while it is on.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VaultRelayConfig {
    #[serde(default)]
    pub enabled: bool,
}

impl VaultRelayConfig {
    /// Read the section from the module's configuration file: the file
    /// `THALAMUS_HARNESS_CONFIG` names, or `config.json` in the data folder `root`, as
    /// the other sections are read. Other sections are not read here.
    pub fn read(root: &Path) -> Result<Self, crate::Error> {
        Self::read_file(&config_path(root))
    }

    fn read_file(path: &Path) -> Result<Self, crate::Error> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default())
            }
            Err(error) => return Err(format!("module config {}: {error}", path.display()).into()),
        };
        let file: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| format!("module config {}: {error}", path.display()))?;
        match file.get("vault_relay") {
            None | Some(serde_json::Value::Null) => Ok(Self::default()),
            Some(section) => Ok(serde_json::from_value(section.clone()).map_err(|error| {
                format!("module config {}: vault_relay: {error}", path.display())
            })?),
        }
    }
}

/// The top-level `carry_containment` setting of thalamus-harness's configuration file:
/// whether the daemon carries this module's containment, and the hosts in it, across a
/// restart. It mirrors the operator's `carry_containment` for this module in
/// `subc.jsonc`, which the module can't read, and the operator sets both together. A
/// missing file, a missing setting and `null` leave it off, and anything but a boolean is
/// refused by name.
///
/// It is read once, at start. With it on, a drain `restart` leaves the held hosts and
/// their runs for the next instance; with it off every stop ends them
/// ([`crate::drain::row`]). Off is the safe value when unsure: a stop then ends the turns
/// in flight, but never leaves hosts running that the daemon doesn't carry.
pub fn carry_containment(root: &Path) -> Result<bool, crate::Error> {
    carry_containment_in(&config_path(root))
}

fn carry_containment_in(path: &Path) -> Result<bool, crate::Error> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("module config {}: {error}", path.display()).into()),
    };
    let file: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("module config {}: {error}", path.display()))?;
    match file.get("carry_containment") {
        None | Some(serde_json::Value::Null) => Ok(false),
        Some(serde_json::Value::Bool(on)) => Ok(*on),
        Some(other) => Err(format!(
            "module config {}: carry_containment must be true or false, not {other}",
            path.display()
        )
        .into()),
    }
}

/// Section `name` of the module's configuration file in `root` (the file
/// `THALAMUS_HARNESS_CONFIG` names, or `config.json` there), or its default when the file
/// or the section is missing. A field the section's type doesn't know is refused by name.
pub(crate) fn section<T: serde::de::DeserializeOwned + Default>(
    root: &Path,
    name: &str,
) -> Result<T, crate::Error> {
    section_in(&config_path(root), name)
}

fn section_in<T: serde::de::DeserializeOwned + Default>(
    path: &Path,
    name: &str,
) -> Result<T, crate::Error> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(T::default()),
        Err(error) => return Err(format!("module config {}: {error}", path.display()).into()),
    };
    let file: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("module config {}: {error}", path.display()))?;
    match file.get(name) {
        None | Some(serde_json::Value::Null) => Ok(T::default()),
        Some(section) => Ok(serde_json::from_value(section.clone())
            .map_err(|error| format!("module config {}: {name}: {error}", path.display()))?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Agent streams stay off unless the configuration turns them on, and a field the
    /// section doesn't know is refused by name.
    #[test]
    fn agent_streams_are_off_unless_the_configuration_turns_them_on() {
        use crate::agent_streams::Config;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            section_in::<Config>(&path, "agent_streams").map_err(|error| error.to_string())
        };
        assert_eq!(
            section_in::<Config>(&dir.path().join("absent.json"), "agent_streams").unwrap(),
            Config { enabled: false }
        );
        assert_eq!(read("{}").unwrap(), Config { enabled: false });
        assert_eq!(
            read(r#"{"agent_streams": {}}"#).unwrap(),
            Config { enabled: false }
        );
        assert_eq!(
            read(r#"{"agent_streams": {"enabled": true}}"#).unwrap(),
            Config { enabled: true }
        );
        let refused = read(r#"{"agent_streams": {"enabled": true, "window": 1}}"#).unwrap_err();
        assert!(refused.contains("window"), "{refused}");
    }

    #[test]
    fn carry_containment_is_off_unless_the_configuration_turns_it_on() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            carry_containment_in(&path).map_err(|error| error.to_string())
        };
        assert!(!carry_containment_in(&dir.path().join("absent.json")).unwrap());
        assert_eq!(read("{}"), Ok(false));
        assert_eq!(read(r#"{"carry_containment": null}"#), Ok(false));
        assert_eq!(read(r#"{"carry_containment": false}"#), Ok(false));
        assert_eq!(
            read(r#"{"opencode2": {}, "carry_containment": true}"#),
            Ok(true)
        );
        for text in [
            r#"{"carry_containment": "true"}"#,
            r#"{"carry_containment": 1}"#,
            r#"{"carry_containment": {}}"#,
        ] {
            let refused = read(text).unwrap_err();
            assert!(refused.contains("carry_containment"), "{text}: {refused}");
        }
        assert!(read("not json").is_err());
    }

    #[test]
    fn the_vault_relay_is_off_unless_the_configuration_turns_it_on() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            VaultRelayConfig::read_file(&path).map_err(|error| error.to_string())
        };
        assert_eq!(
            VaultRelayConfig::read_file(&dir.path().join("absent.json")).unwrap(),
            VaultRelayConfig { enabled: false }
        );
        assert_eq!(read("{}").unwrap(), VaultRelayConfig { enabled: false });
        assert_eq!(
            read(r#"{"opencode2": {}, "vault_relay": {}}"#).unwrap(),
            VaultRelayConfig { enabled: false }
        );
        assert_eq!(
            read(r#"{"vault_relay": {"enabled": true}}"#).unwrap(),
            VaultRelayConfig { enabled: true }
        );
        let refused =
            read(r#"{"vault_relay": {"enabled": true, "socket": "/tmp/x"}}"#).unwrap_err();
        assert!(refused.contains("socket"), "{refused}");
    }

    fn read(text: &str) -> Result<Option<PiConfig>, String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(&path, text).unwrap();
        PiConfig::read_file(&path).map_err(|error| error.to_string())
    }

    /// Without a `pi` section the module hosts no Pi heads; with one, its `hosted_heads`
    /// say how listed heads start, and the other sections are not the Pi section's business.
    #[test]
    fn the_pi_section_configures_hosted_heads_and_the_drain_bound() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            PiConfig::read_file(&dir.path().join("absent.json")).unwrap(),
            None
        );
        assert_eq!(read("{}").unwrap(), None);
        assert_eq!(read(r#"{"opencode2": {}, "pi": null}"#).unwrap(), None);
        assert_eq!(
            read(r#"{"opencode2": {}, "pi": {}}"#).unwrap(),
            Some(PiConfig::default())
        );
        assert_eq!(PiConfig::default().drain_max_minutes, 10);
        assert_eq!(
            read(r#"{"pi": {"drain_max_minutes": 0}}"#)
                .unwrap()
                .unwrap()
                .drain_max_minutes,
            0
        );
        let config = read(
            r#"{"pi": {"hosted_heads": {"pi": "/opt/pi/bin/pi", "node": "/opt/node/bin",
                "env": {"CLAUSTRUM_SUBC_CONNECTION": "/run/claustrum.json"}}}}"#,
        )
        .unwrap()
        .unwrap();
        let hosted = config.hosted_heads.unwrap();
        assert_eq!(hosted.pi, Path::new("/opt/pi/bin/pi"));
        assert_eq!(hosted.node, Path::new("/opt/node/bin"));
        assert_eq!(
            hosted.env["CLAUSTRUM_SUBC_CONNECTION"],
            "/run/claustrum.json"
        );
        // `env` may be left out.
        assert!(
            read(r#"{"pi": {"hosted_heads": {"pi": "/p", "node": "/n"}}}"#)
                .unwrap()
                .unwrap()
                .hosted_heads
                .unwrap()
                .env
                .is_empty()
        );
    }

    #[test]
    fn the_pi_section_refuses_by_name() {
        for (text, named) in [
            (r#"{"pi": {"opencode2": {}}}"#, "opencode2"),
            (
                r#"{"pi": {"hosted_heads": {"pi": "/p", "node": "/n", "extra": 1}}}"#,
                "extra",
            ),
            (
                r#"{"pi": {"hosted_heads": {"pi": "bin/pi", "node": "/n"}}}"#,
                "hosted_heads.pi",
            ),
            (
                r#"{"pi": {"hosted_heads": {"pi": "/p", "node": "node"}}}"#,
                "hosted_heads.node",
            ),
            (
                r#"{"pi": {"hosted_heads": {"pi": "/p", "node": "/n", "env": {"HOME": "/x"}}}}"#,
                "HOME",
            ),
            (
                r#"{"pi": {"hosted_heads": {"pi": "/p", "node": "/n", "env": {"PI_ANTHROPIC_AUTH_FILE": "/x"}}}}"#,
                "PI_ANTHROPIC_AUTH_FILE",
            ),
            (
                r#"{"pi": {"hosted_heads": {"pi": "/p", "node": "/n", "env": {"THALAMUS_BRIDGE_URL": "/x"}}}}"#,
                "THALAMUS_BRIDGE_URL",
            ),
            (
                r#"{"pi": {"hosted_heads": {"pi": "/p", "node": "/n", "env": {"THALAMUS_PI_VERSION": "1"}}}}"#,
                "THALAMUS_PI_VERSION",
            ),
        ] {
            let error = read(text).unwrap_err();
            assert!(error.contains(named), "{text} refused as {error}");
        }
    }
}
