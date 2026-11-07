use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// A process identity chosen by the daemon's command line, never by its environment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModuleMode {
    #[default]
    OpenCode,
    PiHeads,
}

/// Which identity this process runs as, set once at start before any route opens.
static RUNNING: std::sync::OnceLock<ModuleMode> = std::sync::OnceLock::new();

impl ModuleMode {
    /// Record this process's identity. Outgoing routes attest it with the daemon's
    /// launch nonce, which the daemon issued for exactly this module id.
    pub fn enter(self) {
        let _ = RUNNING.set(self);
    }

    /// The identity this process attests on outgoing routes.
    pub fn running() -> Self {
        RUNNING.get().copied().unwrap_or_default()
    }

    pub const fn module_id(self) -> &'static str {
        match self {
            Self::OpenCode => crate::MODULE_ID,
            Self::PiHeads => crate::PI_MODULE_ID,
        }
    }

    pub fn paths(self, cortexkit_data: &Path) -> InstancePaths {
        let data = cortexkit_data.join(self.module_id());
        InstancePaths {
            store: data.join("store.db"),
            config: data.join("config.json"),
            pin: data.join("host-supervisor"),
            data,
        }
    }

    pub fn install_logging(self) -> Option<cortexkit_log::Handle> {
        crate::logging::install_for(self.module_id())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstancePaths {
    pub data: PathBuf,
    pub store: PathBuf,
    pub config: PathBuf,
    /// The supervisor pins the build inside this instance-owned directory.
    pub pin: PathBuf,
}

/// thalamus-pi's operator configuration, `config.json` in its data folder. A missing file
/// and `{}` are the same; any field but `hosted_heads` is refused by name, and the OpenCode
/// mode's settings never apply here.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PiHeadsConfig {
    /// How listed heads are started. Without it no hosted head starts.
    #[serde(default)]
    pub hosted_heads: Option<HostedHeadsConfig>,
}

/// What thalamus-pi needs to start the Pi heads listed with
/// `ck-thalamus-harness pi-head add`. Each head's Pi gets an environment built from
/// nothing, so everything it needs from outside its own folders is named here.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostedHeadsConfig {
    /// The Pi executable, such as a release's `node_modules/.bin/pi`.
    pub pi: PathBuf,
    /// The folder holding the Node binary Pi runs on: the first `PATH` entry.
    pub node: PathBuf,
    /// Variables for the extensions Pi loads, such as the ones anthropic-auth reads to
    /// reach the vault, as `opencode2.hosts.env` gives them to the OpenCode 2 server's
    /// plugins.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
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

impl PiHeadsConfig {
    /// Read `path`, refusing a field this build doesn't know, a relative `pi` or `node`,
    /// and an `env` name the launch sets itself, each by name.
    pub fn read(path: &Path) -> Result<Self, crate::Error> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default())
            }
            Err(error) => return Err(format!("Pi heads config {}: {error}", path.display()).into()),
        };
        let config: Self = serde_json::from_slice(&bytes)
            .map_err(|error| format!("Pi heads config {}: {error}", path.display()))?;
        if let Some(hosted) = &config.hosted_heads {
            hosted.check()?;
        }
        Ok(config)
    }
}

impl HostedHeadsConfig {
    fn check(&self) -> Result<(), String> {
        for (field, path) in [("pi", &self.pi), ("node", &self.node)] {
            if !path.is_absolute() {
                return Err(format!(
                    "Pi heads config: hosted_heads.{field} must be an absolute path, not {}",
                    path.display()
                ));
            }
        }
        for name in self.env.keys() {
            if name.is_empty() || name.contains(['=', '\0']) {
                return Err(format!(
                    "Pi heads config: hosted_heads.env has {name:?}, which isn't a variable name"
                ));
            }
            if HEAD_LAUNCH_ENV.contains(&name.as_str()) {
                return Err(format!(
                    "Pi heads config: hosted_heads.env may not set {name}; the launch sets it"
                ));
            }
            if EXTENSION_LAUNCH_PREFIXES
                .iter()
                .any(|prefix| name.starts_with(prefix))
            {
                return Err(format!(
                    "Pi heads config: hosted_heads.env may not set {name}; the Thalamus extension would take its module-launched path instead of attaching"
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
        let path = std::env::var_os("THALAMUS_HARNESS_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| root.join("config.json"));
        Self::read_file(&path)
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

#[cfg(test)]
mod tests {
    use super::*;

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
        let refused = read(r#"{"vault_relay": {"enabled": true, "socket": "/tmp/x"}}"#)
            .unwrap_err();
        assert!(refused.contains("socket"), "{refused}");
    }

    fn read(text: &str) -> Result<PiHeadsConfig, String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(&path, text).unwrap();
        PiHeadsConfig::read(&path).map_err(|error| error.to_string())
    }

    #[test]
    fn pi_heads_config_takes_only_the_hosted_heads_section() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            PiHeadsConfig::read(&dir.path().join("absent.json")).unwrap(),
            PiHeadsConfig::default()
        );
        assert_eq!(read("{}").unwrap(), PiHeadsConfig::default());
        let config = read(
            r#"{"hosted_heads": {"pi": "/opt/pi/bin/pi", "node": "/opt/node/bin",
                "env": {"CLAUSTRUM_SUBC_CONNECTION": "/run/claustrum.json"}}}"#,
        )
        .unwrap();
        let hosted = config.hosted_heads.unwrap();
        assert_eq!(hosted.pi, Path::new("/opt/pi/bin/pi"));
        assert_eq!(hosted.node, Path::new("/opt/node/bin"));
        assert_eq!(
            hosted.env["CLAUSTRUM_SUBC_CONNECTION"],
            "/run/claustrum.json"
        );
        // `env` may be left out.
        assert!(read(r#"{"hosted_heads": {"pi": "/p", "node": "/n"}}"#)
            .unwrap()
            .hosted_heads
            .unwrap()
            .env
            .is_empty());
    }

    #[test]
    fn pi_heads_config_refuses_by_name() {
        for (text, named) in [
            (r#"{"opencode2": {}}"#, "opencode2"),
            (
                r#"{"hosted_heads": {"pi": "/p", "node": "/n", "extra": 1}}"#,
                "extra",
            ),
            (
                r#"{"hosted_heads": {"pi": "bin/pi", "node": "/n"}}"#,
                "hosted_heads.pi",
            ),
            (
                r#"{"hosted_heads": {"pi": "/p", "node": "node"}}"#,
                "hosted_heads.node",
            ),
            (
                r#"{"hosted_heads": {"pi": "/p", "node": "/n", "env": {"HOME": "/x"}}}"#,
                "HOME",
            ),
            (
                r#"{"hosted_heads": {"pi": "/p", "node": "/n", "env": {"PI_ANTHROPIC_AUTH_FILE": "/x"}}}"#,
                "PI_ANTHROPIC_AUTH_FILE",
            ),
            (
                r#"{"hosted_heads": {"pi": "/p", "node": "/n", "env": {"THALAMUS_BRIDGE_URL": "/x"}}}"#,
                "THALAMUS_BRIDGE_URL",
            ),
            (
                r#"{"hosted_heads": {"pi": "/p", "node": "/n", "env": {"THALAMUS_PI_VERSION": "1"}}}"#,
                "THALAMUS_PI_VERSION",
            ),
        ] {
            let error = read(text).unwrap_err();
            assert!(error.contains(named), "{text} refused as {error}");
        }
    }
}
