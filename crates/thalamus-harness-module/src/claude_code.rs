//! Claude Code sessions hosted on the runner.
//!
//! Each session runs as its own headless `claude -p` process driven over stream-json. The
//! module serves the plan's tools to it over one MCP server, and every model request it
//! makes goes through the module's loopback gateway, which owns the request's bytes on the
//! way to Anthropic. Its history is read from Claude Code's own session file (the request
//! journal Claude Code writes there), never copied. The design and the measurements behind
//! it are in `.cortexkit/internal-docs/designs/claude-code-runner.md`.
use serde::Deserialize;
use std::path::PathBuf;

pub mod gateway;
pub mod host;
pub mod journal;
pub mod mcp;
pub mod process;
pub mod stream;
pub mod tool_names;

/// The harness name Claude Code sessions carry on the wire and in the store.
pub const HARNESS: &str = "claude-code";

/// The `claude_code` section of the module's configuration file.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The Claude Code executable: the platform package's native `claude` binary.
    pub executable: PathBuf,
    /// The version `executable` is, which must be [`process::PINNED_VERSION`]; the
    /// executable itself is asked again before a session's process starts.
    pub version: String,
    /// The mod Claude Code loads (`claude-code-plugin/thalamus`, staged with the module).
    /// Without one, Claude Code's own injections stay in its requests.
    #[serde(default)]
    pub plugin: Option<PathBuf>,
}

impl Config {
    /// Refuse a configuration naming a version other than the pinned one, or relative
    /// paths, each by name.
    pub fn check(&self) -> Result<(), String> {
        if self.version != process::PINNED_VERSION {
            return Err(format!(
                "claude_code.version is {:?}; this module runs Claude Code {} only",
                self.version,
                process::PINNED_VERSION
            ));
        }
        if !self.executable.is_absolute() {
            return Err("claude_code.executable must be an absolute path".into());
        }
        if self
            .plugin
            .as_ref()
            .is_some_and(|plugin| !plugin.is_absolute())
        {
            return Err("claude_code.plugin must be an absolute path".into());
        }
        Ok(())
    }
}

/// The `claude_code` section of the module's configuration file, when there is one: the
/// file `THALAMUS_HARNESS_CONFIG` names, or `config.json` in the module's data folder.
/// Other sections are not read here.
pub fn configured(root: &std::path::Path) -> Result<Option<Config>, crate::Error> {
    let path = std::env::var_os("THALAMUS_HARNESS_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("config.json"));
    if !path.exists() {
        return Ok(None);
    }
    let file: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    match file.get("claude_code") {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(section) => {
            let config: Config = serde_json::from_value(section.clone())?;
            config.check()?;
            Ok(Some(config))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_configuration_naming_another_version_is_refused() {
        let config = |version: &str| Config {
            executable: "/opt/claude".into(),
            version: version.into(),
            plugin: None,
        };
        assert!(config("2.1.318").check().is_ok());
        assert!(config("2.1.319").check().unwrap_err().contains("2.1.318"));
        let relative = Config {
            executable: "claude".into(),
            ..config("2.1.318")
        };
        assert!(relative.check().unwrap_err().contains("executable"));
    }
}
