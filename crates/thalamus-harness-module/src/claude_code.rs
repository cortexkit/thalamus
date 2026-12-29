//! Claude Code sessions hosted on the runner.
//!
//! Each session runs as its own headless `claude -p` process driven over stream-json. The
//! module serves the plan's tools to it over one MCP server, and every model request it
//! makes goes through the module's loopback gateway, which owns the request's bytes on the
//! way to Anthropic. Its history is read from Claude Code's own session file (the request
//! journal Claude Code writes there), never copied.
use serde::Deserialize;
use std::path::PathBuf;

pub mod billing;
pub(crate) mod content;
pub(crate) mod fork;
pub mod gateway;
pub mod host;
pub mod journal;
pub mod mcp;
pub mod process;
pub mod spend_gate;
pub mod stream;
pub mod tool_names;

/// The harness name Claude Code sessions carry on the wire and in the store.
pub use crate::runner::host::CLAUDE_CODE as HARNESS;

/// Models for which older hosts cannot honor every requested effort level.
pub(crate) const EFFORT_56_MODELS: [&str; 2] = ["claude-opus-5-6", "claude-sonnet-5-6"];

/// The `claude_code` section of the module's configuration file.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The Claude Code executable: the platform package's native `claude` binary.
    pub executable: PathBuf,
    /// The release declared by the deployment. The executable is checked separately
    /// before launch so it can be swapped for another supported release during rollback.
    pub version: String,
    /// The mod Claude Code loads (`claude-code-plugin/thalamus`, staged with the module).
    /// Without it, Claude Code's own injections (the project's instruction files, the
    /// environment and git block, the date) would reach the model, so no session runs
    /// until it is set ([`Config::plugin_problem`]).
    #[serde(default)]
    pub plugin: Option<PathBuf>,
    /// Allow quick questions to use the selected read-only tools from their head's request.
    #[serde(default)]
    pub fork_tools: bool,
}

impl Config {
    /// Refuse a configuration naming an unsupported version, or a relative
    /// executable path, each by name. A problem with the plugin isn't refused here: it
    /// costs Claude Code sessions only, never the module's other hosts
    /// ([`Config::plugin_problem`]).
    pub fn check(&self) -> Result<(), String> {
        if !process::SUPPORTED_VERSIONS.contains(&self.version.as_str()) {
            return Err(format!(
                "claude_code.version is {:?}; this module runs Claude Code {} only",
                self.version,
                process::SUPPORTED_VERSIONS.join(" or ")
            ));
        }
        if !self.executable.is_absolute() {
            return Err("claude_code.executable must be an absolute path".into());
        }
        Ok(())
    }

    /// Why Claude Code can't load the module's mod, if it can't: no `plugin` is set, it
    /// isn't an absolute path, or the folder it names holds no `hooks/hooks.json`. Every
    /// Claude Code session is refused while there is one.
    pub fn plugin_problem(&self) -> Option<String> {
        let Some(plugin) = &self.plugin else {
            return Some(
                "claude_code.plugin isn't set: Claude Code runs only with the module's mod".into(),
            );
        };
        if !plugin.is_absolute() {
            return Some("claude_code.plugin must be an absolute path".into());
        }
        let hooks = plugin.join("hooks").join("hooks.json");
        if !hooks.is_file() {
            return Some(format!(
                "claude_code.plugin {} holds no hooks/hooks.json",
                plugin.display()
            ));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_configuration_naming_an_unsupported_version_is_refused() {
        let config = |version: &str| Config {
            executable: crate::tests::absolute_path("/opt/claude"),
            version: version.into(),
            plugin: None,
            fork_tools: false,
        };
        assert!(config("2.1.330").check().is_ok());
        assert!(config("2.1.331").check().is_ok());
        assert!(config("2.1.332").check().is_ok());
        assert!(config("2.1.335").check().is_ok());
        assert!(config("2.1.336").check().is_ok());
        assert!(config("2.1.337").check().is_ok());
        assert!(config("2.1.341").check().is_ok());
        assert!(config("2.1.346").check().is_ok());
        assert!(config("2.1.347").check().is_ok());
        assert!(config("2.1.348").check().is_ok());
        assert!(config("2.1.349").check().is_ok());
        assert!(config("2.1.350").check().is_ok());
        assert!(config("2.1.351").check().is_ok());
        assert!(config("2.1.352").check().is_ok());
        assert!(config("2.1.353").check().is_ok());
        assert!(config("2.1.354").check().is_ok());
        assert!(config("2.1.355").check().is_ok());
        assert!(config("2.1.356").check().is_ok());
        assert!(config("2.1.357").check().is_ok());
        assert!(config("2.1.358").check().is_ok());
        assert!(config("2.1.318").check().unwrap_err().contains("2.1.332"));
        let relative = Config {
            executable: "claude".into(),
            ..config("2.1.331")
        };
        assert!(relative.check().unwrap_err().contains("executable"));
    }

    /// An invalid override (a relative path or a folder without `hooks/hooks.json`)
    /// never stops the module: the configuration still loads, and
    /// the problem is named for the host to refuse its sessions with.
    #[test]
    fn a_plugin_claude_code_cannot_load_is_named_and_never_refuses_the_configuration() {
        let root = tempfile::tempdir().unwrap();
        let staged = root.path().join("staged");
        std::fs::create_dir_all(staged.join("hooks")).unwrap();
        let empty = root.path().join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        let load = |plugin: Option<&str>| {
            let mut section = serde_json::json!({"executable": crate::tests::absolute_path("/opt/claude"), "version": "2.1.331"});
            if let Some(plugin) = plugin {
                section["plugin"] = plugin.into();
            }
            std::fs::write(
                root.path().join("config.json"),
                serde_json::json!({"format": 2, "claude_code": section}).to_string(),
            )
            .unwrap();
            crate::config::tests::at(root.path())
                .claude_code
                .clone()
                .expect("the section is read")
        };
        let problem = |plugin: Option<&str>| load(plugin).plugin_problem();
        assert!(load(None).fork_tools);
        assert_eq!(
            load(None).plugin,
            Some(crate::runtime_trees::RuntimeTree::ClaudeCode.folder(root.path()))
        );
        assert!(problem(Some("claude-code-plugin"))
            .unwrap()
            .contains("absolute"));
        let missing = problem(Some(empty.to_str().unwrap())).unwrap();
        assert!(missing.contains("hooks/hooks.json"), "{missing}");
        assert!(missing.contains(empty.to_str().unwrap()), "{missing}");
        std::fs::write(staged.join("hooks/hooks.json"), "{}").unwrap();
        assert_eq!(problem(Some(staged.to_str().unwrap())), None);
    }
}
