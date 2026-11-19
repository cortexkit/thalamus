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

pub mod billing;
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
    /// Refuse a configuration naming a version other than the pinned one, or a relative
    /// executable path, each by name. A problem with the plugin isn't refused here: it
    /// costs Claude Code sessions only, never the module's other hosts
    /// ([`Config::plugin_problem`]).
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

/// The `claude_code` section of the module's configuration file, when there is one: the
/// file `THALAMUS_HARNESS_CONFIG` names, or `config.json` in the module's data folder.
/// Other sections are not read here. A plugin Claude Code can't load is logged, and
/// leaves the section in place: its sessions are refused, naming the problem.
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
            if let Some(problem) = config.plugin_problem() {
                tracing::error!(target: "lifecycle", %problem,
                    "Claude Code's mod can't be loaded; its sessions are refused");
            }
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
            fork_tools: false,
        };
        assert!(config("2.1.328").check().is_ok());
        assert!(config("2.1.318").check().unwrap_err().contains("2.1.328"));
        let relative = Config {
            executable: "claude".into(),
            ..config("2.1.328")
        };
        assert!(relative.check().unwrap_err().contains("executable"));
    }

    /// A plugin Claude Code can't load (none set, a relative path, or a folder without
    /// `hooks/hooks.json`) never stops the module: the configuration still loads, and
    /// the problem is named for the host to refuse its sessions with.
    #[test]
    fn a_plugin_claude_code_cannot_load_is_named_and_never_refuses_the_configuration() {
        let root = tempfile::tempdir().unwrap();
        let staged = root.path().join("staged");
        std::fs::create_dir_all(staged.join("hooks")).unwrap();
        let empty = root.path().join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        let load = |plugin: Option<&str>| {
            let mut section =
                serde_json::json!({"executable": "/opt/claude", "version": "2.1.328"});
            if let Some(plugin) = plugin {
                section["plugin"] = plugin.into();
            }
            std::fs::write(
                root.path().join("config.json"),
                serde_json::json!({"claude_code": section}).to_string(),
            )
            .unwrap();
            configured(root.path())
                .expect("a plugin problem leaves the configuration loadable")
                .expect("the section is read")
        };
        let problem = |plugin: Option<&str>| load(plugin).plugin_problem();
        assert!(!load(None).fork_tools);
        assert!(problem(None)
            .unwrap()
            .contains("claude_code.plugin isn't set"));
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
