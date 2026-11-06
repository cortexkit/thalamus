//! The headless Claude Code process for one session: its private folder, its command line
//! and environment, the version check, and starting and stopping it.
//!
//! Claude Code runs as `claude -p` over stream-json with nothing of the machine's own
//! setup: an environment built from nothing but the session's private HOME, XDG and
//! config folders, and its model requests sent to the module's gateway with a secret of
//! this launch as their API key (the gateway knows the launch by it and sends the
//! account's credential on, so Claude Code never holds a real one). It offers the model
//! only the plan's tools, from the module's MCP server, under the plan's system text.
//! Every flag below was checked against `claude --help` of 2.1.318.
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use thalamus_harness::process_identity::{self as identity, OwnedAsyncChild, OwnedProcessGroup};
use tokio::io::AsyncReadExt;

/// The one Claude Code version the host runs: the session file's request journal and the
/// stream-json events it reads are internal to Claude Code and change between releases.
pub const PINNED_VERSION: &str = "2.1.318";

/// How long `claude --version` may take.
const VERSION_GRACE: Duration = Duration::from_secs(20);

/// Everything one start of a session's process needs.
#[derive(Clone, Debug)]
pub struct Spec {
    pub executable: PathBuf,
    /// The session's private folder: HOME, XDG folders, TMPDIR and Claude Code's config
    /// folder all live under it, and it outlives the process so `--resume` finds the
    /// session file again.
    pub folder: PathBuf,
    /// The project the session works in: the process's working directory.
    pub project: PathBuf,
    pub session: uuid::Uuid,
    /// Continue the session file Claude Code already wrote, rather than start one.
    pub resume: bool,
    pub model: String,
    /// The plan's system text, which replaces Claude Code's own system prompt.
    pub system: String,
    /// The `--mcp-config` value naming the module's MCP server.
    pub mcp_config: Value,
    /// The names Claude Code knows the plan's tools by, which it may call unasked.
    pub allowed_tools: Vec<String>,
    /// The mod Claude Code loads (`--plugin-dir`), when there is one.
    pub plugin: Option<PathBuf>,
    /// The loopback address of the module's gateway (`ANTHROPIC_BASE_URL`).
    pub gateway: String,
    /// This launch's secret, Claude Code's API key: the gateway takes a request only
    /// with the secret of the session it names, and never sends it upstream.
    pub launch_secret: String,
}

/// Claude Code's config folder inside a session's private folder.
pub fn config_dir(folder: &Path) -> PathBuf {
    folder.join("config")
}

/// Where Claude Code keeps session `session` of project `project`: its config folder's
/// `projects/<project path with every character but ASCII letters and digits made '-'>/
/// <session id>.jsonl`, as 2.1.318 names it.
pub fn session_file(folder: &Path, project: &Path, session: uuid::Uuid) -> PathBuf {
    let slug: String = project
        .to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    config_dir(folder)
        .join("projects")
        .join(slug)
        .join(format!("{session}.jsonl"))
}

impl Spec {
    /// Claude Code's arguments for this start.
    pub fn arguments(&self) -> Vec<String> {
        let mut args: Vec<String> = [
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            // No built-in tool: the plan's tools come from the module's MCP server alone.
            "--tools",
            "",
            "--strict-mcp-config",
            // No settings from the project's folder or the user's: a repository's own
            // `.claude/settings.json` must not add hooks or permissions to the session.
            "--setting-sources",
            "",
        ]
        .map(str::to_owned)
        .to_vec();
        args.extend([
            "--mcp-config".to_owned(),
            self.mcp_config.to_string(),
            "--system-prompt".to_owned(),
            self.system.clone(),
            // A tool call nobody allowed is refused, never asked about.
            "--permission-mode".to_owned(),
            "dontAsk".to_owned(),
        ]);
        if let Some(plugin) = &self.plugin {
            args.extend([
                "--plugin-dir".to_owned(),
                plugin.to_string_lossy().into_owned(),
            ]);
        }
        if !self.allowed_tools.is_empty() {
            // One comma-separated value: the option takes a list, and a value of its own
            // per name would swallow the next option's argument.
            args.extend(["--allowedTools".to_owned(), self.allowed_tools.join(",")]);
        }
        args.extend(["--model".to_owned(), self.model.clone()]);
        args.extend([
            if self.resume {
                "--resume"
            } else {
                "--session-id"
            }
            .to_owned(),
            self.session.to_string(),
        ]);
        args
    }

    /// Claude Code's whole environment for this start.
    pub fn environment(&self) -> BTreeMap<String, String> {
        let mut env = environment(&self.folder);
        env.insert("ANTHROPIC_BASE_URL".to_owned(), self.gateway.clone());
        env.insert("ANTHROPIC_API_KEY".to_owned(), self.launch_secret.clone());
        env
    }
}

/// The environment Claude Code runs under in `folder`, before a launch's gateway and
/// secret: nothing from the module's own, only the private folders and the switches that
/// keep Claude Code from compacting, updating or reporting anything, and what the
/// module's MCP server needs for the plan's tools to reach the model whole.
pub fn environment(folder: &Path) -> BTreeMap<String, String> {
    let home = folder.join("home");
    let path = |p: PathBuf| p.to_string_lossy().into_owned();
    let mut env = BTreeMap::from([
        ("PATH".to_owned(), "/usr/local/bin:/usr/bin:/bin".to_owned()),
        ("LANG".to_owned(), "C.UTF-8".to_owned()),
        ("HOME".to_owned(), path(home.clone())),
        ("XDG_CONFIG_HOME".to_owned(), path(home.join(".config"))),
        ("XDG_DATA_HOME".to_owned(), path(home.join(".local/share"))),
        ("XDG_STATE_HOME".to_owned(), path(home.join(".local/state"))),
        ("XDG_CACHE_HOME".to_owned(), path(home.join(".cache"))),
        ("TMPDIR".to_owned(), path(folder.join("tmp"))),
        ("CLAUDE_CONFIG_DIR".to_owned(), path(config_dir(folder))),
        // Neither `/compact` nor automatic compaction may run: this host doesn't serve
        // compaction, and a compaction Claude Code ran itself would rewrite the history
        // the runner holds.
        ("DISABLE_COMPACT".to_owned(), "1".to_owned()),
        // Write the request journal whatever Claude Code's own feature flags say: the
        // session's history is read from it.
        ("CLAUDE_CODE_ELEGANT_MEADOW".to_owned(), "1".to_owned()),
        ("DISABLE_AUTOUPDATER".to_owned(), "1".to_owned()),
        ("DISABLE_TELEMETRY".to_owned(), "1".to_owned()),
        ("DISABLE_ERROR_REPORTING".to_owned(), "1".to_owned()),
        (
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".to_owned(),
            "1".to_owned(),
        ),
    ]);
    env.extend(
        super::mcp::ENVIRONMENT
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned())),
    );
    env
}

/// Make `folder` and the folders Claude Code is pointed at, readable by this user alone.
pub fn prepare_folder(folder: &Path) -> std::io::Result<()> {
    let home = folder.join("home");
    for dir in [
        folder.to_path_buf(),
        home.clone(),
        home.join(".config"),
        home.join(".local/share"),
        home.join(".local/state"),
        home.join(".cache"),
        folder.join("tmp"),
        config_dir(folder),
    ] {
        std::fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

/// What `claude --version` prints for a version: `2.1.318 (Claude Code)`.
pub fn parse_version(output: &str) -> Option<&str> {
    output.trim().strip_suffix(" (Claude Code)")
}

/// Refuse `executable` unless it is Claude Code [`PINNED_VERSION`], asked under the same
/// private environment the sessions run under (in `folder`).
pub async fn check_version(executable: &Path, folder: &Path) -> Result<(), String> {
    prepare_folder(folder).map_err(|error| format!("Claude Code's folder: {error}"))?;
    let mut probe = tokio::process::Command::new(executable);
    probe
        .arg("--version")
        .current_dir(folder)
        .env_clear()
        .envs(environment(folder))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let output = tokio::time::timeout(VERSION_GRACE, async {
        let mut child =
            OwnedAsyncChild::spawn_watched_with(&mut probe, &[], identity::HostEnvironment::Clear)
                .map_err(|error| error.to_string())?;
        let mut stdout = child.stdout.take().ok_or("no stdout")?;
        let mut bytes = Vec::new();
        let (status, _) = tokio::try_join!(child.wait(), stdout.read_to_end(&mut bytes))
            .map_err(|error| error.to_string())?;
        Ok::<_, String>((status, bytes))
    })
    .await
    .map_err(|_| "claude --version didn't answer".to_owned())??;
    let text = String::from_utf8_lossy(&output.1);
    match parse_version(&text) {
        Some(PINNED_VERSION) if output.0.success() => Ok(()),
        _ => Err(format!(
            "{} is not Claude Code {PINNED_VERSION} (it says {:?})",
            executable.display(),
            text.trim()
        )),
    }
}

/// A started Claude Code: its stdin and stdout, and the authority to signal its group.
pub struct Started {
    pub stdin: tokio::process::ChildStdin,
    pub stdout: tokio::process::ChildStdout,
    pub group: OwnedProcessGroup,
    /// Waits for the process to exit and reaps it.
    pub child: OwnedAsyncChild,
}

/// Start Claude Code as `spec` says, in its own process group, watched so it stops when
/// the module does.
pub fn start(spec: &Spec) -> Result<Started, String> {
    prepare_folder(&spec.folder).map_err(|error| format!("Claude Code's folder: {error}"))?;
    let mut command = tokio::process::Command::new(&spec.executable);
    command
        .args(spec.arguments())
        .current_dir(&spec.project)
        .env_clear()
        .envs(spec.environment())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child =
        OwnedAsyncChild::spawn_watched_with(&mut command, &[], identity::HostEnvironment::Clear)
            .map_err(|error| format!("starting Claude Code: {error}"))?;
    let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        let _ = child.start_kill();
        return Err("Claude Code's stdio wasn't piped".into());
    };
    Ok(Started {
        stdin,
        stdout,
        group: child.group(),
        child,
    })
}

/// How long a stop waits after each step: closing stdin (Claude Code ends a headless
/// session when its input ends), then a polite signal, then a forced one.
pub const STOP_GRACE: Duration = Duration::from_secs(5);

/// Signal `group` with `signal`, reporting only whether something received it.
pub fn signal(group: &OwnedProcessGroup, signal: i32) -> bool {
    group.signal(signal).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(resume: bool) -> Spec {
        Spec {
            executable: "/opt/claude".into(),
            folder: "/data/claude-code/sessions/s".into(),
            project: "/work/project".into(),
            session: uuid::Uuid::nil(),
            resume,
            model: "claude-haiku-5-5".into(),
            system: "You are the plan runner.".into(),
            mcp_config: json!({"mcpServers": {"thalamus": {"type": "http", "url": "http://127.0.0.1:1/mcp"}}}),
            allowed_tools: vec!["mcp__thalamus__echo".into(), "mcp__thalamus__read".into()],
            plugin: Some("/data/claude-code/mod".into()),
            gateway: "http://127.0.0.1:4100".into(),
            launch_secret: "thalamus-launch-0123".into(),
        }
    }

    #[test]
    fn the_command_line_offers_only_the_plan() {
        let args = spec(false).arguments();
        let joined = args.join("\u{1}");
        for expected in [
            "-p",
            "--input-format\u{1}stream-json",
            "--output-format\u{1}stream-json",
            "--verbose",
            "--tools\u{1}\u{1}--strict-mcp-config\u{1}--setting-sources\u{1}\u{1}",
            "--system-prompt\u{1}You are the plan runner.",
            "--permission-mode\u{1}dontAsk",
            "--plugin-dir\u{1}/data/claude-code/mod",
            "--allowedTools\u{1}mcp__thalamus__echo,mcp__thalamus__read",
            "--model\u{1}claude-haiku-5-5",
            "--session-id\u{1}00000000-0000-0000-0000-000000000000",
        ] {
            assert!(joined.contains(expected), "{expected:?} in {args:?}");
        }
        let at = args.iter().position(|a| a == "--mcp-config").unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&args[at + 1]).unwrap(),
            spec(false).mcp_config
        );
        let resumed = spec(true).arguments();
        assert!(resumed
            .join(" ")
            .contains("--resume 00000000-0000-0000-0000-000000000000"));
        assert!(!resumed.contains(&"--session-id".to_owned()));
    }

    #[test]
    fn the_environment_is_built_from_nothing() {
        let env = spec(false).environment();
        assert_eq!(env["HOME"], "/data/claude-code/sessions/s/home");
        assert_eq!(
            env["CLAUDE_CONFIG_DIR"],
            "/data/claude-code/sessions/s/config"
        );
        assert_eq!(env["TMPDIR"], "/data/claude-code/sessions/s/tmp");
        assert!(env["XDG_CONFIG_HOME"].starts_with("/data/claude-code/sessions/s/home"));
        assert_eq!(env["ANTHROPIC_BASE_URL"], "http://127.0.0.1:4100");
        assert_eq!(env["DISABLE_COMPACT"], "1");
        assert_eq!(env["CLAUDE_CODE_ELEGANT_MEADOW"], "1");
        assert_eq!(env["DISABLE_AUTOUPDATER"], "1");
        assert_eq!(env["ANTHROPIC_API_KEY"], "thalamus-launch-0123");
        for (name, value) in crate::claude_code::mcp::ENVIRONMENT {
            assert_eq!(env[*name], *value, "{name}");
        }
        // Nothing of the module's own environment reaches Claude Code.
        for name in [
            "USER",
            "SSH_AUTH_SOCK",
            "ANTHROPIC_AUTH_TOKEN",
            "CLAUDE_CODE_OAUTH_TOKEN",
        ] {
            assert!(!env.contains_key(name), "{name}");
        }
    }

    #[test]
    fn session_files_are_named_as_claude_code_names_them() {
        // The capture's own path: /tmp/ccx/cwd became `-tmp-ccx-cwd`.
        assert_eq!(
            session_file(
                Path::new("/f"),
                Path::new("/tmp/ccx/cwd"),
                "7301f099-9c3b-4b76-80af-c0cd2eab8105".parse().unwrap()
            ),
            Path::new("/f/config/projects/-tmp-ccx-cwd/7301f099-9c3b-4b76-80af-c0cd2eab8105.jsonl")
        );
        assert_eq!(parse_version("2.1.318 (Claude Code)\n"), Some("2.1.318"));
        assert_eq!(parse_version("2.1.319"), None);
    }
}
