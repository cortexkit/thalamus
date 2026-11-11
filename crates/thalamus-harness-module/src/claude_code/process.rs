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
    /// The plan's system text, which replaces Claude Code's own system prompt. It reaches
    /// Claude Code in a file of the session's private folder ([`system_prompt_file`]),
    /// never on the command line, which any local user can read and whose length the
    /// system caps.
    pub system: String,
    /// The MCP configuration naming the module's MCP server. It carries the session's
    /// token, so it too goes in a private file ([`mcp_config_file`]).
    pub mcp_config: Value,
    /// The `--allowedTools` rules: the tools Claude Code may call unasked. The host allows
    /// every tool of the module's MCP server ([`super::tool_names::SERVER_RULE`]).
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

/// The file a start's MCP configuration is written to (`--mcp-config`), readable by this
/// user alone.
pub fn mcp_config_file(folder: &Path) -> PathBuf {
    folder.join("mcp-config.json")
}

/// The file a start's system text is written to (`--system-prompt-file`), readable by
/// this user alone.
pub fn system_prompt_file(folder: &Path) -> PathBuf {
    folder.join("system-prompt.txt")
}

/// The environment variable naming the session's run selection file
/// ([`run_selection_file`]) to the module's mod, whose `turn.step` hook reads it.
pub const RUN_SELECTION_ENV: &str = "THALAMUS_RUN_SELECTION";

/// The file holding the model and effort of the session's newest run, which the host
/// rewrites before each run's prompt goes to stdin and the mod's `turn.step` hook reads on
/// every model request ([`write_run_selection`]). Readable by this user alone.
pub fn run_selection_file(folder: &Path) -> PathBuf {
    folder.join("run-selection.json")
}

/// Replace the session's run selection file with `selection`. The file is written beside
/// its place and then renamed into it, so the hook never reads half of one.
pub fn write_run_selection(folder: &Path, selection: &Value) -> std::io::Result<()> {
    let path = run_selection_file(folder);
    let written = folder.join("run-selection.json.new");
    write_private(&written, selection.to_string().as_bytes())?;
    std::fs::rename(&written, &path)
}

/// Write `bytes` to `path`, readable and writable by this user alone.
fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        options.mode(0o600);
        let mut file = options.open(path)?;
        // A file an earlier start left keeps its own mode; it is narrowed all the same.
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        file.write_all(bytes)
    }
    #[cfg(not(unix))]
    options.open(path)?.write_all(bytes)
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

/// The private folder of the session whose Claude Code session file is `file`, when `file`
/// is where [`session_file`] puts one: `<folder>/config/projects/<project>/<id>.jsonl`.
pub fn session_folder(file: &Path) -> Option<PathBuf> {
    let projects = file.parent()?.parent()?;
    let config = projects.parent()?;
    let laid_out = file.extension()? == "jsonl"
        && projects.file_name()? == "projects"
        && config_dir(config.parent()?) == config;
    laid_out.then(|| config.parent().map(Path::to_path_buf))?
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
            mcp_config_file(&self.folder).to_string_lossy().into_owned(),
            "--system-prompt-file".to_owned(),
            system_prompt_file(&self.folder)
                .to_string_lossy()
                .into_owned(),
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

    /// Write the files the command line names: the MCP configuration and the system text.
    pub fn write_launch_files(&self) -> std::io::Result<()> {
        write_private(
            &mcp_config_file(&self.folder),
            self.mcp_config.to_string().as_bytes(),
        )?;
        write_private(&system_prompt_file(&self.folder), self.system.as_bytes())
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
        // Where the mod reads each run's model and effort ([`run_selection_file`]).
        (
            RUN_SELECTION_ENV.to_owned(),
            path(run_selection_file(folder)),
        ),
        // Claude Code never compacts on its own: a compaction it ran itself would rewrite
        // the history the runner holds. `/compact` stays a command, so the host can write
        // the runner's compaction markers through it. A person's `/compact` never reaches
        // it as one: the host escapes a prompt Claude Code would take for a command
        // ([`super::stream::prompt_text`]). `DISABLE_COMPACT` would turn the runner's
        // `/compact` line into text the model reads instead.
        ("DISABLE_AUTO_COMPACT".to_owned(), "1".to_owned()),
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

/// A started Claude Code: its stdin and stdout, the authority to signal its group, and
/// what it writes to stderr.
pub struct Started {
    pub stdin: tokio::process::ChildStdin,
    pub stdout: tokio::process::ChildStdout,
    pub group: OwnedProcessGroup,
    /// Waits for the process to exit and reaps it.
    pub child: OwnedAsyncChild,
    pub stderr: StderrTail,
}

/// How much of what a process wrote to stderr is kept: its last 16 KiB.
pub const STDERR_TAIL: usize = 16 * 1024;

/// The last [`STDERR_TAIL`] bytes a process wrote to stderr, kept while it runs, so what
/// it said before a crash or a refused start can be logged when it exits.
pub struct StderrTail {
    kept: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<u8>>>,
    first: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    reader: tokio::task::JoinHandle<()>,
}

impl StderrTail {
    /// Read `stderr` until it closes, keeping only its tail.
    pub fn follow(mut stderr: impl tokio::io::AsyncRead + Unpin + Send + 'static) -> Self {
        let kept = std::sync::Arc::new(std::sync::Mutex::new(
            std::collections::VecDeque::with_capacity(STDERR_TAIL),
        ));
        let into = kept.clone();
        let first = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let first_into = first.clone();
        let reader = tokio::spawn(async move {
            let mut chunk = [0u8; 4096];
            while let Ok(read @ 1..) = stderr.read(&mut chunk).await {
                let mut first = first_into.lock().unwrap_or_else(|p| p.into_inner());
                if first.len() < STDERR_TAIL && !first.contains(&b'\n') {
                    let end = chunk[..read]
                        .iter()
                        .position(|byte| *byte == b'\n')
                        .map_or(read, |at| at + 1);
                    let remaining = STDERR_TAIL - first.len();
                    first.extend_from_slice(&chunk[..end.min(remaining)]);
                }
                let mut kept = into.lock().unwrap_or_else(|p| p.into_inner());
                kept.extend(&chunk[..read]);
                let excess = kept.len().saturating_sub(STDERR_TAIL);
                kept.drain(..excess);
            }
        });
        Self {
            kept,
            first,
            reader,
        }
    }

    /// What the process wrote last: read once its stderr closed, or once `wait` passed
    /// (a child it left running may hold stderr open after it exited).
    pub async fn finish(self, wait: Duration) -> String {
        self.finish_with_first(wait).await.0
    }

    /// The diagnostic tail and the first stderr line, retained independently so a long
    /// policy diagnostic cannot displace the refusal's reason.
    pub async fn finish_with_first(mut self, wait: Duration) -> (String, String) {
        let _ = tokio::time::timeout(wait, &mut self.reader).await;
        self.reader.abort();
        let kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        let (front, back) = kept.as_slices();
        let tail = String::from_utf8_lossy(&[front, back].concat()).into_owned();
        let first = self.first.lock().unwrap_or_else(|p| p.into_inner());
        (tail, String::from_utf8_lossy(&first).trim_end().to_owned())
    }
}

/// Start Claude Code as `spec` says, in its own process group, watched so it stops when
/// the module does.
pub fn start(spec: &Spec) -> Result<Started, String> {
    prepare_folder(&spec.folder).map_err(|error| format!("Claude Code's folder: {error}"))?;
    spec.write_launch_files()
        .map_err(|error| format!("Claude Code's launch files: {error}"))?;
    let mut command = tokio::process::Command::new(&spec.executable);
    command
        .args(spec.arguments())
        .current_dir(&spec.project)
        .env_clear()
        .envs(spec.environment())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child =
        OwnedAsyncChild::spawn_watched_with(&mut command, &[], identity::HostEnvironment::Clear)
            .map_err(|error| format!("starting Claude Code: {error}"))?;
    let (Some(stdin), Some(stdout), Some(stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        let _ = child.start_kill();
        return Err("Claude Code's stdio wasn't piped".into());
    };
    Ok(Started {
        stdin,
        stdout,
        group: child.group(),
        child,
        stderr: StderrTail::follow(stderr),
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
pub(crate) mod tests {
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
            mcp_config: json!({"mcpServers": {"thalamus": {"type": "http", "url": "http://127.0.0.1:1/mcp",
                "headers": {"x-thalamus-session-token": "token-0123"}}}}),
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
            "--system-prompt-file\u{1}/data/claude-code/sessions/s/system-prompt.txt",
            "--mcp-config\u{1}/data/claude-code/sessions/s/mcp-config.json",
            "--permission-mode\u{1}dontAsk",
            "--plugin-dir\u{1}/data/claude-code/mod",
            "--allowedTools\u{1}mcp__thalamus__echo,mcp__thalamus__read",
            "--model\u{1}claude-haiku-5-5",
            "--session-id\u{1}00000000-0000-0000-0000-000000000000",
        ] {
            assert!(joined.contains(expected), "{expected:?} in {args:?}");
        }
        let resumed = spec(true).arguments();
        assert!(resumed
            .join(" ")
            .contains("--resume 00000000-0000-0000-0000-000000000000"));
        assert!(!resumed.contains(&"--session-id".to_owned()));
    }

    /// The command line, which any local user can read, carries neither the session's MCP
    /// token nor the plan's system text: both go in files of the session's private folder,
    /// readable by this user alone.
    #[test]
    fn the_command_line_carries_neither_the_token_nor_the_system_text() {
        let dir = tempfile::tempdir().unwrap();
        let spec = Spec {
            folder: dir.path().join("s"),
            ..spec(false)
        };
        let args = spec.arguments().join(" ");
        assert!(!args.contains("token-0123"), "{args}");
        assert!(!args.contains("You are the plan runner."), "{args}");
        prepare_folder(&spec.folder).unwrap();
        spec.write_launch_files().unwrap();
        let config: Value =
            serde_json::from_slice(&std::fs::read(mcp_config_file(&spec.folder)).unwrap()).unwrap();
        assert_eq!(config, spec.mcp_config);
        assert_eq!(
            std::fs::read_to_string(system_prompt_file(&spec.folder)).unwrap(),
            "You are the plan runner."
        );
        #[cfg(unix)]
        for file in [
            mcp_config_file(&spec.folder),
            system_prompt_file(&spec.folder),
        ] {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{}", file.display());
        }
    }

    /// A shell script at `dir/name` running `body`, standing in for Claude Code.
    pub(crate) fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    /// [`start`] `spec`, trying again while the script was just written: another test's
    /// process started meanwhile may still hold it open for writing (`ETXTBSY`).
    pub(crate) async fn start_script(spec: &Spec) -> Started {
        for _ in 0..50 {
            match start(spec) {
                Ok(started) => return started,
                Err(error) if error.contains("busy") => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(error) => panic!("{error}"),
            }
        }
        panic!("the script stayed busy");
    }

    /// A spec starting `executable` with `dir` as its folder and project.
    pub(crate) fn script_spec(dir: &Path, executable: PathBuf) -> Spec {
        Spec {
            executable,
            folder: dir.join("folder"),
            project: dir.to_path_buf(),
            ..spec(false)
        }
    }

    /// What a process wrote to stderr is kept, its last [`STDERR_TAIL`] bytes, for its exit
    /// to report.
    #[tokio::test]
    async fn a_process_that_exits_leaves_the_tail_of_its_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let executable = script(
            dir.path(),
            "claude",
            "head -c 40000 /dev/zero | tr '\\0' x >&2\necho 'boom: no credentials' >&2\nexit 3",
        );
        let mut started = start_script(&script_spec(dir.path(), executable)).await;
        let status = started.child.wait().await.unwrap();
        assert_eq!(status.code(), Some(3));
        let tail = started.stderr.finish(Duration::from_secs(5)).await;
        assert!(tail.ends_with("boom: no credentials\n"), "{tail:?}");
        assert_eq!(tail.len(), STDERR_TAIL);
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
        assert_eq!(
            env[RUN_SELECTION_ENV],
            "/data/claude-code/sessions/s/run-selection.json"
        );
        assert!(env["XDG_CONFIG_HOME"].starts_with("/data/claude-code/sessions/s/home"));
        assert_eq!(env["ANTHROPIC_BASE_URL"], "http://127.0.0.1:4100");
        // Claude Code never compacts by itself, and `/compact` stays a command for the
        // host's markers: `DISABLE_COMPACT` would turn the marker line into model text.
        assert_eq!(env["DISABLE_AUTO_COMPACT"], "1");
        assert!(!env.contains_key("DISABLE_COMPACT"));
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
        assert_eq!(
            session_folder(&session_file(
                Path::new("/f/s"),
                Path::new("/tmp/ccx/cwd"),
                uuid::Uuid::nil()
            )),
            Some(PathBuf::from("/f/s"))
        );
        for other in [
            "/f/s/config/projects/p/x.json",
            "/f/s/config/other/p/x.jsonl",
            "/f/s/home/projects/p/x.jsonl",
            "projects/p/x.jsonl",
            "x.jsonl",
        ] {
            assert_eq!(session_folder(Path::new(other)), None, "{other}");
        }
        assert_eq!(parse_version("2.1.318 (Claude Code)\n"), Some("2.1.318"));
        assert_eq!(parse_version("2.1.319"), None);
    }
}
