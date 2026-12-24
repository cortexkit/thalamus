use crate::claude_code::{
    mcp,
    process::{self as contained, Child, ChildStdin, ChildStdout},
};
use crate::native_tools::UNDECLARED_REPLY_MS;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;
use thalamus_harness::process_identity as identity;

use super::hook;
use crate::harness_programs::Hold;

pub(super) fn home(folder: &Path) -> PathBuf {
    folder.join("home")
}

pub(super) fn cwd(folder: &Path) -> PathBuf {
    for_agent(&home(folder)).join("workspace")
}

/// `path` as the agent and its hook command are given it. The module resolves its data
/// folder when it starts, and a resolved path on Windows is spelled `\\?\C:\…`. Programs
/// that take apart a path themselves don't know that spelling.
pub(super) fn for_agent(path: &Path) -> PathBuf {
    #[cfg(windows)]
    if let Some(path) = path.to_str() {
        return contained::ordinary_windows_path(path).into_owned().into();
    }
    path.to_owned()
}

fn directories(folder: &Path) -> BTreeMap<String, PathBuf> {
    let home = home(folder);
    let mut dirs = BTreeMap::from([
        ("HOME".to_owned(), home.clone()),
        ("GEMINI_HOME".to_owned(), home.join(".gemini")),
        ("XDG_CONFIG_HOME".to_owned(), home.join(".config")),
        ("XDG_DATA_HOME".to_owned(), home.join(".local/share")),
        ("XDG_STATE_HOME".to_owned(), home.join(".local/state")),
        ("XDG_CACHE_HOME".to_owned(), home.join(".cache")),
        ("TMPDIR".to_owned(), folder.join("tmp")),
    ]);
    if cfg!(windows) {
        dirs.extend([
            ("USERPROFILE".to_owned(), home.clone()),
            ("APPDATA".to_owned(), home.join("AppData/Roaming")),
            ("LOCALAPPDATA".to_owned(), home.join("AppData/Local")),
            ("TEMP".to_owned(), folder.join("tmp")),
            ("TMP".to_owned(), folder.join("tmp")),
        ]);
    }
    dirs
}

pub(super) fn private_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
    }
    #[cfg(windows)]
    {
        broca_owner_only::create_dir_all(path)?;
        broca_owner_only::repair(path)
    }
}

fn environment(folder: &Path, gateway: bool) -> BTreeMap<String, String> {
    let mut env: BTreeMap<_, _> = directories(folder)
        .into_iter()
        .map(|(name, path)| (name, for_agent(&path).to_string_lossy().into_owned()))
        .collect();
    #[cfg(unix)]
    env.extend([
        ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
        ("LANG".to_owned(), "C.UTF-8".to_owned()),
    ]);
    #[cfg(windows)]
    contained::windows::set_system_environment(&mut env);
    if gateway {
        env.insert("AGY_ACP_ENABLE_GATEWAY_AUTH".to_owned(), "1".to_owned());
    }
    env
}

pub(super) struct Spec<'a> {
    pub executable: &'a Path,
    pub folder: &'a Path,
    pub id: uuid::Uuid,
    pub system: &'a str,
    pub tools: &'a [Value],
    /// The longest time that the plan's own checks of a call may take before it runs.
    pub check_wait: Duration,
    /// The session was started without tools (`tools: []`).
    pub no_tools: bool,
    pub mcp_url: &'a str,
    pub mcp_token: &'a str,
    pub module: &'a Path,
    pub gateway: bool,
}

/// The custom agent of the chat whose folder is named by `id`.
fn agent_name(id: uuid::Uuid) -> String {
    format!("thalamus-{}", id.simple())
}

fn agent_header(id: uuid::Uuid) -> String {
    format!(
        "---\nname: {}\ndescription: Thalamus session\nmainAgent: true\nsubagent: false\ntools: []\nmodel: inherit\n---\n\n",
        agent_name(id)
    )
}

fn agent_file(folder: &Path, id: uuid::Uuid) -> PathBuf {
    home(folder)
        .join(".gemini/config/agents")
        .join(format!("{}.md", agent_name(id)))
}

/// The plan text that the chat in `folder`, which is named by `id`, started with. `None`
/// when no agent file holds it.
pub(super) fn start_text(folder: &Path, id: uuid::Uuid) -> io::Result<Option<String>> {
    match std::fs::read_to_string(agent_file(folder, id)) {
        Ok(written) => Ok(written.strip_prefix(&agent_header(id)).map(str::to_owned)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Write the agent file of a chat that started with `text`, for the folder named by `id`.
pub(super) fn write_start_text(folder: &Path, id: uuid::Uuid, text: &str) -> io::Result<()> {
    let file = agent_file(folder, id);
    private_dir(file.parent().expect("an agent file is in a folder"))?;
    contained::write_private(&file, format!("{}{text}", agent_header(id)).as_bytes())
}

/// Refuses while an agent of the chat in `folder` runs, or may.
pub(super) fn proven_idle(folder: &Path) -> Result<(), String> {
    match contained::earlier_launch(folder)? {
        Some(record) if !identity::proven_gone(&record) => {
            Err("Antigravity still runs for this chat".into())
        }
        _ => Ok(()),
    }
}

impl Spec<'_> {
    fn agent(&self) -> String {
        agent_name(self.id)
    }

    #[cfg(test)]
    fn agent_header(&self) -> String {
        agent_header(self.id)
    }

    /// Write the launch's files, answering the plan text the custom agent file holds.
    ///
    /// The agent reads that file only at `session/new` and keeps its text with the
    /// conversation: a resumed or reloaded session keeps the text it started with,
    /// whatever the file says then. So the file is written once, for the session's first
    /// launch, and a later launch of the same session leaves it as it is. The module's
    /// gateway renders the plan in effect over the text answered here, which is the text
    /// every request of the session carries ([`super::gateway::system`]).
    fn prepare(&self) -> io::Result<(McpConfigFile, String)> {
        private_dir(self.folder)?;
        for dir in directories(self.folder).values() {
            private_dir(dir)?;
        }
        // ACP discovers workspace customizations independently of the global config.
        // Keep its workspace private; only the module's tools see the project scope.
        private_dir(&cwd(self.folder))?;
        // The agent loads MCP settings at startup, from its private GEMINI_HOME.
        // Build them from the admitted tools whenever the host launches a process.
        let config = home(self.folder).join(".gemini/config");
        private_dir(&config)?;
        let start_text = match start_text(self.folder, self.id)? {
            Some(text) => text,
            None => {
                write_start_text(self.folder, self.id, self.system)?;
                self.system.to_owned()
            }
        };
        let mcp_config = write_tool_config(
            self.folder,
            self.tools,
            self.check_wait,
            self.no_tools,
            self.mcp_url,
            self.mcp_token,
            self.module,
        )?;
        Ok((McpConfigFile(mcp_config), start_text))
    }

    /// `hold` keeps the program from being removed until the process is proven gone.
    pub async fn start(
        &self,
        hold: Hold,
    ) -> Result<(Process, String, ChildStdin, ChildStdout), String> {
        // Do not race a supervisor retiring the previous process against a new reader of
        // the same agent database. PID reuse is not proof that the old launch is alive.
        if let Some(record) = contained::earlier_launch(self.folder)? {
            let deadline = tokio::time::Instant::now() + contained::STOP_GRACE * 3;
            while !identity::proven_gone(&record) {
                if tokio::time::Instant::now() >= deadline {
                    return Err("the previous Antigravity launch has not exited".into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        let (mcp_config, start_text) = self.prepare().map_err(|error| error.to_string())?;
        let agent = self.agent();
        let args = [
            "acp",
            "--process-per-session",
            "--agent",
            &agent,
            "--disable-telemetry",
            "--include-default-customizations=false",
        ];
        let env = environment(self.folder, self.gateway);
        #[cfg(unix)]
        let (child, stdin, stdout) = {
            use std::process::Stdio;
            let mut command = tokio::process::Command::new(self.executable);
            command
                .args(args)
                .current_dir(cwd(self.folder))
                .env_clear()
                .envs(env)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            let mut child = Child::spawn_watched_recorded(
                &mut command,
                &[],
                identity::HostEnvironment::Clear,
                &identity::WatchOptions {
                    keeper: false,
                    stop_report: None,
                },
                |identity| contained::record_launch(self.folder, identity),
            )
            .map_err(|error| error.to_string())?;
            let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
                let _ = child.start_kill();
                return Err("Antigravity stdio was not piped".into());
            };
            (child, stdin, stdout)
        };
        #[cfg(windows)]
        let (child, stdin, stdout) = contained::windows::spawn(
            &for_agent(self.executable),
            args,
            &cwd(self.folder),
            env,
            |identity| contained::record_launch(self.folder, identity),
        )
        .map_err(|error| error.to_string())?;
        Ok((
            Process {
                child,
                hold,
                _mcp_config: mcp_config,
            },
            start_text,
            stdin,
            stdout,
        ))
    }
}

/// Write the tool files a launch's agent reads for `tools`, served at `mcp_url` under
/// `mcp_token`: the PreToolUse hook, which runs none of the agent's own tools in a session
/// without tools (`no_tools`), the plan's tool names it reads, and the MCP
/// config, which marks each plan tool eager so the model is offered it by its own name.
/// How long the agent waits for a call at most. A provider may hold one for days, until a
/// person approves it.
const HELD_CALL_SECONDS: u64 = 7 * 24 * 60 * 60;

/// Answers the MCP config's path. Written again when a plan change puts other tools on a
/// running agent, before it is told they changed.
pub(super) fn write_tool_config(
    folder: &Path,
    tools: &[Value],
    check_wait: Duration,
    no_tools: bool,
    mcp_url: &str,
    mcp_token: &str,
    module: &Path,
) -> io::Result<PathBuf> {
    let config = home(folder).join(".gemini/config");
    let names: Vec<_> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect();
    hook::install(&config, module, &names, no_tools)?;

    let eager: Map<_, _> = names
        .into_iter()
        .map(|name| (name, json!({"eager": true})))
        .collect();
    // The tool server ends a call at its own limit (`reply.max_ms` for a declared tool, the
    // plan's checks before it not counted), except one that its provider holds, for example
    // until a person approves it. The agent must not give up on either first.
    let longest_ms = tools
        .iter()
        .map(|tool| {
            tool["reply"]["max_ms"]
                .as_u64()
                .unwrap_or(UNDECLARED_REPLY_MS)
        })
        .max()
        .unwrap_or(UNDECLARED_REPLY_MS)
        .saturating_add(check_wait.as_millis() as u64);
    let timeout_seconds = (longest_ms.div_ceil(1_000) + 30).max(HELD_CALL_SECONDS);
    let registration = json!({"mcpServers": {"thalamus": {
        "serverUrl": mcp_url,
        "headers": {(mcp::TOKEN_HEADER): mcp_token},
        "timeoutSeconds": timeout_seconds,
        "tools": eager,
    }}});
    let path = config.join("mcp_config.json");
    contained::write_private(&path, registration.to_string().as_bytes())?;
    Ok(path)
}

// The token is only useful for this launch. Don't leave its file behind on a
// normal stop or failed startup; a later launch writes a fresh registration.
struct McpConfigFile(PathBuf);

impl Drop for McpConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub(super) struct Process {
    child: Child,
    hold: Hold,
    _mcp_config: McpConfigFile,
}

impl Process {
    /// For tests that end the agent from outside.
    #[cfg(all(test, target_os = "linux"))]
    pub fn outside(&self) -> identity::OwnedProcess {
        self.child.process()
    }

    /// For tests that end the agent from outside.
    #[cfg(all(test, windows))]
    pub fn outside(&self) -> Child {
        self.child.clone()
    }

    pub async fn stop(self) {
        // The connection's stdin has already closed. Give the front process time to
        // shut down its per-session worker instead of leaving it with open store files.
        #[cfg(unix)]
        {
            let mut process = self;
            if tokio::time::timeout(contained::STOP_GRACE, process.child.wait())
                .await
                .is_err()
            {
                let _ = process.child.start_kill();
                let _ = process.child.wait().await;
            }
            process.hold.release_if_gone();
        }
        #[cfg(windows)]
        {
            let mut process = self;
            let _ = process.child.stop(|| {}).await;
            let _ = process.child.wait().await;
            process.hold.release_if_gone();
        }
    }
}

#[cfg(unix)]
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launch_writes_only_private_plan_agent_and_tool_gate() {
        let root = tempfile::tempdir().unwrap();
        let spec = Spec {
            executable: Path::new("unused"),
            folder: root.path(),
            id: uuid::Uuid::nil(),
            system: "Test plan\n\nDo not read project customizations.",
            tools: &[json!({"name": "submit_answer"})],
            check_wait: Duration::ZERO,
            no_tools: false,
            mcp_url: "http://127.0.0.1:99/mcp",
            mcp_token: "test-only-token",
            module: Path::new("ck-thalamus-harness"),
            gateway: true,
        };
        let (mcp_config, start_text) = spec.prepare().unwrap();
        assert_eq!(start_text, spec.system);
        let config = home(root.path()).join(".gemini/config");
        let agent =
            std::fs::read_to_string(config.join("agents").join(format!("{}.md", spec.agent())))
                .unwrap();
        assert!(agent.contains("mainAgent: true\nsubagent: false\ntools: []\nmodel: inherit"));
        assert!(agent.ends_with(spec.system));
        assert!(config.join("hooks.json").is_file());
        let registration: Value =
            serde_json::from_slice(&std::fs::read(&mcp_config.0).unwrap()).unwrap();
        assert_eq!(
            registration["mcpServers"]["thalamus"]["timeoutSeconds"],
            HELD_CALL_SECONDS
        );
        assert!(std::fs::read_dir(cwd(root.path()))
            .unwrap()
            .next()
            .is_none());
        assert_eq!(
            environment(root.path(), true)["AGY_ACP_ENABLE_GATEWAY_AUTH"],
            "1"
        );
        assert!(!environment(root.path(), false).contains_key("AGY_ACP_ENABLE_GATEWAY_AUTH"));
    }

    #[test]
    fn mcp_config_is_private_and_sets_every_tool_eager_with_time_for_the_longest_deadline() {
        let root = tempfile::tempdir().unwrap();
        let spec = Spec {
            executable: Path::new("unused"),
            folder: root.path(),
            id: uuid::Uuid::nil(),
            system: "Test plan",
            tools: &[
                json!({"name": "undeclared"}),
                json!({"name": "short", "reply": {"max_ms": 300_000}}),
                json!({"name": "long", "reply": {"max_ms": 650_001,
                    "hold_argument": {"name": "wait_ms", "default_ms": 120_000, "grace_ms": 1_000}}}),
            ],
            check_wait: Duration::from_secs(60),
            no_tools: false,
            mcp_url: "http://127.0.0.1:99/mcp",
            mcp_token: "test-only-token",
            module: Path::new("ck-thalamus-harness"),
            gateway: true,
        };
        let (written, _) = spec.prepare().unwrap();
        let path = root.path().join("home/.gemini/config/mcp_config.json");
        assert_eq!(written.0, path);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            for dir in [root.path(), path.parent().unwrap()] {
                assert_eq!(
                    std::fs::metadata(dir).unwrap().permissions().mode() & 0o777,
                    0o700
                );
            }
        }
        let config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            config,
            json!({"mcpServers": {"thalamus": {
                "serverUrl": "http://127.0.0.1:99/mcp",
                "headers": {"x-thalamus-session-token": "test-only-token"},
                "timeoutSeconds": HELD_CALL_SECONDS,
                "tools": {"undeclared": {"eager": true}, "short": {"eager": true}, "long": {"eager": true}},
            }}})
        );
        drop(written);
        assert!(!path.exists());
    }

    /// The module's data folder is resolved when it starts, which spells it `\\?\C:\…`. The
    /// agent and its hook command get the ordinary spelling of every path.
    #[test]
    #[cfg(windows)]
    fn the_agent_is_given_no_path_in_the_resolved_spelling() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().canonicalize().unwrap();
        assert!(folder.to_str().unwrap().starts_with(r"\\?\"));
        for (name, value) in environment(&folder, true) {
            assert!(
                !value.contains(r"\\?\") && !value.contains('/'),
                "{name}={value}"
            );
        }
        assert!(!cwd(&folder).to_str().unwrap().contains(r"\\?\"));
        let module = folder.join("ck-thalamus-harness.exe");
        private_dir(&home(&folder).join(".gemini/config")).unwrap();
        let mcp = "http://127.0.0.1:99/mcp";
        write_tool_config(&folder, &[], Duration::ZERO, false, mcp, "t", &module).unwrap();
        let hooks = home(&folder).join(".gemini/config/hooks.json");
        let hooks: Value = serde_json::from_slice(&std::fs::read(hooks).unwrap()).unwrap();
        let command = &hooks["thalamus-tool-gate"]["PreToolUse"][0]["hooks"][0]["command"];
        let ordinary = for_agent(&module);
        assert_eq!(
            command.as_str().unwrap(),
            format!("\"{}\" {}", ordinary.display(), hook::COMMAND)
        );
        assert!(!command.as_str().unwrap().contains(r"\\?\"), "{command}");
    }

    /// The agent keeps the text a session started with, so a later launch of the same
    /// session leaves the agent file alone and answers that text, while the tool files
    /// follow the launch's tools.
    #[test]
    fn a_later_launch_keeps_the_agent_file_and_answers_its_start_text() {
        let root = tempfile::tempdir().unwrap();
        let spec = |system, tools| Spec {
            executable: Path::new("unused"),
            folder: root.path(),
            id: uuid::Uuid::nil(),
            system,
            tools,
            check_wait: Duration::ZERO,
            no_tools: false,
            mcp_url: "http://127.0.0.1:99/mcp",
            mcp_token: "test-only-token",
            module: Path::new("ck-thalamus-harness"),
            gateway: true,
        };
        let first_tools = [json!({"name": "echo"})];
        let (_first, started) = spec("Start text A", &first_tools).prepare().unwrap();
        assert_eq!(started, "Start text A");
        let later_tools = [json!({"name": "extra"})];
        let later = spec("Applied text B", &later_tools);
        let (written, kept) = later.prepare().unwrap();
        assert_eq!(kept, "Start text A");
        let agent = std::fs::read_to_string(
            home(root.path())
                .join(".gemini/config/agents")
                .join(format!("{}.md", later.agent())),
        )
        .unwrap();
        assert_eq!(agent, format!("{}Start text A", later.agent_header()));
        let config: Value = serde_json::from_slice(&std::fs::read(&written.0).unwrap()).unwrap();
        assert_eq!(
            config["mcpServers"]["thalamus"]["tools"],
            json!({"extra": {"eager": true}})
        );
    }
}
