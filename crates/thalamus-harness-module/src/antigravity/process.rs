use crate::claude_code::{
    mcp,
    process::{self as contained, Child, ChildStdin, ChildStdout},
};
use crate::native_tools::UNDECLARED_REPLY_MS;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use thalamus_harness::process_identity as identity;

use super::hook;

pub(super) fn home(folder: &Path) -> PathBuf {
    folder.join("home")
}

pub(super) fn cwd(folder: &Path) -> PathBuf {
    home(folder).join("workspace")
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

fn private_dir(path: &Path) -> io::Result<()> {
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
        .map(|(name, path)| (name, path.to_string_lossy().into_owned()))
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
    pub mcp_url: &'a str,
    pub mcp_token: &'a str,
    pub module: &'a Path,
    pub gateway: bool,
}

impl Spec<'_> {
    fn agent(&self) -> String {
        format!("thalamus-{}", self.id.simple())
    }

    fn prepare(&self) -> io::Result<McpConfigFile> {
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
        let agents = config.join("agents");
        private_dir(&agents)?;
        let name = self.agent();
        let agent = format!(
            "---\nname: {name}\ndescription: Thalamus session\nmainAgent: true\nsubagent: false\ntools: []\nmodel: inherit\n---\n\n{}",
            self.system
        );
        contained::write_private(&agents.join(format!("{name}.md")), agent.as_bytes())?;
        let names: Vec<_> = self
            .tools
            .iter()
            .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
            .collect();
        hook::install(&config, self.module, &names)?;

        let eager: Map<_, _> = names
            .into_iter()
            .map(|name| (name, json!({"eager": true})))
            .collect();
        // Thalamus never waits past reply.max_ms for a declared tool, even when
        // an argument sets the wait. Leave time for the result to reach the agent.
        let longest_ms = self
            .tools
            .iter()
            .map(|tool| {
                tool["reply"]["max_ms"]
                    .as_u64()
                    .unwrap_or(UNDECLARED_REPLY_MS)
            })
            .max()
            .unwrap_or(UNDECLARED_REPLY_MS);
        let timeout_seconds = (longest_ms.div_ceil(1_000) + 30).max(600);
        let registration = json!({"mcpServers": {"thalamus": {
            "serverUrl": self.mcp_url,
            "headers": {(mcp::TOKEN_HEADER): self.mcp_token},
            "timeoutSeconds": timeout_seconds,
            "tools": eager,
        }}});
        let mcp_config = McpConfigFile(config.join("mcp_config.json"));
        contained::write_private(&mcp_config.0, registration.to_string().as_bytes())?;
        Ok(mcp_config)
    }

    pub async fn start(&self) -> Result<(Process, ChildStdin, ChildStdout), String> {
        // Do not race a supervisor retiring the previous process against a new reader of
        // the same agent database. PID reuse is not proof that the old launch is alive.
        if let Some(record) = contained::earlier_launch(self.folder)? {
            let deadline = tokio::time::Instant::now() + contained::STOP_GRACE * 3;
            while !identity::proven_gone(&record) {
                if tokio::time::Instant::now() >= deadline {
                    return Err("the previous Antigravity launch has not exited".into());
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        let mcp_config = self.prepare().map_err(|error| error.to_string())?;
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
        let (child, stdin, stdout) =
            contained::windows::spawn(self.executable, args, &cwd(self.folder), env, |identity| {
                contained::record_launch(self.folder, identity)
            })
            .map_err(|error| error.to_string())?;
        Ok((
            Process {
                child,
                _mcp_config: mcp_config,
            },
            stdin,
            stdout,
        ))
    }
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
    _mcp_config: McpConfigFile,
}

impl Process {
    #[cfg(all(test, target_os = "linux"))]
    pub async fn kill(&mut self) {
        self.child.start_kill().unwrap();
        let _ = self.child.wait().await;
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
        }
        #[cfg(windows)]
        {
            let _ = self.child.stop(|| {}).await;
            let _ = self.child.wait().await;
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
            mcp_url: "http://127.0.0.1:99/mcp",
            mcp_token: "test-only-token",
            module: Path::new("ck-thalamus-harness"),
            gateway: true,
        };
        let mcp_config = spec.prepare().unwrap();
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
            600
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
            mcp_url: "http://127.0.0.1:99/mcp",
            mcp_token: "test-only-token",
            module: Path::new("ck-thalamus-harness"),
            gateway: true,
        };
        let written = spec.prepare().unwrap();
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
                "timeoutSeconds": 681,
                "tools": {"undeclared": {"eager": true}, "short": {"eager": true}, "long": {"eager": true}},
            }}})
        );
        drop(written);
        assert!(!path.exists());
    }
}
