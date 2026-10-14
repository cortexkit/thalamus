//! Drive real Claude Code against a scripted loopback provider without spending API quota.
//! Register tool-use owners from stdout and isolate HOME, config and project settings so
//! the test cannot consult the operator's Claude credentials or MCP servers.

use super::*;
use std::{
    os::unix::{fs::OpenOptionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
};

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(pid) = self.0.id() {
            // Claude Code can leave a tool process outside its child's lifetime. Own a process
            // group in this isolated rig so a panic cannot leave provider or agent work running.
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
            let _ = self.0.start_kill();
        }
    }
}

fn private_file(path: &Path, value: &Value) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    write!(file, "{value}").unwrap();
}

fn isolated_command(binary: &Path, root: &Path) -> Command {
    let mut command = Command::new(binary);
    command
        .env_clear()
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .env("HOME", root.join("home"))
        .env("CLAUDE_CONFIG_DIR", root.join("config"))
        .env("TMPDIR", root.join("tmp"))
        .env("DISABLE_TELEMETRY", "1")
        .env("DISABLE_AUTOUPDATER", "1")
        .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        .current_dir(root.join("project"))
        .kill_on_drop(true);
    command.as_std_mut().process_group(0);
    command
}

async fn send(input: &mut tokio::process::ChildStdin, text: &str) {
    let value = json!({"type":"user", "uuid":Uuid::new_v4(), "message":{"role":"user", "content":text}, "parent_tool_use_id":null});
    input
        .write_all(format!("{value}\n").as_bytes())
        .await
        .unwrap();
    input.flush().await.unwrap();
}

#[tokio::test]
#[ignore = "requires local Claude Code 2.1.291 (THALAMUS_CLAUDE_BIN) and Node; private fake provider, no quota"]
async fn real_claude_subagent_tool_attribution() {
    let binary = PathBuf::from(
        std::env::var_os("THALAMUS_CLAUDE_BIN")
            .expect("set THALAMUS_CLAUDE_BIN to Claude Code 2.1.291"),
    );
    let root = tempfile::tempdir().unwrap();
    for name in ["home", "config", "tmp", "project"] {
        std::fs::create_dir(root.path().join(name)).unwrap();
    }
    let version = isolated_command(&binary, root.path())
        .arg("--version")
        .output()
        .await
        .unwrap();
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        "2.1.291 (Claude Code)"
    );

    let provider_file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../probes/claude-code/fake_provider.mjs")
        .canonicalize()
        .unwrap();
    let node = PathBuf::from(
        std::env::var_os("THALAMUS_NODE_BIN").unwrap_or_else(|| "/opt/homebrew/bin/node".into()),
    );
    let script = format!(
        "import {{startFakeProvider}} from {}; const p = await startFakeProvider(); console.log(p.url); process.stdin.resume(); process.stdin.on('end', async () => {{ await p.close(); process.exit(0); }});",
        serde_json::to_string(&format!("file://{}", provider_file.display())).unwrap()
    );
    let mut provider = Process(
        isolated_command(&node, root.path())
            .args(["--input-type=module", "-e", &script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let mut provider_output = BufReader::new(provider.0.stdout.take().unwrap()).lines();
    let provider_url = tokio::time::timeout(Duration::from_secs(10), provider_output.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(provider_url.starts_with("http://127.0.0.1:"));
    assert_ne!(provider_url, "http://127.0.0.1:8378");

    let (server, owners, carrier) = bind_server(Duration::from_secs(2)).await;
    let mcp_config = root.path().join("mcp.json");
    private_file(
        &mcp_config,
        &json!({"mcpServers":{"probe":{"type":"http", "url":server.endpoint(), "headers":{"Authorization":server.authorization()}}}}),
    );
    let settings = root.path().join("settings.json");
    private_file(
        &settings,
        &json!({"disableBundledSkills":true, "enabledPlugins":{"cc-plugin-agents-md@builtin":false, "cc-plugin-plugin-authoring@builtin":false}}),
    );
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&mcp_config).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let mut command = isolated_command(&binary, root.path());
    command
        .env("ANTHROPIC_BASE_URL", &provider_url)
        .env("ANTHROPIC_API_KEY", "sk-ant-private-fake-key")
        .env("CLAUDE_CODE_SUBPROCESS_ENV_SCRUB", "1")
        .args([
            "--output-format",
            "stream-json",
            "--verbose",
            "--input-format",
            "stream-json",
            "--model",
            "claude-opus-4-6",
            "--permission-prompt-tool",
            "stdio",
            "--setting-sources=",
            "--strict-mcp-config",
            "--mcp-config",
        ])
        .arg(&mcp_config)
        .arg("--settings")
        .arg(&settings)
        .arg(format!("--session-id={}", Uuid::new_v4()))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let argv = command
        .as_std()
        .get_args()
        .map(|s| s.to_string_lossy())
        .collect::<Vec<_>>()
        .join(" ");
    assert!(!argv.contains(server.authorization()));
    assert!(command.as_std().get_envs().all(|(_, value)| value
        .is_none_or(|value| !value.to_string_lossy().contains(server.authorization()))));
    let mut claude = Process(command.spawn().unwrap());
    let mut input = claude.0.stdin.take().unwrap();
    let mut output = BufReader::new(claude.0.stdout.take().unwrap()).lines();
    let stderr = claude.0.stderr.take().unwrap();
    let errors = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let mut bytes = Vec::new();
        BufReader::new(stderr)
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        String::from_utf8_lossy(&bytes).into_owned()
    });
    let mut tool_frames = std::collections::HashMap::<String, (String, Option<String>)>::new();
    let drive = async {
        for text in ["HEAD MARK_MCP=echo", "SPAWN MARK_AGENT"] {
            send(&mut input, text).await;
            loop {
                let line = output
                    .next_line()
                    .await
                    .unwrap()
                    .expect("Claude stdout ended before its result");
                let frame: Value = serde_json::from_str(&line).unwrap();
                match frame["type"].as_str() {
                    Some("assistant") => {
                        let parent = frame["parent_tool_use_id"].as_str().map(str::to_owned);
                        if let Some(content) = frame["message"]["content"].as_array() {
                            for block in content.iter().filter(|b| b["type"] == "tool_use") {
                                let id = block["id"].as_str().unwrap();
                                let name = block["name"].as_str().unwrap();
                                let owner = parent
                                    .as_ref()
                                    .map(|p| format!("worker:{p}"))
                                    .unwrap_or_else(|| "head".into());
                                owners.insert(id, &owner);
                                tool_frames.insert(id.into(), (name.into(), parent.clone()));
                            }
                        }
                    }
                    Some("control_request") => {
                        assert_eq!(frame["request"]["subtype"], "can_use_tool");
                        let answer = json!({"type":"control_response", "response":{"subtype":"success", "request_id":frame["request_id"], "response":{"behavior":"allow", "updatedInput":frame["request"]["input"]}}});
                        input
                            .write_all(format!("{answer}\n").as_bytes())
                            .await
                            .unwrap();
                        input.flush().await.unwrap();
                    }
                    Some("result") if frame["parent_tool_use_id"].is_null() => {
                        assert_eq!(frame["is_error"], false, "{frame}");
                        break;
                    }
                    _ => {}
                }
            }
        }
    };
    let completed = tokio::time::timeout(Duration::from_secs(60), drive).await;
    drop(input);
    let exit = tokio::time::timeout(Duration::from_secs(10), claude.0.wait()).await;
    if exit.is_err() {
        if let Some(pid) = claude.0.id() {
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
        let _ = claude.0.wait().await;
    }
    let stderr = errors.await.unwrap();
    assert!(completed.is_ok(), "Claude drive timed out: {stderr}");
    assert!(exit.unwrap().unwrap().success(), "{stderr}");
    let calls = carrier.0.lock().unwrap().clone();
    assert_eq!(
        calls.len(),
        2,
        "expected a head and a subagent MCP call; frames={tool_frames:?}; stderr={stderr}"
    );
    assert_eq!(calls[0].0, AgentRef("head".into()));
    for call in &calls {
        let (name, parent) = &tool_frames[&call.2];
        assert_eq!(name, "mcp__probe__echo");
        if let Some(parent) = parent {
            assert_eq!(tool_frames[parent].0, "Agent");
            assert_eq!(call.0, AgentRef(format!("worker:{parent}")));
        }
    }
    assert!(
        tool_frames[&calls[1].2].1.is_some(),
        "second call must belong to the Agent subtask"
    );
    server.shutdown().await;
    drop(provider.0.stdin.take());
    assert!(
        tokio::time::timeout(Duration::from_secs(5), provider.0.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}
