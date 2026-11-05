//! A real Pi run by the module as a hosted head, against this module's Pi endpoint and a
//! loopback stand-in for the model service (probes/pi/mock_provider.py).

use super::*;
use crate::pi_head::open::{listen, tests as open_tests};
use std::io::{BufRead, Write};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Instant;
use thalamus_harness::process_identity::read_identity;

/// The stand-in model service, stopped on drop.
struct Mock(std::process::Child, u16);

impl Mock {
    fn start(repo: &Path) -> Self {
        let mut child = Command::new("python3")
            .arg(repo.join("probes/pi/mock_provider.py"))
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut port = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut port)
            .unwrap();
        Self(child, port.trim().parse().unwrap())
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The folder on `PATH` holding `node`, which the hosted head's Pi runs on.
fn node_dir() -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .find(|dir| dir.join("node").is_file())
        .map(|dir| std::fs::canonicalize(dir).unwrap())
        .expect("node on PATH")
}

/// Makes a session file the way a person does: Pi runs one turn on a new session with
/// the head's agent folder, and stops at the end of its stdin.
fn first_session(pi: &Path, node: &Path, home: &Path, agent: &Path, work: &Path) -> PathBuf {
    let sessions = work.parent().unwrap().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let mut child = Command::new(pi)
        .args(["--mode", "rpc", "--session-dir"])
        .arg(&sessions)
        .args([
            "--no-extensions",
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
            "--offline",
            "--provider",
            "probe",
            "--model",
            "probe",
        ])
        .current_dir(work)
        .env_clear()
        .env("PATH", format!("{}:/usr/bin:/bin", node.display()))
        .env("HOME", home)
        .env("PI_CODING_AGENT_DIR", agent)
        .env("PI_OFFLINE", "1")
        .env("PI_SKIP_VERSION_CHECK", "1")
        .env("PI_TELEMETRY", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel::<Value>();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if let Ok(value) = serde_json::from_str::<Value>(&line) {
                if tx.send(value).is_err() {
                    break;
                }
            }
        }
    });
    writeln!(
        stdin,
        "{}",
        json!({"id": "first", "type": "prompt", "message": "FIRST_CONTACT"})
    )
    .unwrap();
    stdin.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let event = rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("Pi's first turn never settled");
        assert!(
            event["success"] != false,
            "Pi refused the first prompt: {event}"
        );
        if event["type"] == "agent_settled" {
            break;
        }
    }
    drop(stdin);
    assert!(child.wait().unwrap().success());
    let mut files: Vec<PathBuf> = std::fs::read_dir(&sessions)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .collect();
    assert_eq!(files.len(), 1, "Pi wrote {files:?}");
    files.pop().unwrap()
}

/// The PID of the head's running Pi, from the launcher's process record.
fn running_pid(data: &Path) -> Option<u32> {
    let entries = std::fs::read_dir(inventory(data)).ok()?;
    let pids: Vec<u32> = entries
        .flatten()
        .filter_map(|entry| std::fs::read(entry.path()).ok())
        .filter_map(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .filter_map(|record| record["process"]["pid"].as_u64())
        .map(|pid| pid as u32)
        .collect();
    assert!(pids.len() <= 1, "two Pis run one head: {pids:?}");
    pids.first().copied()
}

/// Every process whose command line names `file`.
fn processes_naming(file: &Path) -> Vec<String> {
    let needle = file.display().to_string();
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|entry| std::fs::read(entry.path().join("cmdline")).ok())
        .map(|bytes| String::from_utf8_lossy(&bytes).replace('\0', " "))
        .filter(|line| line.contains(&needle))
        .collect()
}

async fn until(what: &str, seconds: u64, stderr: &Path, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    while !done() {
        if Instant::now() >= deadline {
            panic!(
                "timed out waiting for {what}; the head's Pi stderr:\n{}",
                std::fs::read_to_string(stderr).unwrap_or_default()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Waits until Pi's session file holds `text`: Pi stores a turn's entries at its end.
async fn stored(file: &Path, text: &str, stderr: &Path) {
    until(&format!("{text} in Pi's session file"), 20, stderr, || {
        std::fs::read_to_string(file).is_ok_and(|journal| journal.contains(text))
    })
    .await;
}

/// The whole life of a hosted head on real Pi: a session file made by Pi, `pi-head add`,
/// the module starting Pi headless with this build's extension and anthropic-auth, the
/// head attaching and completing a runner send that Pi stores in its session file, Pi
/// started again and attached again after it is killed, and `pi-head remove` stopping it
/// with no Pi left. `PI_BIN` names the `pi` binary (1.3.0, 1.4.0 or 1.5.0); the build
/// must be clean, since the extension folder is named by the build's commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_runs_restarts_and_stops() {
    let pi = std::fs::canonicalize(std::env::var("PI_BIN").expect("PI_BIN names the pi binary"))
        .unwrap();
    let commit = commit_of(
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
    )
    .expect("this test needs a clean build: its extension folder is named by the commit");
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_test_writer()
        .try_init();
    let repo = std::fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap();
    let f = open_tests::fixture();
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let discovery = root.join("run/thalamus-pi-heads.json");
    let _listener = listen(f.endpoint.clone(), discovery.clone()).await.unwrap();
    let mock = Mock::start(&repo);
    let node = node_dir();

    // The head's agent folder as `pi-head.sh init` makes it, plus the stand-in model.
    let data = root.join("thalamus-pi");
    let agent = agent_folder(&data, "demo");
    std::fs::create_dir_all(&agent).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({"defaultProvider": "probe", "defaultModel": "probe",
            "compaction": {"enabled": false}, "cacheWarming": "off",
            "retry": {"enabled": false}})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        agent.join("auth.json"),
        json!({"anthropic": {"type": "api_key", "key": PLACEHOLDER}}).to_string(),
    )
    .unwrap();
    std::fs::write(
        agent.join("models.json"),
        json!({"providers": {"probe": {
            "baseUrl": format!("http://127.0.0.1:{}/v1", mock.1), "api": "openai-completions",
            "apiKey": "probe-key",
            "models": [{"id": "probe", "name": "probe", "contextWindow": 32768, "maxTokens": 1024,
                "input": ["text"], "reasoning": false}],
        }}})
        .to_string(),
    )
    .unwrap();

    // The person's home: shared Pi settings naming a stand-in anthropic-auth package,
    // which records the environment it loaded in.
    let home = root.join("home");
    std::fs::create_dir_all(home.join(".pi/agent")).unwrap();
    let package = home.join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join("package.json"),
        json!({"name": "@cortexkit/pi-anthropic-auth", "type": "module",
            "pi": {"extensions": ["./index.js"]}})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        package.join("index.js"),
        r#"import { writeFileSync } from "node:fs";
export default function anthropicAuthStandIn() {
  writeFileSync(`${process.env.HOSTED_TEST_PROBE}.${process.pid}`, JSON.stringify({
    auth_file: process.env.PI_ANTHROPIC_AUTH_FILE ?? null,
    vault: process.env.CLAUSTRUM_SUBC_CONNECTION ?? null,
    discovery: process.env.THALAMUS_HEAD_DISCOVERY_FILE ?? null,
    launch: Object.keys(process.env).filter((key) => key.startsWith("THALAMUS_BRIDGE_") || key.startsWith("THALAMUS_PI_")),
  }));
}
"#,
    )
    .unwrap();
    std::fs::write(
        home.join(".pi/agent/settings.json"),
        json!({"packages": ["../../auth/node_modules/@cortexkit/pi-anthropic-auth"]}).to_string(),
    )
    .unwrap();

    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let session_file = first_session(&pi, &node, &home, &agent, &work);
    let header = thalamus_harness_pi::session_file::read_header(&session_file).unwrap();
    let session = header["id"].as_str().unwrap().to_owned();

    // This build's extension, placed as the staging script places it.
    std::os::unix::fs::symlink(
        repo.join("pi-extension/thalamus"),
        data.join(format!("pi-extension-{commit}")),
    )
    .unwrap();
    let data_arg = data.to_str().unwrap();
    assert_eq!(
        run(args(&[
            "add",
            "--data",
            data_arg,
            "--name",
            "demo",
            "--session-file",
            session_file.to_str().unwrap(),
        ])),
        0
    );

    let probe = root.join("auth-probe");
    let hosted = start_with(Settings {
        data: data.clone(),
        discovery: discovery.clone(),
        hosted: HostedHeadsConfig {
            pi: pi.clone(),
            node: node.clone(),
            env: [
                (
                    "CLAUSTRUM_SUBC_CONNECTION",
                    "/vault/claustrum.json".to_owned(),
                ),
                ("HOSTED_TEST_PROBE", probe.display().to_string()),
                ("PI_OFFLINE", "1".to_owned()),
                ("PI_SKIP_VERSION_CHECK", "1".to_owned()),
                ("PI_TELEMETRY", "0".to_owned()),
            ]
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect(),
        },
        home: home.clone(),
        commit: Some(commit),
        poll: Duration::from_millis(200),
    });
    let stderr = data.join("heads/demo/pi.stderr");

    until("the hosted head to attach", 60, &stderr, || {
        open_tests::attached(&f, &session)
    })
    .await;
    let first = running_pid(&data).expect("the head's Pi has a process record");
    let seen: Value = serde_json::from_slice(
        &std::fs::read(format!("{}.{first}", probe.display())).expect("anthropic-auth loaded"),
    )
    .unwrap();
    assert_eq!(
        seen,
        json!({"auth_file": home.join(".pi/agent/anthropic-auth.json"),
            "vault": "/vault/claustrum.json", "discovery": discovery, "launch": []}),
        "anthropic-auth saw another environment"
    );

    // A runner send completes a turn, and Pi stores it in its own session file.
    let runner = open_tests::runner(&f);
    let core = open_tests::head_binding(&session, "prefrontal-core");
    let plan = open_tests::head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    open_tests::call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let send = |id: &str, prompt: &str| json!({"send_id": id, "prompt": prompt, "model": {"provider": "probe", "model": "probe"}});
    let turn = open_tests::went_out(&runner, &core, &send("hosted-1", "HOSTED_FIRST")).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(open_tests::captures(mock.1)
        .iter()
        .any(|capture| capture["body"].to_string().contains("HOSTED_FIRST")));
    stored(&session_file, "HOSTED_FIRST", &stderr).await;

    // Killed, the head's Pi is started again and attaches again: the next send reaches
    // the new Pi and completes there.
    kill_hard(first);
    until("the head's Pi to start again", 30, &stderr, || {
        running_pid(&data).is_some_and(|pid| pid != first)
    })
    .await;
    let second = running_pid(&data).unwrap();
    let turn = open_tests::went_out(&runner, &core, &send("hosted-2", "HOSTED_SECOND")).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    stored(&session_file, "HOSTED_SECOND", &stderr).await;
    assert!(
        std::path::Path::new(&format!("{}.{second}", probe.display())).exists(),
        "the restarted Pi didn't load anthropic-auth"
    );

    // Removed, the head stops by the stop ladder, and no Pi is left on its session file.
    assert_eq!(
        run(args(&["remove", "--data", data_arg, "--name", "demo"])),
        0
    );
    until("the removed head to stop", 30, &stderr, || {
        read_identity(second).unwrap().is_none() && running_pid(&data).is_none()
    })
    .await;
    assert_eq!(processes_naming(&session_file), Vec::<String>::new());
    hosted.shutdown().await;
}
