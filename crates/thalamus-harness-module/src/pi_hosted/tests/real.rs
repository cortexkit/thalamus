//! A real Pi run by the module as a hosted head, against this module's Pi endpoint and a
//! loopback stand-in for the model service (probes/pi/mock_provider.py).

use super::*;
use crate::pi_head::open::tests as open_tests;
use crate::runner::host::Host;
use std::io::{BufRead, Write};
#[cfg(unix)]
use std::process::Command;
use std::process::Stdio;
use std::sync::mpsc;
use std::time::Instant;
use thalamus_harness::process_identity::read_identity;

mod delivery_groups;
mod host_unavailable;
mod live_join;
mod media_only;
mod message_hooks;
mod model_change;
mod on_demand;
mod on_demand_restart;
#[cfg(unix)]
mod online_models;
mod ordered_pace;
mod plan_view;
mod post_tool;
mod pre_tool;
mod read_tool;
#[cfg(unix)]
mod release;
#[cfg(unix)]
mod restart_execute;
mod say_live;
mod seal;
mod send_answers_early;
mod shared_groups;
mod sign_in_plugins;
mod stopped_reply;
mod stopped_usage;
mod through_a_proxy;
mod tool_input_delta;
mod turn_end;

/// The stand-in model service, stopped on drop.
struct Mock(std::process::Child, u16);

impl Mock {
    fn start_script(script: &Path) -> Self {
        Self::start_with_capture(script, false)
    }

    fn start_with_capture(script: &Path, raw: bool) -> Self {
        let mut command = open_tests::pi_python();
        if raw {
            command.env("THALAMUS_PROBE_RAW_MODEL_REQUESTS", "1");
        }
        let mut child = command.arg(script).stdout(Stdio::piped()).spawn().unwrap();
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
    #[cfg(unix)]
    const NODE: &str = "node";
    #[cfg(windows)]
    const NODE: &str = "node.exe";
    std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .find(|dir| dir.join(NODE).is_file())
        .map(|dir| std::fs::canonicalize(dir).unwrap())
        .expect("node on PATH")
}

/// Makes a session file the way a person does: Pi runs one turn on a new session with
/// the head's agent folder, and stops at the end of its stdin.
fn first_session(pi: &Path, node: &Path, home: &Path, agent: &Path, work: &Path) -> PathBuf {
    let sessions = work.parent().unwrap().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    #[cfg(unix)]
    let mut command = Command::new(pi);
    #[cfg(windows)]
    let mut command = open_tests::windows_pi_command(&node.join("node.exe"), pi, home, home);
    #[cfg(unix)]
    command
        .env_clear()
        .env("PATH", format!("{}:/usr/bin:/bin", node.display()));
    #[cfg(windows)]
    command.env("PATH", node);
    let mut child = command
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
#[cfg(unix)]
fn processes_naming(file: &Path) -> Vec<String> {
    let needle = file.display().to_string();
    #[cfg(target_os = "macos")]
    {
        let output = Command::new("/bin/ps")
            .args(["-ww", "-axo", "command="])
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter(|line| line.contains(&needle))
            .map(str::to_owned)
            .collect()
    }
    #[cfg(target_os = "linux")]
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
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until Pi's session file holds `text`: Pi stores a turn's entries at its end.
async fn stored(file: &Path, text: &str, stderr: &Path) {
    until(&format!("{text} in Pi's session file"), 20, stderr, || {
        std::fs::read_to_string(file).is_ok_and(|journal| journal.contains(text))
    })
    .await;
}

/// A hosted head ready to start: a session file made by Pi, the head's agent folder and
/// the person's home, this build's extension placed as the staging script places it, and
/// the head listed with `pi-head add`. Nothing runs Pi yet.
struct Rig {
    f: open_tests::Fixture,
    _dir: tempfile::TempDir,
    data: PathBuf,
    secrets: crate::module_secrets::Secrets,
    mock: Mock,
    pi: PathBuf,
    node: PathBuf,
    home: PathBuf,
    commit: String,
    session_file: PathBuf,
    /// Pi's own session id.
    session: String,
    stderr: PathBuf,
    probe: PathBuf,
    loader: Option<TestLoader>,
    /// The generation the next supervisor attaches to each head's holder at: each start of
    /// the rig's module takes a higher one, as each module start raises its lease's epoch.
    generation: std::sync::atomic::AtomicU64,
    /// The vault relay each head the rig's module starts is launched with, if any.
    relay: std::sync::Mutex<Option<crate::vault_relay::HostVault>>,
}

struct TestLoader {
    folder: PathBuf,
    version: PathBuf,
    health: std::sync::Arc<crate::health::Health>,
}

impl TestLoader {
    fn configure(&self, settings: &mut Settings, endpoint: &crate::pi_head::open::Endpoint) {
        endpoint.configure_loader(&self.folder, &self.version, &self.health);
        settings.hosted.loader = Some(self.folder.clone());
        settings.health = Some(self.health.clone());
    }
}

/// The models the stand-in model service serves, as Pi's `models.json` lists them:
/// `probe-think` alone reasons, so it runs the thinking levels a model without reasoning
/// can't.
fn probe_models(port: u16) -> Value {
    let model = |id: &str, reasoning: bool| {
        json!({"id": id, "name": id, "contextWindow": 32768, "maxTokens": 1024,
            "input": ["text"], "reasoning": reasoning})
    };
    json!({"providers": {"probe": {
        "baseUrl": format!("http://127.0.0.1:{port}/v1"), "api": "openai-completions",
        "apiKey": "probe-key",
        "models": [model("probe", false), model("probe-alt", false), model("probe-think", true)],
    }}})
}

async fn rig() -> Rig {
    rig_recording(false).await
}

async fn rig_recording(raw: bool) -> Rig {
    let commit = commit_of(
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
    );
    #[cfg(windows)]
    let commit = commit.or_else(|| {
        // The Windows builder exports sources without .git. Pin only the test rig's
        // staged extension name; production still requires real build provenance.
        (env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE") == "no_git_dir")
            .then(|| "000000000".to_owned())
    });
    let commit =
        commit.expect("this test needs a clean build: its extension folder is named by the commit");
    rig_with_capture(commit, None, raw).await
}

async fn rig_with_commit(commit: String) -> Rig {
    rig_with_provider(commit, None).await
}

async fn rig_with_provider(commit: String, script: Option<&Path>) -> Rig {
    rig_with_capture(commit, script, false).await
}

async fn rig_with_capture(commit: String, script: Option<&Path>, raw: bool) -> Rig {
    let pi = std::fs::canonicalize(std::env::var("PI_BIN").expect("PI_BIN names the pi binary"))
        .unwrap();
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_test_writer()
        .try_init();
    let repo = std::fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap();
    // The holder image is built once per test process, by the first head that starts. A
    // build inside a test's wait for its head would take that wait's time, so it is
    // built before any head starts.
    crate::holder_launch::image().expect("the holder image");
    let f = open_tests::fixture();
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let standard = repo.join("probes/pi/mock_provider.py");
    let script = script.unwrap_or(&standard);
    let mock = if raw {
        Mock::start_with_capture(script, true)
    } else {
        Mock::start_script(script)
    };
    let node = node_dir();

    // The head's agent folder as a head needs it, plus the stand-in model.
    let data = root.join("thalamus-harness");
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
    std::fs::write(agent.join("models.json"), probe_models(mock.1).to_string()).unwrap();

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
    launch: Object.keys(process.env).filter((key) => key.startsWith("THALAMUS_BRIDGE_") || key.startsWith("THALAMUS_PI_")
      || key === "THALAMUS_HEAD_LAUNCH"),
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
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        repo.join("pi-extension/thalamus"),
        data.join(format!("pi-extension-{commit}")),
    )
    .unwrap();
    #[cfg(windows)]
    stage_windows_extension(
        &repo.join("pi-extension/thalamus"),
        &data.join(format!("pi-extension-{commit}")),
    );
    assert_eq!(
        run(args(&[
            "add",
            "--data",
            data.to_str().unwrap(),
            "--name",
            "demo",
            "--session-file",
            session_file.to_str().unwrap(),
        ])),
        0
    );
    let stderr = data.join("pi-heads/demo/pi.stderr");
    let probe = root.join("auth-probe");
    let loader = std::env::var_os("THALAMUS_PI_LOADER").map(|_| TestLoader {
        folder: crate::tests::loader_versions::stage_loader("pi-extension", &root),
        version: repo.join("pi-extension/thalamus"),
        health: std::sync::Arc::new(crate::health::Health::default()),
    });
    Rig {
        f,
        _dir: dir,
        data,
        secrets: crate::module_secrets::Secrets::stand_in(),
        mock,
        pi,
        node,
        home,
        commit,
        session_file,
        session,
        stderr,
        probe,
        loader,
        generation: std::sync::atomic::AtomicU64::new(1),
        relay: std::sync::Mutex::new(None),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3; loopback stand-in model"]
#[cfg(unix)]
async fn real_pi_resumes_a_cut_step_under_the_same_run() {
    use thalamus_harness::process_identity::signal_process;

    let rig = rig_recording(true).await;
    let runner = open_tests::runner(&rig.f);
    runner.set_resume_after_restart(true);
    let watcher = runner.spawn_watcher();
    let hosted = rig.start().await;
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let mut live = runner
        .subscribe(&core, &json!({"live_ids": true}))
        .await
        .unwrap();
    let before = open_tests::captures(rig.mock.1).len();
    let run = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id": "pi-resume-exact", "prompt": "HOLD_TURN Resume this Pi step"
        }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if runner
                .next_events(&mut live)
                .await
                .unwrap()
                .iter()
                .any(|frame| frame["event"]["type"] == "text_delta")
            {
                break;
            }
        }
    })
    .await
    .expect("the cut attempt never streamed text");
    let old = head_holder(&rig.data).host.unwrap().identity;
    assert!(matches!(signal_process(&old, libc::SIGKILL), Ok(true)));
    let requests = || {
        open_tests::captures(rig.mock.1)
            .into_iter()
            .skip(before)
            .filter_map(|row| row["raw_body"].as_str().map(str::to_owned))
            .collect::<Vec<_>>()
    };
    // Let the dead connection consume the first release before releasing the retry.
    open_tests::release_held_reply(rig.mock.1);
    until("the cut Pi step to ask again", 45, &rig.stderr, || {
        requests().len() >= 2
    })
    .await;
    open_tests::release_held_reply(rig.mock.1);
    let status = ended(&runner, &core, &run["run_id"], 60).await;
    let requests = requests();
    assert_eq!(requests.len(), 2, "{requests:?}; status: {status}");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(status["state"], "completed", "{status}");
    let reference = core.session_ref().unwrap();
    let endings: Vec<_> = runner
        .event_log(&reference)
        .into_iter()
        .filter(|e| e["event"] == "run_ended")
        .collect();
    assert_eq!(endings.len(), 1, "{endings:?}");
    assert_eq!(endings[0]["run_id"], run["run_id"]);
    hosted.shutdown().await;
    watcher.abort();
}

#[cfg(windows)]
fn stage_windows_extension(source: &Path, destination: &Path) {
    std::fs::create_dir_all(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name == "node_modules" {
            continue;
        }
        let target = destination.join(name);
        if entry.file_type().unwrap().is_dir() {
            stage_windows_extension(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

impl Rig {
    /// Other tests switch retries off to see a single failure. Let this Pi use its own
    /// defaults, without changing the settings of any installed head.
    fn with_pis_own_retries(&self) {
        let path = agent_folder(&self.data, "demo").join("settings.json");
        let mut settings: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        settings.as_object_mut().unwrap().remove("retry");
        std::fs::write(path, settings.to_string()).unwrap();
    }

    /// The supervisor's settings, with its heads attaching to `host` through the rig's
    /// endpoint.
    fn settings(&self, host: std::sync::Arc<crate::pi_head::PiHeadHost>) -> Settings {
        self.settings_for(host, &self.f.endpoint)
    }

    /// The supervisor's settings, with its heads attaching to `host` through `endpoint`.
    fn settings_for(
        &self,
        host: std::sync::Arc<crate::pi_head::PiHeadHost>,
        endpoint: &std::sync::Arc<crate::pi_head::open::Endpoint>,
    ) -> Settings {
        self.settings_for_loader(host, endpoint, self.loader.as_ref())
    }

    // Loader replacement tests choose their own version before configuring the endpoint:
    // an endpoint keeps the first loader configuration it receives.
    fn settings_for_loader(
        &self,
        host: std::sync::Arc<crate::pi_head::PiHeadHost>,
        endpoint: &std::sync::Arc<crate::pi_head::open::Endpoint>,
        loader: Option<&TestLoader>,
    ) -> Settings {
        let mut settings = Settings {
            data: self.data.clone(),
            secrets: self.secrets.clone(),
            hosted: HostedHeadsConfig {
                found: None,
                extension_choice: Default::default(),
                loader: None,
                pi: self.pi.clone(),
                node: self.node.clone(),
                env: [
                    (
                        "CLAUSTRUM_SUBC_CONNECTION",
                        "/vault/claustrum.json".to_owned(),
                    ),
                    ("HOSTED_TEST_PROBE", self.probe.display().to_string()),
                    ("PI_OFFLINE", "1".to_owned()),
                    ("PI_SKIP_VERSION_CHECK", "1".to_owned()),
                    ("PI_TELEMETRY", "0".to_owned()),
                ]
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
                cache_policy: Vec::new(),
                plugins: None,
            },
            persons: None,
            home: self.home.clone(),
            commit: Some(self.commit.clone()),
            poll: Duration::from_millis(200),
            sessions_max: crate::config::PiConfig::default().sessions_max,
            idle_stop_minutes: crate::config::PiConfig::default().idle_stop_minutes,
            host,
            attach_within: ATTACH_WITHIN,
            vault_relay: self.relay.lock().unwrap().clone(),
            generation: self.generation.load(std::sync::atomic::Ordering::SeqCst),
            // The head's extension reaches the module through its holder, which hands
            // each request to this endpoint.
            endpoint: Some(std::sync::Arc::downgrade(endpoint)),
            health: None,
            hello_wait: Duration::from_secs(10),
            serve_wait: Duration::from_secs(10),
            reask: Duration::from_secs(1),
            compat: Default::default(),
            catalog_every: super::super::supervise::catalog::READ_AGAIN,
            update: Default::default(),
            end_runs: Some(super::super::supervise::runner_ends(
                std::sync::Arc::downgrade(&open_tests::runner(&self.f)),
            )),
            session_files: Default::default(),
            test_hook: None,
            stdin_unknown: None,
        };
        if let Some(loader) = loader {
            loader.configure(&mut settings, endpoint);
        }
        settings
    }

    /// The module goes, keeping its heads, and starts again as a new process would: the
    /// supervisor lets each head's holder go, the old endpoint is dropped, everything the
    /// old instance holds is dropped with the store's lease, and a new instance comes up over
    /// the store opened again from its file. It registers the held heads as recovering,
    /// serves the new holder-facing endpoint, runs its recovery, and starts a supervisor at the
    /// next generation, which adopts the held Pi.
    async fn reopen(&mut self, hosted: Hosted) -> Hosted {
        self.go_away(hosted).await;
        self.come_back().await
    }

    /// The first half of [`Self::reopen`]: the module goes, leaving its heads running under
    /// their holders, which answer the extension `503 recovering` until it comes back.
    async fn go_away(&mut self, hosted: Hosted) {
        hosted.release().await;
        let placeholder = open_tests::fixture();
        let old = std::mem::replace(&mut self.f, placeholder);
        self.f = open_tests::reopened(old).await;
    }

    /// The second half of [`Self::reopen`]: the module comes back over the store
    /// [`Self::go_away`] opened again, and adopts its heads.
    async fn come_back(&mut self) -> Hosted {
        let host = open_tests::host(&self.f);
        crate::pi_hosted::recovering(&self.data, &host);
        tokio::spawn(open_tests::runner(&self.f).background_recovery());
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        start_with(self.settings(host))
    }

    /// Starts the head and waits until its Pi has attached.
    async fn start(&self) -> Hosted {
        let hosted = start_with(self.settings(open_tests::host(&self.f)));
        until("the hosted head to attach", 60, &self.stderr, || {
            open_tests::attached(&self.f, &self.session)
        })
        .await;
        self.assert_private_secrets().await;
        hosted
    }

    async fn assert_private_secrets(&self) {
        assert!(self.secrets.get("holder.pi-demo").await.unwrap().is_some());
        assert!(!self.data.join("pi-heads.json").exists());
        assert!(!self.data.join("vault-relay/token").exists());
        let dir = thalamus_holder::holders_dir(&self.data);
        for entry in std::fs::read_dir(dir).unwrap() {
            assert!(entry
                .unwrap()
                .path()
                .extension()
                .is_none_or(|extension| extension != "secret"));
        }
    }

    fn reference(&self) -> String {
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "thalamus-harness",
            harness: "pi",
            session: &self.session,
        })
    }

    fn core(&self) -> crate::runner::Binding {
        open_tests::head_binding(&self.session, "prefrontal-core")
    }

    /// Core adopts the head with its plan; `senders` names the plan's senders, among
    /// them `stopper`, which may stop a turn.
    async fn adopt(&self, runner: &crate::runner::Runner, senders: bool) {
        self.adopt_plan(runner, open_tests::head_plan(false, false, senders))
            .await;
    }

    /// Adopts the session as its owner does, who repeats a `transient` refusal: a Pi's
    /// extension attaches a moment before Pi answers its first command, and until that answer
    /// the runner says that the host is recovering.
    async fn adopt_plan(&self, runner: &crate::runner::Runner, plan: Value) {
        let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
        let request = json!({"send_id": format!("adopt:{identity}"), "plan": plan});
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let core = self.core();
            let adopted =
                open_tests::call_as(runner, &core, "session.adopt", request.clone()).await;
            match adopted {
                Ok(_) => return,
                Err(refusal) if refusal.code == "transient" && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(refusal) => panic!("session.adopt refused: {refusal:?}"),
            }
        }
    }

    /// Waits until the stand-in model service has a request holding `text`.
    async fn requested(&self, text: &str) {
        let port = self.mock.1;
        until(
            &format!("a model request with {text}"),
            30,
            &self.stderr,
            || {
                open_tests::captures(port)
                    .iter()
                    .any(|capture| capture["body"].to_string().contains(text))
            },
        )
        .await;
    }

    /// The model each request holding `text` named, oldest first.
    fn models_asked_for(&self, text: &str) -> Vec<Value> {
        open_tests::captures(self.mock.1)
            .iter()
            .filter(|capture| capture["body"]["messages"].to_string().contains(text))
            .map(|capture| capture["body"]["model"].clone())
            .collect()
    }

    /// The RPC pipe of the Pi the head's session is bound to now, as the module holds it.
    fn pipe(&self, runner: &crate::runner::Runner) -> std::sync::Arc<crate::pi_hosted::rpc::PiRpc> {
        let key = runner.session(&self.reference()).unwrap().unwrap().key;
        open_tests::host(&self.f)
            .rpc_of(&key)
            .expect("the head's session is bound to its Pi")
    }
}

/// A run's status once it is neither running nor waiting to run.
async fn ended(
    runner: &crate::runner::Runner,
    core: &crate::runner::Binding,
    run_id: &Value,
    seconds: u64,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        let status = open_tests::call_as(runner, core, "run.status", json!({"run_id": run_id}))
            .await
            .unwrap();
        if !matches!(
            status["state"].as_str(),
            Some("active" | "pending" | "paused")
        ) {
            return status;
        }
        assert!(Instant::now() < deadline, "the run never ended: {status}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_reports_host_retry_wait() {
    let rig = rig().await;
    rig.with_pis_own_retries();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "retry", "prompt": "RETRY_ONCE_TURN"}),
    )
    .await;
    let run = &turn["run_id"];
    crate::runner::host_retry::tests::check_real_wait(
        &runner,
        &core,
        run,
        "pi",
        "provider_retry",
        1,
    )
    .await;
    let status = ended(&runner, &core, run, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status.get("awaits").is_none(), "{status}");
    assert_eq!(rig.models_asked_for("RETRY_ONCE_TURN").len(), 2);
    hosted.shutdown().await;
}

/// The whole life of a hosted head on real Pi: a session file made by Pi, `pi-head add`,
/// the module starting Pi headless with this build's extension and anthropic-auth, the
/// head attaching and completing a runner send that Pi stores in its session file, Pi
/// started again and attached again after it is killed, and `pi-head remove` stopping it
/// with no Pi left. `PI_BIN` names the pinned Pi binary; the build
/// must be clean, since the extension folder is named by the build's commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
#[cfg(unix)]
async fn real_hosted_pi_head_runs_restarts_and_stops() {
    let rig = rig().await;
    let settings = rig.settings(open_tests::host(&rig.f));
    let loader_enabled = std::env::var_os("THALAMUS_PI_LOADER").is_some();
    assert_eq!(
        settings.hosted.loader.is_some(),
        loader_enabled,
        "THALAMUS_PI_LOADER selects the hosted loader"
    );
    assert_eq!(settings.health.is_some(), loader_enabled);
    let hosted = rig.start().await;
    let first = running_pid(&rig.data).expect("the head's Pi has a process record");
    let seen: Value = serde_json::from_slice(
        &std::fs::read(format!("{}.{first}", rig.probe.display())).expect("anthropic-auth loaded"),
    )
    .unwrap();
    assert_eq!(
        seen,
        json!({"auth_file": rig.home.join(".pi/agent/anthropic-auth.json"),
            "vault": "/vault/claustrum.json", "discovery": null, "launch": []}),
        "anthropic-auth saw another environment"
    );

    // A runner send completes a turn, and Pi stores it in its own session file.
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let send = |id: &str, prompt: &str| json!({"send_id": id, "prompt": prompt, "model": {"provider": "probe", "model": "probe"}});
    let turn = open_tests::went_out(&runner, &core, &send("hosted-1", "HOSTED_FIRST")).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(open_tests::captures(rig.mock.1)
        .iter()
        .any(|capture| capture["body"].to_string().contains("HOSTED_FIRST")));
    stored(&rig.session_file, "HOSTED_FIRST", &rig.stderr).await;
    if let Some(loader) = &rig.loader {
        let health = loader.health.report().2;
        let reports = health["components"]["plugin_loaders"]["reports"]
            .as_array()
            .expect("the hosted loader reported its version");
        let report = reports
            .iter()
            .find(|report| report["loader"] == "pi-loader/1")
            .unwrap_or_else(|| panic!("no real Pi loader report: {health}"));
        assert_eq!(
            report["version"],
            crate::tests::loader_versions::Versions::digest(&loader.version),
            "{health}"
        );
        eprintln!("THALAMUS_PI_LOADER loader report: {report}");
    }

    // Killed, the head's Pi is started again and attaches again: the next send reaches
    // the new Pi and completes there.
    kill_hard(first);
    until("the head's Pi to start again", 30, &rig.stderr, || {
        running_pid(&rig.data).is_some_and(|pid| pid != first)
    })
    .await;
    let second = running_pid(&rig.data).unwrap();
    let turn = open_tests::went_out(&runner, &core, &send("hosted-2", "HOSTED_SECOND")).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    stored(&rig.session_file, "HOSTED_SECOND", &rig.stderr).await;
    assert!(
        std::path::Path::new(&format!("{}.{second}", rig.probe.display())).exists(),
        "the restarted Pi didn't load anthropic-auth"
    );

    // Removed, the head stops by the stop ladder, and no Pi is left on its session file.
    assert_eq!(
        run(args(&[
            "remove",
            "--data",
            rig.data.to_str().unwrap(),
            "--name",
            "demo"
        ])),
        0
    );
    until("the removed head to stop", 30, &rig.stderr, || {
        read_identity(second).unwrap().is_none() && running_pid(&rig.data).is_none()
    })
    .await;
    // The holder and its keeper leave right after the Pi they held.
    until(
        "no process left on the head's session file",
        10,
        &rig.stderr,
        || processes_naming(&rig.session_file).is_empty(),
    )
    .await;
    hosted.shutdown().await;
}

/// The real Pi stays idle while its holder closes stdin. Each prompt attempt gets
/// the holder's zero-byte proof, so the runner retries once and reports `not_delivered`.
/// Resuming Pi, replacing it and reopening the module never puts the prompt in its journal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
#[cfg(unix)]
async fn real_hosted_pi_with_closed_stdin_retries_once_then_reads_not_delivered() {
    #[cfg(not(feature = "test-support"))]
    panic!("closed-stdin fault injection needs --features test-support");
    #[cfg(feature = "test-support")]
    {
        use thalamus_harness::process_identity::signal_process;
        let mut rig = rig().await;
        let hosted = rig.start().await;
        let runner = open_tests::runner(&rig.f);
        let core = rig.core();
        rig.adopt(&runner, false).await;
        // Warm the selected model and level before pausing Pi: neither prompt attempt
        // needs a model-preparation answer from the paused process.
        let send = |id: &str, text: &str| {
            json!({"send_id": id, "prompt": text,
        "model": {"provider": "probe", "model": "probe"}})
        };
        let warm = open_tests::went_out(&runner, &core, &send("warm", "WARM_STDIN_TEST")).await;
        assert_eq!(
            open_tests::run_end(&runner, &core, &warm["run_id"]).await["state"],
            "completed"
        );
        let pid = running_pid(&rig.data).unwrap();
        let identity = read_identity(pid).unwrap().unwrap();
        struct Resume(thalamus_harness::process_identity::ProcessIdentity);
        impl Drop for Resume {
            fn drop(&mut self) {
                let _ = signal_process(&self.0, libc::SIGCONT);
            }
        }
        assert!(signal_process(&identity, libc::SIGSTOP).unwrap());
        let resume = Resume(identity);
        rig.pipe(&runner).close_held_stdin_for_test().await;
        const TEXT: &str = "REAL_PI_ZERO_BYTE_PROMPT";
        open_tests::call_as(&runner, &core, "session.send", send("zero-write", TEXT))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let answer = loop {
            runner.host_reported(&rig.reference()).await;
            let answer = open_tests::call_as(
                &runner,
                &core,
                "session.send_status",
                json!({"send_id": "zero-write"}),
            )
            .await
            .unwrap();
            if answer["state"] == "not_delivered" {
                break answer;
            }
            assert!(tokio::time::Instant::now() < deadline, "{answer}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(answer["reason"], "handover_failed", "{answer}");
        let result = open_tests::call_as(
            &runner,
            &core,
            "run.result",
            json!({"run_id": answer["run_id"]}),
        )
        .await
        .unwrap();
        assert_eq!(result["state"], "error", "{result}");
        assert_eq!(result["error"]["cause"], "nothing_written", "{result}");
        let receipts = open_tests::host(&rig.f)
            .ledger()
            .lock()
            .unwrap()
            .session_receipts(&thalamus_harness::contract::SessionId(rig.session.clone()))
            .unwrap();
        let zero_writes: Vec<_> = receipts.iter().filter(|r| r.request.text == TEXT).collect();
        assert_eq!(zero_writes.len(), 2, "{zero_writes:?}");
        assert!(zero_writes.iter().all(|r| r
            .not_forwarded
            .as_ref()
            .is_some_and(|p| p.cause == "nothing_written")));
        drop(resume);
        until("Pi to restart after stdin EOF", 30, &rig.stderr, || {
            running_pid(&rig.data).is_some_and(|next| next != pid)
        })
        .await;
        for _ in 0..2 {
            runner.host_reported(&rig.reference()).await;
        }
        assert!(!std::fs::read_to_string(&rig.session_file)
            .unwrap()
            .contains(TEXT));
        drop(runner);
        let hosted = rig.reopen(hosted).await;
        let runner = open_tests::runner(&rig.f);
        runner.host_reported(&rig.reference()).await;
        let after = open_tests::call_as(
            &runner,
            &rig.core(),
            "session.send_status",
            json!({"send_id": "zero-write"}),
        )
        .await
        .unwrap();
        assert_eq!(after, answer);
        assert!(!std::fs::read_to_string(&rig.session_file)
            .unwrap()
            .contains(TEXT));
        assert!(open_tests::captures(rig.mock.1)
            .iter()
            .all(|c| !c["body"].to_string().contains(TEXT)));
        hosted.shutdown().await;
    }
}

/// Whether a hosted head's Pi runs a turn comes from Pi's own RPC events: the module
/// sees it busy while a turn streams and idle once it settles, with no report from the
/// extension, and the run ends on that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_heads_busy_and_idle_come_from_rpc() {
    let rig = rig_with_commit("012345678".into()).await;
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let key = runner.session(&rig.reference()).unwrap().unwrap().key;
    let native = thalamus_harness::contract::SessionId(rig.session.clone());
    let state = || {
        let (host, key, native) = (host.clone(), key.clone(), native.clone());
        async move {
            use crate::runner::host::Host;
            host.state(&key, &native).await.unwrap().0
        }
    };
    // Read from Pi with `get_state` at attach, before any turn.
    let deadline = Instant::now() + Duration::from_secs(10);
    while state().await != crate::runner::host::HostState::Idle {
        assert!(Instant::now() < deadline, "Pi's state was never read");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let reported = pi_state(&rig, &runner).await;
    assert_eq!(reported["autoCompactionEnabled"], false, "{reported}");
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "slow", "prompt": "SLOW_TURN BUSY_PROBE"}),
    )
    .await;
    // The reply takes about a second to stream: Pi is busy for all of it.
    let mut busy = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !busy {
        busy = state().await == crate::runner::host::HostState::Busy;
        assert!(Instant::now() < deadline, "Pi never read as busy");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(state().await, crate::runner::host::HostState::Idle);
    hosted.shutdown().await;
}

/// Stop cancels only the running turn. A steer Pi has not taken starts its own run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_stop_cancels_the_turn_and_runs_an_untaken_steer() {
    use thalamus_harness::ledger::ReceiptState;
    let rig = rig().await;
    open_tests::name_senders(&rig.f);
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, true).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "stalled", "prompt": "STOP_ME STALL_TURN"}),
    )
    .await;
    rig.requested("STOP_ME").await;
    open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "queued-steer", "prompt": "QUEUED_STEER", "delivery": "steer"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the steer was refused: {refusal:?}"));
    let steer = || {
        host.ledger()
            .lock()
            .unwrap()
            .session_receipts(&thalamus_harness::contract::SessionId(rig.session.clone()))
            .unwrap()
            .into_iter()
            .find(|receipt| receipt.request.text.contains("QUEUED_STEER"))
    };
    // The extension has claimed it and handed it to Pi, which queues it for the turn.
    until("the steer to be handed to Pi", 20, &rig.stderr, || {
        steer().is_some_and(|receipt| receipt.state == ReceiptState::HandedToHost)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let stopped_at = Instant::now();
    let cancelled = open_tests::call_as(
        &runner,
        &open_tests::head_binding(&rig.session, "stopper"),
        "run.cancel",
        json!({"run_id": turn["run_id"]}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("run.cancel refused: {refusal:?}"));
    assert_eq!(cancelled, "ack");
    let status = ended(&runner, &core, &turn["run_id"], 20).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(
        stopped_at.elapsed() < Duration::from_secs(20),
        "the turn ran on to its stalled reply"
    );
    let successor = turn_end::delivered_turn(&rig, &runner, &core, "queued-steer").await;
    assert_ne!(successor["run_id"], turn["run_id"]);
    assert_eq!(
        ended(&runner, &core, &successor["run_id"], 30).await["state"],
        "completed"
    );
    let next = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "after-stop", "prompt": "AFTER_STOP"}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &next["run_id"]).await;
    assert!(!rig.models_asked_for("QUEUED_STEER").is_empty());
    // The send after the stop completes as usual.
    assert_eq!(status["state"], "completed", "{status}");
    hosted.shutdown().await;
}

/// A module restart in the middle of a turn: the hosted Pi stops with the module, the
/// restarted module starts it again, and at attach reads Pi's state with `get_state`
/// (idle). The watcher then resumes the unfinished step under the original run id,
/// and the next send completes as usual.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_restarted_mid_turn_reads_pis_state_back() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "cut-off", "prompt": "CUT_OFF HOLD_TURN"}),
    )
    .await;
    rig.requested("CUT_OFF").await;
    let first = running_pid(&rig.data).unwrap();

    // The module stops: its head's Pi with it, and its endpoint.
    hosted.shutdown().await;
    rig.f.endpoint.close();
    assert!(read_identity(first).unwrap().is_none());
    open_tests::release_held_reply(rig.mock.1);

    // The restarted module: new memory on the same store, a new holder-facing endpoint, and
    // the recovery a module runs as it starts.
    let restarted = open_tests::restarted(&rig.f);
    let (runner, host) = open_tests::parts(&restarted);
    // The recovery looks at the session before its Pi has started, let alone attached.
    let hosted = start_with(rig.settings_for(host.clone(), &restarted));
    tokio::spawn(runner.background_recovery());
    until(
        "the head to attach to the restarted module",
        60,
        &rig.stderr,
        || open_tests::attached_to(&restarted, &rig.session),
    )
    .await;
    // The new Pi's state, read with `get_state` at attach, before any turn.
    let key = runner.session(&rig.reference()).unwrap().unwrap().key;
    let native = thalamus_harness::contract::SessionId(rig.session.clone());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        use crate::runner::host::Host;
        let state = host.state(&key, &native).await.unwrap().0;
        if state == crate::runner::host::HostState::Idle {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the new Pi's state was never read: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let watcher = runner.spawn_watcher();
    until("the restarted Pi to ask again", 30, &rig.stderr, || {
        rig.models_asked_for("CUT_OFF").len() == 2
    })
    .await;
    open_tests::release_held_reply(rig.mock.1);
    let status = ended(&runner, &core, &turn["run_id"], 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    let next = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "after-restart", "prompt": "AFTER_RESTART"}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &next["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    hosted.shutdown().await;
    watcher.abort();
}

/// The holder record of the rig's head.
fn head_holder(data: &std::path::Path) -> thalamus_holder::record::HolderRecord {
    thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(data),
        "pi-demo",
    ))
    .unwrap()
    .expect("the head's holder record")
}

/// A turn in flight when the module stops keeping its heads finishes after the next start
/// under its original run id, on the same Pi: the new instance, over the store opened again
/// from its file and with nothing of the old instance's memory, adopts the Pi its holder
/// kept once Pi answers through it, and the extension attaches to it again. If Pi or its
/// holder is killed mid-turn, the run instead pauses for restart. Once the old Pi is proven
/// gone, the replacement resends the interrupted model request and the original run
/// completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_turn_survives_a_restart_and_runs_end_by_holder_evidence() {
    #[cfg(unix)]
    use thalamus_harness::process_identity::{proven_gone, signal_process};
    let mut rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "across", "prompt": "HOLD_TURN across a restart"}),
    )
    .await;
    rig.requested("HOLD_TURN across").await;
    let pi = running_pid(&rig.data).unwrap();
    let identity = read_identity(pi).unwrap().unwrap();
    let holder = head_holder(&rig.data).holder;
    let epoch = open_tests::epoch(&rig.f);
    drop(runner);

    let hosted = rig.reopen(hosted).await;
    assert!(
        open_tests::epoch(&rig.f) > epoch,
        "the store wasn't opened again"
    );
    let runner = open_tests::runner(&rig.f);
    until(
        "the extension to attach to the restarted module",
        60,
        &rig.stderr,
        || open_tests::attached(&rig.f, &rig.session),
    )
    .await;
    rig.assert_private_secrets().await;
    assert_eq!(
        read_identity(pi).unwrap(),
        Some(identity.clone()),
        "the restart replaced Pi"
    );
    assert_eq!(
        head_holder(&rig.data).holder,
        holder,
        "a second holder started"
    );
    open_tests::release_held_reply(rig.mock.1);
    // Read by the run id the send named before the restart.
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["reason"].is_null(), "{status}");
    assert_eq!(running_pid(&rig.data), Some(pi), "a second Pi started");

    #[cfg(windows)]
    {
        // Removing the listing must stop the adopted holder, its keeper (which owns
        // the Windows Job Object), and Pi itself.
        let record = head_holder(&rig.data);
        remove(&folder(&rig.data), "demo").unwrap();
        until(
            "the removed head and its holder to stop",
            30,
            &rig.stderr,
            || {
                thalamus_holder::record::absence(&record) == thalamus_holder::record::Absence::Gone
                    && running_pid(&rig.data).is_none()
            },
        )
        .await;
    }

    #[cfg(unix)]
    {
        // The reopened fixture runs startup recovery once. Like the module, it also
        // needs a watcher to resume runs interrupted by a later host exit.
        let watcher = runner.spawn_watcher();
        for (send_id, prompt, kill_holder) in [
            ("pi-killed", "HOLD_TURN while Pi is killed", false),
            (
                "holder-killed",
                "HOLD_TURN while its holder is killed",
                true,
            ),
        ] {
            let record = head_holder(&rig.data);
            let old = record.host.unwrap().identity;
            let target = if kill_holder {
                &record.holder.identity
            } else {
                &old
            };
            let before = open_tests::captures(rig.mock.1).len();
            let requests = || {
                open_tests::captures(rig.mock.1)
                    .into_iter()
                    .skip(before)
                    .collect::<Vec<_>>()
            };
            let run = open_tests::went_out(
                &runner,
                &core,
                &json!({"send_id": send_id, "prompt": prompt}),
            )
            .await;
            let run_id = &run["run_id"];
            rig.requested(prompt).await;
            assert_eq!(requests().len(), 1, "{send_id}");
            assert!(matches!(signal_process(target, libc::SIGKILL), Ok(true)));

            let deadline = Instant::now() + Duration::from_secs(30);
            let paused = loop {
                let status =
                    open_tests::call_as(&runner, &core, "run.status", json!({"run_id": run_id}))
                        .await
                        .unwrap();
                if status["state"] == "paused" {
                    break status;
                }
                assert!(
                    Instant::now() < deadline
                        && matches!(status["state"].as_str(), Some("active" | "pending")),
                    "{send_id}: the run did not pause for restart: {status}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            assert_eq!(paused["reason"], "restart", "{send_id}: {paused}");
            assert_eq!(paused["awaits"]["party"], "runner", "{send_id}: {paused}");
            assert_eq!(paused["awaits"]["reason"], "restart", "{send_id}: {paused}");
            assert!(
                proven_gone(&old),
                "{send_id}: Pi was still alive at the restart pause"
            );
            assert_eq!(
                requests().len(),
                1,
                "{send_id}: replay preceded proof of Pi's exit"
            );

            until("the replacement Pi to attach", 60, &rig.stderr, || {
                running_pid(&rig.data).is_some_and(|pid| pid != old.pid)
                    && open_tests::attached(&rig.f, &rig.session)
            })
            .await;
            let replacement = running_pid(&rig.data).unwrap();
            until(
                "the cut step to reach the model again",
                30,
                &rig.stderr,
                || requests().len() >= 2,
            )
            .await;
            let replayed = requests();
            assert_eq!(replayed.len(), 2, "{send_id}: {replayed:?}");
            assert_eq!(
                replayed[0]["body"]["messages"], replayed[1]["body"]["messages"],
                "{send_id}"
            );

            // The replacement's request contains HOLD_TURN too. Wait for it before
            // releasing the mock's shared hold.
            open_tests::release_held_reply(rig.mock.1);
            let status = ended(&runner, &core, run_id, 60).await;
            assert_eq!(status["state"], "completed", "{send_id}: {status}");
            assert!(status["reason"].is_null(), "{send_id}: {status}");
            assert_eq!(
                requests().len(),
                2,
                "{send_id}: an extra request reached the model"
            );
            assert_eq!(
                running_pid(&rig.data),
                Some(replacement),
                "{send_id}: another Pi started"
            );
            eprintln!(
                "{send_id}: Pi {} proven gone at pause (runner/restart); Pi {replacement} resent the cut step once; run {run_id} completed",
                old.pid
            );
        }
        watcher.abort();
    }
    hosted.shutdown().await;
}

/// A head whose module goes away mid-run waits for it before its next model request, even
/// in a run the module said needn't ask (`per_request: false`): that request reaches the
/// model only once a module instance has adopted the head again, and the run completes on
/// the same Pi. The run's first request is held at the model while the module goes; its
/// reply ends in a call to a tool the plan doesn't offer, so Pi makes the run's next
/// request at once, with the module away. While it is away the head's holder answers
/// `503 recovering`, which the extension waits through on the same link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_waits_for_its_module_before_its_next_model_request() {
    let mut rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "gated", "prompt": "GATED_RUN HOLD_TURN HEAD_FIXTURE"}),
    )
    .await;
    rig.requested("GATED_RUN").await;
    let pi = running_pid(&rig.data).unwrap();
    let identity = read_identity(pi).unwrap().unwrap();
    drop(runner);

    rig.go_away(hosted).await;
    let asked = |rig: &Rig| {
        open_tests::captures(rig.mock.1)
            .iter()
            .filter(|capture| {
                capture["body"]["messages"]
                    .to_string()
                    .contains("GATED_RUN")
            })
            .count()
    };
    // The first reply finishes; its tool call fails without the module, and Pi wants the
    // run's next request at once. The module stays away for longer than a model request's
    // own bound (head/step.ts `STEP_DEADLINE_MS`, 30 s), which the outage replaces.
    open_tests::release_held_reply(rig.mock.1);
    tokio::time::sleep(Duration::from_secs(40)).await;
    assert_eq!(
        asked(&rig),
        1,
        "a model request went out while the module was away"
    );
    assert_eq!(
        read_identity(pi).unwrap(),
        Some(identity.clone()),
        "Pi was replaced"
    );

    let hosted = rig.come_back().await;
    let runner = open_tests::runner(&rig.f);
    until(
        "the run's next model request, once the module is back",
        60,
        &rig.stderr,
        || asked(&rig) >= 2,
    )
    .await;
    open_tests::release_held_reply(rig.mock.1);
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(asked(&rig), 2, "the run's requests went out more than once");
    assert_eq!(
        read_identity(pi).unwrap(),
        Some(identity),
        "Pi was replaced"
    );
    hosted.shutdown().await;
}

/// A Pi its holder marks as a managed head (`THALAMUS_MANAGED_HEAD`) runs nothing while
/// its attach is still unanswered: a prompt sent to it over its RPC pipe starts no run
/// that reaches the model, and Pi itself keeps running. This is the state a Pi is in for
/// as long as its module is away, which its extension waits out for minutes, so it is the
/// window in which an unguarded Pi would answer with its own tools and system prompt.
///
/// The instance that launches the Pi never answers the open: its holder reaches no
/// endpoint, so every request of the extension is answered `503 recovering`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_unattached_runs_no_agent() {
    let rig = rig().await;
    let calls = open_tests::captures(rig.mock.1).len();
    let host = open_tests::host(&rig.f);
    // A Pi this instance launched that never attaches is stopped once its attach deadline
    // (30 s by default) passes, a different rule from the one tested here. The deadline is
    // moved past the test's end so the Pi is still running when the test looks, however
    // long Pi takes to start.
    let mut settings = rig.settings(host.clone());
    settings.attach_within = Duration::from_secs(120);
    settings.endpoint = Some(std::sync::Weak::new());
    // The holder image is a cargo build of the module binary the first time a test asks
    // for it, which can take more than the wait below; it is built before the head starts.
    crate::holder_launch::image().expect("the holder image");
    let hosted = start_with(settings);
    until("the head's Pi to start", 30, &rig.stderr, || {
        running_pid(&rig.data).is_some()
    })
    .await;
    let pi = running_pid(&rig.data).unwrap();
    // Time for Pi to load the extension and send its first open, which nothing answers.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        !open_tests::attached(&rig.f, &rig.session),
        "the head attached with no endpoint to answer it"
    );
    let pipe = host
        .hosted_pipes_for_test()
        .pop()
        .expect("the module holds the unattached Pi's RPC pipe");
    let answer = pipe
        .call(
            json!({"type": "prompt", "message": "UNATTACHED_PROMPT"}),
            Duration::from_secs(10),
        )
        .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        open_tests::captures(rig.mock.1).len(),
        calls,
        "an unattached managed head called the model (prompt answered {answer:?})"
    );
    assert!(read_identity(pi).unwrap().is_some(), "Pi stopped");
    hosted.shutdown().await;
}

/// A Pi whose attach the module refuses calls no model and doesn't stay: its extension
/// shuts it down, and the module starts the head again, which is how a refusal that can
/// pass (here a tool provider that isn't answering) is tried again. A prompt sent to the
/// refused Pi before it has gone starts no run that reaches the model.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_refused_at_attach_runs_no_agent_and_is_started_again() {
    let rig = rig().await;
    let calls = open_tests::captures(rig.mock.1).len();
    open_tests::refuse_plans(&rig.f);
    let host = open_tests::host(&rig.f);
    let mut settings = rig.settings(host.clone());
    settings.attach_within = Duration::from_secs(120);
    crate::holder_launch::image().expect("the holder image");
    let hosted = start_with(settings);
    until("the Pi's attach to be refused", 30, &rig.stderr, || {
        host.attach_states()
            .iter()
            .any(|state| matches!(state, crate::pi_head::AttachState::Refused(_)))
    })
    .await;
    let first = running_pid(&rig.data);
    // The refused Pi may already be shutting down, so the prompt's own answer says
    // nothing: only the model's captures do.
    if let Some(pipe) = host.hosted_pipes_for_test().pop() {
        let _ = pipe
            .call(
                json!({"type": "prompt", "message": "REFUSED_PROMPT"}),
                Duration::from_secs(10),
            )
            .await;
    }
    until("the head to be started again", 60, &rig.stderr, || {
        running_pid(&rig.data).is_some_and(|pid| Some(pid) != first)
    })
    .await;
    assert_eq!(
        open_tests::captures(rig.mock.1).len(),
        calls,
        "a managed head whose attach was refused called the model"
    );
    hosted.shutdown().await;
}

/// A refused Pi that is sent nothing still goes. Pi in RPC mode acts on its extension's
/// shutdown request only when a command finishes or a run settles, and nobody sends a
/// refused Pi a turn, so the module asks it for its state until it has gone. The module
/// itself never stops a held Pi for a refused attach: the only thing of its own that
/// would is the attach deadline of a Pi it launched, set here far beyond this test's
/// wait, so the Pi that goes went by its extension's request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_refused_at_attach_and_sent_nothing_is_started_again() {
    let rig = rig().await;
    let calls = open_tests::captures(rig.mock.1).len();
    open_tests::refuse_plans(&rig.f);
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.attach_within = Duration::from_secs(600);
    crate::holder_launch::image().expect("the holder image");
    let hosted = start_with(settings);
    until("the head's Pi to start", 30, &rig.stderr, || {
        running_pid(&rig.data).is_some()
    })
    .await;
    let first = running_pid(&rig.data);
    // Pi ends within a moment of the refusal, and its attach state goes with it. What stays is
    // that its plan was asked for, which no provider answered.
    until("the Pi's attach to be refused", 30, &rig.stderr, || {
        let provider = open_tests::provider(&rig.f);
        let asked = provider.requests.lock().unwrap();
        asked.iter().any(|(module, _)| module == "aft")
    })
    .await;
    until("the head to be started again", 60, &rig.stderr, || {
        running_pid(&rig.data).is_some_and(|pid| Some(pid) != first)
    })
    .await;
    assert_eq!(
        open_tests::captures(rig.mock.1).len(),
        calls,
        "a managed head whose attach was refused called the model"
    );
    hosted.shutdown().await;
}

/// A Pi whose module goes away while it starts attaches once a module instance is back,
/// and its first turn is offered the plan's tools and system text. Pi reads nothing from
/// its RPC pipe until the extension's session_start handlers have returned, and the new
/// instance adopts the Pi only once the Pi answers over that pipe, so the extension's
/// first open must not hold session_start up: it waits in the background, through the
/// holder's `503 recovering`, and the session is set up once the open is answered.
///
/// The instance that launches the Pi never answers the open (its holder reaches no
/// endpoint, so every plugin request is answered `503 recovering`), then goes; the next
/// instance adopts the held Pi and answers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_attaches_after_an_outage_at_its_start_and_offers_the_plans_tools() {
    let mut rig = rig().await;
    // The holder image is a cargo build of the module binary the first time a test asks
    // for it; it is built before the head starts, so the Pi starts at once.
    crate::holder_launch::image().expect("the holder image");
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.endpoint = Some(std::sync::Weak::new());
    let hosted = start_with(settings);
    until("the head's Pi to start", 30, &rig.stderr, || {
        running_pid(&rig.data).is_some()
    })
    .await;
    let pi = running_pid(&rig.data).unwrap();
    let identity = read_identity(pi).unwrap().unwrap();
    // Time for Pi to load the extension and send its first open, which no instance answers.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        !open_tests::attached(&rig.f, &rig.session),
        "the head attached with no endpoint to answer it"
    );

    rig.go_away(hosted).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let hosted = rig.come_back().await;
    until(
        "the head to attach once its module is back",
        90,
        &rig.stderr,
        || open_tests::attached(&rig.f, &rig.session),
    )
    .await;
    assert_eq!(
        read_identity(pi).unwrap(),
        Some(identity.clone()),
        "Pi was replaced"
    );

    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "first", "prompt": "FIRST_AFTER_ATTACH"}),
    )
    .await;
    rig.requested("FIRST_AFTER_ATTACH").await;
    let first = open_tests::captures(rig.mock.1)
        .into_iter()
        .find(|capture| {
            capture["body"]["messages"]
                .to_string()
                .contains("FIRST_AFTER_ATTACH")
        })
        .unwrap();
    assert!(
        first["body"]["tools"].to_string().contains("knowhow"),
        "the first turn after attach wasn't offered the plan's tools: {first}"
    );
    assert!(
        first["body"].to_string().contains("Frozen Pi system"),
        "the first turn after attach didn't use the plan's system text: {first}"
    );
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        read_identity(pi).unwrap(),
        Some(identity),
        "Pi was replaced"
    );
    hosted.shutdown().await;
}

/// A stopped Pi cannot read the result of a tool call still held by its provider. The
/// run ends interrupted, but the provider's late result still reaches the restarted
/// session as a notice. Asking again under the original tool call key gets its recorded
/// unknown outcome without running the tool twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_held_tool_call_survives_a_module_restart() {
    use crate::runner::store::tool_call_records::CallState;
    use cortexkit_role_llm_runner::delivery_order::PlanSender;
    crate::head_tools::set_wait_slice_for_test(Duration::from_millis(500));
    let rig = rig().await;
    let provider = open_tests::provider(&rig.f);
    provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}),
    );
    let mut plan = open_tests::head_plan(false, false, false);
    plan["senders"] = json!([PlanSender::new("aft").with_idle_start()]);
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt_plan(&runner, plan).await;
    let reference = rig.reference();
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "held-restart", "prompt": "TOOL_TURN held across a restart"}),
    )
    .await;
    let bash_requests = || -> Vec<Value> {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body.clone())
            .collect()
    };
    // The extension sent the call, and the provider holds it: its record says so.
    let deadline = Instant::now() + Duration::from_secs(60);
    let sent = loop {
        let sent = bash_requests().first().cloned();
        if let Some(sent) = sent.filter(|sent| {
            runner
                .tool_call_record(&reference, sent["call_key"].as_str().unwrap_or_default())
                .unwrap()
                .is_some_and(|record| record.state == CallState::Held)
        }) {
            break sent;
        }
        assert!(Instant::now() < deadline, "the call was never held");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let call_key = sent["call_key"].as_str().unwrap().to_owned();
    let call_id = sent["tool_call_id"].as_str().unwrap().to_owned();
    assert!(
        call_key.ends_with(&format!("/{call_id}")) && call_key != call_id,
        "not a key from Pi's session entry: {call_key}"
    );
    let scope = provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|(module, _, _)| module == "aft")
        .map(|(_, _, scope)| scope.clone())
        .expect("a route to aft was opened");

    // Close the endpoint before Pi stops so the interrupted extension cannot write a
    // tool result. Record the cut with the host stopped before starting the new tools;
    // their startup scan can then see that the session is owed the late result.
    rig.f.endpoint.close();
    hosted.shutdown().await;
    runner
        .seal_session_restart(&reference, "host_exited")
        .await
        .unwrap();
    let status = ended(&runner, &core, &turn["run_id"], 30).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(
        status["indeterminate_tool_calls"],
        json!([call_id]),
        "{status}"
    );
    let debts = runner.waiting_notices().unwrap();
    assert_eq!(debts.len(), 1, "{debts:?}");
    assert_eq!(debts[0].call_key, call_key);
    let restarted = open_tests::restarted(&rig.f);
    let (runner, host) = open_tests::parts(&restarted);
    let watcher = runner.spawn_watcher();
    tokio::spawn(runner.background_recovery());
    let hosted = start_with(rig.settings_for(host.clone(), &restarted));
    until(
        "the head to attach to the restarted module",
        60,
        &rig.stderr,
        || open_tests::attached_to(&restarted, &rig.session),
    )
    .await;

    // The provider settles the call after the restart, for the scope it was sent under.
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner,
        &scope.scope_ref,
        scope.epoch,
        // The custodian is the module this process runs as, which carried the call.
        format!("reserved:{}", crate::MODULE_ID),
        &call_key,
        "consented-after-restart",
        1_780_000_000_000,
    )
    .with_result(json!({"content": [{"type": "text", "text": "CONSENTED_AFTER_RESTART"}]}));
    let acks = || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "late_results.ack")
            .count()
    };
    let acked_before = acks();
    provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
    until(
        "the late result to become a notice",
        60,
        &rig.stderr,
        || acks() > acked_before && runner.waiting_notices().unwrap().is_empty(),
    )
    .await;
    rig.requested("CONSENTED_AFTER_RESTART").await;
    let record = runner
        .tool_call_record(&reference, &call_key)
        .unwrap()
        .expect("the call's record outlived the restart");
    assert_eq!(record.state, CallState::Done, "{record:?}");
    assert_eq!(
        record.outcome.as_ref().unwrap()["outcome"],
        "outcome_unknown",
        "{record:?}"
    );
    assert!(
        host.ledger()
            .lock()
            .unwrap()
            .late_entries("aft", &call_key)
            .unwrap()
            .is_empty(),
        "the late result is still stored after the notice took it"
    );
    // The extension asks again after reconnecting, with the same call.
    let answer = open_tests::head_request(
        &restarted,
        &rig.session,
        crate::bridge::shim_v4::PI_TOOLS_EXECUTE,
        json!({"session_id": rig.session, "call_id": call_id, "call_key": call_key,
            "tool": "bash", "args": sent["arguments"]}),
    )
    .await
    .unwrap();
    assert_eq!(
        answer["result"],
        *record.outcome.as_ref().unwrap(),
        "{answer}"
    );
    let calls = bash_requests()
        .into_iter()
        .filter(|body| body["call_key"] == call_key.as_str())
        .count();
    assert_eq!(calls, 1, "the provider was asked to run the call again");
    hosted.shutdown().await;
    watcher.abort();
}

/// A call of aft's `tool` that has reached it loses its route as the daemon closes it for a
/// restart of this module. aft goes on with it and answers in its late results.
fn ends_with_the_restart(provider: &crate::runner::test_fakes::FakeProvider, tool: &str) {
    provider.late_results.lock().unwrap().insert("aft".into());
    provider.execution_modes.lock().unwrap().push((
        "aft".into(),
        tool.into(),
        subc_protocol::manifest::ExecutionMode::Mutating,
    ));
    let tool = ("aft".into(), tool.into());
    provider
        .tool_replies
        .lock()
        .unwrap()
        .insert(tool.clone(), json!({}));
    provider.tool_errors.lock().unwrap().insert(
        tool,
        [crate::native_tools::Outcome::unknown_with_route_end(
            "provider_route_closed",
            json!({"cause":"route_closed"}),
            Some(subc_client_rs::consumer::RouteEndReason::Daemon(
                subc_client_rs::RouteCloseReason::Restart,
            )),
        )]
        .into(),
    );
}

/// aft's late result for the call `key`, sent under `scope`: `text`.
fn answers_late(
    provider: &crate::runner::test_fakes::FakeProvider,
    scope: crate::management::SessionScope,
    key: &str,
    text: &str,
) {
    let subc_protocol::Principal::Reserved { module_id } = scope.owner else {
        panic!("the provider call didn't use a reserved scope owner");
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        format!("reserved:{module_id}"),
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        key,
        "settled-after-rebind",
        crate::now().0,
    )
    .with_result(json!({"content":[{"type":"text","text":text}]}));
    let entry = serde_json::to_value(entry).unwrap();
    provider.late.lock().unwrap().push(entry);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_recovers_an_unanswered_tool_after_restart() {
    use crate::runner::store::tool_call_records::CallState;
    let mut rig = rig().await;
    let original = open_tests::provider(&rig.f);
    ends_with_the_restart(&original, "bash");
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    *original.tool_gate.lock().unwrap() = Some(gate.clone());
    let hosted = rig.start().await;
    let pi = read_identity(running_pid(&rig.data).unwrap())
        .unwrap()
        .unwrap();
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let reference = rig.reference();
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id":"waiting-restart", "prompt":"TOOL_TURN waits across a restart",
        }),
    )
    .await;
    let sent = || {
        original
            .requests
            .lock()
            .unwrap()
            .iter()
            .find(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body.clone())
    };
    until("the unanswered bash dispatch", 30, &rig.stderr, || {
        sent().is_some()
    })
    .await;
    let sent = sent().unwrap();
    let key = sent["call_key"].as_str().unwrap();
    let record = runner.tool_call_record(&reference, key).unwrap().unwrap();
    assert_eq!(record.state, CallState::Dispatched);
    assert_eq!(record.provider_key, key);
    let scope: crate::management::SessionScope = serde_json::from_str(&record.scope).unwrap();

    runner.set_carry_containment(true);
    runner.set_restarting_with_hosts(true);
    gate.add_permits(1);
    let reply = open_tests::head_request(
        &rig.f.endpoint,
        &rig.session,
        crate::bridge::shim_v4::PI_TOOLS_WAIT,
        json!({"session_id":rig.session,"call_id":sent["tool_call_id"],"call_key":key}),
    )
    .await
    .unwrap();
    assert_eq!(reply, json!({"pending":true}));
    drop(runner);
    rig.go_away(hosted).await;

    let rebound = open_tests::provider(&rig.f);
    rebound.late_results.lock().unwrap().insert("aft".into());
    rebound
        .withdraw_replies
        .lock()
        .unwrap()
        .insert("aft".into(), [Ok(json!({"answer":"unknown_call"}))].into());
    let hosted = rig.come_back().await;
    let asks = || {
        rebound
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "late_results")
    };
    until(
        "the rebound provider's late-results read",
        30,
        &rig.stderr,
        asks,
    )
    .await;
    answers_late(&rebound, scope, key, "PI_RESULT_AFTER_REBIND");
    rig.requested("PI_RESULT_AFTER_REBIND").await;
    let runner = open_tests::runner(&rig.f);
    let status = ended(&runner, &core, &turn["run_id"], 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    let calls = |provider: &crate::runner::test_fakes::FakeProvider| {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| {
                module == "aft" && matches!(body["name"].as_str(), Some("bash" | "tool.withdraw"))
            })
            .map(|(_, body)| body.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(calls(&original), vec![sent]);
    assert!(calls(&rebound).is_empty());
    assert_eq!(
        read_identity(running_pid(&rig.data).unwrap()).unwrap(),
        Some(pi)
    );
    hosted.shutdown().await;
}

/// A send naming another model than the session's selection has Pi switch to it over
/// RPC before its prompt goes out, for that run only: the model call names the send's
/// model, and a later send naming none runs under the selection again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_switches_to_a_sends_model_before_its_prompt() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let alternate = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "alternate", "prompt": "ALTERNATE_MODEL",
            "model": {"provider": "probe", "model": "probe-alt"}}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &alternate["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        rig.models_asked_for("ALTERNATE_MODEL"),
        [json!("probe-alt")]
    );
    // A model no head here lists is refused when the send is.
    let refused = open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "unknown-model", "prompt": "UNKNOWN_MODEL",
            "model": {"provider": "probe", "model": "no-such-model"}}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "model_unknown", "{refused:?}");

    let selected = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "selected", "prompt": "SELECTED_MODEL"}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &selected["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.models_asked_for("SELECTED_MODEL"), [json!("probe")]);
    hosted.shutdown().await;
}

/// A turn Pi ends aborted without the module's stop, as the extension aborts a turn
/// whose model step it refuses, keeps Pi's queue, and a steer still in it held every
/// later delivery back: the extension hands Pi nothing while one waits to be stored.
/// Once Pi settles, the module clears the queue: the steer is recorded as not
/// delivered, never reaches the model, and the next send completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_clears_a_steer_an_abort_left_in_pis_queue() {
    use thalamus_harness::ledger::{NotSentReason, ReceiptState};
    let rig = rig().await;
    open_tests::name_senders(&rig.f);
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, true).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "aborted", "prompt": "ABORTED_TURN STALL_TURN"}),
    )
    .await;
    rig.requested("ABORTED_TURN").await;
    open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "left-steer", "prompt": "LEFT_STEER", "delivery": "steer"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the steer was refused: {refusal:?}"));
    let steer = || {
        host.ledger()
            .lock()
            .unwrap()
            .session_receipts(&thalamus_harness::contract::SessionId(rig.session.clone()))
            .unwrap()
            .into_iter()
            .find(|receipt| receipt.request.text.contains("LEFT_STEER"))
    };
    until("the steer to be handed to Pi", 20, &rig.stderr, || {
        steer().is_some_and(|receipt| receipt.state == ReceiptState::HandedToHost)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The turn is aborted past the module, as the extension aborts one.
    rig.pipe(&runner)
        .call(
            json!({"type": "abort"}),
            crate::pi_hosted::rpc::ABORT_DEADLINE,
        )
        .await
        .unwrap();
    until(
        "the steer to be cleared from Pi's queue",
        20,
        &rig.stderr,
        || {
            steer().is_some_and(|receipt| {
                receipt.state
                    == ReceiptState::NotSent {
                        reason: NotSentReason::WithdrawnByInterrupt,
                    }
            })
        },
    )
    .await;
    ended(&runner, &core, &turn["run_id"], 30).await;
    // The head takes sends again, and the steer never reaches the model.
    let next = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "after-abort", "prompt": "AFTER_ABORT"}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &next["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        rig.models_asked_for("LEFT_STEER").is_empty(),
        "the cleared steer reached the model"
    );
    hosted.shutdown().await;
}

/// The receipt of the delivery on the rig's session whose text holds `text`.
fn receipt_holding(
    rig: &Rig,
    host: &crate::pi_head::PiHeadHost,
    text: &str,
) -> Option<thalamus_harness::ledger::Receipt> {
    host.ledger()
        .lock()
        .unwrap()
        .session_receipts(&thalamus_harness::contract::SessionId(rig.session.clone()))
        .unwrap()
        .into_iter()
        .find(|receipt| receipt.request.text.contains(text))
}

/// Pi's own state, asked over its RPC pipe.
async fn pi_state(rig: &Rig, runner: &crate::runner::Runner) -> Value {
    rig.pipe(runner).get_state().await.unwrap()
}

/// A steer handed to Pi while its turn runs reaches Pi only once that turn has ended (its
/// way to Pi is held until then, as a steer written in the instant the turn ends is late).
/// Pi 1.5.0 answers it `queued` and starts no turn itself; the runner must wake it.
async fn steer_after_the_turn_ends(
    rig: &Rig,
    runner: &crate::runner::Runner,
    host: &crate::pi_head::PiHeadHost,
    core: &crate::runner::Binding,
) {
    use thalamus_harness::ledger::ReceiptState;
    let turn = open_tests::went_out(
        runner,
        core,
        &json!({"send_id": "ending", "prompt": "ENDING_TURN HOLD_TURN"}),
    )
    .await;
    rig.requested("ENDING_TURN").await;
    let gate = host.hold_handoffs_for_test();
    open_tests::call_as(
        runner,
        core,
        "session.send",
        json!({"send_id": "late-steer", "prompt": "KEPT_STEER_TEXT", "delivery": "steer"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the steer was refused: {refusal:?}"));
    until("the steer to be handed to Pi", 20, &rig.stderr, || {
        receipt_holding(rig, host, "KEPT_STEER_TEXT")
            .is_some_and(|receipt| receipt.state == ReceiptState::HandedToHost)
    })
    .await;
    open_tests::release_held_reply(rig.mock.1);
    let status = ended(runner, core, &turn["run_id"], 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    until("Pi to settle", 20, &rig.stderr, || {
        rig.pipe(runner).busy() == Some(false)
    })
    .await;
    // Only now does the steer reach Pi.
    gate.close();
}

/// The held steer starts and completes its own run without another send. The queue
/// empties, its receipt lands as a turn, and later ordinary sends still work.
async fn next_run_takes_the_steer_in(
    rig: &Rig,
    runner: &crate::runner::Runner,
    host: &crate::pi_head::PiHeadHost,
    core: &crate::runner::Binding,
) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let next = loop {
        let status = open_tests::call_as(
            runner,
            core,
            "session.send_status",
            json!({"send_id":"late-steer"}),
        )
        .await
        .unwrap();
        if status["delivered"]["as"] == "turn" {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "held steer did not start a run: {status}"
        );
        open_tests::call_as(runner, core, "session.head", json!({}))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let status = open_tests::run_end(runner, core, &next["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let receipt = receipt_holding(rig, host, "KEPT_STEER_TEXT").unwrap();
    assert!(
        matches!(
            receipt.state,
            thalamus_harness::ledger::ReceiptState::Landed { .. }
        ),
        "{receipt:?}"
    );
    let asked = rig.models_asked_for("KEPT_STEER_TEXT");
    assert_eq!(asked.len(), 1, "{asked:?}");
    stored(&rig.session_file, "KEPT_STEER_TEXT", &rig.stderr).await;
    let state = pi_state(rig, runner).await;
    assert_eq!(state["pendingMessageCount"], 0, "{state}");
    let steer = open_tests::call_as(
        runner,
        core,
        "send.status",
        json!({"send_id": "late-steer"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("send.status refused: {refusal:?}"));
    assert!(steer["delivered"].is_object(), "{steer}");
    // The head goes on taking sends.
    let after = open_tests::went_out(
        runner,
        core,
        &json!({"send_id": "after", "prompt": "AFTER_KEPT_STEER"}),
    )
    .await;
    let status = open_tests::run_end(runner, core, &after["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
}

/// A steer Pi's turn ended without starts its successor run at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_runs_a_steer_its_turn_ended_without_at_once() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, false).await;
    steer_after_the_turn_ends(&rig, &runner, &host, &core).await;
    next_run_takes_the_steer_in(&rig, &runner, &host, &core).await;
    hosted.shutdown().await;
}

/// Restart after the verified clear but before the replay prompt: the adopted
/// holder has no prompt op yet, so the new instance writes it exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_runs_a_kept_steer_once_after_a_restart() {
    let mut rig = rig().await;
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let replay_gate = host.hold_replays_for_test();
    steer_after_the_turn_ends(&rig, &runner, &host, &core).await;
    until("the replay clear to be recorded", 20, &rig.stderr, || {
        rig.pipe(&runner).busy() == Some(false)
            && host
                .replay_members(core.session_ref().unwrap().as_str())
                .len()
                == 1
    })
    .await;
    host.close_steer_replays();
    replay_gate.close();
    let pi = running_pid(&rig.data).unwrap();
    drop((runner, host));
    let hosted = rig.reopen(hosted).await;
    until(
        "the extension to attach to the restarted module",
        60,
        &rig.stderr,
        || open_tests::attached(&rig.f, &rig.session),
    )
    .await;
    assert_eq!(running_pid(&rig.data), Some(pi), "the restart replaced Pi");
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    next_run_takes_the_steer_in(&rig, &runner, &host, &core).await;
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_sends_a_datetime_notice() {
    use crate::runner::test_datetime as datetime;

    let rig = rig().await;
    let plan = datetime::plan_with_sender(
        open_tests::head_plan(false, false, false),
        "prefrontal-core",
    );
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let describe = open_tests::call_as(&runner, &core, "role.describe", json!({}))
        .await
        .unwrap();
    rig.adopt_plan(&runner, plan).await;
    let sent = open_tests::went_out(&runner, &core, &datetime::notice()).await;
    let status = open_tests::run_end(&runner, &core, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let page = open_tests::call_as(
        &runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 30, "include_display_facts": true}),
    )
    .await
    .unwrap();
    datetime::assert_notice(&page);
    datetime::check_and_record_describe("pi", &describe);
    hosted.shutdown().await;
}

/// A template send is stored as Pi's own extension message, an entry that holds no
/// message object. The live stream names its lifecycle by that entry and carries on:
/// the template's run and a later run reach readers live, words and all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_streams_live_after_a_template_send() {
    let rig = rig().await;
    open_tests::name_senders(&rig.f);
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let notifier = open_tests::head_binding(&rig.session, "notifier");
    rig.adopt(&runner, true).await;
    let mut live = runner
        .subscribe(&core, &json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let digest =
        cortexkit_role_llm_runner::delivery_order::template_digest(&open_tests::note_template());
    let note = json!({"send_id": "note-1", "delivery": ["idle_start"],
        "template": {"id": "note", "digest": digest, "slots": {"n": 3}}});
    let started = open_tests::went_out(&runner, &notifier, &note).await;
    let status = open_tests::run_end(&runner, &core, &started["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "after-note", "prompt": "AFTER_NOTE SLOW_TURN"}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    // Both runs' messages finish live: the template's message and its reply, then the
    // later prompt and its reply.
    let mut events: Vec<Value> = Vec::new();
    let finished = |events: &[Value]| {
        events
            .iter()
            .filter(|event| event["type"] == "message_finished" && event["mid"].is_string())
            .count()
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while finished(&events) < 4 && Instant::now() < deadline {
        events.extend(
            runner
                .poll(&mut live)
                .unwrap()
                .into_iter()
                .map(|frame| frame["event"].clone()),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        finished(&events) >= 4,
        "the live stream stopped: {events:?}"
    );
    assert!(
        events.iter().any(|event| event["type"] == "text_delta"),
        "no live words: {events:?}"
    );
    hosted.shutdown().await;
}

/// Pi starts again at the thinking level its session last ran at. After a run at a
/// variant and a restart, a run naming no variant runs at the level a fresh session
/// starts the model at: Pi's own default, since the head's settings name none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
#[cfg(unix)]
async fn real_hosted_pi_head_runs_a_run_without_a_variant_at_the_default_level_after_a_restart() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "thinking", "prompt": "THINKING_HARD",
            "model": {"provider": "probe", "model": "probe-think", "variant": "high"}}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let level = rig.pipe(&runner).get_state().await.unwrap()["thinkingLevel"].clone();
    assert_eq!(level, "high");

    let first = running_pid(&rig.data).unwrap();
    kill_hard(first);
    until("the head's Pi to start again", 30, &rig.stderr, || {
        running_pid(&rig.data).is_some_and(|pid| pid != first)
    })
    .await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "plain", "prompt": "PLAIN_THINKING",
            "model": {"provider": "probe", "model": "probe-think"}}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let level = rig.pipe(&runner).get_state().await.unwrap()["thinkingLevel"].clone();
    assert_eq!(level, "medium", "the run ran at the earlier run's level");
    hosted.shutdown().await;
}

/// Pi takes any thinking level and quietly runs the nearest one the model supports
/// (`off` on a model without reasoning). A run naming a variant its model can't run
/// ends refused, naming both levels, before its prompt reaches the model; the next run
/// goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_refuses_a_variant_its_model_cant_run() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "clamped", "prompt": "CLAMPED_VARIANT",
            "model": {"provider": "probe", "model": "probe", "variant": "high"}}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_ne!(status["state"], "completed", "{status}");
    let said = status.to_string();
    assert!(said.contains("off") && said.contains("high"), "{status}");
    assert!(
        rig.models_asked_for("CLAMPED_VARIANT").is_empty(),
        "the refused run reached the model"
    );
    let next = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "next", "prompt": "AFTER_CLAMPED"}),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &next["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    hosted.shutdown().await;
}

/// With the vault relay, a hosted head's auth plugin takes its client from the accessor
/// the Thalamus extension installs: it lists and reads its share through the relay, gets
/// the vault's receipt field for field, is refused a credential outside its share, and
/// finds the hosted marker and no vault connection or relay variable in its environment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_heads_auth_plugin_reads_its_share_through_the_vault_relay() {
    use crate::vault_relay::{real_tests, stand_in::StandIn};
    let rig = rig_with_commit("012345678".into()).await;
    // The stand-in anthropic-auth reads the vault through the accessor.
    let package = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    std::fs::write(
        package.join("index.js"),
        [
            r#"import { writeFileSync } from "node:fs";"#,
            real_tests::PROBE,
            r#"export default function anthropicAuthStandIn() {
  void probeVault(`${process.env.HOSTED_TEST_PROBE}.vault`);
}
"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let vault = StandIn::new();
    let relay = crate::vault_relay::Relay::start(&rig.data, vault.clone()).unwrap();
    let mut settings = rig.settings(open_tests::host(&rig.f));
    // The rig's settings name a vault connection (CLAUSTRUM_SUBC_CONNECTION); the relay
    // replaces it.
    settings.vault_relay = Some(crate::vault_relay::HostVault::Relay(relay.hosted()));
    let hosted = start_with(settings);
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let seen = real_tests::report(Path::new(&format!("{}.vault", rig.probe.display())), 60).await;
    hosted.shutdown().await;
    drop(relay);
    real_tests::check(&seen, &vault);
}

/// A report the head's extension queued while the module was away (here a step refusal,
/// written to the head's queue as the extension writes it) reaches the module once it is
/// back, before anything else the extension asks, and is applied once. Its file goes with
/// its acknowledgement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_applies_a_report_queued_while_the_module_was_away_once() {
    let mut rig = rig().await;
    let hosted = rig.start().await;
    let reference = rig.reference();
    let token = open_tests::runner(&rig.f).store_epoch_token();
    let queue = rig
        .data
        .join("pi-heads/demo/outbox")
        .join(format!("{}.jsonl", rig.session));
    rig.go_away(hosted).await;
    std::fs::create_dir_all(queue.parent().unwrap()).unwrap();
    let entry = json!({"kind": "refused", "key": {"run_id": "", "step": 1, "attempt": 0},
        "store_epoch": token, "made_at_ms": 1, "reason": "thalamus_unavailable"});
    std::fs::write(&queue, format!("{entry}\n")).unwrap();
    let hosted = rig.come_back().await;
    until(
        "the queued report's acknowledgement",
        90,
        &rig.stderr,
        || !queue.exists(),
    )
    .await;
    let applied = || {
        open_tests::runner(&rig.f)
            .outbox_applied()
            .into_iter()
            .filter(|(session, key)| session == &reference && key.starts_with("refused/"))
            .count()
    };
    assert_eq!(applied(), 1, "the queued report wasn't applied once");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(applied(), 1, "the queued report was applied again");
    hosted.shutdown().await;
}

/// The vault through the relay across a module restart, in a hosted Pi head: Pi keeps
/// running under its holder, and its auth plugin keeps the vault client it took before
/// the restart. The new instance's relay takes the token kept in `<data>/vault-relay/`,
/// since the head's holder isn't proven gone. A read asked while the relay is away waits,
/// reconnects to the same socket with the same token, and succeeds. The plugin's watches
/// open before the restart keep delivering after it: neither ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_heads_vault_accessor_reads_and_watches_across_a_module_restart() {
    use crate::vault_relay::{real_tests, stand_in::StandIn, stand_in::NOTICES, vault::Service};
    let mut rig = rig().await;
    let package = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    std::fs::write(
        package.join("index.js"),
        [
            r#"import { existsSync, writeFileSync } from "node:fs";"#,
            real_tests::ACROSS_RESTARTS,
            r#"export default function anthropicAuthStandIn() {
  void vaultAcrossRestarts(`${process.env.HOSTED_TEST_PROBE}.vault`, `${process.env.HOSTED_TEST_PROBE}.ask`);
}
"#,
        ]
        .join("\n"),
    )
    .unwrap();
    let report = PathBuf::from(format!("{}.vault", rig.probe.display()));
    let ask = PathBuf::from(format!("{}.ask", rig.probe.display()));
    let vault = StandIn::new();
    let relay = crate::vault_relay::Relay::start(&rig.data, vault.clone()).unwrap();
    rig.secrets.set_relay(relay.hosted());
    *rig.relay.lock().unwrap() = Some(crate::vault_relay::HostVault::Relay(relay.hosted()));
    let hosted = rig.start().await;
    real_tests::watches_open(&vault, 60).await;
    real_tests::ask_read(&ask, 0);
    real_tests::reported(&report, 60, "the first read", |seen| {
        seen["reads"] == json!([42])
    })
    .await;
    vault.notify(Service::Claustrum, NOTICES[0]);
    let seen = real_tests::reported(&report, 30, "the first notice", |seen| {
        seen["notices"] == json!([1])
    })
    .await;
    let pid = seen["pid"].clone();

    // The module goes, its relay with it, and a read is asked while the relay is away.
    drop(relay);
    rig.go_away(hosted).await;
    real_tests::ask_read(&ask, 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    rig.secrets = rig.secrets.new_instance();
    let relay = crate::vault_relay::Relay::start(&rig.data, vault.clone()).unwrap();
    rig.secrets.set_relay(relay.hosted());
    *rig.relay.lock().unwrap() = Some(crate::vault_relay::HostVault::Relay(relay.hosted()));
    let hosted = rig.come_back().await;
    let seen = real_tests::reported(
        &report,
        90,
        "the read asked while the relay was away",
        |seen| seen["reads"].as_array().unwrap().len() == 2,
    )
    .await;
    assert_eq!(seen["reads"], json!([42, 42]), "{seen}");
    assert_eq!(seen["pid"], pid, "the plugin isn't in the same Pi");
    real_tests::watches_open(&vault, 30).await;
    vault.notify(Service::Claustrum, NOTICES[1]);
    let seen = real_tests::reported(&report, 30, "the notice sent after the restart", |seen| {
        seen["notices"].as_array().unwrap().len() == 2
    })
    .await;
    assert_eq!(seen["notices"], json!([1, 2]), "{seen}");
    assert_eq!(
        (&seen["scoped"], &seen["usage"]),
        (&Value::Null, &Value::Null),
        "a watch ended across the restart: {seen}"
    );
    hosted.shutdown().await;
    drop(relay);
}

/// A Pi run whose provider answers that the account reached its usage limit (a 429) and
/// whose auth plugin reports that limit through the extension's routing accessor as an
/// `exhausted` report. On Pi nothing asks routing for an account (the auth plugin never
/// calls `accountFor`), so the report
/// belongs to no admission: the relay drops it, routing hears nothing, and the runner holds
/// no typed sign that the account side ended the run. The run's error stays Pi's own
/// provider error, with no account code. It can become an account wait only once a Pi
/// login plugin asks routing for its account, or sends a typed sign that the request ended
/// for the account's limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_limit_report_without_an_admission_leaves_pis_error() {
    let rig = rig().await;
    let package = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    std::fs::write(
        package.join("index.js"),
        r#"import { writeFileSync } from "node:fs";
export default function anthropicAuthStandIn(pi) {
  pi.on("message_end", (event, ctx) => {
    const message = event?.message;
    if (message?.role !== "assistant" || message?.stopReason !== "error") return;
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(ctx.sessionManager.getSessionId());
    if (!handle) return;
    handle.report({ account_id: "acct-own", outcome: "exhausted", window: "5h",
      resets_at: Date.now() + 3_600_000 });
    writeFileSync(`${process.env.HOSTED_TEST_PROBE}.reported`, "exhausted");
  });
}
"#,
    )
    .unwrap();
    let runner = open_tests::runner(&rig.f);
    runner.set_routing(crate::routing::Relay::new(
        crate::routing::tests::Fake::new(),
    ));
    let hosted = rig.start().await;
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "limited", "prompt": "LIMIT_429 please"}),
    )
    .await;
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "error", "{status}");
    let error = &status["error"];
    assert!(
        !error["provider_code"]
            .as_str()
            .unwrap()
            .starts_with("account_"),
        "{status}"
    );
    assert!(error.get("routing_code").is_none(), "{status}");
    let reported = format!("{}.reported", rig.probe.display());
    until(
        "the auth plugin's exhausted report",
        20,
        &rig.stderr,
        || Path::new(&reported).exists(),
    )
    .await;
    // The report reached the relay and was dropped there: no admission to belong to.
    let deadline = Instant::now() + Duration::from_secs(10);
    let reports = loop {
        let reports = runner.routing_relay_snapshot().unwrap()["reports"].clone();
        if reports["ignored_no_admission"].as_u64() >= Some(1) || Instant::now() > deadline {
            break reports;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(reports["ignored_no_admission"], 1, "{reports}");
    assert_eq!(reports["exhausted"], 0, "{reports}");
    let head = open_tests::call_as(&runner, &core, "session.head", json!({}))
        .await
        .unwrap();
    assert_eq!(
        head["last_run_error"]["provider_code"], error["provider_code"],
        "{head}"
    );
    hosted.shutdown().await;
}

/// A Pi run whose auth plugin asks routing for its account through the extension's
/// accessor, asking to be told of a refusal (`refusals: true`), and routing refuses. The
/// plugin gets the refusal over the real extension and module: the contract's code,
/// routing's own code and the wait routing named. A plugin told so sends nothing and
/// fails its request; here the stand-in model fails the request instead, which ends the
/// run the same way. The run's error is then built from routing's answer, an account
/// wait, and nothing of Pi's own provider error is left in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_a_refusal_told_to_the_plugin_ends_the_run_as_an_account_wait() {
    let rig = rig().await;
    let package = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    // Asked once, before the run's first model request: Pi awaits its `context` handlers
    // before it calls the provider.
    std::fs::write(
        package.join("index.js"),
        r#"import { writeFileSync } from "node:fs";
export default function anthropicAuthStandIn(pi) {
  let asked = false;
  pi.on("context", async (_event, ctx) => {
    if (asked) return;
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(ctx.sessionManager.getSessionId());
    if (!handle) return;
    asked = true;
    const answer = await handle.accountFor(
      { provider: "anthropic", modelId: "claude-opus-5-5", refusals: true });
    writeFileSync(`${process.env.HOSTED_TEST_PROBE}.refused`, JSON.stringify(answer));
  });
}
"#,
    )
    .unwrap();
    let runner = open_tests::runner(&rig.f);
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
        "detail": {"retry_after_s": 90}}));
    runner.set_routing(crate::routing::Relay::new(fake));
    let hosted = rig.start().await;
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "refused", "prompt": "LIMIT_429 please"}),
    )
    .await;
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "error", "{status}");
    let told = format!("{}.refused", rig.probe.display());
    until("the auth plugin's account answer", 20, &rig.stderr, || {
        Path::new(&told).exists()
    })
    .await;
    let told: Value = serde_json::from_str(&std::fs::read_to_string(&told).unwrap()).unwrap();
    assert_eq!(
        told,
        json!({"refused": {"code": "account_limit_exhausted",
            "routing_code": "account_pool_exhausted", "retry_after_secs": 90}}),
    );
    assert_eq!(
        status["error"],
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted",
            "routing_code": "account_pool_exhausted", "retry_after_secs": 90.0,
            // The refusal came through the auth plugin, which doesn't say whether a request
            // of its own went out before.
            "detail": {"causes": [{"code": "plan_used_up", "group": "limit",
                "module": "llm-runner", "started": "unknown",
                "values": {"provider": {"id": "probe"}}}]}}),
        "{status}"
    );
    let head = open_tests::call_as(&runner, &core, "session.head", json!({}))
        .await
        .unwrap();
    assert_eq!(
        head["last_run_error"],
        json!({"class": "transient", "retry_after_secs": 90.0,
            "provider_code": "account_limit_exhausted"}),
        "{head}"
    );
    hosted.shutdown().await;
}

async fn account_wait_rig() -> Rig {
    if std::env::var_os(crate::runner::test_account_wait_samples::RECORD_DIR).is_some() {
        // A build-server snapshot may lack Git metadata. The test only uses the label
        // to find the extension staged from this checkout in its private directory.
        return rig_with_commit("012345678".into()).await;
    }
    rig().await
}

/// A Pi run whose auth plugin waits when routing doesn't answer (`refusals` and
/// `waits_for_selection`), on a run that holds no account yet, while routing is silent:
/// over the real extension and module the plugin is told to ask again after 1 s and then
/// 2 s, the run shows that wait while it stays active, and once routing answers the plugin
/// gets routing's account and the run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_routing_silence_holds_the_first_request_until_routing_answers() {
    use crate::runner::test_account_wait_samples::{Recorder, State};
    use std::sync::atomic::Ordering::Relaxed;
    let rig = account_wait_rig().await;
    let package = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    std::fs::write(
        package.join("index.js"),
        r#"import { writeFileSync } from "node:fs";
export default function anthropicAuthStandIn(pi) {
  let asked = false;
  pi.on("context", async (_event, ctx) => {
    if (asked) return;
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(ctx.sessionManager.getSessionId());
    if (!handle) return;
    asked = true;
    const answers = [];
    for (;;) {
      const answer = await handle.accountFor(
        { provider: "anthropic", modelId: "claude-opus-5-5", refusals: true, waits_for_selection: true });
      answers.push(answer);
      writeFileSync(`${process.env.HOSTED_TEST_PROBE}.answers`, JSON.stringify(answers));
      if (answer?.refused?.routing_code !== "account_selection_unavailable") break;
      await new Promise((resolve) => setTimeout(resolve, answer.refused.retry_after_secs * 1000));
    }
  });
}
"#,
    )
    .unwrap();
    let runner = open_tests::runner(&rig.f);
    let fake = crate::routing::tests::Fake::new();
    fake.unreachable.store(true, Relaxed);
    runner.set_routing(crate::routing::Relay::new(fake.clone()));
    let hosted = rig.start().await;
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let recorder = Recorder::subscribe(&runner, &core, rig._dir.path()).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "silent", "prompt": "SILENT_ROUTING hello"}),
    )
    .await;
    let answers = format!("{}.answers", rig.probe.display());
    let told = |path: &str| -> Vec<Value> {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default()
    };
    until("two waits told to the auth plugin", 30, &rig.stderr, || {
        told(&answers).len() >= 2
    })
    .await;
    let status = open_tests::call_as(
        &runner,
        &core,
        "run.status",
        json!({"run_id": turn["run_id"]}),
    )
    .await
    .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(
        status["awaits"]["reason"], "account_selection_unavailable",
        "{status}"
    );
    if let Some(recorder) = recorder {
        recorder.record(State::WaitingForAccount, "silent").await;
    }
    *fake.answer.lock().unwrap() =
        Ok(json!({"account": {"account_id": "a", "credential_id": "c"}}));
    fake.unreachable.store(false, Relaxed);
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let answers = told(&answers);
    for (answer, secs) in answers.iter().zip([1.0, 2.0]) {
        assert_eq!(
            answer["refused"]["code"], "account_selection_refused",
            "{answers:?}"
        );
        assert_eq!(
            answer["refused"]["routing_code"], "account_selection_unavailable",
            "{answers:?}"
        );
        assert_eq!(
            answer["refused"]["retry_after_secs"].as_f64(),
            Some(secs),
            "{answers:?}"
        );
    }
    assert_eq!(
        answers.last().unwrap()["account_id"],
        "a",
        "the plugin never got routing's account: {answers:?}"
    );
    hosted.shutdown().await;
}

/// A Pi run whose routing answers that the only usable account needs a new sign-in: the
/// plugin is told the final refusal over the real extension and module, and the run ends
/// with `provider_code: auth_required`, which asks the person to sign in. (The stand-in
/// model fails the request, as a plugin told so would.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_auth_required_ends_the_run_for_a_sign_in() {
    use crate::runner::test_account_wait_samples::{assert_sign_in_awaits, Recorder, State};
    let rig = account_wait_rig().await;
    let package = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth");
    std::fs::write(
        package.join("index.js"),
        r#"import { writeFileSync } from "node:fs";
export default function anthropicAuthStandIn(pi) {
  let asked = false;
  pi.on("context", async (_event, ctx) => {
    if (asked) return;
    const handle = globalThis[Symbol.for("cortexkit.routing")]?.(ctx.sessionManager.getSessionId());
    if (!handle) return;
    asked = true;
    const answer = await handle.accountFor(
      { provider: "anthropic", modelId: "claude-opus-5-5", refusals: true });
    writeFileSync(`${process.env.HOSTED_TEST_PROBE}.refused`, JSON.stringify(answer));
  });
}
"#,
    )
    .unwrap();
    let runner = open_tests::runner(&rig.f);
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() = Err(json!({"code": "auth_required"}));
    runner.set_routing(crate::routing::Relay::new(fake));
    let hosted = rig.start().await;
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let recorder = Recorder::subscribe(&runner, &core, rig._dir.path()).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "sign-in", "prompt": "LIMIT_429 please"}),
    )
    .await;
    let status = ended(&runner, &core, &turn["run_id"], 60).await;
    assert_eq!(status["state"], "error", "{status}");
    let told = format!("{}.refused", rig.probe.display());
    until("the auth plugin's account answer", 20, &rig.stderr, || {
        Path::new(&told).exists()
    })
    .await;
    let told: Value = serde_json::from_str(&std::fs::read_to_string(&told).unwrap()).unwrap();
    assert_eq!(
        told,
        json!({"refused": {"code": "account_selection_final", "routing_code": "auth_required"}})
    );
    assert_eq!(
        status["error"]["provider_code"], "auth_required",
        "{status}"
    );
    assert_eq!(status["error"]["class"], "auth_required", "{status}");
    assert_sign_in_awaits(&status);
    if let Some(recorder) = recorder {
        recorder.record(State::SignInNeeded, "sign-in").await;
    }
    let head = open_tests::call_as(&runner, &core, "session.head", json!({}))
        .await
        .unwrap();
    assert_eq!(head["last_run_state"]["awaits"], status["awaits"], "{head}");
    assert_eq!(
        head["last_run_error"]["provider_code"], "auth_required",
        "{head}"
    );
    hosted.shutdown().await;
}

/// Each content block of `messages` with its message's index, its own index and its
/// message's role. A message whose content is not a list counts as one block.
fn message_blocks(messages: &Value) -> Vec<(usize, usize, String, Value)> {
    let mut out = Vec::new();
    for (at, message) in messages.as_array().into_iter().flatten().enumerate() {
        let role = message["role"].as_str().unwrap_or_default().to_owned();
        match message["content"].as_array() {
            Some(list) => out.extend(
                list.iter()
                    .enumerate()
                    .map(|(index, block)| (at, index, role.clone(), block.clone())),
            ),
            None => out.push((at, 0, role, message.clone())),
        }
    }
    out
}

/// "Send now" (`session.promote`, llm-runner `send_promote`): a message the phone queued
/// behind a turn whose tool call is still running (`delivery: ["idle_start"]`) is
/// promoted, reaches Pi as its RPC `steer`, and joins that turn: the model's next request
/// carries the words as a user message of their own after the tool's result, never inside
/// it, and the send's receipt lands on the run as a step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_promoted_send_joins_the_turn_after_its_tools_result() {
    promoted_send_joins_the_turn(json!(["idle_start"])).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_legacy_queue_promoted_send_joins_the_turn() {
    promoted_send_joins_the_turn(json!("queue")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_resumes_a_stored_promotion_as_the_next_turn() {
    const TURN: &str = "TOOL_TURN before the promotion is cut";
    const PROMOTED: &str = "HOLD_FIRST_REPLY PROMOTED_FROM_STORED_HISTORY";
    let rig = rig().await;
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let reference = core.session_ref().unwrap();
    rig.adopt(&runner, false).await;
    // Drop the reply to the real extension command, not the command itself.
    crate::pi_head::LOST_PROMOTION_ACK
        .lock()
        .unwrap()
        .insert(reference.clone());
    let watcher = runner.spawn_watcher();
    let first =
        open_tests::went_out(&runner, &core, &json!({"send_id":"first", "prompt":TURN})).await;
    until(
        "the first turn's tool call to start",
        60,
        &rig.stderr,
        || {
            provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(module, body)| module == "aft" && body["name"] == "bash")
        },
    )
    .await;
    let queued = open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id":"promoted", "prompt":PROMOTED, "delivery":["idle_start"]}),
    )
    .await
    .unwrap();
    assert_eq!(queued["state"], "pending");
    assert_eq!(
        open_tests::call_as(
            &runner,
            &core,
            "session.promote",
            json!({"send_id":"promoted", "request_id":"send-now-cut"})
        )
        .await
        .unwrap(),
        json!({"outcome":"promoted"})
    );
    // Let Pi take the steer from its queue, then stop it before the mock sends any
    // answer. Cancelling while the tool is still held can leave the steer queued.
    gate.add_permits(1);
    rig.requested(PROMOTED).await;
    assert_eq!(
        open_tests::call_as(
            &runner,
            &core,
            "run.cancel",
            json!({"run_id":first["run_id"], "at":"now"})
        )
        .await
        .unwrap(),
        "ack"
    );
    let successor = turn_end::delivered_turn(&rig, &runner, &core, "promoted").await;
    assert_ne!(successor["run_id"], first["run_id"]);
    rig.requested(PROMOTED).await;
    let result = open_tests::run_end(&runner, &core, &successor["run_id"]).await;
    open_tests::release_held_reply(rig.mock.1);
    assert_eq!(result["state"], "completed", "{result}");
    let requests: Vec<_> = open_tests::captures(rig.mock.1)
        .into_iter()
        .map(|capture| capture["body"]["messages"].clone())
        .filter(|messages| messages.to_string().contains(TURN))
        .collect();
    let next = requests
        .iter()
        .find(|messages| messages.to_string().contains(PROMOTED))
        .expect("the new turn must carry the stored prompt");
    let last_user = next
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message["role"] == "user")
        .unwrap();
    assert!(last_user.to_string().contains(PROMOTED), "{next}");
    assert!(
        requests
            .iter()
            .all(|messages| messages.to_string().matches(PROMOTED).count() <= 1),
        "{requests:?}"
    );
    let journal = std::fs::read_to_string(&rig.session_file).unwrap();
    assert_eq!(journal.matches(PROMOTED).count(), 1, "{journal}");
    assert_eq!(
        journal
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|entry| crate::pi_head::promotion_trigger(entry).is_some())
            .count(),
        1,
        "the turn should start over the stored entry, not by resending it: {journal}"
    );
    until(
        "the promotion RPC acknowledgment to be dropped",
        20,
        &rig.stderr,
        || {
            !crate::pi_head::LOST_PROMOTION_ACK
                .lock()
                .unwrap()
                .contains(&reference)
        },
    )
    .await;
    watcher.abort();
    hosted.shutdown().await;
}

async fn promoted_send_joins_the_turn(delivery: Value) {
    const TURN: &str = "TOOL_TURN before send now";
    const PROMOTED: &str = "PROMOTED_WHILE_THE_TOOL_RAN";
    let rig = rig().await;
    // The plan names `notifier`, which may start runs: the steer grant promotion checks.
    open_tests::name_senders(&rig.f);
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, true).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "tool-turn", "prompt": TURN}),
    )
    .await;
    until("the tool call to start", 60, &rig.stderr, || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash")
    })
    .await;
    let phone = open_tests::head_binding(&rig.session, "notifier");
    let queued = open_tests::call_as(
        &runner,
        &phone,
        "session.send",
        json!({"send_id": "queued", "prompt": PROMOTED, "delivery": delivery}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the queued send was refused: {refusal:?}"));
    assert_eq!(queued["state"], "pending", "{queued}");
    // "Send now" uses the send_id regardless of whether the runner also offers retract.
    assert_eq!(
        queued["submission_id"].is_string(),
        cfg!(feature = "test-support"),
        "{queued}"
    );
    let pending = open_tests::call_as(
        &runner,
        &phone,
        "session.send_status",
        json!({"send_id": "queued"}),
    )
    .await
    .unwrap();
    assert_eq!(pending, queued);
    let request = json!({"send_id": "queued", "request_id": "send-now-1"});
    let promoted = open_tests::call_as(&runner, &phone, "session.promote", request.clone())
        .await
        .unwrap_or_else(|refusal| panic!("session.promote refused: {refusal:?}"));
    assert_eq!(promoted, json!({"outcome": "promoted"}));
    // Pi takes the steer into its queue while the tool still runs.
    tokio::time::sleep(Duration::from_secs(1)).await;
    gate.add_permits(1);
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");

    let requests: Vec<Value> = open_tests::captures(rig.mock.1)
        .iter()
        .map(|capture| capture["body"]["messages"].clone())
        .filter(|messages| messages.to_string().contains(TURN))
        .collect();
    let first_with_result = requests
        .iter()
        .position(|messages| messages.to_string().contains("PROBE_TOOL"))
        .unwrap_or_else(|| panic!("no request carried the tool's result: {requests:?}"));
    for messages in &requests[..first_with_result] {
        assert!(!messages.to_string().contains(PROMOTED), "{messages}");
    }
    let next = &requests[first_with_result];
    let all = message_blocks(next);
    let result = all
        .iter()
        .find(|(_, _, _, block)| block.to_string().contains("PROBE_TOOL"))
        .unwrap();
    assert!(
        !result.3.to_string().contains(PROMOTED),
        "the promoted message went inside the tool result: {next}"
    );
    let words = all
        .iter()
        .find(|(_, _, _, block)| block.to_string().contains(PROMOTED))
        .unwrap_or_else(|| panic!("the next request lacks the promoted message: {next}"));
    assert_eq!(words.2, "user", "{next}");
    assert!((words.0, words.1) > (result.0, result.1), "{next}");
    assert_eq!(next.to_string().matches(PROMOTED).count(), 1, "{next}");

    let receipt = open_tests::call_as(
        &runner,
        &phone,
        "session.send_status",
        json!({"send_id": "queued"}),
    )
    .await
    .unwrap();
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    assert_eq!(receipt["run_id"], turn["run_id"], "{receipt}");
    let again = open_tests::call_as(&runner, &phone, "session.promote", request)
        .await
        .unwrap();
    assert_eq!(again, promoted);
    let delivered = open_tests::call_as(
        &runner,
        &phone,
        "session.promote",
        json!({"send_id": "queued", "request_id": "after-landing"}),
    )
    .await
    .unwrap();
    assert_eq!(delivered, json!({"outcome": "delivered"}));
    let rows = open_tests::call_as(&runner, &core, "session.read", json!({}))
        .await
        .unwrap();
    assert_eq!(rows.to_string().matches(PROMOTED).count(), 1, "{rows}");
    println!(
        "SEND_PROMOTE_SAMPLE_PI {}",
        json!({
            "delivery": delivery, "session.send": queued,
            "session.send_status.pending": pending, "session.promote": promoted,
            "session.send_status.landed": receipt, "session.promote.delivered": delivered,
        })
    );
    hosted.shutdown().await;
}
mod host_update_drain;
#[cfg(unix)]
mod plugin_loader;
