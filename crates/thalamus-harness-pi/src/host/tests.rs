#![cfg(target_os = "linux")]
use super::*;

fn new_session_id() -> String {
    format!("thalamus-{}", random_hex(16))
}
use std::collections::BTreeMap;
use std::io::BufRead;
use std::os::unix::fs::PermissionsExt;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn owner_sigkill_stops_the_pi_host() {
    use thalamus_harness::test_support::owner_death;
    let fixture = Fixture::new(serde_json::json!({"ignore_eof":true,"ignore_term":true}));
    let Some(ready) = owner_death::run(
        "host::tests::owner_sigkill_stops_the_pi_host",
        &fixture.root,
    ) else {
        return;
    };
    owner_death::bound_fake(&fixture.config.executable);
    let (host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    owner_death::publish_and_park(&ready, &[host.record().process.clone()]);
}

async fn signal_ack(signal: i32) {
    let fixture = Fixture::new(serde_json::json!({"ignore_eof":true,"ignore_term":true}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let owned = host.owned.clone();
    thalamus_harness::test_support::assert_supervisor_signal_ack(
        signal,
        |signal| signal_host(&owned, signal),
        || {
            owned.reap().unwrap();
        },
    );
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn term_signal_ack_is_exact() {
    signal_ack(identity::TERM).await;
}
#[tokio::test]
async fn kill_signal_ack_is_exact() {
    signal_ack(identity::KILL).await;
}
#[tokio::test]
async fn stop_signal_ack_is_exact() {
    signal_ack(identity::STOP).await;
}

/// Shared by every assertion that a stop observed the wrong steps, so a mutation that
/// reorders the ladder is recognised by the same message in each test it breaks.
const SKIPPED_STEP: &str = "stop ladder skipped a step";

/// Variables the fake's `/bin/sh` wrapper adds itself before recording the environment.
const SHELL_ADDED: &[&str] = &["PWD", "OLDPWD", "SHLVL", "_"];

struct Fixture {
    _scratch: tempfile::TempDir,
    root: PathBuf,
    bin: PathBuf,
    config: HostConfig,
    bridge: BridgeLaunch,
}

impl Fixture {
    fn new(options: serde_json::Value) -> Self {
        let scratch = tempfile::Builder::new()
            .prefix("pi-host-")
            .tempdir()
            .unwrap();
        // macOS temp roots sit behind a symlink; the host records canonical paths.
        let root = fs::canonicalize(scratch.path()).unwrap();
        let bin = root.join("bin");
        fs::create_dir(&bin).unwrap();
        let executable = bin.join("pi");
        write_fixture_executable(&executable, include_str!("fake_pi.sh"), || {});
        fs::write(bin.join("fake_pi.py"), include_str!("fake_pi.py")).unwrap();
        fs::write(bin.join("options.json"), options.to_string()).unwrap();
        for dir in ["node", "project"] {
            fs::create_dir(root.join(dir)).unwrap();
        }
        let extension = root.join("bridge.mjs");
        fs::write(&extension, "export default function () {}\n").unwrap();
        let config = HostConfig {
            executable,
            node: root.join("node"),
            project_dir: root.join("project"),
            launch_dir: root.join("launch"),
            session_dir: root.join("sessions"),
            inventory_dir: root.join("inventory"),
            provider: "probe".into(),
            model: "probe-model".into(),
            models: serde_json::json!({"providers": {"probe": {
                "baseUrl": "http://127.0.0.1:9/v1", "api": "openai-completions",
                "apiKey": "fixture-only", "models": [{"id": "probe-model"}]}}}),
            system: None,
            disabled_builtins: Vec::new(),
            retry: Some(serde_json::json!({"enabled": false})),
        };
        let bridge = BridgeLaunch {
            extension,
            url: "http://127.0.0.1:9/bridge".into(),
            token: random_hex(32),
        };
        Self {
            _scratch: scratch,
            root,
            bin,
            config,
            bridge,
        }
    }

    fn launch(&self, name: &str) -> HostConfig {
        HostConfig {
            launch_dir: self.root.join(name),
            ..self.config.clone()
        }
    }

    async fn start(&self, session: SessionStart) -> Result<(TestHost, PiStdio), HostError> {
        self.start_with(self.config.clone(), session).await
    }

    async fn start_with(
        &self,
        config: HostConfig,
        session: SessionStart,
    ) -> Result<(TestHost, PiStdio), HostError> {
        start_with_policy(config, session, self.bridge.clone(), None)
            .await
            .map(|(host, stdio)| (TestHost(host), stdio))
    }

    fn records(&self) -> Vec<PathBuf> {
        match fs::read_dir(&self.config.inventory_dir) {
            Ok(entries) => entries.map(|e| e.unwrap().path()).collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Files the fake writes for every RPC launch; none means no Pi child ever ran.
    fn launched_children(&self) -> usize {
        fs::read_dir(&self.bin)
            .unwrap()
            .filter(|e| {
                let name = e.as_ref().unwrap().file_name();
                name.to_string_lossy().starts_with("captured-")
            })
            .count()
    }

    async fn captured(&self, pid: u32) -> serde_json::Value {
        let path = self.bin.join(format!("captured-{pid}.json"));
        wait_for_file(&path).await;
        serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
    }

    /// The environment a fake process received, minus what its shell wrapper added.
    async fn env_of(&self, pid: u32) -> BTreeMap<String, String> {
        let path = self.bin.join(format!("env-{pid}.txt"));
        wait_for_file(&path).await;
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter_map(|line| line.split_once('='))
            .filter(|(key, _)| !SHELL_ADDED.contains(key))
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect()
    }

    fn events(&self, pid: u32) -> Vec<String> {
        fs::read_to_string(self.bin.join(format!("events-{pid}.txt")))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// The private environment every launch shares, for a launch directory.
    fn base_env(&self, launch_dir: &Path) -> BTreeMap<String, String> {
        [
            (
                "PATH",
                format!("{}:/usr/bin:/bin", self.root.join("node").display()),
            ),
            ("HOME", launch_dir.join("home").display().to_string()),
            ("TMPDIR", launch_dir.join("tmp").display().to_string()),
            (
                "PI_CODING_AGENT_DIR",
                launch_dir.join("agent").display().to_string(),
            ),
            ("PI_OFFLINE", "1".into()),
            ("PI_SKIP_VERSION_CHECK", "1".into()),
            ("PI_TELEMETRY", "0".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect()
    }

    /// Writes a session file the way Pi names and heads one.
    fn write_session(&self, id: &str, cwd: &Path) -> PathBuf {
        fs::create_dir_all(&self.config.session_dir).unwrap();
        let path = self
            .config
            .session_dir
            .join(format!("2026-10-12T14-31-41-467Z_{id}.jsonl"));
        let header = serde_json::json!({"type": "session", "version": 3, "id": id,
            "timestamp": "2026-10-12T14:31:41.467Z", "cwd": cwd});
        fs::write(&path, format!("{header}\n")).unwrap();
        path
    }
}

pub(crate) use thalamus_harness::test_support::write_fixture_executable;

#[test]
#[cfg(target_os = "linux")]
fn fixture_executable_is_not_busy_while_an_unrelated_child_waits_to_exec() {
    let scratch = tempfile::tempdir().unwrap();
    let executable = scratch.path().join("fixture");
    std::thread::scope(|scope| {
        let mut paused_child = None;
        write_fixture_executable(&executable, "#!/bin/sh\nexit 0\n", || {
            use std::os::fd::AsRawFd;
            let (mut ready, notify) = io::pipe().unwrap();
            let (resume, release) = io::pipe().unwrap();
            let release_fd = release.as_raw_fd();
            let child = scope.spawn(move || {
                let notify_fd = notify.as_raw_fd();
                let resume_fd = resume.as_raw_fd();
                let mut command = Command::new("/bin/true");
                // Only async-signal-safe syscalls run between fork and exec. Closing
                // the parent's release pipe lets this child exec even if the test panics.
                unsafe {
                    command.pre_exec(move || {
                        libc::close(release_fd);
                        if libc::write(notify_fd, b"x".as_ptr().cast(), 1) != 1 {
                            return Err(io::Error::last_os_error());
                        }
                        let mut byte = 0u8;
                        while libc::read(resume_fd, (&mut byte as *mut u8).cast(), 1) < 0 {
                            let error = io::Error::last_os_error();
                            if error.kind() != io::ErrorKind::Interrupted {
                                return Err(error);
                            }
                        }
                        Ok(())
                    });
                }
                assert!(command.status().unwrap().success());
            });
            paused_child = Some((release, child));
            io::Read::read_exact(&mut ready, &mut [0u8]).unwrap();
        });
        // Keep the unrelated child before exec until the newly written fixture has run.
        // Closing the parent's writer alone would not close that child's inherited copy.
        let status = Command::new(&executable).status();
        assert!(
            status.as_ref().is_ok_and(|status| status.success()),
            "fixture exec must succeed while an unrelated fork is paused: {status:?}"
        );
        drop(paused_child);
    });
}

async fn wait_for_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} never appeared", path.display()));
}

/// Stops its child even when an assertion panics, so no test leaves a fake running.
struct TestHost(PiHost);
impl std::ops::Deref for TestHost {
    type Target = PiHost;
    fn deref(&self) -> &PiHost {
        &self.0
    }
}
impl std::ops::DerefMut for TestHost {
    fn deref_mut(&mut self) -> &mut PiHost {
        &mut self.0
    }
}
impl Drop for TestHost {
    fn drop(&mut self) {
        if !self.0.stopped {
            self.0.stopped = true;
            if stop_recorded(&self.0.owned, &self.0.record, Some(&self.0.stdin)).is_ok() {
                let _ = remove_record(&self.0.record_path);
            }
        }
    }
}

// A `sleep` in its own process group that no host owns, standing in for a process the
// host must never signal; the guard kills it on drop, even when an assertion panics.
struct ChildGuard(Child);
impl ChildGuard {
    fn new() -> Self {
        Self(
            Command::new("sleep")
                .arg("60")
                .process_group(0)
                .spawn()
                .unwrap(),
        )
    }
    fn identity(&self) -> ProcessIdentity {
        read_identity(self.0.id()).unwrap().unwrap()
    }
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn gone(pid: u32) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while read_identity(pid).unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("process {pid} is still running"));
}

fn expected_arguments(fixture: &Fixture, session_id: &str) -> Vec<String> {
    let session_dir = fixture.config.session_dir.display().to_string();
    let extension = fixture.bridge.extension.display().to_string();
    [
        "--mode",
        "rpc",
        "--session-dir",
        &session_dir,
        "--session-id",
        session_id,
        "--no-extensions",
        "--extension",
        &extension,
        "--no-skills",
        "--no-prompt-templates",
        "--no-context-files",
        "--no-mcp",
        "--no-approve",
        "--offline",
        "--provider",
        "probe",
        "--model",
        "probe-model",
    ]
    .map(str::to_owned)
    .to_vec()
}

#[tokio::test]
async fn record_is_durable_before_start_returns() {
    let fixture = Fixture::new(serde_json::json!({}));
    let id = new_session_id();
    let (mut host, stdio) = fixture.start(SessionStart::Open(id.clone())).await.unwrap();
    // Nothing has been sent to the child yet: whatever is on disk now is what a sweep
    // would find if the module died before admitting the session.
    let path = host.record_path.clone();
    assert!(path.exists(), "record must be durable before start returns");
    let persisted: HostRecord = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let record = host.record().clone();
    assert_eq!(
        persisted.process,
        read_identity(record.process.pid).unwrap().unwrap(),
        "record must name the live child before admission"
    );
    assert_eq!(
        persisted.owner,
        read_identity(std::process::id()).unwrap().unwrap()
    );
    assert_eq!(persisted.module, MODULE);
    assert_eq!(persisted.schema, 1);
    // Pi stays in the module's process group: nothing the module launches leaves it.
    assert_eq!(persisted.process.group, persisted.owner.group);
    assert_ne!(persisted.process.group, persisted.process.pid);
    assert_eq!(persisted.session_id, id);
    assert_eq!(persisted.working_dir, fixture.config.project_dir);
    assert_eq!(persisted.launch_dir, fixture.config.launch_dir);
    assert_eq!(persisted.agent_dir, fixture.config.launch_dir.join("agent"));
    assert_eq!(persisted.session_dir, fixture.config.session_dir);
    assert_eq!(persisted.executable, fixture.config.executable);
    assert_eq!(persisted.arguments, expected_arguments(&fixture, &id));
    assert!(is_our_record(&path, &persisted));
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(!String::from_utf8(fs::read(&path).unwrap())
        .unwrap()
        .contains(&fixture.bridge.token));

    // The stdio handed to the RPC client is the child's own.
    let PiStdio {
        mut stdin,
        stdout,
        exit,
    } = stdio;
    stdin
        .write_all(b"{\"id\":\"r1\",\"type\":\"get_state\"}\n")
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let reply: serde_json::Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply["id"], "r1");
    assert_eq!(reply["data"]["sessionId"], id.as_str());

    let report = host.shutdown().await.unwrap();
    assert_eq!(
        report.step,
        StopStep::StdinClosed,
        "{SKIPPED_STEP}: closing stdin was enough"
    );
    assert_eq!(exit.await.code, Some(0));
    assert!(!path.exists(), "record must go once the child is gone");
    assert!(read_identity(record.process.pid).unwrap().is_none());
    assert_eq!(host.shutdown().await.unwrap().step, StopStep::AlreadyGone);
}

#[tokio::test]
async fn launch_uses_the_exact_argv_and_project_directory() {
    let fixture = Fixture::new(serde_json::json!({}));
    let id = new_session_id();
    let (mut host, _stdio) = fixture.start(SessionStart::Open(id.clone())).await.unwrap();
    let captured = fixture.captured(host.record().process.pid).await;
    assert_eq!(
        captured["argv"],
        serde_json::json!(expected_arguments(&fixture, &id))
    );
    assert_eq!(
        captured["cwd"],
        fixture.config.project_dir.display().to_string()
    );
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn private_agent_dir_holds_only_module_settings_and_models() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let agent = &host.record().agent_dir;
    let read = |name: &str| -> serde_json::Value {
        let path = agent.join(name);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
    };
    assert_eq!(
        read("settings.json"),
        serde_json::json!({"steeringMode": "all", "retry": {"enabled": false}}),
    );
    assert_eq!(read("models.json"), fixture.config.models);
    for dir in ["home", "tmp", "agent"] {
        assert_eq!(
            fs::metadata(host.record().launch_dir.join(dir))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
    host.shutdown().await.unwrap();

    // With no retry policy the host leaves Pi's own defaults in place.
    let mut config = fixture.config.clone();
    config.retry = None;
    assert_eq!(
        settings_json(&config),
        serde_json::json!({"steeringMode": "all"})
    );
}

#[tokio::test]
async fn environment_is_built_from_scratch() {
    const CHILD: &str = "THALAMUS_PI_HOST_ENV_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Run the scenario in a copy of this test binary whose own environment carries
        // everything the child must not inherit.
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "host::tests::environment_is_built_from_scratch",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("PI_CODING_AGENT_DIR", "/operator/.pi/agent")
            .env("PI_OFFLINE", "0")
            .env("PI_MANAGED_INSTALL_ROOT", "/operator/.pi/agent/install")
            .env("SUBC_MODULE_ID", "supervised-harness")
            .env("OPENAI_API_KEY", "sk-operator")
            .env("ANTHROPIC_API_KEY", "sk-ant-operator")
            .env("HTTPS_PROXY", "http://proxy.invalid:3128")
            .env("NODE_OPTIONS", "--require /operator/hook.js")
            .env("THALAMUS_BRIDGE_TOKEN", "operator-bridge-token")
            .env("THALAMUS_BRIDGE_URL", "http://operator.invalid")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let pid = host.record().process.pid;
    fixture.captured(pid).await;
    let env = fixture.env_of(pid).await;
    assert!(
        !env.values()
            .any(|value| value.contains(&fixture.bridge.token)),
        "bridge token in child environment, where the model's shell would inherit it"
    );
    let mut expected = fixture.base_env(&host.record().launch_dir);
    expected.insert("THALAMUS_BRIDGE_URL".into(), fixture.bridge.url.clone());
    expected.insert("THALAMUS_PI_VERSION".into(), "1.3.0".into());
    let fd = env.get(BRIDGE_TOKEN_FD_ENV).cloned().unwrap_or_default();
    assert!(fd.parse::<i32>().is_ok_and(|fd| fd > 2), "token fd {fd:?}");
    expected.insert(BRIDGE_TOKEN_FD_ENV.into(), fd);
    assert_eq!(
        env, expected,
        "Pi inherited or lost an environment variable"
    );
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn bridge_token_fd_carries_exactly_the_token() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let token = &fixture.captured(host.record().process.pid).await["token_fd"];
    assert_eq!(
        token["open"], true,
        "the child did not inherit the token fd"
    );
    assert_eq!(token["fifo"], true);
    assert_eq!(
        token["eof"], true,
        "the pipe's write end stayed open somewhere, so a read never ends"
    );
    assert_eq!(token["token"], fixture.bridge.token.as_str());
    host.shutdown().await.unwrap();
}

/// Descriptors of this process referring to the given pipe end.
fn descriptors_for(pipe: (u64, u64)) -> Vec<i32> {
    let limit = unsafe { libc::getdtablesize() }.clamp(0, 65536);
    (0..limit)
        .filter(|fd| fd_identity(*fd).ok() == Some(pipe))
        .collect()
}

const TOKEN_FD_CHECK_ENV: &str = "THALAMUS_PI_TEST_TOKEN_FD_ISOLATED";
const TOKEN_FD_CHECK_TEST: &str =
    "host::tests::bridge_token_fd_is_not_left_open_in_the_module_isolated";
const TOKEN_FD_CHECK_DONE: &str = "isolated token descriptor check completed";

#[test]
fn bridge_token_fd_is_not_left_open_in_the_module() {
    // Once the child closes the token pipe, its device/inode pair can be reused by pipes
    // from parallel tests. Scan in a separate process so those pipes cannot look like a leak.
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            TOKEN_FD_CHECK_TEST,
            "--test-threads=1",
            "--nocapture",
        ])
        .env(TOKEN_FD_CHECK_ENV, "1")
        .output()
        .expect("run the isolated token descriptor test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    // A successful exit alone could mean the exact filter matched no tests, or the body
    // returned without scanning. Require the completion marker from the actual check.
    assert!(
        output.status.success() && stdout.contains(TOKEN_FD_CHECK_DONE),
        "isolated token descriptor test failed ({}):\nstdout:\n{stdout}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn bridge_token_fd_is_not_left_open_in_the_module_isolated() {
    if std::env::var(TOKEN_FD_CHECK_ENV).as_deref() != Ok("1") {
        return;
    }
    // The scan must be able to see a pipe it is looking for, or an empty result is vacuous.
    let control = token_pipe(b"control").unwrap();
    let control_id = fd_identity(control.as_raw_fd()).unwrap();
    assert_eq!(descriptors_for(control_id), vec![control.as_raw_fd()]);
    drop(control);

    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    assert_eq!(
        descriptors_for(host.token_pipe),
        Vec::<i32>::new(),
        "the module kept a descriptor for the token pipe"
    );
    host.shutdown().await.unwrap();
    println!("{TOKEN_FD_CHECK_DONE}");
}

#[tokio::test]
async fn version_gate_accepts_only_measured_versions_with_private_env() {
    // 1.1.0 was measured and pinned before 1.3.0; it is refused like any other version.
    for (version, exit) in [
        ("1.1.0", 0),
        ("1.2.0", 0),
        ("1.3.1", 0),
        ("v1.3.0", 0),
        ("1.3.0-beta", 0),
        ("1.3.0 1.3.0", 0),
        ("", 0),
        ("1.3.0", 1),
    ] {
        let fixture = Fixture::new(serde_json::json!({"version": version, "version_exit": exit}));
        let result = fixture.start(SessionStart::Open(new_session_id())).await;
        assert!(
            matches!(&result, Err(HostError::VersionRefused(seen)) if seen == version),
            "unaccepted version must be refused before spawn: {version:?} exit {exit}"
        );
        assert_eq!(fixture.launched_children(), 0, "a refused Pi was launched");
        assert!(fixture.records().is_empty());
    }

    let fixture = Fixture::new(serde_json::json!({"version": "1.3.0"}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    // The version check runs with the launch's private environment and nothing else: no
    // bridge variables, nothing inherited.
    let version_pid: u32 = fs::read_to_string(fixture.bin.join("version-pid.txt"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        fixture.env_of(version_pid).await,
        fixture.base_env(&host.record().launch_dir)
    );
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn stop_ladder_closes_stdin_first_and_never_signals_a_cooperative_child() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let pid = host.record().process.pid;
    let owned = host.owned.clone();
    fixture.captured(pid).await;
    let stop_requested = host.stop_requested.clone();
    assert!(!stop_requested.load(std::sync::atomic::Ordering::SeqCst));
    let report = host.shutdown().await.unwrap();
    assert!(stop_requested.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        fixture.events(pid),
        vec!["eof"],
        "{SKIPPED_STEP}: a child that exits on stdin end is never signalled"
    );
    assert_eq!(report.step, StopStep::StdinClosed);
    assert_eq!(report.exit.and_then(|e| e.code), Some(0));
    assert_eq!(stdio.exit.await.code, Some(0));
    assert_signals_precede_reap(&owned);
}

/// Every signal reached the kernel while Pi was still unreaped, and the stop ended
/// with the reap: a signal attempted after the reap shows up as `RefusedAfterReap`.
fn assert_signals_precede_reap(owned: &identity::OwnedProcess) {
    let journal = owned.journal();
    assert_eq!(
        journal.last(),
        Some(&identity::ProcessEvent::Reaped),
        "the stop must end with the reap: {journal:?}"
    );
    assert!(
        journal[..journal.len() - 1]
            .iter()
            .all(|event| matches!(event, identity::ProcessEvent::Signalled(_))),
        "every signal must come before the reap: {journal:?}"
    );
    assert!(
        journal.contains(&identity::ProcessEvent::Signalled(identity::KILL)),
        "the stop must end with KILL: {journal:?}"
    );
}

#[tokio::test]
async fn stop_ladder_sends_sigterm_when_stdin_close_is_ignored() {
    let fixture = Fixture::new(serde_json::json!({"ignore_eof": true}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let pid = host.record().process.pid;
    fixture.captured(pid).await;
    let started = Instant::now();
    let report = host.shutdown().await.unwrap();
    assert_eq!(
        fixture.events(pid),
        vec!["eof", "term"],
        "{SKIPPED_STEP}: SIGTERM must follow an ignored stdin close"
    );
    assert!(started.elapsed() >= STDIN_GRACE);
    assert_eq!(report.step, StopStep::Terminated);
    assert_eq!(report.exit.and_then(|e| e.code), Some(143));
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn stop_ladder_kills_only_after_stdin_and_sigterm_are_ignored() {
    let fixture = Fixture::new(serde_json::json!({"ignore_eof": true, "ignore_term": true}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let pid = host.record().process.pid;
    let owned = host.owned.clone();
    fixture.captured(pid).await;
    let started = Instant::now();
    let report = host.shutdown().await.unwrap();
    assert_eq!(
        fixture.events(pid),
        vec!["eof", "term"],
        "{SKIPPED_STEP}: SIGKILL came before stdin close and SIGTERM had their chance"
    );
    assert_signals_precede_reap(&owned);
    assert_eq!(
        owned.journal(),
        [
            identity::ProcessEvent::Signalled(identity::TERM),
            identity::ProcessEvent::Signalled(identity::KILL),
            identity::ProcessEvent::Signalled(identity::KILL),
            identity::ProcessEvent::Reaped
        ]
    );
    assert!(started.elapsed() >= STDIN_GRACE + TERM_GRACE);
    assert_eq!(report.step, StopStep::Killed);
    assert_eq!(report.exit.and_then(|e| e.signal), Some(libc::SIGKILL));
    assert!(read_identity(pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn dropping_the_host_stops_the_child() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let pid = host.record().process.pid;
    fixture.captured(pid).await;
    drop(host);
    gone(pid).await;
    assert_eq!(
        fixture.events(pid),
        vec!["eof"],
        "{SKIPPED_STEP}: dropping the host closes stdin first"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while !fixture.records().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn identity_checked_signal_refuses_reused_pid() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let mut unrelated = ChildGuard::new();
    // Point the record at a live unrelated PID with a different process start time: this
    // models the OS reusing the PID without waiting for it to wrap its PID space. The
    // signal must be refused rather than reach the wrong process.
    let mut stale = host.record().clone();
    stale.process = unrelated.identity();
    stale.process.start = host.record().process.start.clone() + "-previous-process";
    assert!(
        matches!(
            signal_checked(&stale.process, identity::TERM),
            Err(HostError::IdentityMismatch(_))
        ),
        "reused PID must refuse signalling"
    );
    assert!(
        unrelated.0.try_wait().unwrap().is_none(),
        "reused PID occupant was signalled"
    );
    let mut wrong_group = unrelated.identity();
    wrong_group.group += 1;
    assert!(matches!(
        signal_checked(&wrong_group, identity::KILL),
        Err(HostError::IdentityMismatch(_))
    ));
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn resume_refuses_missing_session_file() {
    let fixture = Fixture::new(serde_json::json!({}));
    let id = new_session_id();
    let result = fixture.start(SessionStart::Resume(id.clone())).await;
    assert!(
        matches!(&result, Err(HostError::SessionGone(gone)) if *gone == id),
        "resume without a session file must refuse, not let Pi create an empty session"
    );
    // A file for the same id from another project is not this session either: Pi would
    // not reopen it from this working directory.
    fixture.write_session(&id, &fixture.root);
    assert!(matches!(
        fixture.start(SessionStart::Resume(id.clone())).await,
        Err(HostError::SessionGone(_))
    ));
    assert!(!fixture.config.launch_dir.exists());
    assert_eq!(fixture.launched_children(), 0);
    assert!(fixture.records().is_empty());

    fixture.write_session(&id, &fixture.config.project_dir);
    let (mut host, _stdio) = fixture
        .start(SessionStart::Resume(id.clone()))
        .await
        .unwrap();
    assert_eq!(host.record.session_id, id);
    assert_eq!(host.record().arguments, expected_arguments(&fixture, &id));
    host.shutdown().await.unwrap();

    // Opening an id that already has a session would silently resume it instead.
    assert!(matches!(
        fixture
            .start_with(fixture.launch("again"), SessionStart::Open(id.clone()))
            .await,
        Err(HostError::SessionExists(_))
    ));
}

#[tokio::test]
async fn invalid_launch_is_refused_before_anything_is_created() {
    let fixture = Fixture::new(serde_json::json!({}));
    for id in ["", "-flag", "trailing-", "has space", "a/b", "_x"] {
        assert!(
            matches!(
                fixture.start(SessionStart::Open(id.into())).await,
                Err(HostError::InvalidLaunch(_))
            ),
            "session id {id:?}"
        );
    }
    let mut config = fixture.config.clone();
    config.provider = "--extension".into();
    assert!(matches!(
        fixture
            .start_with(config, SessionStart::Open(new_session_id()))
            .await,
        Err(HostError::InvalidLaunch(_))
    ));
    let mut config = fixture.config.clone();
    config.session_dir = PathBuf::from("relative/sessions");
    assert!(matches!(
        fixture
            .start_with(config, SessionStart::Open(new_session_id()))
            .await,
        Err(HostError::InvalidLaunch(_))
    ));
    let long = BridgeLaunch {
        token: "x".repeat(MAX_TOKEN_BYTES + 1),
        ..fixture.bridge.clone()
    };
    assert!(matches!(
        start_with_policy(
            fixture.config.clone(),
            SessionStart::Open(new_session_id()),
            long,
            None,
        )
        .await,
        Err(HostError::InvalidLaunch(_))
    ));
    assert!(!fixture.config.launch_dir.exists());
    assert!(!fixture.config.inventory_dir.exists());

    // An existing launch directory is never reused.
    fs::create_dir(&fixture.config.launch_dir).unwrap();
    let sentinel = fixture.config.launch_dir.join("operator-config");
    fs::write(&sentinel, b"keep").unwrap();
    assert!(matches!(
        fixture.start(SessionStart::Open(new_session_id())).await,
        Err(HostError::Io(_))
    ));
    assert_eq!(fs::read(sentinel).unwrap(), b"keep");
    assert_eq!(fixture.launched_children(), 0);
}

#[tokio::test]
async fn sweep_reports_orphans_removes_gone_and_keeps_live_owner() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let first = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (first.orphans.len(), first.removed, first.refused.len()),
        (0, 0, 0)
    );
    assert!(read_identity(host.record().process.pid).unwrap().is_some());
    let mut record = host.record().clone();
    // The fake handles SIGTERM only once it has started; wait for that.
    fixture.captured(record.process.pid).await;
    let path = host.record_path.clone();
    record.owner.start += "-dead-owner";
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    // A dead owner's child is reported with its live identity and left running: recovery has
    // no launch authority, so it never signals.
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (report.orphans.len(), report.removed, report.refused.len()),
        (1, 0, 0)
    );
    assert!(report.orphans[0].alive, "{:?}", report.orphans);
    assert!(
        fixture.events(record.process.pid).is_empty(),
        "recovery signalled the orphaned child"
    );
    assert!(path.exists(), "the record is the evidence and must stay");
    host.shutdown().await.unwrap();
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (report.orphans.len(), report.removed, report.refused.len()),
        (0, 1, 0)
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn sweep_never_reaps_foreign_record() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut host, _stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let mut unrelated = ChildGuard::new();
    let mut foreign = host.record().clone();
    foreign.launch = random_hex(32);
    foreign.module = "another-module".into();
    foreign.process = unrelated.identity();
    foreign.owner.start += "-dead-owner";
    let path = fixture
        .config
        .inventory_dir
        .join(format!("{RECORD_PREFIX}{}.json", foreign.launch));
    fs::write(&path, serde_json::to_vec(&foreign).unwrap()).unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert!(
        report.orphans.is_empty(),
        "foreign record must not be treated as ours"
    );
    assert_eq!(report.refused, vec![path.clone()]);
    assert!(
        unrelated.0.try_wait().unwrap().is_none(),
        "foreign process was reaped"
    );
    assert!(path.exists());
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn startup_sweep_reports_previous_dead_owner_without_signalling() {
    let fixture = Fixture::new(serde_json::json!({}));
    let (mut previous, _previous_stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let mut record = previous.record().clone();
    record.owner.start += "-previous-owner";
    fs::write(&previous.record_path, serde_json::to_vec(&record).unwrap()).unwrap();
    let (mut next, _next_stdio) = fixture
        .start_with(
            fixture.launch("next-launch"),
            SessionStart::Open(new_session_id()),
        )
        .await
        .unwrap();
    assert_eq!(
        read_identity(record.process.pid).unwrap().as_ref(),
        Some(&record.process),
        "startup recovery signalled a child it did not launch"
    );
    assert!(
        next.record_path.exists(),
        "record must be durable before start returns"
    );
    assert_eq!(fixture.records().len(), 2);
    assert!(identity::recovery_snapshot()
        .iter()
        .any(|orphan| orphan.recorded == record.process && orphan.alive));
    previous.shutdown().await.unwrap();
    next.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------------------
// The real Pi 1.3.0, against the probes' loopback fake provider. Run by hand on a machine
// that has Pi; the fake-backed tests above are the CI gate.

/// The probes' fake model. Prompted with `TOOL_TURN LONG_TOOL` it answers with a `bash`
/// call running `sleep 41.731; …`; the odd duration makes that process findable by its
/// exact command line. Nothing it does reaches a real model service.
struct MockProvider(Child, u16);
impl MockProvider {
    fn start() -> Self {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../probes/pi/mock_provider.py");
        let mut child = Command::new("python3")
            .arg(script)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut line = String::new();
        io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let port = line.trim().parse().expect("mock provider prints its port");
        Self(child, port)
    }
}
impl Drop for MockProvider {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The long tool's `sleep`, found only under this Pi: its parent shell is Pi's child.
fn tool_children(pi: u32) -> Vec<u32> {
    let output = Command::new("ps")
        .args(["-axo", "pid=,ppid=,command="])
        .output()
        .unwrap();
    let rows: Vec<(u32, u32, String)> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let pid = parts.next()?.parse().ok()?;
            let ppid = parts.next()?.parse().ok()?;
            Some((pid, ppid, parts.collect::<Vec<_>>().join(" ")))
        })
        .collect();
    let parent = |pid: u32| rows.iter().find(|row| row.0 == pid).map(|row| row.1);
    rows.iter()
        .filter(|(pid, ppid, command)| {
            command == "sleep 41.731" && (*ppid == pi || parent(*ppid) == Some(pi)) && *pid != pi
        })
        .map(|row| row.0)
        .collect()
}

async fn wait_tool_child(pi: u32) -> u32 {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pid) = tool_children(pi).first() {
                return *pid;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("Pi never started the long tool")
}

/// Reports tool processes still running when the live test ends. Pi started them, not this
/// test, and a matching command line and parent prove nothing once the PID may have been
/// reused, so they are never signalled.
struct ToolGuard(Vec<u32>);
impl Drop for ToolGuard {
    fn drop(&mut self) {
        for pid in &self.0 {
            if let Ok(Some(identity)) = read_identity(*pid) {
                eprintln!("tool process {identity:?} left running");
            }
        }
    }
}

/// A tool PID remembered from an earlier listing may by now belong to another process. The
/// guard must leave that process running.
#[test]
fn tool_guard_leaves_a_reused_pid_running() {
    let mut unrelated = ChildGuard::new();
    drop(ToolGuard(vec![unrelated.0.id()]));
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        unrelated.0.try_wait().unwrap().is_none(),
        "the tool guard signalled a process it did not create"
    );
}

type Lines = tokio::io::Lines<BufReader<tokio::process::ChildStdout>>;

async fn send(stdin: &mut PiStdin, command: serde_json::Value) {
    stdin
        .write_all(format!("{command}\n").as_bytes())
        .await
        .unwrap();
    stdin.flush().await.unwrap();
}

async fn next_matching(
    lines: &mut Lines,
    mut matches: impl FnMut(&serde_json::Value) -> bool,
) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let line = lines.next_line().await.unwrap().expect("Pi closed stdout");
            let record: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_no_extension_error(&record);
            if matches(&record) {
                return record;
            }
        }
    })
    .await
    .expect("Pi never sent the expected record")
}

fn assert_no_extension_error(record: &serde_json::Value) {
    assert_ne!(
        record["type"], "extension_error",
        "Pi extension failed: {record}"
    );
}

#[test]
#[should_panic(expected = "BOOTSTRAP_EXTENSION_FAILURE")]
fn extension_errors_fail_rpc_observation_with_the_host_diagnostic() {
    assert_no_extension_error(&serde_json::json!({
        "type":"extension_error", "extensionPath":"/private/probe.mjs",
        "event":"session_start", "error":"BOOTSTRAP_EXTENSION_FAILURE"
    }));
}

#[test]
fn normal_rpc_records_are_not_extension_errors() {
    assert_no_extension_error(
        &serde_json::json!({"type":"extension_ui_request","method":"notify","message":"bootstrap"}),
    );
    assert_no_extension_error(&serde_json::json!({"type":"response","id":"ready","success":true}));
}

/// Readies a launched Pi and starts the long tool; returns the tool child's PID.
async fn ready_with_long_tool(
    host: &PiHost,
    stdin: &mut PiStdin,
    lines: &mut Lines,
    session_id: &str,
) -> u32 {
    let started = Instant::now();
    send(
        stdin,
        serde_json::json!({"id": "ready", "type": "get_state"}),
    )
    .await;
    let state = next_matching(lines, |r| r["id"] == "ready").await;
    eprintln!("PI_READY_SECONDS {:.3}", started.elapsed().as_secs_f64());
    assert_eq!(state["success"], true, "{state}");
    assert_eq!(state["data"]["sessionId"], session_id);
    assert_eq!(state["data"]["steeringMode"], "all");
    assert_eq!(state["data"]["autoCompactionEnabled"], false);
    send(
        stdin,
        serde_json::json!({"id": "tool", "type": "prompt", "message": "TOOL_TURN LONG_TOOL"}),
    )
    .await;
    next_matching(lines, |r| r["type"] == "tool_execution_start").await;
    wait_tool_child(host.record().process.pid).await
}

/// Points a launch at the real Pi, the Node it runs on and the fake provider.
fn real_pi_config(mut config: HostConfig, port: u16) -> HostConfig {
    config.executable = PathBuf::from(
        std::env::var_os("THALAMUS_PI_BIN")
            .expect("set THALAMUS_PI_BIN to the Pi 1.3.0 release executable"),
    );
    config.node = match std::env::var_os("THALAMUS_PI_NODE") {
        Some(node) => PathBuf::from(node),
        None => std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join("node"))
            .find(|node| node.is_file())
            .expect("node on PATH, or THALAMUS_PI_NODE"),
    };
    config.provider = "probe".into();
    config.model = "probe".into();
    config.models = serde_json::json!({"providers": {"probe": {
        "baseUrl": format!("http://127.0.0.1:{port}/v1"), "api": "openai-completions",
        "apiKey": "probe-fake-key",
        "models": [{"id": "probe", "name": "Probe", "contextWindow": 32768, "maxTokens": 1024,
                    "input": ["text"], "reasoning": false}]}}});
    config
}

/// Size and modification time of the operator's Pi configuration, read as metadata only.
fn operator_pi_fingerprint() -> Vec<(String, Option<(u64, std::time::SystemTime)>)> {
    let agent = PathBuf::from(std::env::var_os("HOME").unwrap()).join(".pi/agent");
    [
        "settings.json",
        "models.json",
        "auth.json",
        "trust.json",
        "models-store.json",
    ]
    .into_iter()
    .map(|name| {
        let meta = fs::metadata(agent.join(name)).ok();
        (
            name.to_owned(),
            meta.map(|m| (m.len(), m.modified().unwrap())),
        )
    })
    .collect()
}

const OWNER_ROLE: &str = "THALAMUS_PI_LIVE_OWNER";

#[tokio::test]
#[ignore = "requires THALAMUS_PI_BIN (1.3.0), node and python3; inspects private Pi runtime state"]
async fn real_pi_bootstrap_config() {
    let mock = MockProvider::start();
    let mut fixture = Fixture::new(serde_json::json!({}));
    fixture.config = real_pi_config(fixture.config.clone(), mock.1);
    fixture.config.system = Some("BOOTSTRAP_SYSTEM_SENTINEL".into());
    fixture.config.disabled_builtins = vec!["bash".into(), "edit".into()];
    fs::write(&fixture.bridge.extension, r#"export default function(pi) {
      pi.on('session_start', async (_event, ctx) => {
        ctx.ui.notify(JSON.stringify({bootstrap:true,system:ctx.getSystemPrompt(),tools:pi.getActiveTools()}), 'info');
        throw new Error('BOOTSTRAP_EXPECTED_EXTENSION_ERROR');
      });
    }"#).unwrap();
    let (mut host, stdio) = fixture
        .start(SessionStart::Open(new_session_id()))
        .await
        .unwrap();
    let mut lines = BufReader::new(stdio.stdout).lines();
    // RPC reserves stdout for protocol records and redirects extension writes to stderr.
    // Pi's notification bridge carries the extension's runtime observation as a JSONL event.
    let notification = next_matching(&mut lines, |value| {
        value["type"] == "extension_ui_request" && value["method"] == "notify"
    })
    .await;
    let applied: serde_json::Value =
        serde_json::from_str(notification["message"].as_str().unwrap()).unwrap();
    assert_eq!(applied["bootstrap"], true);
    assert!(applied["system"]
        .as_str()
        .unwrap()
        .contains("BOOTSTRAP_SYSTEM_SENTINEL"));
    let tools = applied["tools"].as_array().unwrap();
    assert!(!tools.iter().any(|name| name == "bash" || name == "edit"));
    assert!(
        tools.iter().any(|name| name == "read"),
        "all tools vanished instead of only excluded tools"
    );
    // The probe throws only after publishing its snapshot. Check the host's error channel
    // directly here; every unexpected extension error in next_matching fails immediately.
    let line = tokio::time::timeout(Duration::from_secs(30), lines.next_line())
        .await
        .expect("Pi did not surface the probe extension error")
        .unwrap()
        .expect("Pi closed stdout before reporting the extension error");
    let error: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(error["type"], "extension_error", "{error}");
    assert_eq!(error["event"], "session_start", "{error}");
    assert_eq!(
        error["extensionPath"],
        fixture.bridge.extension.to_str().unwrap()
    );
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("BOOTSTRAP_EXPECTED_EXTENSION_ERROR"),
        "{error}"
    );
    host.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires THALAMUS_PI_BIN (Pi 1.3.0), node and python3; local smoke test, not a CI gate"]
async fn real_pi_private_host() {
    if let Some(spec) = std::env::var_os(OWNER_ROLE) {
        return live_owner(spec).await;
    }
    let operator_before = operator_pi_fingerprint();
    let mock = MockProvider::start();
    let mut fixture = Fixture::new(serde_json::json!({}));
    fixture.config = real_pi_config(fixture.config.clone(), mock.1);
    let mut tools = ToolGuard(Vec::new());

    // Ready, then stdin close: Pi exits 0 and kills its tool child itself.
    let id = new_session_id();
    let (mut host, stdio) = fixture.start(SessionStart::Open(id.clone())).await.unwrap();
    assert_eq!(
        identity::read_identity(host.record().process.pid).unwrap(),
        Some(host.record().process.clone())
    );
    let PiStdio {
        mut stdin,
        stdout,
        exit,
    } = stdio;
    let mut lines = BufReader::new(stdout).lines();
    let tool = ready_with_long_tool(&host, &mut stdin, &mut lines, &id).await;
    tools.0.push(tool);
    let report = host.shutdown().await.unwrap();
    assert_eq!(
        report.step,
        StopStep::StdinClosed,
        "stdin close must be enough"
    );
    assert_eq!(exit.await.code, Some(0));
    gone(tool).await;
    assert_eq!(
        fs::read_dir(fixture.config.launch_dir.join("home"))
            .unwrap()
            .count(),
        0,
        "Pi wrote into HOME"
    );
    drop(lines);
    drop(stdin);

    // Resume the same session in a new launch, then SIGTERM: Pi exits 143, tool child reaped.
    let (mut host, stdio) = fixture
        .start_with(fixture.launch("resumed"), SessionStart::Resume(id.clone()))
        .await
        .unwrap();
    let PiStdio {
        mut stdin,
        stdout,
        exit,
    } = stdio;
    let mut lines = BufReader::new(stdout).lines();
    let tool = ready_with_long_tool(&host, &mut stdin, &mut lines, &id).await;
    tools.0.push(tool);
    assert!(signal_checked(&host.record().process, identity::TERM).unwrap());
    assert_eq!(exit.await.code, Some(143));
    gone(tool).await;
    assert_eq!(host.shutdown().await.unwrap().step, StopStep::AlreadyGone);

    // Owner death: a separate owner process holds Pi's stdin and is SIGKILLed.
    let spec = serde_json::json!({"root": fixture.root, "port": mock.1});
    let mut owner = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "host::tests::real_pi_private_host",
            "--ignored",
            "--nocapture",
        ])
        .env(OWNER_ROLE, spec.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut owner_out = io::BufReader::new(owner.stdout.take().unwrap());
    let pi = loop {
        let mut line = String::new();
        assert!(
            owner_out.read_line(&mut line).unwrap() > 0,
            "owner exited early"
        );
        // libtest's own "test … " prefix shares the line with the owner's report.
        if let Some((_, pid)) = line.trim().split_once("PI_PID ") {
            break pid.parse::<u32>().unwrap();
        }
    };
    let tool = wait_tool_child(pi).await;
    tools.0.push(tool);
    owner.kill().unwrap();
    owner.wait().unwrap();
    let killed = Instant::now();
    gone(pi).await;
    eprintln!(
        "PI_EXIT_AFTER_OWNER_DEATH_MS {}",
        killed.elapsed().as_millis()
    );
    gone(tool).await;
    // The dead owner's record is all that remains, and its process is gone.
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (report.orphans.len(), report.removed, report.refused.len()),
        (0, 1, 0)
    );
    assert!(fixture.records().is_empty());
    assert_eq!(
        operator_before,
        operator_pi_fingerprint(),
        "the operator's Pi configuration changed"
    );
}

/// The owner role for the owner-death check: launch Pi, start the long tool, report Pi's
/// PID and wait to be killed.
async fn live_owner(spec: OsString) {
    let spec: serde_json::Value = serde_json::from_str(spec.to_str().unwrap()).unwrap();
    let root = PathBuf::from(spec["root"].as_str().unwrap());
    let base = HostConfig {
        executable: PathBuf::new(),
        node: PathBuf::new(),
        project_dir: root.join("project"),
        launch_dir: root.join("owner-launch"),
        session_dir: root.join("sessions"),
        inventory_dir: root.join("inventory"),
        provider: String::new(),
        model: String::new(),
        models: serde_json::Value::Null,
        system: None,
        disabled_builtins: Vec::new(),
        retry: Some(serde_json::json!({"enabled": false})),
    };
    let config = real_pi_config(base, spec["port"].as_u64().unwrap() as u16);
    let bridge = BridgeLaunch {
        extension: root.join("bridge.mjs"),
        url: "http://127.0.0.1:9/bridge".into(),
        token: random_hex(32),
    };
    let id = new_session_id();
    let (host, stdio) = start_with_policy(config, SessionStart::Open(id.clone()), bridge, None)
        .await
        .unwrap();
    let PiStdio {
        mut stdin, stdout, ..
    } = stdio;
    let mut lines = BufReader::new(stdout).lines();
    ready_with_long_tool(&host, &mut stdin, &mut lines, &id).await;
    println!("PI_PID {}", host.record().process.pid);
    // Keep stdin, stdout and the host alive until the parent kills this process.
    loop {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

#[test]
fn permanent_history_delete_is_scoped_and_repeatable() {
    let root = tempfile::tempdir().unwrap();
    let own = root.path().join("own.jsonl");
    let other = root.path().join("other.jsonl");
    fs::write(
        &own,
        "{\"type\":\"session\",\"id\":\"own\"}\n{\"type\":\"message\"}\n",
    )
    .unwrap();
    fs::write(&other, "{\"type\":\"session\",\"id\":\"other\"}\n").unwrap();
    assert!(delete_session_history(root.path(), "own").unwrap());
    assert!(!own.exists());
    assert!(other.exists());
    assert!(!delete_session_history(root.path(), "own").unwrap());
    fs::write(root.path().join("broken.jsonl"), "not a header").unwrap();
    assert!(delete_session_history(root.path(), "own").is_err());
}

#[cfg(unix)]
#[test]
fn permanent_history_delete_never_follows_journal_symlinks() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let journal = outside.path().join("journal.jsonl");
    fs::write(&journal, "{\"type\":\"session\",\"id\":\"own\"}\n").unwrap();
    std::os::unix::fs::symlink(&journal, root.path().join("linked.jsonl")).unwrap();
    assert!(delete_session_history(root.path(), "own").is_err());
    assert!(journal.exists());
}

impl Fixture {
    /// A hosted head over this fixture: its folder with an empty agent folder, a session
    /// file whose header names the fixture's project folder, the fixture's bridge file and
    /// a package folder as its two extensions, and two variables of its own.
    fn head(&self) -> HeadLaunch {
        let head_dir = self.root.join("heads/demo");
        fs::create_dir_all(head_dir.join("agent")).unwrap();
        let package = self.root.join("auth-package");
        fs::create_dir_all(&package).unwrap();
        HeadLaunch {
            executable: self.config.executable.clone(),
            node_dir: self.root.join("node"),
            home: self.root.join("person"),
            head_dir,
            session_file: self.write_session(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
                &self.config.project_dir,
            ),
            extensions: vec![self.bridge.extension.clone(), package],
            env: vec![
                (
                    "THALAMUS_HEAD_DISCOVERY_FILE".into(),
                    self.root.join("run/heads.json").into(),
                ),
                (
                    "CLAUSTRUM_SUBC_CONNECTION".into(),
                    "/vault/connection".into(),
                ),
            ],
            inventory_dir: self.config.inventory_dir.clone(),
        }
    }
}

async fn start_head(launch: HeadLaunch) -> Result<(TestHost, PiStdio), HostError> {
    let deadline = tokio::time::Instant::now() + STARTUP_BUDGET;
    validate_head(&launch)?;
    let prepared = tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || prepare_head(launch)),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))??;
    tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || spawn(prepared, None)),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))?
    .map(|(host, stdio)| (TestHost(host), stdio))
}

/// A hosted head resumes the person's session file in the session's own working directory,
/// loads exactly the named extensions, and gets an environment built from nothing: no
/// bridge variable or Pi version, either of which would make the Thalamus extension take
/// its module-launched path instead of attaching as a head. Its record is one the startup
/// sweep recognises, and nothing writes the session file or the agent folder.
#[tokio::test]
async fn a_hosted_head_resumes_its_session_file_with_a_private_environment() {
    let fixture = Fixture::new(serde_json::json!({}));
    let launch = fixture.head();
    let session_bytes = fs::read(&launch.session_file).unwrap();
    let (mut host, _stdio) = start_head(launch.clone()).await.unwrap();
    let pid = host.record().process.pid;
    let captured = fixture.captured(pid).await;
    let file = launch.session_file.display().to_string();
    let bridge = fixture.bridge.extension.display().to_string();
    let package = fixture.root.join("auth-package").display().to_string();
    assert_eq!(
        captured["argv"],
        serde_json::json!([
            "--mode",
            "rpc",
            "--session",
            file,
            "--no-extensions",
            "--no-context-files",
            "--no-skills",
            "--no-prompt-templates",
            "--no-approve",
            "--offline",
            "-e",
            bridge,
            "-e",
            package
        ])
    );
    assert_eq!(
        captured["cwd"],
        fixture.config.project_dir.display().to_string()
    );
    assert_eq!(captured["token_fd"], serde_json::Value::Null);
    let env = fixture.env_of(pid).await;
    let expected: BTreeMap<String, String> = [
        (
            "PATH",
            format!("{}:/usr/bin:/bin", fixture.root.join("node").display()),
        ),
        ("HOME", fixture.root.join("person").display().to_string()),
        (
            "PI_CODING_AGENT_DIR",
            launch.head_dir.join("agent").display().to_string(),
        ),
        (
            "THALAMUS_HEAD_DISCOVERY_FILE",
            fixture.root.join("run/heads.json").display().to_string(),
        ),
        ("CLAUSTRUM_SUBC_CONNECTION", "/vault/connection".into()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    assert_eq!(
        env, expected,
        "Pi inherited or lost an environment variable"
    );

    let path = host.record_path.clone();
    let persisted: HostRecord = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(
        is_our_record(&path, &persisted),
        "the sweep must recognise a hosted head's record: {persisted:?}"
    );
    assert_eq!(persisted.launch_dir, launch.head_dir);
    assert_eq!(persisted.agent_dir, launch.head_dir.join("agent"));
    assert_eq!(persisted.working_dir, fixture.config.project_dir);
    assert_eq!(persisted.session_id, "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b");
    assert!(sweep(fixture.config.inventory_dir.clone())
        .await
        .unwrap()
        .refused
        .is_empty());

    let report = host.shutdown().await.unwrap();
    assert_eq!(report.step, StopStep::StdinClosed, "{SKIPPED_STEP}");
    assert!(!path.exists(), "record must go once the child is gone");
    assert_eq!(fs::read(&launch.session_file).unwrap(), session_bytes);
    assert_eq!(
        fs::read_dir(launch.head_dir.join("agent")).unwrap().count(),
        0,
        "nothing may be written into the head's agent folder"
    );
}

/// The stderr of the run that just ended is kept, once, when the head starts again.
#[tokio::test]
async fn a_hosted_head_keeps_the_previous_runs_stderr() {
    let fixture = Fixture::new(serde_json::json!({}));
    let launch = fixture.head();
    let (mut first, _stdio) = start_head(launch.clone()).await.unwrap();
    let log = first.record.launch_dir.join(STDERR_LOG_FILE);
    assert_eq!(log, launch.head_dir.join(STDERR_LOG_FILE));
    first.shutdown().await.unwrap();
    fs::write(&log, "first run\n").unwrap();
    let (mut second, _stdio) = start_head(launch.clone()).await.unwrap();
    assert_eq!(
        fs::read_to_string(launch.head_dir.join(PREVIOUS_STDERR_LOG_FILE)).unwrap(),
        "first run\n"
    );
    assert!(log.exists());
    second.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_direct_pis_stderr_masks_launch_secrets_before_logging() {
    let fixture = Fixture::new(serde_json::json!({"stderr_env": "TEST_LAUNCH_BEARER"}));
    let mut launch = fixture.head();
    let secret = "synthetic-bearer-for-the-stderr-test";
    launch
        .env
        .push(("TEST_LAUNCH_BEARER".into(), secret.into()));
    let (mut host, _stdio) = start_head(launch).await.unwrap();
    fixture.captured(host.record().process.pid).await;
    let log = host.record.launch_dir.join(STDERR_LOG_FILE);
    host.shutdown().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let text = fs::read_to_string(&log).unwrap();
        if text.ends_with(": after\n") {
            assert!(
                !text.contains(secret),
                "the child secret reached stderr log"
            );
            assert!(text.ends_with("[redacted]: after\n"));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the child's stderr was not drained"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A held head's launch is the hosted head's launch, resolved without starting anything:
/// the same arguments, working folder and environment built from nothing, and an inventory
/// record that, once a holder names Pi and itself in it, every sweep recognises and leaves
/// to its live owner.
#[tokio::test]
async fn a_held_head_launch_is_the_hosted_launch_with_its_record_left_to_the_holder() {
    let fixture = Fixture::new(serde_json::json!({}));
    let launch = fixture.head();
    let held = prepare_held_head(launch.clone()).await.unwrap();
    let file = fs::canonicalize(&launch.session_file).unwrap();
    assert_eq!(held.session_file, file);
    assert_eq!(
        held.arguments,
        [
            "--mode".to_owned(),
            "rpc".into(),
            "--session".into(),
            file.display().to_string(),
            "--no-extensions".into(),
            "--no-context-files".into(),
            "--no-skills".into(),
            "--no-prompt-templates".into(),
            "--no-approve".into(),
            "--offline".into(),
            "-e".into(),
            fixture.bridge.extension.display().to_string(),
            "-e".into(),
            fixture.root.join("auth-package").display().to_string(),
        ]
    );
    assert_eq!(held.working_dir, fixture.config.project_dir);
    let names: Vec<&str> = held.env.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "PATH",
            "HOME",
            "PI_CODING_AGENT_DIR",
            "THALAMUS_HEAD_DISCOVERY_FILE",
            "CLAUSTRUM_SUBC_CONNECTION"
        ]
    );
    assert_eq!(held.stderr_log, launch.head_dir.join(STDERR_LOG_FILE));
    assert_eq!(
        fs::read_dir(&fixture.config.inventory_dir).unwrap().count(),
        0,
        "preparing a held head started or recorded something"
    );

    // As the holder completes it: a live process as Pi, this process as its owner.
    let mut child = std::process::Command::new("/bin/sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let mut record = held.inventory_record.clone();
    record["process"] = serde_json::to_value(read_identity(child.id()).unwrap().unwrap()).unwrap();
    record["owner"] =
        serde_json::to_value(read_identity(std::process::id()).unwrap().unwrap()).unwrap();
    fs::write(&held.inventory_path, serde_json::to_vec(&record).unwrap()).unwrap();
    let parsed: HostRecord = serde_json::from_value(record).unwrap();
    assert!(is_our_record(&held.inventory_path, &parsed), "{parsed:?}");
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert!(
        report.refused.is_empty() && report.orphans.is_empty() && report.removed == 0,
        "{report:?}"
    );
    let _ = child.kill();
    let _ = child.wait();
}

/// A missing session file is refused rather than letting Pi create one, a file that isn't
/// a Pi session is refused, and a variable the launch sets itself or one that would turn
/// the extension's launch path on is refused before anything is created.
#[tokio::test]
async fn a_hosted_head_refuses_what_it_must_not_start() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut missing = fixture.head();
    missing.session_file = fixture.root.join("sessions/missing.jsonl");
    assert!(matches!(
        prepare_held_head(missing.clone()).await,
        Err(HostError::SessionGone(_))
    ));
    assert!(
        !missing.session_file.exists(),
        "the session file was created"
    );

    let mut foreign = fixture.head();
    foreign.session_file = fixture.root.join("sessions/notes.jsonl");
    fs::write(&foreign.session_file, "{\"type\":\"message\"}\n").unwrap();
    assert!(matches!(
        prepare_held_head(foreign).await,
        Err(HostError::InvalidLaunch(_))
    ));

    let mut no_agent = fixture.head();
    no_agent.head_dir = fixture.root.join("heads/other");
    fs::create_dir_all(&no_agent.head_dir).unwrap();
    assert!(matches!(
        prepare_held_head(no_agent).await,
        Err(HostError::InvalidLaunch(_))
    ));
    assert_eq!(fixture.launched_children(), 0);

    let fresh = Fixture::new(serde_json::json!({}));
    for name in ["PATH", "THALAMUS_BRIDGE_URL", "THALAMUS_PI_VERSION", "A=B"] {
        let mut launch = fresh.head();
        launch.env.push((name.into(), "x".into()));
        assert!(
            matches!(
                prepare_held_head(launch).await,
                Err(HostError::InvalidLaunch(_))
            ),
            "{name} was accepted"
        );
    }
    assert!(
        !fresh.config.inventory_dir.exists(),
        "a refused launch created its inventory"
    );
    assert_eq!(fresh.launched_children(), 0);
}
