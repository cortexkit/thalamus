#![cfg(target_os = "linux")]
use super::*;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;

#[tokio::test]
async fn owner_sigkill_stops_the_private_opencode_group() {
    use thalamus_harness::test_support::owner_death;
    let fixture = Fixture::new(serde_json::json!({"ignore_term": true}));
    let Some(ready) = owner_death::run(
        "host::tests::owner_sigkill_stops_the_private_opencode_group",
        fixture.scratch.path(),
    ) else {
        return;
    };
    owner_death::bound_fake(&fixture.config.executable);
    let host = start(fixture.config.clone()).await.unwrap();
    owner_death::publish_and_park(&ready, &[host.record().unwrap().process.clone()]);
}

async fn signal_ack(signal: i32) {
    let fixture = Fixture::new(serde_json::json!({"ignore_term":true}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let group = host.process.as_ref().unwrap().child.group();
    thalamus_harness::test_support::assert_supervisor_signal_ack(
        signal,
        |signal| signal_group(&group, signal),
        || {
            group.reap().unwrap();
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

fn error_cause(error: &HostError) -> &HostError {
    match error {
        HostError::ReadinessFailed { cause, .. } => error_cause(cause),
        other => other,
    }
}

struct Scratch(PathBuf);
impl Scratch {
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct TestHost(HostHandle);
impl std::ops::Deref for TestHost {
    type Target = HostHandle;
    fn deref(&self) -> &HostHandle {
        &self.0
    }
}
impl std::ops::DerefMut for TestHost {
    fn deref_mut(&mut self) -> &mut HostHandle {
        &mut self.0
    }
}
impl Drop for TestHost {
    fn drop(&mut self) {
        // Panic cleanup must finish before the test runtime exits and abandons reaper threads.
        if let Some(process) = self.0.process.take() {
            let _ = process.stop();
        }
    }
}
async fn start(config: HostConfig) -> Result<TestHost, HostError> {
    super::start(config).await.map(TestHost)
}
async fn start_managed(config: HostConfig, bridge: BridgeLaunch) -> Result<TestHost, HostError> {
    super::start_managed(config, bridge).await.map(TestHost)
}

fn v1() -> Probed {
    Probed {
        version: "1.18.35".into(),
        lane: HostLane::V1,
    }
}

#[tokio::test]
async fn resume_reuses_native_data_but_never_a_live_hosts_tree() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut first = start(fixture.config.clone()).await.unwrap();
    let marker = fixture.config.state_dir.join("data/native-session");
    fs::write(&marker, b"native history").unwrap();
    let old_endpoint = first.endpoint().clone();
    assert!(prepare_spawn_mode(fixture.config.clone(), v1(), None, true, None).is_err());
    first.shutdown().await.unwrap();
    let mut resumed =
        TestHost(prepare_spawn_mode(fixture.config.clone(), v1(), None, true, None).unwrap());
    assert_ne!(resumed.endpoint().password, old_endpoint.password);
    assert_eq!(fs::read(marker).unwrap(), b"native history");
    resumed.shutdown().await.unwrap();
}

struct Fixture {
    scratch: Scratch,
    config: HostConfig,
}

impl Fixture {
    fn new(options: serde_json::Value) -> Self {
        let root = crate::test_scratch_dir("opencode-host");
        fs::create_dir_all(&root).unwrap();
        let scratch = Scratch(root);
        let executable = scratch.path().join("opencode");
        write_fixture_executable(&executable, include_str!("fake_opencode.py"), || {});
        fs::write(scratch.path().join("options.json"), options.to_string()).unwrap();
        let config = HostConfig {
            executable,
            state_dir: scratch.path().join("launch"),
            inventory_dir: scratch.path().join("inventory"),
            head: None,
            plugins: Vec::new(),
            env: Default::default(),
            auth: Default::default(),
            logins: Vec::new(),
        };
        Self { scratch, config }
    }

    fn records(&self) -> Vec<PathBuf> {
        fs::read_dir(&self.config.inventory_dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect()
    }
}

// Write executable fixtures in a separate process, not in the multithreaded test runner.
// Even a CLOEXEC writer can be inherited by a concurrent fork until that child execs,
// causing Linux to reject our exec with ETXTBSY. Waiting for the writer process to exit
// leaves no writable descriptor for another test's child to inherit.
// The callback lets the regression pause an unrelated fork at the publication boundary.
fn write_fixture_executable(path: &Path, script: &str, before_write: impl FnOnce()) {
    before_write();
    let status = Command::new("/bin/sh")
        .args([
            "-c",
            "umask 077; printf '%s' \"$2\" > \"$1\"",
            "fixture-writer",
        ])
        .arg(path)
        .arg(script)
        .status()
        .unwrap();
    assert!(status.success(), "fixture writer failed: {status}");
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
#[cfg(target_os = "linux")]
fn fixture_executable_is_not_busy_while_an_unrelated_child_waits_to_exec() {
    let root = crate::test_scratch_dir("opencode-fixture-fork");
    fs::create_dir_all(&root).unwrap();
    let scratch = Scratch(root);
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

// Every unrelated child has a panic-safe owner; even a failed mutation assertion reaps it.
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
        if let Ok(Some(identity)) = read_identity(self.0.id()) {
            let _ = signal_checked(&identity, identity::KILL);
        }
        let _ = self.0.wait();
    }
}

async fn gone(pid: u32) {
    tokio::time::timeout(Duration::from_secs(7), async {
        while read_identity(pid).unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn readiness_inventory_and_password() {
    let fixture = Fixture::new(serde_json::json!({"delay": 0.2}));
    let started = Instant::now();
    let mut host = start(fixture.config.clone()).await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(200),
        "log output must not establish readiness"
    );
    assert_eq!(host.endpoint().health_version().await.unwrap(), "1.18.35");
    let record = host.record().unwrap().clone();
    let path = host.record_path().unwrap().to_path_buf();
    let persisted: HostRecord = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        persisted.process,
        read_identity(record.process.pid).unwrap().unwrap()
    );
    assert_eq!(
        persisted.owner,
        read_identity(std::process::id()).unwrap().unwrap()
    );
    assert_eq!(persisted.module, MODULE);
    assert_eq!(persisted.schema, 2);
    assert_eq!(persisted.lane, Some(HostLane::V1));
    assert_eq!((host.lane(), host.version()), (HostLane::V1, "1.18.35"));
    assert_eq!(persisted.process.group, persisted.process.pid);
    assert_eq!(
        persisted.executable,
        fs::canonicalize(&fixture.config.executable).unwrap()
    );
    assert_eq!(
        persisted.arguments,
        vec![
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--print-logs"
        ]
    );
    assert_eq!(
        persisted.state_dir,
        fs::canonicalize(&fixture.config.state_dir).unwrap()
    );
    assert_eq!(
        host.endpoint().base_url,
        format!("http://127.0.0.1:{}", persisted.port)
    );
    assert_ne!(persisted.port, 9999);
    assert_eq!(host.endpoint().password.len(), 64);
    assert!(!String::from_utf8(fs::read(&path).unwrap())
        .unwrap()
        .contains(&host.endpoint().password));
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let env: serde_json::Value =
        serde_json::from_slice(&fs::read(record.state_dir.join("captured.json")).unwrap()).unwrap();
    for (key, dir) in [
        ("HOME", "home"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_DATA_HOME", "data"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_CACHE_HOME", "cache"),
    ] {
        assert_eq!(env[key], record.state_dir.join(dir).to_str().unwrap());
    }
    assert_eq!(env["OPENCODE_SERVER_PASSWORD"], host.endpoint().password);
    assert_eq!(
        env["OPENCODE_CONFIG"],
        record.state_dir.join("opencode.json").to_str().unwrap()
    );
    assert_eq!(env["OPENCODE_DISABLE_AUTOUPDATE"], "true");
    assert_eq!(env["OPENCODE_DISABLE_DEFAULT_PLUGINS"], "true");
    assert!(env.get("OPENAI_API_KEY").is_none() && env.get("ANTHROPIC_API_KEY").is_none());
    let wrong = ServerEndpoint {
        password: "wrong".into(),
        ..host.endpoint().clone()
    };
    assert!(matches!(
        wrong.health_version().await,
        Err(HostError::AuthenticationRejected)
    ));
    host.shutdown().await.unwrap();
    host.shutdown().await.unwrap();
    assert!(read_identity(record.process.pid).unwrap().is_none());
    assert!(!path.exists());
}

#[tokio::test]
async fn v1_binds_port_zero_and_discovers_the_actual_listener() {
    let fixture = Fixture::new(serde_json::json!({"require_port_zero": true}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    assert_eq!(host.record().unwrap().arguments[4], "0");
    assert_ne!(host.record().unwrap().port, 0);
    assert_eq!(host.endpoint().health_version().await.unwrap(), "1.18.35");
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn v1_refuses_a_missing_or_stderr_only_port_advertisement() {
    for options in [
        serde_json::json!({"omit_port_line": true}),
        serde_json::json!({"port_line_stderr": true}),
    ] {
        let fixture = Fixture::new(options);
        let config = fixture.config.clone();
        let host = tokio::task::spawn_blocking(move || prepare_spawn(config, v1()))
            .await
            .unwrap()
            .unwrap();
        let pid = host.record().unwrap().process.pid;
        let error = admit(
            host,
            tokio::time::Instant::now() + Duration::from_millis(250),
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(error_cause(&error), HostError::PortNotAdvertised),
            "{error}"
        );
        assert!(read_identity(pid).unwrap().is_none());
        assert!(fixture.records().is_empty());
    }
}

#[tokio::test]
async fn unaccepted_version_is_refused_and_stopped() {
    let fixture = Fixture::new(serde_json::json!({"version": "1.18.36"}));
    let result = start(fixture.config.clone()).await;
    assert!(
        matches!(result.as_ref().err().map(error_cause), Some(HostError::VersionRefused(version)) if version == "1.18.36"),
        "unaccepted version must be refused, not admitted"
    );
    // The executable's own --version answer is refused before anything is spawned; a server
    // whose readiness reports another version is covered by
    // server_version_must_match_probed_executable.
    assert!(
        !fixture.config.state_dir.exists() && !fixture.config.inventory_dir.exists(),
        "an unaccepted executable must never be started"
    );
}

/// A version probe left behind by a start that was killed, or one a racing start of the
/// same server still holds, never refuses the next start: each probe runs in a folder of
/// its own. The executable's answer is refused, which shows the probe ran.
#[tokio::test]
async fn a_leftover_version_probe_folder_does_not_refuse_the_next_start() {
    let fixture = Fixture::new(serde_json::json!({"version": "1.18.36"}));
    std::fs::create_dir_all(fixture.config.state_dir.with_extension("version")).unwrap();
    let result = start(fixture.config.clone()).await;
    assert!(
        matches!(
            result.as_ref().err().map(error_cause),
            Some(HostError::VersionRefused(_))
        ),
        "the start failed before its probe ran: {:?}",
        result.err()
    );
}

#[tokio::test]
async fn wrong_password_is_refused_and_stopped() {
    let fixture = Fixture::new(serde_json::json!({"password": "not-the-launch-password"}));
    assert!(matches!(
        start(fixture.config.clone())
            .await
            .err()
            .as_ref()
            .map(error_cause),
        Some(HostError::AuthenticationRejected)
    ));
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn identity_checked_shutdown_refuses_reused_pid() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let mut unrelated = ChildGuard::new();
    // A stale start identity at a currently occupied PID models PID reuse without depending
    // on the OS allocator wrapping its PID space during a test.
    let mut stale = host.record().unwrap().clone();
    stale.process = unrelated.identity();
    stale.process.start = host.record().unwrap().process.start.clone() + "-previous-process";
    let result = signal_checked(&stale.process, identity::TERM);
    assert!(
        matches!(result, Err(HostError::IdentityMismatch(_))),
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
async fn shutdown_escalates_after_term_grace() {
    let fixture = Fixture::new(serde_json::json!({"ignore_term": true}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let pid = host.record().unwrap().process.pid;
    let group = host.process.as_ref().unwrap().child.group();
    let started = Instant::now();
    host.shutdown().await.unwrap();
    assert!(started.elapsed() >= SHUTDOWN_GRACE);
    assert!(read_identity(pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
    assert_group_signals_precede_reap(&group);
}

/// Every group signal reached the kernel while the leader was still unreaped, and the stop
/// ended with the reap: a signal attempted after the reap shows up as `RefusedAfterReap`.
fn assert_group_signals_precede_reap(group: &identity::OwnedProcessGroup) {
    let journal = group.journal();
    assert_eq!(
        journal.last(),
        Some(&identity::GroupEvent::Reaped),
        "the stop must end with the reap: {journal:?}"
    );
    assert!(
        journal[..journal.len() - 1]
            .iter()
            .all(|event| matches!(event, identity::GroupEvent::Signalled(_))),
        "every group signal must come before the reap: {journal:?}"
    );
    assert!(
        journal.contains(&identity::GroupEvent::Signalled(identity::KILL)),
        "the stop must end the group with KILL: {journal:?}"
    );
}

#[tokio::test]
async fn drop_cleans_up_owned_server() {
    let fixture = Fixture::new(serde_json::json!({}));
    let host = super::start(fixture.config.clone()).await.unwrap();
    let pid = host.record().unwrap().process.pid;
    drop(host);
    gone(pid).await;
    tokio::time::timeout(Duration::from_secs(1), async {
        while !fixture.records().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_reports_orphans_removes_gone_and_keeps_live_owner() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let first = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (first.orphans.len(), first.removed, first.refused.len()),
        (0, 0, 0)
    );
    assert!(read_identity(host.record().unwrap().process.pid)
        .unwrap()
        .is_some());
    let mut record = host.record().unwrap().clone();
    let path = host.record_path().unwrap().to_path_buf();
    record.owner.start += "-dead-owner";
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    // A dead owner's host is reported with its live identity and left running: recovery has
    // no launch authority, so it never signals.
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (report.orphans.len(), report.removed, report.refused.len()),
        (1, 0, 0)
    );
    assert!(report.orphans[0].alive, "{:?}", report.orphans);
    assert_eq!(report.orphans[0].recorded, record.process);
    assert_eq!(
        read_identity(record.process.pid).unwrap().as_ref(),
        Some(&record.process),
        "recovery signalled the orphaned host"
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
    let mut host = start(fixture.config.clone()).await.unwrap();
    let mut unrelated = ChildGuard::new();
    let mut foreign = host.record().unwrap().clone();
    foreign.launch = random_token();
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
async fn sweep_retains_reused_identity_and_malformed_records() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let path = host.record_path().unwrap().to_path_buf();
    let mut record = host.record().unwrap().clone();
    record.process.start += "-stale";
    record.owner.start += "-dead-owner";
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let malformed = fixture
        .config
        .inventory_dir
        .join("opencode-host-malformed.json");
    fs::write(&malformed, b"not json").unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert!(report.orphans.is_empty());
    assert_eq!(report.refused.len(), 2);
    assert!(read_identity(host.record().unwrap().process.pid)
        .unwrap()
        .is_some());
    host.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE_BIN; private installed OpenCode smoke test, not a CI gate"]
async fn real_opencode_private_host() {
    let fixture = Fixture::new(serde_json::json!({}));
    let executable = PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE_BIN")
            .expect("set THALAMUS_OPENCODE_BIN to the installed binary"),
    );
    let mut config = fixture.config.clone();
    config.executable = executable;
    let mut host = start(config).await.unwrap();
    assert_eq!(host.endpoint().health_version().await.unwrap(), "1.18.35");
    assert_eq!((host.lane(), host.version()), (HostLane::V1, "1.18.35"));
    assert_ne!(host.record().unwrap().port, 9999);
    let wrong = ServerEndpoint {
        password: "wrong".into(),
        ..host.endpoint().clone()
    };
    assert!(matches!(
        wrong.health_version().await,
        Err(HostError::AuthenticationRejected)
    ));
    let pid = host.record().unwrap().process.pid;
    host.shutdown().await.unwrap();
    assert!(read_identity(pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
    assert!(fixture.scratch.path().exists());
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE_BIN (1.18.35); reads only a private host's config"]
async fn real_opencode_bootstrap_config() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut config = fixture.config.clone();
    config.executable = std::env::var_os("THALAMUS_OPENCODE_BIN")
        .expect("set THALAMUS_OPENCODE_BIN")
        .into();
    let mut bridge = fixture.bridge(HostLane::V1);
    bridge.system = Some("BOOTSTRAP_SYSTEM_SENTINEL".into());
    bridge.providers = serde_json::json!({"default_agent":"plan","permission":{"bash":{"git *":"deny"}},"tools":{"edit":false}});
    let mut host = start_managed(config, bridge).await.unwrap();
    let applied: serde_json::Value =
        serde_json::from_slice(&host.endpoint().get("/config").await.unwrap()).unwrap();
    assert_eq!(applied["default_agent"], "plan");
    assert_eq!(applied["permission"]["bash"]["git *"], "deny");
    assert_eq!(applied["tools"]["edit"], false);
    let instructions = applied["instructions"]
        .as_array()
        .expect("host did not load instructions");
    assert!(
        instructions
            .iter()
            .filter_map(serde_json::Value::as_str)
            .any(|path| fs::read_to_string(path)
                .is_ok_and(|text| text == "BOOTSTRAP_SYSTEM_SENTINEL"))
    );
    host.shutdown().await.unwrap();
}

/// Live startup measurement against an installed OpenCode 1.18.35: one private host start
/// with a configured plugin, which makes OpenCode wait for its configuration directories'
/// dependency installs before loading plugins. The launch's `server.log`, a listing of its
/// global configuration directory and the wall-clock timings are copied into the new
/// directory `THALAMUS_LIVE_EVIDENCE` before anything is asserted, so a run without seeding
/// still leaves its evidence.
#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE_BIN (1.18.35) and THALAMUS_LIVE_EVIDENCE; live startup measurement"]
async fn real_opencode_config_dirs_need_no_install() {
    let evidence = PathBuf::from(
        std::env::var_os("THALAMUS_LIVE_EVIDENCE")
            .expect("set THALAMUS_LIVE_EVIDENCE to a directory path that does not exist yet"),
    );
    fs::create_dir(&evidence).unwrap();
    let fixture = Fixture::new(serde_json::json!({}));
    let mut config = fixture.config.clone();
    config.executable = std::env::var_os("THALAMUS_OPENCODE_BIN")
        .expect("set THALAMUS_OPENCODE_BIN")
        .into();
    let started = Instant::now();
    let mut host = start_managed(config, fixture.bridge(HostLane::V1))
        .await
        .unwrap();
    let ready = started.elapsed();
    // A request served by the launch's own instance makes OpenCode load that instance's
    // configuration and plugins.
    host.endpoint().get("/config").await.unwrap();
    let configured = started.elapsed();
    let state_dir = host.record().unwrap().state_dir.clone();
    host.shutdown().await.unwrap();
    let config_dir = state_dir.join("config/opencode");
    fs::copy(
        state_dir.join(STARTUP_LOG_FILE),
        evidence.join("server.log"),
    )
    .unwrap();
    let listing = |dir: &Path| {
        fs::read_dir(dir)
            .map(|entries| {
                let mut names: Vec<String> = entries
                    .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                    .collect();
                names.sort();
                names.join(" ")
            })
            .unwrap_or_else(|e| format!("unreadable: {e}"))
    };
    let summary = format!(
        "state_dir={}\nready_ms={}\nconfig_served_ms={}\nconfig_dir=[{}]\nnode_modules=[{}]\n",
        state_dir.display(),
        ready.as_millis(),
        configured.as_millis(),
        listing(&config_dir),
        listing(&config_dir.join("node_modules")),
    );
    fs::write(evidence.join("summary.txt"), &summary).unwrap();
    eprintln!("LIVE_CONFIG_DIRS {summary}");
    let log = fs::read_to_string(evidence.join("server.log")).unwrap();
    assert!(
        !log.contains("dependency install"),
        "OpenCode ran a dependency install"
    );
    assert_eq!(listing(&config_dir.join("node_modules")), "");
}

#[tokio::test]
async fn readiness_deadline_stops_failed_host() {
    let fixture = Fixture::new(serde_json::json!({"healthy": false}));
    let config = fixture.config.clone();
    let mut host = tokio::task::spawn_blocking(move || prepare_spawn(config, v1()))
        .await
        .unwrap()
        .unwrap();
    let pid = host.record().unwrap().process.pid;
    tokio::time::timeout(STARTUP_BUDGET, discover_bound_port(&mut host))
        .await
        .unwrap()
        .unwrap();
    // Start the short health deadline after spawn and port discovery so scheduling
    // cannot turn this readiness/cleanup assertion into a process-start speed test.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
    assert!(matches!(
        admit(host, deadline).await.err().as_ref().map(error_cause),
        Some(HostError::StartupTimeout)
    ));
    assert!(read_identity(pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
}

/// A launch deadline far beyond any machine load, for tests whose fake host never becomes
/// ready: only the test's own cancellation ends such a start.
const SCRIPTED_LAUNCH_DEADLINE: Duration = Duration::from_secs(600);

#[tokio::test]
async fn cancelling_start_reaps_the_inventoried_process() {
    // The fake host never answers health, and the start runs under a deadline far longer
    // than any spawn can take, so it is still waiting for readiness, whatever the load,
    // when the test sees its inventory record and cancels it.
    let fixture = Fixture::new(serde_json::json!({"delay": 3600}));
    let config = fixture.config.clone();
    let bridge = fixture.bridge(HostLane::V1);
    let task = tokio::spawn(async move {
        super::start_managed_within(config, bridge, SCRIPTED_LAUNCH_DEADLINE).await
    });
    let path = tokio::time::timeout(SCRIPTED_LAUNCH_DEADLINE, async {
        loop {
            if let Ok(entries) = fs::read_dir(&fixture.config.inventory_dir) {
                for entry in entries {
                    let path = entry.unwrap().path();
                    if path.extension().and_then(|s| s.to_str()) == Some("json") {
                        return path;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let record: HostRecord = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    task.abort();
    assert!(matches!(task.await, Err(error) if error.is_cancelled()));
    gone(record.process.pid).await;
    tokio::time::timeout(Duration::from_secs(60), async {
        while path.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn existing_state_directory_is_never_reused() {
    let fixture = Fixture::new(serde_json::json!({}));
    fs::create_dir(&fixture.config.state_dir).unwrap();
    let sentinel = fixture.config.state_dir.join("operator-config");
    fs::write(&sentinel, b"keep").unwrap();
    assert!(matches!(
        start(fixture.config.clone()).await,
        Err(HostError::Io(_))
    ));
    assert_eq!(fs::read(sentinel).unwrap(), b"keep");
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn startup_sweep_reports_previous_dead_owner_without_signalling() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut previous = start(fixture.config.clone()).await.unwrap();
    let mut record = previous.record().unwrap().clone();
    record.owner.start += "-previous-owner";
    fs::write(
        previous.record_path().unwrap(),
        serde_json::to_vec(&record).unwrap(),
    )
    .unwrap();
    let mut config = fixture.config.clone();
    config.state_dir = fixture.scratch.path().join("next-launch");
    let mut next = start(config).await.unwrap();
    assert_eq!(
        read_identity(record.process.pid).unwrap().as_ref(),
        Some(&record.process),
        "startup recovery signalled a host it did not launch"
    );
    assert_ne!(record.process, next.record().unwrap().process);
    assert_eq!(fixture.records().len(), 2);
    assert!(identity::recovery_snapshot()
        .iter()
        .any(|orphan| orphan.recorded == record.process && orphan.alive));
    previous.shutdown().await.unwrap();
    next.shutdown().await.unwrap();
}

struct EmergencySignal(ProcessIdentity);
impl Drop for EmergencySignal {
    fn drop(&mut self) {
        // The fault-injection mutation can leave Child::wait blocked. Release it before
        // the test runtime waits for blocking tasks, including when an assertion panics.
        let _ = signal_checked(&self.0, identity::KILL);
    }
}

#[tokio::test]
async fn initial_identity_read_failure_kills_and_reaps_child() {
    let fixture = Fixture::new(serde_json::json!({}));
    let config = fixture.config.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::task::spawn_blocking(move || {
        let reader: InitialIdentityReader = Box::new(move |pid| {
            let actual = read_identity(pid)?.expect("fault injection must reach an existing child");
            tx.send(actual).unwrap();
            Err(io::Error::other("injected initial identity read failure").into())
        });
        prepare_spawn_inner(config, v1(), None, Some(reader))
    });
    let identity = rx.await.unwrap();
    let emergency = EmergencySignal(identity.clone());
    let completed = tokio::time::timeout(Duration::from_secs(10), task).await;
    assert!(
        completed.is_ok(),
        "initial identity failure must kill and reap the owned child"
    );
    let result = completed.unwrap().unwrap();
    assert!(
        matches!(result.as_ref().err().map(error_cause), Some(HostError::Io(error))
        if error.to_string() == "injected initial identity read failure")
    );
    assert!(
        read_identity(identity.pid).unwrap().is_none(),
        "initial identity failure left a live child"
    );
    assert!(fixture.records().is_empty());
    drop(emergency);
}

#[tokio::test]
async fn readiness_failure_reports_private_startup_diagnostics() {
    let fixture = Fixture::new(serde_json::json!({"password": "reject-launch-password"}));
    let result = start(fixture.config.clone()).await;
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("fake server must reject the launch password"),
    };
    let HostError::ReadinessFailed {
        ref log_path,
        ref cause,
    } = error
    else {
        panic!("readiness failure must carry its startup log path");
    };
    assert!(matches!(cause.as_ref(), HostError::AuthenticationRejected));
    // The host canonicalizes its state directory; on macOS the temp root /var is a symlink
    // to /private/var, so compare against the same canonical path.
    assert_eq!(
        log_path,
        &fs::canonicalize(&fixture.config.state_dir)
            .unwrap()
            .join(STARTUP_LOG_FILE)
    );
    assert!(error.to_string().contains(log_path.to_str().unwrap()));
    let log = fs::read_to_string(log_path).unwrap();
    assert!(log.contains("server listening"));
    assert!(log.contains("fake startup stderr"));
    assert_eq!(
        fs::metadata(log_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn startup_log_is_capped_and_redacts_credentials() {
    let fixture = Fixture::new(
        serde_json::json!({"print_password": true, "spam_bytes": 2 * logging::LOG_LIMIT}),
    );
    let mut host = start(fixture.config.clone()).await.unwrap();
    let path = host.log_path().unwrap();
    let password = host.endpoint().password.clone();
    let encoded = base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"));
    host.shutdown().await.unwrap();
    let bytes = fs::read(&path).unwrap();
    assert_eq!(
        bytes.len(),
        logging::LOG_LIMIT,
        "startup log must be capped at one MiB"
    );
    let log = String::from_utf8(bytes).unwrap();
    assert!(log.contains("server listening") && log.contains("fake startup stderr"));
    assert!(
        !log.contains(&password),
        "startup log leaked the launch password"
    );
    assert!(
        !log.contains(&encoded),
        "startup log leaked encoded credentials"
    );
    assert!(log.contains("password=[redacted]") && log.contains("authorization=[redacted]"));
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

impl Fixture {
    /// A bridge launch in the shape each lane takes: a plugin file on V1, a directory on V2.
    fn bridge(&self, lane: HostLane) -> BridgeLaunch {
        let plugin = match lane {
            HostLane::V1 => {
                let file = self.scratch.path().join("plugin.mjs");
                fs::write(&file, "export default async () => ({});").unwrap();
                file
            }
            HostLane::V2 => {
                let directory = self.scratch.path().join("bridge");
                fs::create_dir_all(&directory).unwrap();
                fs::write(directory.join("server.mjs"), "export default {};").unwrap();
                directory
            }
        };
        BridgeLaunch {
            resume_session: None,
            plugin,
            url: "http://127.0.0.1:12345".into(),
            token: random_token(),
            providers: serde_json::json!({}),
            native_tools: false,
            disabled_builtins: Vec::new(),
            own_compaction: false,
            system: None,
        }
    }

    fn state_file(&self, name: &str) -> PathBuf {
        fs::canonicalize(&self.config.state_dir).unwrap().join(name)
    }
}

#[test]
fn version_output_selects_lane_only_in_its_measured_form() {
    let parse = |text: &str| parse_version_output(text).map_err(|e| e.to_string());
    assert_eq!(
        parse("1.18.35\n").unwrap(),
        ("1.18.35".to_string(), HostLane::V1)
    );
    assert_eq!(
        parse("opencode v2.0.26\n").unwrap(),
        ("2.0.26".to_string(), HostLane::V2)
    );
    for refused in [
        "2.0.26",
        "opencode v1.18.35",
        "opencode v2.0.27",
        "1.18.36",
        "",
        "opencode v",
    ] {
        assert!(
            parse(refused).is_err(),
            "unaccepted version must be refused, not admitted: {refused:?}"
        );
    }
    assert_eq!(accepted_lane("2.0.26"), Some(HostLane::V2));
    assert_eq!(accepted_lane("2.0.27"), None);
}

#[tokio::test]
async fn server_version_must_match_probed_executable() {
    let fixture = Fixture::new(serde_json::json!({"server_version": "1.18.36"}));
    let result = start(fixture.config.clone()).await;
    assert!(
        matches!(result.as_ref().err().map(error_cause), Some(HostError::VersionRefused(version)) if version == "1.18.36"),
        "a server reporting another version than its executable must be refused"
    );
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn v2_launch_uses_api_info_and_pins_environment_and_config() {
    let fixture = Fixture::new(serde_json::json!({"lane": "v2", "print_password": true}));
    let mut bridge = fixture.bridge(HostLane::V2);
    bridge.disabled_builtins = vec!["opencode.tool.shell".into(), "opencode.tool.patch".into()];
    let mut host = start_managed(fixture.config.clone(), bridge.clone())
        .await
        .unwrap();
    assert_eq!((host.lane(), host.version()), (HostLane::V2, "2.0.26"));
    assert_eq!(host.endpoint().health_version().await.unwrap(), "2.0.26");
    let wrong = ServerEndpoint {
        password: "wrong".into(),
        ..host.endpoint().clone()
    };
    assert!(matches!(
        wrong.health_version().await,
        Err(HostError::AuthenticationRejected)
    ));
    let state_dir = host.record().unwrap().state_dir.clone();
    let env: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("captured.json")).unwrap()).unwrap();
    assert_eq!(env["OPENCODE_PASSWORD"], host.endpoint().password);
    assert!(env.get("OPENCODE_SERVER_PASSWORD").is_none());
    assert_eq!(env["TMPDIR"], state_dir.join("tmp").to_str().unwrap());
    assert_eq!(
        fs::metadata(state_dir.join("tmp"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_eq!(env["OPENCODE_DISABLE_MODELS_FETCH"], "true");
    assert_eq!(env["OPENCODE_DISABLE_PROJECT_CONFIG"], "true");
    assert_eq!(env["SHELL"], "/bin/sh");
    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("opencode.json")).unwrap()).unwrap();
    assert_eq!(
        settings["plugin"],
        serde_json::json!([file_uri(&fs::canonicalize(&bridge.plugin).unwrap()).unwrap()])
    );

    assert_eq!(
        settings["plugins"],
        serde_json::json!(["-opencode.tool.shell", "-opencode.tool.patch"])
    );
    let record = host.record().unwrap().clone();
    assert_eq!((record.schema, record.lane), (2, Some(HostLane::V2)));
    let log = host.log_path().unwrap();
    let password = host.endpoint().password.clone();
    host.shutdown().await.unwrap();
    let log = fs::read_to_string(log).unwrap();
    assert!(log.contains("server password [redacted]") && !log.contains(&password));
    assert!(read_identity(record.process.pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn v1_launch_writes_no_v2_switches_but_turns_off_its_own_compaction() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut bridge = fixture.bridge(HostLane::V1);
    bridge.own_compaction = true;
    let mut host = start_managed(fixture.config.clone(), bridge.clone())
        .await
        .unwrap();
    let state_dir = host.record().unwrap().state_dir.clone();
    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("opencode.json")).unwrap()).unwrap();
    // A runner-managed V1 host's history belongs to the runner: OpenCode 1 neither
    // summarizes nor prunes it. The V2-only built-in removals stay absent.
    assert_eq!(
        settings["compaction"],
        serde_json::json!({"auto": false, "prune": false})
    );
    assert!(settings.get("plugins").is_none());
    let env: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("captured.json")).unwrap()).unwrap();
    assert_eq!(env["OPENCODE_SERVER_PASSWORD"], host.endpoint().password);
    assert!(env.get("OPENCODE_PASSWORD").is_none());
    assert!(env.get("OPENCODE_TUI_CONFIG").is_none());
    assert!(!state_dir.join("tui.json").exists());
    host.shutdown().await.unwrap();

    let fixture = Fixture::new(serde_json::json!({}));
    let mut bridge = fixture.bridge(HostLane::V1);
    bridge.disabled_builtins = vec!["opencode.tool.shell".into()];
    assert!(matches!(
        start_managed(fixture.config.clone(), bridge).await.err(),
        Some(HostError::InvalidLaunch(_))
    ));
    assert!(!fixture.config.state_dir.exists(), "nothing may be spawned");
}

#[test]
fn launch_settings_preserve_tool_output_limits_for_both_lanes() {
    let fixture = Fixture::new(serde_json::json!({}));
    for lane in [HostLane::V1, HostLane::V2] {
        let mut bridge = fixture.bridge(lane);
        let limits = serde_json::json!({"max_bytes":3_000_000,"max_lines":300_000});
        bridge.providers["tool_output"] = limits.clone();
        let settings = launch_settings(lane, Some(&bridge)).unwrap();
        assert_eq!(settings["tool_output"], limits, "lane {lane:?}");
    }
}

#[tokio::test]
async fn v2_bridge_launch_rules_are_checked_before_spawn() {
    let fixture = Fixture::new(serde_json::json!({"lane": "v2"}));
    let file_plugin = Fixture::bridge(&fixture, HostLane::V1);
    let mut bad_id = fixture.bridge(HostLane::V2);
    bad_id.disabled_builtins = vec!["opencode.agent".into()];
    for bridge in [file_plugin, bad_id] {
        assert!(matches!(
            start_managed(fixture.config.clone(), bridge).await.err(),
            Some(HostError::InvalidLaunch(_))
        ));
        assert!(!fixture.config.state_dir.exists(), "nothing may be spawned");
    }
}

#[tokio::test]
async fn v2_bridge_that_appears_late_is_awaited_before_ready() {
    // Mirrors the measured 2.0.26 order: /api/info answers first, built-ins are listed next,
    // and the configured plugin turns up about a second later.
    let fixture =
        Fixture::new(serde_json::json!({"lane": "v2", "plugins_after": 0.2, "bridge_after": 1.2}));
    let mut host = start_managed(fixture.config.clone(), fixture.bridge(HostLane::V2))
        .await
        .unwrap();
    assert!(
        fixture.state_file("plugin_active_served").exists(),
        "host reported ready before the bridge plugin was active"
    );
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn v2_bridge_that_never_appears_refuses_startup() {
    let fixture = Fixture::new(serde_json::json!({"lane": "v2", "plugin_state": "absent"}));
    // One budget covers the version probe, launch, readiness and the plugin wait. Four
    // seconds left too little on a loaded host: the fake server's own start used it up and
    // startup failed before the plugin wait it is meant to exercise. Ten leaves the plugin
    // wait as the phase that runs out. The late-plugin test proves the wait polls.
    let result = start_managed_within(
        fixture.config.clone(),
        fixture.bridge(HostLane::V2),
        Duration::from_secs(10),
    )
    .await;
    assert!(
        matches!(
            result.as_ref().err().map(error_cause),
            Some(HostError::BridgeInactive(_))
        ),
        "a bridge missing at the deadline must refuse startup, got {:?}",
        result.as_ref().err()
    );
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn v2_failed_or_foreign_bridge_refuses_startup() {
    for options in [
        serde_json::json!({"lane": "v2", "plugin_state": "failed"}),
        serde_json::json!({"lane": "v2", "plugin_state": "loading"}),
        serde_json::json!({"lane": "v2", "plugin_id": "someone-else"}),
    ] {
        let fixture = Fixture::new(options.clone());
        let started = Instant::now();
        let result = start_managed(fixture.config.clone(), fixture.bridge(HostLane::V2)).await;
        assert!(
            matches!(
                result.as_ref().err().map(error_cause),
                Some(HostError::BridgeInactive(_))
            ),
            "{options} must refuse startup"
        );
        assert!(started.elapsed() < Duration::from_secs(10), "{options}");
        assert!(fixture.records().is_empty());
    }
}

#[tokio::test]
async fn bridge_token_reaches_bridge_only_through_inherited_fd() {
    for (lane, options) in [
        (HostLane::V1, serde_json::json!({"tool_probe": true})),
        (
            HostLane::V2,
            serde_json::json!({"lane": "v2", "tool_probe": true}),
        ),
    ] {
        let fixture = Fixture::new(options);
        let bridge = fixture.bridge(lane);
        let mut host = start_managed(fixture.config.clone(), bridge.clone())
            .await
            .unwrap();
        let state_dir = host.record().unwrap().state_dir.clone();
        let tool = fs::read_to_string(state_dir.join("tool_probe.txt")).unwrap();
        assert!(
            tool.contains("THALAMUS_BRIDGE_TOKEN_FD=") && tool.contains("FD_READ:"),
            "tool probe did not run: {tool}"
        );
        assert!(
            !tool.contains(&bridge.token),
            "{lane:?}: a tool shell can read the bridge token"
        );
        let env = fs::read_to_string(state_dir.join("captured.json")).unwrap();
        assert!(
            !env.contains(&bridge.token),
            "{lane:?}: the server environment carries the bridge token"
        );
        let read: serde_json::Value =
            serde_json::from_slice(&fs::read(state_dir.join("token_read.json")).unwrap()).unwrap();
        assert_eq!(
            read["token"], bridge.token,
            "{lane:?}: plugin side lost the token"
        );
        let record = fs::read_to_string(host.record_path().unwrap()).unwrap();
        assert!(!record.contains(&bridge.token));
        host.shutdown().await.unwrap();
    }
}

/// A tool OpenCode 2 starts in a new group of its own escapes the server's group. The host
/// found it by scanning the process table and did not create it, so the KILL escalation reports
/// it and leaves it running; the fixture tool ends by itself.
#[tokio::test]
async fn kill_escalation_reports_detached_tool_groups_without_signalling_them() {
    let fixture = Fixture::new(serde_json::json!({"ignore_term": true, "tool_group": true}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let group = host.process.as_ref().unwrap().child.group();
    let pid_file = fixture.state_file("tool.pid");
    let tool: u32 = fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let identity = read_identity(tool).unwrap().unwrap();
    assert_eq!(identity.group, tool, "fixture tool must lead its own group");
    host.shutdown().await.unwrap();
    assert_eq!(
        read_identity(tool).unwrap(),
        Some(identity),
        "the server's stop signalled a detached tool group it did not create"
    );
    assert_group_signals_precede_reap(&group);
}

#[tokio::test]
async fn sweep_reads_schema_one_and_two_records_only() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let path = host.record_path().unwrap().to_path_buf();
    let mut record = host.record().unwrap().clone();
    record.owner.start += "-dead-owner";
    for (schema, lane) in [(2, None), (1, Some(HostLane::V1)), (3, Some(HostLane::V2))] {
        let malformed = HostRecord {
            schema,
            lane,
            ..record.clone()
        };
        fs::write(&path, serde_json::to_vec(&malformed).unwrap()).unwrap();
        let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
        assert_eq!(
            (report.orphans.len(), report.refused.len()),
            (0, 1),
            "schema {schema} with lane {lane:?} must be refused"
        );
    }
    // Before lanes existed, records had schema 1, no lane field, and the
    // preselected port in argv rather than the newer V1 bind-then-advertise zero.
    let mut legacy = serde_json::to_value(&record).unwrap();
    legacy["schema"] = 1.into();
    legacy["arguments"][4] = record.port.to_string().into();
    legacy.as_object_mut().unwrap().remove("lane");
    fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!((report.orphans.len(), report.refused.len()), (1, 0));
    assert!(read_identity(record.process.pid).unwrap().is_some());
    host.shutdown().await.unwrap();
}

// Live tests against real OpenCode executables, run by hand on a machine that has them:
// THALAMUS_OPENCODE_BIN names a 1.18.35 and THALAMUS_OPENCODE2_BIN a private 2.0.26
// (`sh probes/opencode2/install.sh <dir> 2.0.26`). Each uses the loopback rig in
// live_rig.py for both the model and the module bridge, so no model quota is spent. The
// developer's own OpenCode usually listens on port 9999 on such a machine; each test compares
// that listener before and after, to show it never touched or replaced it.

fn live_binary(variable: &str) -> PathBuf {
    PathBuf::from(
        std::env::var_os(variable)
            .unwrap_or_else(|| panic!("set {variable} to a private OpenCode executable")),
    )
}

fn operator_listener() -> Vec<u8> {
    Command::new("lsof")
        .args(["-nP", "-iTCP:9999", "-sTCP:LISTEN"])
        .output()
        .unwrap()
        .stdout
}

struct Rig {
    child: Child,
    model: u16,
    bridge: u16,
}

impl Rig {
    fn start(tool: &str, token: &str) -> Self {
        use std::io::{BufRead, BufReader};
        let mut child = Command::new("python3")
            .arg(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/host/live_rig.py"))
            .arg(tool)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        writeln!(child.stdin.as_mut().unwrap(), "{token}").unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ports: serde_json::Value = serde_json::from_str(&line).unwrap();
        Self {
            child,
            model: ports["model"].as_u64().unwrap() as u16,
            bridge: ports["bridge"].as_u64().unwrap() as u16,
        }
    }

    fn providers(&self) -> serde_json::Value {
        serde_json::json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback probe","options":{"baseURL":format!("http://127.0.0.1:{}/v1", self.model),"apiKey":"fake"},"models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}}}})
    }

    fn launch(&self, plugin: PathBuf, token: &str) -> BridgeLaunch {
        BridgeLaunch {
            resume_session: None,
            plugin,
            url: format!("http://127.0.0.1:{}", self.bridge),
            token: token.into(),
            providers: self.providers(),
            native_tools: false,
            disabled_builtins: Vec::new(),
            own_compaction: false,
            system: None,
        }
    }

    async fn model_requests(&self) -> Vec<serde_json::Value> {
        let (_, body) = http(self.model, None, "GET", "/", None).await;
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        report["requests"].as_array().unwrap().clone()
    }

    async fn bridge_calls(&self) -> Vec<serde_json::Value> {
        let (_, body) = http(self.bridge, None, "GET", "/", None).await;
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        report["calls"].as_array().unwrap().clone()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn http(
    port: u16,
    password: Option<&str>,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (u16, Vec<u8>) {
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    let _connection = ConnectionTask(tokio::spawn(async move {
        let _ = connection.await;
    }));
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("Host", format!("127.0.0.1:{port}"))
        .header("Content-Type", "application/json");
    if let Some(password) = password {
        let auth = base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"));
        request = request.header("Authorization", format!("Basic {auth}"));
    }
    let request = request
        .body(http_body_util::Full::new(Bytes::from(
            body.map(|b| b.to_string()).unwrap_or_default(),
        )))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(90), async {
        let response = sender.send_request(request).await.unwrap();
        let status = response.status().as_u16();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, bytes.to_vec())
    })
    .await
    .expect("live HTTP request deadline")
}

/// A private 2.x bridge stand-in until the shipped `server.mjs` exists: the `{id, setup}`
/// shape with the bridge's plugin id, reading its launch settings through the shipped
/// transport.mjs and admitting each session before its first model step.
fn v2_test_bridge(root: &Path) -> PathBuf {
    let transport = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../opencode-plugin/thalamus/transport.mjs");
    let transport = file_uri(&fs::canonicalize(transport).unwrap()).unwrap();
    let directory = root.join("bridge");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join("server.mjs"),
        format!(
            r#"import {{ randomUUID }} from "node:crypto";
import {{ PLUGIN_VERSION, PROTOCOL_VERSION, exchange, settingsFromEnv }} from "{transport}";
export default {{
  id: "{V2_BRIDGE_PLUGIN_ID}",
  async setup(ctx) {{
    const settings = settingsFromEnv(process.env);
    const admitted = new Set();
    await ctx.session.hook("context", async (event) => {{
      if (admitted.has(event.sessionID)) return;
      const reply = await exchange(settings, "/bridge/v2/admit", {{
        protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: event.sessionID,
        plugin_version: PLUGIN_VERSION, opencode_version: settings.version, capabilities: {{}},
      }}, performance.now() + 5000);
      if (reply.decision !== "allow") throw new Error("THALAMUS_ADMISSION_REFUSED");
      admitted.add(event.sessionID);
    }});
  }},
}};
"#
        ),
    )
    .unwrap();
    directory
}

/// Starts one turn carrying `text` in a new session.
async fn send_turn(host: &HostHandle, text: &str) {
    let port: u16 = host.record().unwrap().port;
    let password = host.endpoint().password.clone();
    match host.lane() {
        HostLane::V1 => {
            let (status, body) = http(
                port,
                Some(&password),
                "POST",
                "/session",
                Some(serde_json::json!({})),
            )
            .await;
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
            let session: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let id = session["id"].as_str().unwrap().to_owned();
            // prompt_async returns at once, like the 2.x prompt route, so both lanes are
            // observed the same way: through the model requests the rig records.
            let (status, body) = http(
                port,
                Some(&password),
                "POST",
                &format!("/session/{id}/prompt_async"),
                Some(serde_json::json!({"parts":[{"type":"text","text":text}]})),
            )
            .await;
            assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
        }
        HostLane::V2 => {
            let (status, body) = http(
                port,
                Some(&password),
                "POST",
                "/api/session",
                Some(serde_json::json!({"title":"live"})),
            )
            .await;
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
            let session: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let id = session["data"]["id"].as_str().unwrap().to_owned();
            let (status, body) = http(
                port,
                Some(&password),
                "POST",
                &format!("/api/session/{id}/prompt"),
                Some(serde_json::json!({"text":text})),
            )
            .await;
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        }
    }
}

/// The text of the first tool result the model was sent.
async fn tool_result(rig: &Rig) -> String {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            for request in rig.model_requests().await {
                for message in request["messages"].as_array().into_iter().flatten() {
                    if message["role"] == "tool" {
                        return message["content"].to_string();
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("no tool result reached the model")
}

/// The launch environment of `pid` as the kernel reports it to other processes
/// (KERN_PROCARGS2 through `ps -E` on macOS, /proc/<pid>/environ on Linux).
fn launch_environment(pid: u32) -> String {
    if cfg!(target_os = "macos") {
        let output = Command::new("ps")
            .args(["-wwwE", "-o", "command=", "-p", &pid.to_string()])
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout).into_owned()
    } else {
        String::from_utf8_lossy(&fs::read(format!("/proc/{pid}/environ")).unwrap())
            .replace('\0', " ")
    }
}

async fn token_stays_out_of_tool_shell(executable: PathBuf, lane: HostLane) {
    let before = operator_listener();
    let fixture = Fixture::new(serde_json::json!({}));
    let mut config = fixture.config.clone();
    config.executable = executable;
    let token = random_token();
    let (tool, plugin) = match lane {
        HostLane::V1 => (
            "bash",
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../opencode-plugin/thalamus/index.mjs"),
        ),
        HostLane::V2 => ("shell", v2_test_bridge(fixture.scratch.path())),
    };
    let rig = Rig::start(tool, &token);
    let mut host = start_managed(config, rig.launch(plugin, &token))
        .await
        .unwrap();
    assert_eq!(host.lane(), lane);
    send_turn(&host, "TOKEN_PROBE").await;
    let output = tool_result(&rig).await;
    let fd_read = output
        .split("FD_READ:")
        .nth(1)
        .and_then(|rest| rest.split(":FD_END").next())
        .unwrap_or("<missing>")
        .to_owned();
    let fd_stat = output
        .split("FD_STAT:")
        .nth(1)
        .and_then(|rest| rest.split(":STAT_END").next())
        .unwrap_or("<missing>")
        .to_owned();
    eprintln!("{lane:?} TOOL_FD_READ {fd_read:?} TOOL_FD_STAT {fd_stat:?}");
    // (a) The probe ran in the server's environment with the descriptor number available,
    // so its silence about the token is evidence rather than a probe that never ran.
    assert!(
        output.contains("THALAMUS_BRIDGE_TOKEN_FD=") && output.contains(":FD_END"),
        "tool probe did not run as scripted: {output}"
    );
    assert!(
        !output.contains(&token),
        "{lane:?}: the model's shell tool can see the bridge token"
    );
    assert!(!output.contains("THALAMUS_BRIDGE_TOKEN="));
    // (b) The server's own launch environment, as any same-user process can read it.
    let environment = launch_environment(host.record().unwrap().process.pid);
    eprintln!(
        "{lane:?} LAUNCH_ENV has_fd_var={} has_token={}",
        environment.contains("THALAMUS_BRIDGE_TOKEN_FD="),
        environment.contains(&token)
    );
    assert!(
        environment.contains("THALAMUS_BRIDGE_TOKEN_FD="),
        "launch environment was not readable: {environment}"
    );
    assert!(
        !environment.contains(&token),
        "{lane:?}: the server's launch environment carries the bridge token"
    );
    // (c) Admission still reached the module with the right bearer token.
    let calls = rig.bridge_calls().await;
    eprintln!("{lane:?} BRIDGE_CALLS {calls:?}");
    assert!(calls
        .iter()
        .any(|call| call["path"] == "/bridge/v2/admit" && call["authorized"] == true));
    assert!(calls.iter().all(|call| call["authorized"] == true));
    host.shutdown().await.unwrap();
    assert!(fixture.records().is_empty());
    assert_eq!(operator_listener(), before, "operator port 9999 changed");
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE_BIN (1.18.35); local live proof with the loopback rig"]
async fn real_opencode_bridge_token_stays_out_of_tool_shell() {
    token_stays_out_of_tool_shell(live_binary("THALAMUS_OPENCODE_BIN"), HostLane::V1).await;
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE2_BIN (private 2.0.26); local live proof with the loopback rig"]
async fn real_opencode2_bridge_token_stays_out_of_tool_shell() {
    token_stays_out_of_tool_shell(live_binary("THALAMUS_OPENCODE2_BIN"), HostLane::V2).await;
}

/// The shipped plugin directory, which carries both entries: OpenCode 2 resolves `server.mjs`
/// (a `{id, setup}` object) before the OpenCode 1 entry `index.mjs`.
fn shipped_bridge() -> PathBuf {
    fs::canonicalize(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../opencode-plugin/thalamus"),
    )
    .unwrap()
}

/// A private copy of the shipped plugin directory with only its OpenCode 1 modules: every
/// top-level `.mjs` except the OpenCode 2 entry `server.mjs` and the `-v2` modules it loads.
/// The checks make sure that a refusal of this copy can only be about the missing 2.x entry:
/// no copied module contains `setup(` or `setup:` (the OpenCode 2 entry shape), and every
/// `from "./…"` import in the copied modules names a file inside the copy.
fn v1_only_bridge(root: &Path) -> PathBuf {
    let shipped = shipped_bridge();
    assert!(
        shipped.join("server.mjs").is_file() && shipped.join("index.mjs").is_file(),
        "the shipped directory no longer has the two entries this copy separates"
    );
    let directory = root.join("bridge-v1-only");
    fs::create_dir_all(&directory).unwrap();
    for entry in fs::read_dir(&shipped).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if path.is_file()
            && name.ends_with(".mjs")
            && name != "server.mjs"
            && !name.ends_with("-v2.mjs")
        {
            fs::copy(&path, directory.join(&name)).unwrap();
        }
    }
    for entry in fs::read_dir(&directory).unwrap() {
        let path = entry.unwrap().path();
        let text = fs::read_to_string(&path).unwrap();
        assert!(
            !text.contains("setup(") && !text.contains("setup:"),
            "{} declares an OpenCode 2 setup entry",
            path.display()
        );
        for import in text.split("from \"./").skip(1) {
            let target = import.split('"').next().unwrap();
            assert!(
                directory.join(target).is_file(),
                "{} imports ./{target}, which the 1.x copy lacks",
                path.display()
            );
        }
    }
    assert!(directory.join("index.mjs").is_file());
    directory
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE2_BIN (private 2.0.26); local live proof with the loopback rig"]
async fn real_opencode2_private_host() {
    let before = operator_listener();
    let fixture = Fixture::new(serde_json::json!({}));
    let mut config = fixture.config.clone();
    config.executable = live_binary("THALAMUS_OPENCODE2_BIN");
    let token = random_token();
    let rig = Rig::start("shell", &token);
    let shipped = shipped_bridge();
    let mut host = start_managed(config, rig.launch(shipped.clone(), &token))
        .await
        .unwrap();
    assert_eq!((host.lane(), host.version()), (HostLane::V2, "2.0.26"));
    assert_eq!(host.endpoint().health_version().await.unwrap(), "2.0.26");
    let record = host.record().unwrap().clone();
    assert_eq!((record.schema, record.lane), (2, Some(HostLane::V2)));
    assert_ne!(record.port, 9999);

    // OpenCode's own plugin listing, read independently of the host's readiness check: the
    // one plugin loaded from the shipped directory is the bridge, active, from `server.mjs`.
    let password = host.endpoint().password.clone();
    let (status, body) = http(record.port, Some(&password), "GET", "/api/plugin", None).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let listing: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let ours: Vec<&serde_json::Value> = listing["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|plugin| {
            plugin["source"]["path"]
                .as_str()
                .and_then(|path| fs::canonicalize(path).ok())
                .is_some_and(|path| path.starts_with(&shipped))
        })
        .collect();
    eprintln!("SHIPPED_BRIDGE {ours:?}");
    assert_eq!(
        ours.len(),
        1,
        "one plugin from the shipped directory: {listing}"
    );
    assert_eq!(ours[0]["id"], V2_BRIDGE_PLUGIN_ID);
    assert_eq!(ours[0]["state"]["status"], "active");
    assert_eq!(
        Path::new(ours[0]["source"]["path"].as_str().unwrap()).file_name(),
        Some("server.mjs".as_ref()),
        "OpenCode 2 must load the 2.x entry, not the 1.x index.mjs"
    );

    let wrong = ServerEndpoint {
        password: "wrong".into(),
        ..host.endpoint().clone()
    };
    assert!(matches!(
        wrong.health_version().await,
        Err(HostError::AuthenticationRejected)
    ));
    // The 1.x readiness route is the unauthenticated web app on 2.x, never a health answer.
    let (status, body) = http(record.port, None, "GET", "/global/health", None).await;
    assert_eq!(status, 200);
    assert!(serde_json::from_slice::<serde_json::Value>(&body).is_err());
    // A ready server is not session admission: the shipped bridge must authenticate
    // the session's creation with the module before the session can be used.
    let (status, body) = http(
        record.port,
        Some(&password),
        "POST",
        "/api/session",
        Some(serde_json::json!({"title":"host qualification"})),
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let session: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let session_id = session["data"]["id"].as_str().unwrap();
    assert!(!session_id.is_empty());
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if rig
                .bridge_calls()
                .await
                .iter()
                .any(|call| call["path"] == "/bridge/v2/admit" && call["authorized"] == true)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the bridge never admitted the created session");
    host.shutdown().await.unwrap();
    assert!(read_identity(record.process.pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
    assert_eq!(operator_listener(), before, "operator port 9999 changed");
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE2_BIN (private 2.0.26); local live proof with the loopback rig"]
async fn real_opencode2_refuses_v1_only_bridge() {
    let before = operator_listener();
    let fixture = Fixture::new(serde_json::json!({}));
    let mut config = fixture.config.clone();
    config.executable = live_binary("THALAMUS_OPENCODE2_BIN");
    let token = random_token();
    let rig = Rig::start("shell", &token);
    let legacy = v1_only_bridge(fixture.scratch.path());
    let result = start_managed(config, rig.launch(legacy, &token)).await;
    let error = result
        .err()
        .expect("a directory without the 2.x entry must refuse startup");
    eprintln!("REFUSED_BRIDGE {error}");
    assert!(
        matches!(error_cause(&error), HostError::BridgeInactive(_)),
        "refused for another reason: {error}"
    );
    // `failed` is OpenCode rejecting the 1.x entry's shape; a timeout or a missing plugin
    // would be a different refusal.
    assert!(
        error.to_string().contains("state is \"failed\""),
        "OpenCode 2 must load and reject the 1.x entry: {error}"
    );
    assert!(fixture.records().is_empty());
    // Startup refused before any session existed: the model never saw a request and the
    // module bridge never admitted a session.
    assert!(
        rig.model_requests().await.is_empty(),
        "a turn ran on a refused host"
    );
    let calls = rig.bridge_calls().await;
    assert!(
        !calls.iter().any(|call| call["path"] == "/bridge/v2/admit"),
        "a session was admitted on a refused host: {calls:?}"
    );
    assert_eq!(operator_listener(), before, "operator port 9999 changed");
}

/// Processes whose command line carries the rig's long-running tool marker.
fn marker_processes() -> Vec<u32> {
    let output = Command::new("ps")
        .args(["-axo", "pid=,command="])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let (pid, command) = line.trim_start().split_once(' ')?;
            // The tool's shell and its sleep; matching whole commands keeps unrelated command
            // lines that merely mention the marker out.
            (command == "sleep 61.25" || command.ends_with(" -c sleep 61.25; printf SLEPT"))
                .then(|| pid.parse().ok())
                .flatten()
        })
        .collect()
}

/// Reports tool processes still running when the live test ends. OpenCode started them, not
/// this test, and a matching command line proves nothing about who did, so they are never
/// signalled.
struct MarkerCleanup;
impl Drop for MarkerCleanup {
    fn drop(&mut self) {
        for pid in marker_processes() {
            eprintln!("tool process {pid} with the rig's command line left running");
        }
    }
}

/// Another of the user's processes can run exactly the rig's tool command. The cleanup must
/// leave it running.
#[test]
fn marker_cleanup_leaves_an_unrelated_same_user_sleep_running() {
    let mut unrelated = ChildGuard(Command::new("sleep").arg("61.25").spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while !marker_processes().contains(&unrelated.0.id()) {
        assert!(
            Instant::now() < deadline,
            "the stand-in never matched the tool marker"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(MarkerCleanup);
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        unrelated.0.try_wait().unwrap().is_none(),
        "the marker cleanup signalled a process it did not create"
    );
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE2_BIN (private 2.0.26); local live proof with the loopback rig"]
async fn real_opencode2_kill_escalation_reports_tool_groups() {
    let before = operator_listener();
    assert!(
        marker_processes().is_empty(),
        "marker processes already running"
    );
    let _cleanup = MarkerCleanup;
    let fixture = Fixture::new(serde_json::json!({}));
    let mut config = fixture.config.clone();
    config.executable = live_binary("THALAMUS_OPENCODE2_BIN");
    let token = random_token();
    let rig = Rig::start("shell", &token);
    let mut host = start_managed(
        config,
        rig.launch(v2_test_bridge(fixture.scratch.path()), &token),
    )
    .await
    .unwrap();
    send_turn(&host, "SLEEP_TOOL").await;
    let server = host.record().unwrap().process.clone();
    let tools = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let found = marker_processes();
            if !found.is_empty() {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the scripted tool never started");
    for pid in &tools {
        let identity = read_identity(*pid).unwrap().unwrap();
        assert_ne!(
            identity.group, server.group,
            "tool must run in its own group"
        );
    }
    // A stopped server cannot act on SIGTERM, which forces the SIGKILL escalation path that
    // measurement showed orphaning 2.x tool groups.
    assert!(identity::signal_process(&server, libc::SIGSTOP).unwrap());
    host.shutdown().await.unwrap();
    assert!(read_identity(server.pid).unwrap().is_none());
    // The tools escaped the server's group and were not created by this module, so the KILL
    // escalation reports them and leaves them running; the scripted sleep ends by itself.
    let left = marker_processes();
    eprintln!("KILL_ESCALATION tools={tools:?} left_after={left:?}");
    assert!(
        tools.iter().all(|tool| left.contains(tool)),
        "the server's stop signalled tool groups it did not create"
    );
    assert_eq!(operator_listener(), before, "operator port 9999 changed");
}

/// Whether OpenCode 1.18.35's `Npm.install(dir, {add: [@opencode-ai/plugin]})` takes its
/// no-op path in a writable `dir`: `node_modules` exists, and every name declared in
/// `package.json` (any dependency kind) or added is a key of the root entry of
/// `package-lock.json` (any dependency kind). Unreadable JSON counts as `{}`, as in OpenCode.
/// Only names are compared, never versions.
fn npm_install_is_noop(dir: &Path) -> Result<(), String> {
    if !dir.join("node_modules").exists() {
        return Err("node_modules is missing, so OpenCode installs from the registry".into());
    }
    let read = |name: &str| -> serde_json::Value {
        fs::read(dir.join(name))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_else(|| serde_json::json!({}))
    };
    let names = |value: &serde_json::Value| -> std::collections::BTreeSet<String> {
        [
            "dependencies",
            "devDependencies",
            "peerDependencies",
            "optionalDependencies",
        ]
        .iter()
        .filter_map(|kind| value.get(kind).and_then(serde_json::Value::as_object))
        .flat_map(|map| map.keys().cloned())
        .collect()
    };
    let mut declared = names(&read("package.json"));
    declared.insert(config_dirs::PLUGIN_PACKAGE.into());
    let lock = read("package-lock.json");
    let locked = names(&lock["packages"][""]);
    match declared.difference(&locked).next() {
        Some(name) => Err(format!(
            "{name} is declared but not locked, so OpenCode reinstalls"
        )),
        None => Ok(()),
    }
}

/// OpenCode 1.18.35's `ConfigPaths.directories`, recomputed from the environment and working
/// directory the launched child actually received. It is kept apart from the launch's own
/// computation, so a configuration directory the launch forgets to seed is still found here.
fn child_config_directories(env: &serde_json::Value, cwd: &Path) -> Vec<PathBuf> {
    let var = |key: &str| {
        env.get(key)
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    };
    let home = var("HOME").expect("the child has a HOME");
    let mut directories = vec![var("XDG_CONFIG_HOME")
        .unwrap_or_else(|| home.join(".config"))
        .join("opencode")];
    let project_config_off = env
        .get("OPENCODE_DISABLE_PROJECT_CONFIG")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|value| matches!(value.to_ascii_lowercase().as_str(), "true" | "1"));
    if !project_config_off {
        directories.extend(
            cwd.ancestors()
                .map(|ancestor| ancestor.join(".opencode"))
                .filter(|candidate| candidate.exists()),
        );
    }
    let opencode_home = var("OPENCODE_TEST_HOME").unwrap_or(home);
    directories.extend(Some(opencode_home.join(".opencode")).filter(|c| c.exists()));
    directories.extend(var("OPENCODE_CONFIG_DIR"));
    directories
}

fn sorted_entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// The exact files a seeded directory holds, with their modes, and its emptied `node_modules`.
fn assert_seeded_shape(dir: &Path) {
    assert_eq!(
        sorted_entries(dir),
        [
            ".gitignore",
            "node_modules",
            "package-lock.json",
            "package.json"
        ],
        "{}",
        dir.display()
    );
    assert!(
        sorted_entries(&dir.join("node_modules")).is_empty(),
        "{}",
        dir.display()
    );
    for (name, mode) in [
        ("", 0o700),
        ("node_modules", 0o700),
        ("package.json", 0o600),
        ("package-lock.json", 0o600),
        (".gitignore", 0o600),
    ] {
        let path = dir.join(name);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            mode,
            "{}",
            path.display()
        );
    }
}

#[test]
fn seeded_config_dir_makes_opencode_npm_install_a_no_op() {
    let root = crate::test_scratch_dir("opencode-config-seed");
    fs::create_dir_all(&root).unwrap();
    let scratch = Scratch(root);
    let dir = scratch.path().join("config/opencode");

    // The oracle refuses an unseeded directory, so a pass below is not vacuous.
    fs::create_dir_all(&dir).unwrap();
    assert!(npm_install_is_noop(&dir)
        .unwrap_err()
        .contains("node_modules"));

    config_dirs::seed_config_dir(&dir, "1.18.35").unwrap();
    npm_install_is_noop(&dir).unwrap();
    assert_seeded_shape(&dir);
    let read = |name: &str| fs::read(dir.join(name)).unwrap();
    let json = |name: &str| serde_json::from_slice::<serde_json::Value>(&read(name)).unwrap();
    assert_eq!(
        json("package.json"),
        serde_json::json!({"dependencies": {"@opencode-ai/plugin": "1.18.35"}})
    );
    assert_eq!(
        json("package-lock.json")["packages"][""]["dependencies"],
        serde_json::json!({"@opencode-ai/plugin": "1.18.35"})
    );
    assert_eq!(
        String::from_utf8(read(".gitignore")).unwrap(),
        "node_modules\npackage.json\npackage-lock.json\nbun.lock\n.gitignore"
    );

    // Seeding the same directory again, even over a temporary file an interrupted launch left
    // behind, leaves the same bytes and nothing else.
    let before: Vec<Vec<u8>> = ["package.json", "package-lock.json", ".gitignore"]
        .map(read)
        .to_vec();
    fs::write(dir.join(".package.json.thalamus-pending"), b"partial").unwrap();
    config_dirs::seed_config_dir(&dir, "1.18.35").unwrap();
    assert_seeded_shape(&dir);
    assert_eq!(
        ["package.json", "package-lock.json", ".gitignore"]
            .map(read)
            .to_vec(),
        before
    );
    npm_install_is_noop(&dir).unwrap();

    // Each condition is necessary: an unlocked declared name, or a lock without the plugin
    // package, sends OpenCode back to the registry.
    fs::write(
        dir.join("package.json"),
        r#"{"dependencies":{"@opencode-ai/plugin":"1.18.35","left-pad":"1.3.0"}}"#,
    )
    .unwrap();
    assert!(npm_install_is_noop(&dir).unwrap_err().contains("left-pad"));
    config_dirs::seed_config_dir(&dir, "1.18.35").unwrap();
    fs::write(dir.join("package-lock.json"), r#"{"packages":{"":{}}}"#).unwrap();
    assert!(npm_install_is_noop(&dir)
        .unwrap_err()
        .contains("@opencode-ai/plugin"));
}

/// The configuration directories inside `state_dir` that the most recently started child
/// will use, each checked to be in OpenCode's installed state.
fn assert_child_config_dirs_seeded(state_dir: &Path) -> Vec<PathBuf> {
    let env: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("captured.json")).unwrap()).unwrap();
    let cwd = PathBuf::from(fs::read_to_string(state_dir.join("captured_cwd.txt")).unwrap());
    // Directories outside the launch directory belong to the operator or a project and are
    // never written, so only the launch's own are required to be seeded.
    let mut owned: Vec<PathBuf> = child_config_directories(&env, &cwd)
        .into_iter()
        .filter(|dir| dir.starts_with(state_dir))
        .collect();
    for dir in &owned {
        npm_install_is_noop(dir).unwrap_or_else(|why| panic!("{}: {why}", dir.display()));
        assert_seeded_shape(dir);
    }
    owned.sort();
    owned
}

#[tokio::test]
async fn every_opencode_config_dir_of_a_v1_launch_is_seeded() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start_managed(fixture.config.clone(), fixture.bridge(HostLane::V1))
        .await
        .unwrap();
    let state_dir = host.record().unwrap().state_dir.clone();
    assert_eq!(
        assert_child_config_dirs_seeded(&state_dir),
        [state_dir.join("config/opencode")]
    );
    host.shutdown().await.unwrap();

    // A tool run can create `.opencode` in the private home or working directory. OpenCode
    // always reads the home one, so a relaunch on the same tree must seed it as well. The
    // working directory's one is project configuration, which a private host never loads,
    // so it is neither a configuration directory of the child nor written by the launch.
    fs::create_dir(state_dir.join("home/.opencode")).unwrap();
    fs::create_dir(state_dir.join("work/.opencode")).unwrap();
    fs::remove_file(state_dir.join("captured.json")).unwrap();
    let mut resumed = TestHost(
        super::resume_managed(fixture.config.clone(), fixture.bridge(HostLane::V1))
            .await
            .unwrap(),
    );
    let mut expected = vec![
        state_dir.join("config/opencode"),
        state_dir.join("home/.opencode"),
    ];
    expected.sort();
    assert_eq!(assert_child_config_dirs_seeded(&state_dir), expected);
    assert!(
        sorted_entries(&state_dir.join("work/.opencode")).is_empty(),
        "the working directory's .opencode is project configuration and must stay untouched"
    );
    resumed.shutdown().await.unwrap();
}

/// Every private host, on either lane, is launched with OpenCode's project configuration and
/// external skill discovery switched off, so a session served in a repository never loads that
/// repository's `.opencode` config, plugins, agents, commands, `opencode.json`, AGENTS.md or
/// CLAUDE.md, nor any `.claude/skills` or `.agents/skills` above it.
#[tokio::test]
async fn private_hosts_of_both_lanes_never_load_project_config_or_external_skills() {
    for (lane, options) in [
        (HostLane::V1, serde_json::json!({})),
        (
            HostLane::V2,
            serde_json::json!({"lane": "v2", "print_password": true}),
        ),
    ] {
        let fixture = Fixture::new(options);
        let mut host = start_managed(fixture.config.clone(), fixture.bridge(lane))
            .await
            .unwrap();
        assert_eq!(host.lane(), lane);
        let state_dir = host.record().unwrap().state_dir.clone();
        let env: serde_json::Value =
            serde_json::from_slice(&fs::read(state_dir.join("captured.json")).unwrap()).unwrap();
        for flag in [
            "OPENCODE_DISABLE_PROJECT_CONFIG",
            "OPENCODE_DISABLE_EXTERNAL_SKILLS",
        ] {
            assert_eq!(env[flag], "true", "{lane:?} launch is missing {flag}");
        }
        host.shutdown().await.unwrap();
    }
}

/// A V1 host is launched with OpenCode's output-token cap at 128,000 instead of OpenCode's
/// default 32,000, and the module's own environment cannot change it: a value inherited from
/// the operator's shell is replaced, not passed on.
#[tokio::test]
async fn v1_launch_sets_output_token_cap_over_any_inherited_value() {
    const CHILD: &str = "THALAMUS_OPENCODE_HOST_OUTPUT_CAP_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Run the scenario in a copy of this test binary whose own environment already
        // carries a different cap, as an operator's shell might.
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "host::tests::v1_launch_sets_output_token_cap_over_any_inherited_value",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("OPENCODE_EXPERIMENTAL_OUTPUT_TOKEN_MAX", "4096")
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
    assert_eq!(
        std::env::var("OPENCODE_EXPERIMENTAL_OUTPUT_TOKEN_MAX").as_deref(),
        Ok("4096"),
        "the scenario needs an inherited cap to replace"
    );
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start_managed(fixture.config.clone(), fixture.bridge(HostLane::V1))
        .await
        .unwrap();
    assert_eq!(host.lane(), HostLane::V1);
    let state_dir = host.record().unwrap().state_dir.clone();
    let env: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("captured.json")).unwrap()).unwrap();
    assert_eq!(env["OPENCODE_EXPERIMENTAL_OUTPUT_TOKEN_MAX"], "128000");
    host.shutdown().await.unwrap();
}

/// The launch's own list of OpenCode configuration directories honours the project-config
/// switch the way OpenCode does: `true` or `1` in any case drops every project `.opencode`,
/// and any other value keeps the upward walk.
#[test]
fn config_directories_drop_project_dirs_when_project_config_is_off() {
    let root = crate::test_scratch_dir("opencode-config-dirs-flag");
    fs::create_dir_all(&root).unwrap();
    let scratch = Scratch(root);
    let home = scratch.path().join("home");
    let project = scratch.path().join("repo/sub");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&project).unwrap();
    let project_config = scratch.path().join("repo/.opencode");
    fs::create_dir(&project_config).unwrap();
    let mut command = Command::new("true");
    command
        .current_dir(&project)
        .env("HOME", &home)
        .env("XDG_CONFIG_HOME", scratch.path().join("config"))
        .env_remove("OPENCODE_TEST_HOME")
        .env_remove("OPENCODE_CONFIG_DIR")
        .env_remove("OPENCODE_DISABLE_PROJECT_CONFIG");
    // With the switch absent the project's `.opencode` is found, so the checks below are not
    // vacuous.
    assert!(config_dirs::config_directories(&command)
        .unwrap()
        .contains(&project_config));
    for value in ["true", "1", "TRUE"] {
        command.env("OPENCODE_DISABLE_PROJECT_CONFIG", value);
        assert_eq!(
            config_dirs::config_directories(&command).unwrap(),
            [scratch.path().join("config/opencode")],
            "{value}"
        );
    }
    // OpenCode reads only `true` and `1` as set.
    command.env("OPENCODE_DISABLE_PROJECT_CONFIG", "yes");
    assert!(config_dirs::config_directories(&command)
        .unwrap()
        .contains(&project_config));
}

/// Runs git in `directory` with only the environment and configuration its result depends
/// on, so the operator's git settings cannot change which repository it finds.
fn git_in(directory: &Path, args: &[&str]) -> std::process::Output {
    Command::new("git")
        .args(args)
        .current_dir(directory)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_COMMON_DIR")
        .env_remove("GIT_CEILING_DIRECTORIES")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("git must be installed to check the session folder's project root")
}

/// Every session of a private host is served from its private session folder, which is the
/// host's working directory and its own project root. OpenCode 1.18.35 takes a directory's
/// project root from git, as the worktree of the nearest repository at or above it, so git
/// must find the folder's own repository from the folder and from below it, even when the
/// whole launch sits inside another repository. A relaunch on the same state directory
/// reopens the same folder with its contents.
#[tokio::test]
async fn session_folder_is_its_own_project_root_and_survives_a_relaunch() {
    let fixture = Fixture::new(serde_json::json!({}));
    // The launch lives inside an unrelated repository, whose root a walk must not reach.
    let outer = git_in(fixture.scratch.path(), &["init", "-q"]);
    assert!(outer.status.success(), "{outer:?}");
    let mut host = start(fixture.config.clone()).await.unwrap();
    let state_dir = host.record().unwrap().state_dir.clone();
    let folder = host.session_directory().unwrap();
    assert_eq!(folder, state_dir.join("work"));
    assert_eq!(
        fs::read_to_string(state_dir.join("captured_cwd.txt")).unwrap(),
        folder.to_str().unwrap(),
        "the host does not run in its session folder"
    );
    assert_eq!(
        fs::read_to_string(folder.join(".git/HEAD")).unwrap(),
        "ref: refs/heads/main\n"
    );
    let below = folder.join("nested/deeper");
    fs::create_dir_all(&below).unwrap();
    for start in [&folder, &below] {
        for query in ["--git-dir", "--git-common-dir"] {
            let found = git_in(start, &["rev-parse", query]);
            assert!(found.status.success(), "rev-parse {query}: {found:?}");
        }
        let top = git_in(start, &["rev-parse", "--show-toplevel"]);
        assert!(top.status.success(), "{top:?}");
        assert_eq!(
            fs::canonicalize(String::from_utf8(top.stdout).unwrap().trim()).unwrap(),
            fs::canonicalize(&folder).unwrap(),
            "git found another project root than the session folder from {}",
            start.display()
        );
    }
    fs::write(folder.join("kept.txt"), b"session file").unwrap();
    host.shutdown().await.unwrap();

    let mut resumed =
        TestHost(prepare_spawn_mode(fixture.config.clone(), v1(), None, true, None).unwrap());
    assert_eq!(resumed.session_directory().unwrap(), folder);
    assert_eq!(fs::read(folder.join("kept.txt")).unwrap(), b"session file");
    let top = git_in(&folder, &["rev-parse", "--show-toplevel"]);
    assert_eq!(
        fs::canonicalize(String::from_utf8(top.stdout).unwrap().trim()).unwrap(),
        fs::canonicalize(&folder).unwrap()
    );
    resumed.shutdown().await.unwrap();
}

/// A login runs OpenCode's `auth login` under the host's private roots and its plugins'
/// variables, loading only the host's plugins. One that succeeded is recorded and not
/// run again; one that fails is answered, not recorded, and runs again next time.
#[test]
fn logins_run_under_the_hosts_private_roots_once_each_and_failures_are_retried() {
    let root = crate::test_scratch_dir("opencode-login");
    fs::create_dir_all(&root).unwrap();
    let scratch = Scratch(root);
    let state_dir = scratch.path().join("launch");
    for name in ["home", "config", "data", "state", "cache", "tmp"] {
        fs::create_dir_all(state_dir.join(name)).unwrap();
    }
    let plugin = scratch.path().join("auth-plugin");
    fs::create_dir_all(&plugin).unwrap();
    let seen = scratch.path().join("seen");
    let executable = scratch.path().join("opencode");
    fs::write(
        &executable,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" \"$XDG_DATA_HOME\" \"$AUTH_ENROLLMENT\" \"$(cat \"$OPENCODE_CONFIG\")\" > {}\n[ \"$5\" = native-claude-vault ] || {{ echo '│  ■  Approve vault access first'; exit 1; }}\n",
            seen.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    let mut config = HostConfig {
        executable: executable.clone(),
        state_dir: state_dir.clone(),
        inventory_dir: scratch.path().join("inventory"),
        head: None,
        plugins: vec![plugin.clone()],
        env: [("AUTH_ENROLLMENT".to_owned(), "/enrolled.json".to_owned())].into(),
        auth: Default::default(),
        logins: vec![Login {
            provider: "anthropic".into(),
            method: "native-claude-vault".into(),
        }],
    };
    assert!(login(&executable, &state_dir, &config).unwrap().is_empty());
    let seen_text = fs::read_to_string(&seen).unwrap();
    let lines: Vec<&str> = seen_text.lines().collect();
    assert_eq!(
        lines[0], "auth login anthropic --method native-claude-vault --standalone",
        "the login runs on a private server that ends with it"
    );
    assert_eq!(lines[1], state_dir.join("data").display().to_string());
    assert_eq!(lines[2], "/enrolled.json");
    let loaded: serde_json::Value = serde_json::from_str(lines[3]).unwrap();
    assert_eq!(
        loaded,
        serde_json::json!({"plugin": [file_uri(&fs::canonicalize(&plugin).unwrap()).unwrap()]}),
        "the login loads the host's plugins and nothing else"
    );
    assert!(!state_dir.join("login-opencode.json").exists());
    // A login that ran is recorded and not run again; one added later runs on its own.
    fs::remove_file(&seen).unwrap();
    assert!(login(&executable, &state_dir, &config).unwrap().is_empty());
    assert!(!seen.exists(), "a login that succeeded is not run again");
    config.logins.push(Login {
        provider: "openai".into(),
        method: "native-claude-vault".into(),
    });
    assert!(login(&executable, &state_dir, &config).unwrap().is_empty());
    assert_eq!(
        fs::read_to_string(&seen).unwrap().lines().next().unwrap(),
        "auth login openai --method native-claude-vault --standalone",
        "only the added login runs"
    );
    config.logins.truncate(1);
    config.logins[0].method = "browser".into();
    for _ in 0..2 {
        let failed = login(&executable, &state_dir, &config).unwrap();
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(
            failed[0].contains("login for anthropic with browser failed"),
            "{failed:?}"
        );
        assert!(
            failed[0].ends_with(": Approve vault access first"),
            "a failure says what the login printed: {failed:?}"
        );
        assert!(!state_dir.join("login-output.txt").exists());
    }
}
