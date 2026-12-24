#![cfg(target_os = "linux")]
use super::*;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use thalamus_harness::test_support::{write_executable, write_fixture_executable};

#[tokio::test]
async fn owner_sigkill_stops_the_opencode_host() {
    use thalamus_harness::test_support::owner_death;
    let fixture = Fixture::new(serde_json::json!({"ignore_term": true}));
    let Some(ready) = owner_death::run(
        "host::tests::owner_sigkill_stops_the_opencode_host",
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
    let owned = host.process.as_ref().unwrap().child.process();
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
    start_direct(config).await.map(TestHost)
}
async fn start_managed(config: HostConfig, bridge: BridgeLaunch) -> Result<TestHost, HostError> {
    start_managed_within(config, bridge, STARTUP_BUDGET)
        .await
        .map(TestHost)
}

async fn prepare(fixture: &Fixture, bridge: BridgeLaunch) -> Result<HeldLaunch, HostError> {
    prepare_held(fixture.config.clone(), bridge, false, |_| Ok(())).await
}

fn probed() -> Probed {
    Probed {
        version: "2.0.26".into(),
    }
}

#[tokio::test]
async fn resume_reuses_native_data_but_never_a_live_hosts_tree() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut first = start(fixture.config.clone()).await.unwrap();
    let marker = fixture.config.state_dir.join("data/native-session");
    fs::write(&marker, b"native history").unwrap();
    let old_endpoint = first.endpoint().clone();
    assert!(prepare_spawn_mode(fixture.config.clone(), probed(), None, true, None).is_err());
    first.shutdown().await.unwrap();
    let mut resumed =
        TestHost(prepare_spawn_mode(fixture.config.clone(), probed(), None, true, None).unwrap());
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
            plugins: Vec::new(),
            vault_accessor: None,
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
    assert_eq!(
        host.endpoint().server_info().await.unwrap().version,
        "2.0.26"
    );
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
    assert_eq!(persisted.lane, Some(HostLane::V2));
    assert_eq!(host.version(), "2.0.26");
    // The server stays in the module's process group: nothing the module launches leaves it.
    assert_eq!(persisted.process.group, persisted.owner.group);
    assert_ne!(persisted.process.group, persisted.process.pid);
    assert_eq!(
        persisted.executable,
        fs::canonicalize(&fixture.config.executable).unwrap()
    );
    assert_eq!(persisted.arguments, serve_arguments(persisted.port));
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
    assert_eq!(env["OPENCODE_PASSWORD"], host.endpoint().password);
    assert_eq!(
        env["OPENCODE_CONFIG"],
        record.state_dir.join("opencode.json").to_str().unwrap()
    );
    assert_eq!(env["OPENCODE_DISABLE_AUTOUPDATE"], "true");
    assert!(env.get("OPENAI_API_KEY").is_none() && env.get("ANTHROPIC_API_KEY").is_none());
    let wrong = ServerEndpoint {
        password: "wrong".into(),
        ..host.endpoint().clone()
    };
    assert!(matches!(
        wrong.server_info().await,
        Err(HostError::AuthenticationRejected)
    ));
    host.shutdown().await.unwrap();
    host.shutdown().await.unwrap();
    assert!(read_identity(record.process.pid).unwrap().is_none());
    assert!(!path.exists());
}

#[tokio::test]
async fn unaccepted_version_is_refused_and_stopped() {
    let fixture = Fixture::new(serde_json::json!({"version": "2.0.27"}));
    let result = prepare(&fixture, fixture.bridge()).await;
    assert!(
        matches!(result.as_ref().err().map(error_cause), Some(HostError::VersionRefused(version)) if version == "opencode v2.0.27"),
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
    let fixture = Fixture::new(serde_json::json!({"version": "2.0.27"}));
    std::fs::create_dir_all(fixture.config.state_dir.with_extension("version")).unwrap();
    let result = prepare(&fixture, fixture.bridge()).await;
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
    let owned = host.process.as_ref().unwrap().child.process();
    let started = Instant::now();
    host.shutdown().await.unwrap();
    assert!(started.elapsed() >= SHUTDOWN_GRACE);
    assert!(read_identity(pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
    assert_signals_precede_reap(&owned);
}

/// Every signal reached the kernel while the server was still unreaped, and the stop
/// ended with the reap: a signal attempted after the reap shows up as `RefusedAfterReap`.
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
async fn drop_cleans_up_owned_server() {
    let fixture = Fixture::new(serde_json::json!({}));
    let host = start_direct(fixture.config.clone()).await.unwrap();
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
async fn readiness_deadline_stops_failed_host() {
    // The server never starts listening, so its health never answers.
    let fixture = Fixture::new(serde_json::json!({"delay": 3600}));
    let config = fixture.config.clone();
    let host = tokio::task::spawn_blocking(move || prepare_spawn(config, probed()))
        .await
        .unwrap()
        .unwrap();
    let pid = host.record().unwrap().process.pid;
    // Start the short health deadline after spawn so scheduling cannot turn this
    // readiness/cleanup assertion into a process-start speed test.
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
    let bridge = fixture.bridge();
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
        prepare(&fixture, fixture.bridge()).await,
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
        prepare_spawn_inner(config, probed(), None, Some(reader))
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
    /// A bridge launch in the shape OpenCode 2 takes: a plugin directory.
    fn bridge(&self) -> BridgeLaunch {
        let plugin = self.scratch.path().join("bridge");
        fs::create_dir_all(&plugin).unwrap();
        fs::write(plugin.join("server.mjs"), "export default {};").unwrap();
        BridgeLaunch {
            plugin,
            url: "http://127.0.0.1:12345".into(),
            token: random_token(),
            providers: serde_json::json!({}),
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
fn launch_disables_automations_using_the_versions_config_schema() {
    let older = launch_settings(None, "2.3.2").unwrap();
    assert!(older.get("automations").is_none());
    assert_eq!(older["experimental"]["automations"], false);
    for version in [
        "2.4.1", "2.4.2", "2.4.3", "2.4.4", "2.4.5", "2.4.6", "2.5.0", "2.5.1", "2.6.0", "2.6.1",
        "2.6.2", "2.6.3", "2.6.4", "2.6.5", "2.6.6", "2.6.7",
    ] {
        let newer = launch_settings(None, version).unwrap();
        assert_eq!(newer["experimental"]["automations"], false);
        assert_eq!(newer["automations"], false);
    }
}

#[test]
fn launch_keeps_assistant_parts_inline_from_2_3_on() {
    for version in [
        "2.3.2", "2.4.1", "2.4.2", "2.4.3", "2.4.4", "2.4.5", "2.4.6", "2.5.0", "2.5.1", "2.6.0",
        "2.6.1", "2.6.2", "2.6.3", "2.6.4", "2.6.5", "2.6.6", "2.6.7", "2.6.8", "2.99.0",
    ] {
        let settings = launch_settings(None, version).unwrap();
        assert_eq!(settings["experimental"]["part_rows"], false, "{version}");
    }
    let legacy = launch_settings(None, "2.0.26").unwrap();
    assert!(legacy["experimental"].get("part_rows").is_none());
}

#[test]
fn launch_pins_inline_media_and_catalog_window_from_2_6_on() {
    let unchanged = launch_settings(None, "2.5.1").unwrap();
    assert_eq!(
        unchanged.to_string(),
        r#"{"$schema":"https://opencode.ai/config.json","automations":false,"enabled_providers":[],"experimental":{"automations":false,"part_rows":false}}"#
    );

    for version in [
        "2.6.0",
        "2.6.1",
        "2.6.2",
        "2.6.3",
        "2.6.4",
        "2.6.5",
        "2.6.6",
        "2.6.7",
        "2.10.0",
        "2.99.0-preview.1",
    ] {
        let current = launch_settings(None, version).unwrap();
        assert_eq!(current["experimental"]["media_blob"], false, "{version}");
        assert_eq!(
            current["plugins"],
            serde_json::json!(["-opencode.provider.claude-context-caps"]),
            "{version}"
        );
    }
}

#[test]
fn persistent_reasoning_needs_a_driver_from_2_6_on() {
    for (version, sends) in [
        ("2.5.1", false),
        ("2.6.0", true),
        ("2.6.7", true),
        ("2.7.0", true),
        ("3.0.0", false),
    ] {
        assert_eq!(
            super::sends_persistent_reasoning(version),
            sends,
            "{version}"
        );
    }
}

#[test]
fn version_output_is_read_only_in_its_measured_form_and_from_the_oldest_known_release_on() {
    let parse = |text: &str| parse_version_output(text).map_err(|e| e.to_string());
    assert_eq!(parse("opencode v2.0.26\n").unwrap(), "2.0.26");
    assert_eq!(parse("opencode v2.3.2\n").unwrap(), "2.3.2");
    assert_eq!(parse("opencode v2.4.1\n").unwrap(), "2.4.1");
    assert_eq!(parse("opencode v2.4.2\n").unwrap(), "2.4.2");
    assert_eq!(parse("opencode v2.4.3\n").unwrap(), "2.4.3");
    assert_eq!(parse("opencode v2.4.4\n").unwrap(), "2.4.4");
    assert_eq!(parse("opencode v2.4.5\n").unwrap(), "2.4.5");
    assert_eq!(parse("opencode v2.4.6\n").unwrap(), "2.4.6");
    assert_eq!(parse("opencode v2.5.0\n").unwrap(), "2.5.0");
    assert_eq!(parse("opencode v2.5.1\n").unwrap(), "2.5.1");
    assert_eq!(parse("opencode v2.6.0\n").unwrap(), "2.6.0");
    assert_eq!(parse("opencode v2.6.1\n").unwrap(), "2.6.1");
    assert_eq!(parse("opencode v2.6.2\n").unwrap(), "2.6.2");
    assert_eq!(parse("opencode v2.6.3\n").unwrap(), "2.6.3");
    assert_eq!(parse("opencode v2.6.4\n").unwrap(), "2.6.4");
    assert_eq!(parse("opencode v2.6.5\n").unwrap(), "2.6.5");
    assert_eq!(parse("opencode v2.6.6\n").unwrap(), "2.6.6");
    assert_eq!(parse("opencode v2.6.7\n").unwrap(), "2.6.7");
    // Newer than any this build was checked with.
    for newer in ["2.4.7", "2.5.2", "2.6.8", "2.10.0", "2.99.0"] {
        assert_eq!(parse(&format!("opencode v{newer}\n")).unwrap(), newer);
        assert!(!accepted(newer) && unsupported(newer).is_none());
    }
    // OpenCode 1 printed a bare version; no OpenCode 1 build is started in any form.
    for refused in [
        "2.0.26",
        "1.18.35",
        "opencode v1.18.35",
        "opencode v2.0.27",
        "opencode v2.3.1",
        "opencode v3.0.0",
        "opencode v2.6",
        "opencode v2.6.7.1",
        "2.4.1",
        "2.4.2",
        "2.4.3",
        "2.4.4",
        "2.4.5",
        "2.4.6",
        "2.5.0",
        "2.5.1",
        "",
        "opencode v",
    ] {
        assert!(
            parse(refused).is_err(),
            "it must be refused, not started: {refused:?}"
        );
    }
    assert!(accepted("2.0.26"));
    assert!(!accepted("2.0.27"));
    for (version, sentence) in [
        (
            "1.19.5",
            "OpenCode 1.19.5 is too old for CortexKit. It needs OpenCode 2.",
        ),
        (
            "2.3.1",
            "OpenCode 2.3.1 is too old for CortexKit. It needs OpenCode 2.3.2 or later.",
        ),
        (
            "3.0.0",
            "OpenCode 3.0.0 is too new for this CortexKit. Run `ck upgrade`.",
        ),
    ] {
        assert_eq!(unsupported(version).as_deref(), Some(sentence));
    }
}

#[tokio::test]
async fn server_version_must_match_probed_executable() {
    let fixture = Fixture::new(serde_json::json!({"server_version": "2.0.27"}));
    let result = start(fixture.config.clone()).await;
    assert!(
        matches!(result.as_ref().err().map(error_cause), Some(HostError::VersionRefused(version)) if version == "2.0.27"),
        "a server reporting another version than its executable must be refused"
    );
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn held_readiness_refuses_the_wrong_version_or_pid_before_checking_plugins() {
    let check = |body: &'static [u8]| {
        held_ready(
            move |path| async move {
                assert_eq!(path, "/api/info");
                Ok(Bytes::from_static(body))
            },
            42,
            "2.0.26",
            Path::new("/unused"),
            None,
            tokio::time::Instant::now() + STARTUP_BUDGET,
        )
    };
    assert!(matches!(
        check(br#"{"pid":42,"version":"2.0.27"}"#).await,
        Err(HostError::VersionRefused(version)) if version == "2.0.27"
    ));
    assert!(matches!(
        check(br#"{"pid":43,"version":"2.0.26"}"#).await,
        Err(HostError::ForeignServer {
            launched: 42,
            answered: Some(43),
            ..
        })
    ));
}

#[tokio::test]
async fn v2_launch_uses_api_info_and_pins_environment_and_config() {
    let fixture = Fixture::new(serde_json::json!({"print_password": true}));
    let mut bridge = fixture.bridge();
    bridge.disabled_builtins = vec!["opencode.tool.shell".into(), "opencode.tool.patch".into()];
    let mut host = start_managed(fixture.config.clone(), bridge.clone())
        .await
        .unwrap();
    assert_eq!(host.version(), "2.0.26");
    assert_eq!(
        host.endpoint().server_info().await.unwrap().version,
        "2.0.26"
    );
    let wrong = ServerEndpoint {
        password: "wrong".into(),
        ..host.endpoint().clone()
    };
    assert!(matches!(
        wrong.server_info().await,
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
    assert_eq!(env["OPENCODE_DISABLE_CLAUDE_CODE_PROMPT"], "1");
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

#[test]
fn launch_settings_leave_legacy_tool_output_unchanged() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut bridge = fixture.bridge();
    let unchanged = launch_settings(Some(&bridge), "2.0.26").unwrap();
    assert!(unchanged.get("tool_output").is_none());
    let limits = serde_json::json!({"max_bytes":3_000_000,"max_lines":300_000});
    bridge.providers["tool_output"] = limits.clone();
    let settings = launch_settings(Some(&bridge), "2.0.26").unwrap();
    assert_eq!(settings["tool_output"], limits);
}

#[test]
fn launch_settings_put_the_lane_before_host_truncation() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut bridge = fixture.bridge();
    bridge.providers["tool_output"] = serde_json::json!({"max_bytes": 51_200, "max_lines": 2_000});
    for version in ACCEPTED
        .iter()
        .copied()
        .filter(|version| *version != "2.0.26")
        .chain(["2.5.2"])
    {
        let settings = launch_settings(Some(&bridge), version).unwrap();
        assert_eq!(settings["tool_output"]["max_bytes"], 131_072, "{version}");
        assert_eq!(
            settings["tool_output"]["max_lines"], 9_007_199_254_740_991_u64,
            "{version}"
        );
    }
}

/// A runner-managed host's history belongs to the runner: OpenCode 2 never compacts it.
#[test]
fn own_compaction_turns_off_the_hosts_compaction() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut bridge = fixture.bridge();
    assert!(launch_settings(Some(&bridge), "2.3.2")
        .unwrap()
        .get("compaction")
        .is_none());
    bridge.own_compaction = true;
    assert_eq!(
        launch_settings(Some(&bridge), "2.3.2").unwrap()["compaction"],
        serde_json::json!({"auto": false})
    );
}

#[tokio::test]
async fn v2_bridge_launch_rules_are_checked_before_spawn() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut file_plugin = fixture.bridge();
    file_plugin.plugin = fixture.scratch.path().join("plugin.mjs");
    fs::write(&file_plugin.plugin, "export default async () => ({});").unwrap();
    let mut bad_id = fixture.bridge();
    bad_id.disabled_builtins = vec!["opencode.agent".into()];
    for bridge in [file_plugin, bad_id] {
        assert!(matches!(
            prepare(&fixture, bridge).await.err(),
            Some(HostError::InvalidLaunch(_))
        ));
        assert!(!fixture.config.state_dir.exists(), "nothing may be spawned");
    }
}

#[tokio::test]
async fn v2_bridge_that_appears_late_is_awaited_before_ready() {
    // Mirrors the measured 2.0.26 order: /api/info answers first, built-ins are listed next,
    // and the configured plugin turns up about a second later.
    let fixture = Fixture::new(serde_json::json!({"plugins_after": 0.2, "bridge_after": 1.2}));
    let mut host = start_managed(fixture.config.clone(), fixture.bridge())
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
    let fixture = Fixture::new(serde_json::json!({"plugin_state": "absent"}));
    // One budget covers the version probe, launch, readiness and the plugin wait. Four
    // seconds left too little on a loaded host: the fake server's own start used it up and
    // startup failed before the plugin wait it is meant to exercise. Ten leaves the plugin
    // wait as the phase that runs out. The late-plugin test proves the wait polls.
    let result = start_managed_within(
        fixture.config.clone(),
        fixture.bridge(),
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
        serde_json::json!({"plugin_state": "failed"}),
        serde_json::json!({"plugin_state": "loading"}),
        serde_json::json!({"plugin_id": "someone-else"}),
    ] {
        let fixture = Fixture::new(options.clone());
        let started = Instant::now();
        let result = start_managed(fixture.config.clone(), fixture.bridge()).await;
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
    {
        let fixture = Fixture::new(serde_json::json!({"tool_probe": true}));
        let bridge = fixture.bridge();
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
            "a tool shell can read the bridge token"
        );
        let env = fs::read_to_string(state_dir.join("captured.json")).unwrap();
        assert!(
            !env.contains(&bridge.token),
            "the server environment carries the bridge token"
        );
        let read: serde_json::Value =
            serde_json::from_slice(&fs::read(state_dir.join("token_read.json")).unwrap()).unwrap();
        assert_eq!(read["token"], bridge.token, "plugin side lost the token");
        let record = fs::read_to_string(host.record_path().unwrap()).unwrap();
        assert!(!record.contains(&bridge.token));
        host.shutdown().await.unwrap();
    }
}

/// A tool OpenCode 2 starts in a new group of its own leaves the module's group. The host
/// found it by scanning the process table and did not create it, so the KILL escalation reports
/// it and leaves it running; the fixture tool ends by itself.
#[tokio::test]
async fn kill_escalation_reports_detached_tool_groups_without_signalling_them() {
    let fixture = Fixture::new(serde_json::json!({"ignore_term": true, "tool_group": true}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let owned = host.process.as_ref().unwrap().child.process();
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
    assert_signals_precede_reap(&owned);
}

/// What the fake server wrote to `name` in its state folder, waited for up to a minute. The file
/// is there a moment before its text is.
async fn written_state(fixture: &Fixture, name: &str) -> String {
    let path = fixture.config.state_dir.join(name);
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match fs::read_to_string(&path) {
                Ok(text) if !text.is_empty() => return text,
                _ => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the fake server never wrote {name}"))
}

/// Between being launched and binding its port, the server can't keep any other process
/// from taking the port it was told to use. Here a listener takes that port in that moment,
/// as a test or any other process on the machine could. The server is told to bind port 0
/// and announces the port it got, so the start still succeeds, on a port of its own. When
/// the module chose the port and released it for the server to bind, this listener took it:
/// the server failed to bind (`Address already in use`) and the start failed.
#[tokio::test]
async fn a_port_taken_before_the_server_binds_never_stops_the_start() {
    let fixture = Fixture::new(serde_json::json!({"bind_gate": true}));
    let config = fixture.config.clone();
    let starting = tokio::spawn(async move { start(config).await });
    let told: u16 = written_state(&fixture, "told_port").await.parse().unwrap();
    let other = std::net::TcpListener::bind(("127.0.0.1", told)).unwrap();
    fs::write(fixture.config.state_dir.join("bind_gate"), b"").unwrap();
    let mut host = starting.await.unwrap().unwrap();
    let record = host.record().unwrap().clone();
    assert_ne!(record.port, other.local_addr().unwrap().port());
    assert_eq!(
        host.endpoint().base_url,
        format!("http://127.0.0.1:{}", record.port)
    );
    assert_eq!(
        host.endpoint().server_info().await.unwrap().version,
        "2.0.26"
    );
    host.shutdown().await.unwrap();
}

/// Readiness admits only the launched process. A server that answers on the announced port
/// and names another process is reported by its process id, never taken for ours or for a
/// server that refused the password. The stand-in here accepts any password and names this
/// test process; the fake server announces the stand-in's port instead of its own.
#[tokio::test]
async fn readiness_names_another_server_answering_on_the_announced_port() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let other = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = other.local_addr().unwrap().port();
    let answering = tokio::spawn(async move {
        loop {
            let (mut stream, _) = other.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let n = stream.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..n]);
            }
            let body =
                serde_json::json!({"version": "2.0.26", "pid": std::process::id()}).to_string();
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes()).await;
        }
    });
    let fixture = Fixture::new(serde_json::json!({"announce_port": port}));
    let error = start(fixture.config.clone()).await.err().unwrap();
    answering.abort();
    match error_cause(&error) {
        HostError::ForeignServer {
            port: answered_port,
            launched,
            answered,
        } => {
            assert_eq!(*answered_port, port);
            assert_eq!(*answered, Some(std::process::id()));
            assert_ne!(*launched, std::process::id());
        }
        other => panic!("readiness took another server for its own: {other}"),
    }
    assert!(error
        .to_string()
        .contains(&format!("served by process {}", std::process::id())));
    assert!(fixture.records().is_empty());
}
/// Only schema 2 records of OpenCode 2 hosts are this module's. A record of an OpenCode 1
/// host, which an older build wrote (schema 1 without a lane, or lane `v1`), is refused like
/// any record that isn't ours: reported, kept on disk, and its process never signalled.
#[tokio::test]
async fn sweep_reads_only_schema_two_opencode2_records() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let path = host.record_path().unwrap().to_path_buf();
    let mut record = host.record().unwrap().clone();
    record.owner.start += "-dead-owner";
    for (schema, lane) in [(2, None), (1, None), (3, Some(HostLane::V2))] {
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
    let mut opencode1 = serde_json::to_value(&record).unwrap();
    opencode1["lane"] = "v1".into();
    fs::write(&path, serde_json::to_vec(&opencode1).unwrap()).unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!((report.orphans.len(), report.refused.len()), (0, 1));
    assert!(path.exists(), "a refused record is evidence and stays");
    assert!(read_identity(record.process.pid).unwrap().is_some());
    // The same record as an OpenCode 2 host's is read: a dead owner's host is reported.
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!((report.orphans.len(), report.refused.len()), (1, 0));
    host.shutdown().await.unwrap();
}

// Set `THALAMUS_OPENCODE2_BIN` to an independently obtained and verified OpenCode 2.0.26
// executable. The current Linux fetcher does not stage it. Install Python 3 and `lsof`;
// no existing listener is needed. Each test uses the loopback rig in `live_rig.py` for
// both the model and the module bridge, so no model quota is spent. The before/after
// snapshots of port 9999 show that the tests leave any existing listener alone.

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
            plugin,
            url: format!("http://127.0.0.1:{}", self.bridge),
            token: token.into(),
            providers: self.providers(),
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

/// A minimal bridge plugin for the loopback rig: the `{id, setup}` shape OpenCode 2 loads
/// from a directory's `server.mjs`, with the bridge's plugin id. It reads its launch
/// settings as the host passes them (the rig's URL and OpenCode's version in the
/// environment, the bearer token through the inherited pipe the host names, which it
/// drains and closes so no tool the model runs can inherit it) and admits each session
/// with the rig when the server creates it, and again before a model step if that
/// admission hasn't happened. OpenCode may set the plugin up more than once in one
/// process, so the settings and admissions are shared through a global.
fn v2_test_bridge(root: &Path) -> PathBuf {
    let directory = root.join("bridge");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join("server.mjs"),
        format!(
            r#"import {{ randomUUID }} from "node:crypto";
import {{ closeSync, readSync }} from "node:fs";
function settingsFromEnv(env) {{
  const fd = Number(env.THALAMUS_BRIDGE_TOKEN_FD);
  const chunks = [];
  const buffer = Buffer.alloc(513);
  try {{
    for (let count; (count = readSync(fd, buffer, 0, buffer.length, null)) > 0;) {{
      chunks.push(Buffer.from(buffer.subarray(0, count)));
    }}
  }} finally {{
    try {{ closeSync(fd); }} catch {{}}
  }}
  return {{ origin: new URL(env.THALAMUS_BRIDGE_URL).origin,
    token: Buffer.concat(chunks).toString("latin1"), version: env.THALAMUS_OPENCODE_VERSION }};
}}
const shared = (globalThis[Symbol.for("thalamus.test.bridge")] ??=
  {{ settings: settingsFromEnv(process.env), admitted: new Set() }});
async function admit(sessionID) {{
  if (shared.admitted.has(sessionID)) return;
  const {{ settings }} = shared;
  const response = await fetch(settings.origin + "/bridge/v2/admit", {{
    method: "POST", signal: AbortSignal.timeout(5000),
    headers: {{ Authorization: `Bearer ${{settings.token}}`, "Content-Type": "application/json" }},
    body: JSON.stringify({{ protocol_version: 2, request_id: randomUUID(), session_id: sessionID,
      plugin_version: "0.1.0", opencode_version: settings.version, capabilities: {{}} }}),
  }});
  const reply = response.status === 200 ? await response.json() : {{}};
  if (reply.decision !== "allow") throw new Error("THALAMUS_ADMISSION_REFUSED");
  shared.admitted.add(sessionID);
}}
export default {{
  id: "{V2_BRIDGE_PLUGIN_ID}",
  async setup(ctx) {{
    await ctx.session.hook("context", (event) => admit(event.sessionID));
    if (ctx.event?.subscribe) {{
      void (async () => {{
        for await (const event of ctx.event.subscribe()) {{
          if (event?.type === "session.created" && event?.data?.sessionID) {{
            await admit(event.data.sessionID).catch(() => {{}});
          }}
        }}
      }})().catch(() => {{}});
    }}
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

async fn token_stays_out_of_tool_shell(executable: PathBuf) {
    let before = operator_listener();
    let fixture = Fixture::new(serde_json::json!({}));
    let mut config = fixture.config.clone();
    config.executable = executable;
    let token = random_token();
    let (tool, plugin) = ("shell", v2_test_bridge(fixture.scratch.path()));
    let rig = Rig::start(tool, &token);
    let mut host = start_managed(config, rig.launch(plugin, &token))
        .await
        .unwrap();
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
    eprintln!("TOOL_FD_READ {fd_read:?} TOOL_FD_STAT {fd_stat:?}");
    // (a) The probe ran in the server's environment with the descriptor number available,
    // so its silence about the token is evidence rather than a probe that never ran.
    assert!(
        output.contains("THALAMUS_BRIDGE_TOKEN_FD=") && output.contains(":FD_END"),
        "tool probe did not run as scripted: {output}"
    );
    assert!(
        !output.contains(&token),
        "the model's shell tool can see the bridge token"
    );
    assert!(!output.contains("THALAMUS_BRIDGE_TOKEN="));
    // (b) The server's own launch environment, as any same-user process can read it.
    let environment = launch_environment(host.record().unwrap().process.pid);
    eprintln!(
        "LAUNCH_ENV has_fd_var={} has_token={}",
        environment.contains("THALAMUS_BRIDGE_TOKEN_FD="),
        environment.contains(&token)
    );
    assert!(
        environment.contains("THALAMUS_BRIDGE_TOKEN_FD="),
        "launch environment was not readable: {environment}"
    );
    assert!(
        !environment.contains(&token),
        "the server's launch environment carries the bridge token"
    );
    // (c) Admission still reached the module with the right bearer token.
    let calls = rig.bridge_calls().await;
    eprintln!("BRIDGE_CALLS {calls:?}");
    assert!(calls
        .iter()
        .any(|call| call["path"] == "/bridge/v2/admit" && call["authorized"] == true));
    assert!(calls.iter().all(|call| call["authorized"] == true));
    host.shutdown().await.unwrap();
    assert!(fixture.records().is_empty());
    assert_eq!(operator_listener(), before, "operator port 9999 changed");
}

#[tokio::test]
#[ignore = "requires THALAMUS_OPENCODE2_BIN (private 2.0.26); local live proof with the loopback rig"]
async fn real_opencode2_bridge_token_stays_out_of_tool_shell() {
    token_stays_out_of_tool_shell(live_binary("THALAMUS_OPENCODE2_BIN")).await;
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
    let bridge = fs::canonicalize(v2_test_bridge(fixture.scratch.path())).unwrap();
    let mut host = start_managed(config, rig.launch(bridge.clone(), &token))
        .await
        .unwrap();
    assert_eq!(host.version(), "2.0.26");
    assert_eq!(
        host.endpoint().server_info().await.unwrap().version,
        "2.0.26"
    );
    let record = host.record().unwrap().clone();
    assert_eq!((record.schema, record.lane), (2, Some(HostLane::V2)));
    assert_ne!(record.port, 9999);

    // OpenCode's own plugin listing, read independently of the host's readiness check: the
    // one plugin loaded from the bridge directory is the bridge, active, from `server.mjs`.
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
                .is_some_and(|path| path.starts_with(&bridge))
        })
        .collect();
    eprintln!("BRIDGE_PLUGIN {ours:?}");
    assert_eq!(
        ours.len(),
        1,
        "one plugin from the bridge directory: {listing}"
    );
    assert_eq!(ours[0]["id"], V2_BRIDGE_PLUGIN_ID);
    assert_eq!(ours[0]["state"]["status"], "active");
    assert_eq!(
        Path::new(ours[0]["source"]["path"].as_str().unwrap()).file_name(),
        Some("server.mjs".as_ref()),
        "OpenCode 2 loads a directory plugin's server.mjs"
    );

    let wrong = ServerEndpoint {
        password: "wrong".into(),
        ..host.endpoint().clone()
    };
    assert!(matches!(
        wrong.server_info().await,
        Err(HostError::AuthenticationRejected)
    ));
    // The 1.x readiness route is the unauthenticated web app on 2.x, never a health answer.
    let (status, body) = http(record.port, None, "GET", "/global/health", None).await;
    assert_eq!(status, 200);
    assert!(serde_json::from_slice::<serde_json::Value>(&body).is_err());
    // A ready server is not session admission: the bridge must authenticate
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
    // The tools left the module's group and were not created by this module, so the KILL
    // escalation reports them and leaves them running; the scripted sleep ends by itself.
    let left = marker_processes();
    eprintln!("KILL_ESCALATION tools={tools:?} left_after={left:?}");
    assert!(
        tools.iter().all(|tool| left.contains(tool)),
        "the server's stop signalled tool groups it did not create"
    );
    assert_eq!(operator_listener(), before, "operator port 9999 changed");
}

/// Every private host is launched with OpenCode's project configuration and
/// external skill discovery switched off, so a session served in a repository never loads that
/// repository's `.opencode` config, plugins, agents, commands, `opencode.json`, AGENTS.md or
/// CLAUDE.md, nor any `.claude/skills` or `.agents/skills` above it.
#[tokio::test]
async fn private_hosts_never_load_project_config_or_external_skills() {
    let fixture = Fixture::new(serde_json::json!({}));
    let launch = prepare(&fixture, fixture.bridge()).await.unwrap();
    for flag in [
        "OPENCODE_DISABLE_PROJECT_CONFIG",
        "OPENCODE_DISABLE_EXTERNAL_SKILLS",
    ] {
        assert_eq!(launch.env[flag], "true", "launch is missing {flag}");
    }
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
/// host's working directory and its own project root. OpenCode takes a directory's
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
        TestHost(prepare_spawn_mode(fixture.config.clone(), probed(), None, true, None).unwrap());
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
    write_executable(
        &executable,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" \"$XDG_DATA_HOME\" \"$AUTH_ENROLLMENT\" \"$(cat \"$OPENCODE_CONFIG\")\" \"$OPENCODE_DISABLE_CLAUDE_CODE_PROMPT\" \"$OPENCODE_FLAGS\" > {}\n[ \"$5\" = native-claude-vault ] || {{ echo '│  ■  Approve vault access first'; exit 1; }}\n",
            seen.display()
        ).as_bytes(),
    )
    .unwrap();
    let mut config = HostConfig {
        executable: executable.clone(),
        state_dir: state_dir.clone(),
        inventory_dir: scratch.path().join("inventory"),
        plugins: vec![plugin.clone()],
        vault_accessor: None,
        env: [
            ("AUTH_ENROLLMENT".into(), "/enrolled.json".into()),
            ("OPENCODE_DISABLE_CLAUDE_CODE_PROMPT".into(), "0".into()),
            ("OPENCODE_FLAGS".into(), "all".into()),
        ]
        .into(),
        auth: Default::default(),
        logins: vec![Login {
            provider: "anthropic".into(),
            method: "native-claude-vault".into(),
            plugin: None,
        }],
    };
    login(
        &executable,
        &state_dir,
        &config,
        "2.3.2",
        &mut Vec::new(),
        None,
    )
    .unwrap();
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
        serde_json::json!({"plugin": [file_uri(&fs::canonicalize(&plugin).unwrap()).unwrap()],
            "experimental": {"automations": false}}),
        "the login loads only the host's plugins, with automations off"
    );
    assert_eq!(lines[4], "1");
    assert_eq!(lines[5], "all,-automations");
    assert!(!state_dir.join("login-opencode.json").exists());
    // A login that ran is recorded and not run again; one added later runs on its own.
    fs::remove_file(&seen).unwrap();
    let old_output = state_dir.join("login-output.txt");
    fs::write(&old_output, b"old private output").unwrap();
    login(
        &executable,
        &state_dir,
        &config,
        "2.3.2",
        &mut Vec::new(),
        None,
    )
    .unwrap();
    assert!(!seen.exists(), "a login that succeeded is not run again");
    assert!(
        !old_output.exists(),
        "retire output even with no pending logins"
    );
    config.logins.push(Login {
        provider: "openai".into(),
        method: "native-claude-vault".into(),
        plugin: None,
    });
    login(
        &executable,
        &state_dir,
        &config,
        "2.3.2",
        &mut Vec::new(),
        None,
    )
    .unwrap();
    assert_eq!(
        fs::read_to_string(&seen).unwrap().lines().next().unwrap(),
        "auth login openai --method native-claude-vault --standalone",
        "only the added login runs"
    );
    config.logins.truncate(1);
    config.logins[0].method = "browser".into();
    for _ in 0..2 {
        let mut outcomes = Vec::new();
        login(
            &executable,
            &state_dir,
            &config,
            "2.3.2",
            &mut outcomes,
            None,
        )
        .unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].reason, Some("login_exited"));
        assert_eq!(outcomes[0].exit_status, Some(1));
        assert!(!state_dir.join("login-output.txt").exists());
    }
}

/// A host whose auth plugins reach the vault through the module's relay has a vault
/// accessor plugin: each login loads it first, then the auth plugins. A host without one
/// writes the login configuration it always has, byte for byte.
#[test]
fn a_login_loads_the_vault_accessor_before_the_auth_plugins() {
    let root = crate::test_scratch_dir("opencode-login-accessor");
    fs::create_dir_all(&root).unwrap();
    let scratch = Scratch(root);
    let auth = scratch.path().join("auth-plugin");
    let accessor = scratch.path().join("bridge/vault-accessor");
    fs::create_dir_all(&auth).unwrap();
    fs::create_dir_all(&accessor).unwrap();
    let seen = scratch.path().join("seen");
    let executable = scratch.path().join("opencode");
    write_executable(
        &executable,
        format!("#!/bin/sh\ncat \"$OPENCODE_CONFIG\" > {}\n", seen.display()).as_bytes(),
    )
    .unwrap();
    let uri = |path: &Path| file_uri(&fs::canonicalize(path).unwrap()).unwrap();
    let loaded = |vault_accessor: Option<PathBuf>, folder: &str| {
        let state_dir = scratch.path().join(folder);
        for name in ["home", "config", "data", "state", "cache", "tmp"] {
            fs::create_dir_all(state_dir.join(name)).unwrap();
        }
        let config = HostConfig {
            executable: executable.clone(),
            state_dir: state_dir.clone(),
            inventory_dir: scratch.path().join("inventory"),
            plugins: vec![auth.clone()],
            vault_accessor,
            env: Default::default(),
            auth: Default::default(),
            logins: vec![Login {
                provider: "google".into(),
                method: "antigravity-vault".into(),
                plugin: None,
            }],
        };
        login(
            &executable,
            &state_dir,
            &config,
            "2.3.2",
            &mut Vec::new(),
            None,
        )
        .unwrap();
        fs::read_to_string(&seen).unwrap()
    };
    assert_eq!(
        loaded(Some(accessor.clone()), "relayed"),
        format!(
            r#"{{"experimental":{{"automations":false}},"plugin":["{}","{}"]}}"#,
            uri(&accessor),
            uri(&auth)
        ),
        "the accessor loads before the auth plugins"
    );
    assert_eq!(
        loaded(None, "direct"),
        format!(
            r#"{{"experimental":{{"automations":false}},"plugin":["{}"]}}"#,
            uri(&auth)
        ),
        "without a vault accessor the login loads the auth plugins alone, as before"
    );
}

/// The server loads the vault accessor plugin first, before the auth plugins and the
/// bridge. Without one, its configuration lists the same plugins as before, byte for byte.
#[test]
fn the_server_loads_the_vault_accessor_first_and_lists_nothing_new_without_one() {
    let fixture = Fixture::new(serde_json::json!({}));
    let bridge = fixture.bridge();
    let auth = fixture.scratch.path().join("auth-plugin");
    fs::create_dir_all(&auth).unwrap();
    let accessor = bridge.plugin.join("vault-accessor");
    fs::create_dir_all(&accessor).unwrap();
    let uri = |path: &Path| file_uri(&fs::canonicalize(path).unwrap()).unwrap();
    let mut config = fixture.config.clone();
    config.plugins = vec![auth.clone()];
    let written = |config: &HostConfig| {
        serde_json::to_string(&server_settings(config, Some(&bridge), "2.3.2").unwrap())
    };
    assert_eq!(
        written(&config).unwrap(),
        format!(
            r#"{{"$schema":"https://opencode.ai/config.json","enabled_providers":[],"experimental":{{"automations":false,"part_rows":false}},"plugin":["{}","{}"],"tool_output":{{"max_bytes":131072,"max_lines":9007199254740991}}}}"#,
            uri(&auth),
            uri(&bridge.plugin)
        ),
        "without a vault accessor the server loads only auth plugins and the bridge"
    );
    config.vault_accessor = Some(accessor.clone());
    assert_eq!(
        written(&config).unwrap(),
        format!(
            r#"{{"$schema":"https://opencode.ai/config.json","enabled_providers":[],"experimental":{{"automations":false,"part_rows":false}},"plugin":["{}","{}","{}"],"tool_output":{{"max_bytes":131072,"max_lines":9007199254740991}}}}"#,
            uri(&accessor),
            uri(&auth),
            uri(&bridge.plugin)
        ),
        "the accessor loads first, and the bridge still last"
    );
}

/// The vault accessor plugin's folder sits inside the bridge's, and OpenCode lists it as a
/// plugin of its own loaded from there. The launch still finds the one bridge plugin and
/// admits the server, and writes the accessor first in the server's plugin list.
#[tokio::test]
async fn a_server_whose_vault_accessor_sits_in_the_bridge_folder_is_admitted() {
    let fixture = Fixture::new(serde_json::json!({}));
    let bridge = fixture.bridge();
    let accessor = bridge.plugin.join("vault-accessor");
    fs::create_dir_all(&accessor).unwrap();
    // The fake server lists each configured folder's `server.mjs` as the plugin's entry.
    fs::write(accessor.join("server.mjs"), "export default {};").unwrap();
    let mut config = fixture.config.clone();
    config.vault_accessor = Some(accessor.clone());
    let mut host = start_managed(config, bridge.clone()).await.unwrap();
    let state_dir = host.record().unwrap().state_dir.clone();
    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("opencode.json")).unwrap()).unwrap();
    let uri = |path: &Path| file_uri(&fs::canonicalize(path).unwrap()).unwrap();
    assert_eq!(
        settings["plugin"],
        serde_json::json!([uri(&accessor), uri(&bridge.plugin)])
    );
    host.shutdown().await.unwrap();
}

#[test]
fn login_outcomes_name_plugins_and_retry_failures_across_starts() {
    let scratch = Scratch(crate::test_scratch_dir("login-outcomes"));
    fs::create_dir_all(scratch.path()).unwrap();
    let state_dir = scratch.path().join("launch");
    for name in ["home", "config", "data", "state", "cache", "tmp"] {
        fs::create_dir_all(state_dir.join(name)).unwrap();
    }
    let executable = scratch.path().join("opencode");
    write_executable(
        &executable,
        b"#!/bin/sh\n[ \"$3\" != bad ] || { printf '%s\\n' \"$THALAMUS_VAULT_RELAY_TOKEN\"; printf '%s\\n' \"$CONFIGURED_SECRET\" >&2; [ ! -e login-output.txt ] || exit 8; exit 7; }\n".as_slice(),
    )
    .unwrap();
    let config = HostConfig {
        executable: executable.clone(),
        state_dir: state_dir.clone(),
        inventory_dir: scratch.path().join("inventory"),
        plugins: vec![],
        vault_accessor: None,
        env: [
            (
                "THALAMUS_VAULT_RELAY_TOKEN".into(),
                "fake-relay-token".into(),
            ),
            ("CONFIGURED_SECRET".into(), "fake-configured-secret".into()),
        ]
        .into(),
        auth: Default::default(),
        logins: ["a", "b", "bad"]
            .into_iter()
            .map(|provider| Login {
                provider: provider.into(),
                method: "vault".into(),
                plugin: Some(format!("{provider}-auth")),
            })
            .collect(),
    };
    let mut outcomes = Vec::new();
    login(
        &executable,
        &state_dir,
        &config,
        "2.3.2",
        &mut outcomes,
        None,
    )
    .unwrap();
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes[0].signed_in);
    assert!(outcomes[1].signed_in);
    assert!(!outcomes[2].signed_in);
    assert_eq!(outcomes[2].reason, Some("login_exited"));
    assert_eq!(outcomes[2].exit_status, Some(7));
    assert_eq!(outcomes[2].plugin.as_deref(), Some("bad-auth"));
    assert!(!state_dir.join("logins-done.times.json").exists());
    // An adopted server's sign-ins are the successful ones its earlier start recorded.
    let adopted = recorded_login_outcomes(&state_dir);
    assert_eq!(adopted.len(), 2);
    assert!(adopted.iter().all(|outcome| outcome.signed_in));
    assert!(adopted.iter().all(|outcome| outcome.provider != "bad"));
    let mut resumed = Vec::new();
    login(
        &executable,
        &state_dir,
        &config,
        "2.3.2",
        &mut resumed,
        None,
    )
    .unwrap();
    assert_eq!(resumed.len(), 3);
    assert!(resumed[0].signed_in);
    assert_eq!(
        resumed[0].exit_status, None,
        "cached success did not run again"
    );
    assert_eq!(resumed[0].plugin.as_deref(), Some("a-auth"));
    assert!(!resumed[2].signed_in);
    let done: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join(LOGINS_DONE)).unwrap()).unwrap();
    assert_eq!(done, serde_json::json!([["a", "vault"], ["b", "vault"]]));
    write_executable(&executable, b"#!/bin/sh\nexit 0\n".as_slice()).unwrap();
    let mut recovered = Vec::new();
    login(
        &executable,
        &state_dir,
        &config,
        "2.3.2",
        &mut recovered,
        None,
    )
    .unwrap();
    assert_eq!(recovered.len(), 3);
    assert!(recovered.iter().all(|outcome| outcome.signed_in));
}

#[test]
fn login_leaves_retired_timestamp_sidecars_untouched() {
    let scratch = Scratch(crate::test_scratch_dir("login-times-failures"));
    fs::create_dir_all(scratch.path()).unwrap();
    let executable = scratch.path().join("opencode");
    write_executable(&executable, b"#!/bin/sh\nexit 0\n".as_slice()).unwrap();
    for scenario in ["corrupt", "unreadable", "staging"] {
        let state_dir = scratch.path().join(scenario);
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join(LOGINS_DONE), br#"[["cached","vault"]]"#).unwrap();
        let times_file = state_dir.join("logins-done.times.json");
        let staged = state_dir.join("logins-done.times.json.new");
        match scenario {
            "corrupt" => fs::write(&times_file, b"not json").unwrap(),
            "unreadable" => fs::create_dir(&times_file).unwrap(),
            "staging" => fs::create_dir(&staged).unwrap(),
            _ => unreachable!(),
        }
        let config = HostConfig {
            executable: executable.clone(),
            state_dir: state_dir.clone(),
            inventory_dir: scratch.path().join("inventory"),
            plugins: vec![],
            vault_accessor: None,
            env: Default::default(),
            auth: Default::default(),
            logins: ["cached", "pending"]
                .into_iter()
                .map(|provider| Login {
                    provider: provider.into(),
                    method: "vault".into(),
                    plugin: None,
                })
                .collect(),
        };
        let mut outcomes = Vec::new();
        login(
            &executable,
            &state_dir,
            &config,
            "2.3.2",
            &mut outcomes,
            None,
        )
        .unwrap_or_else(|error| {
            panic!("display-only {scenario} sidecar blocked the login pass: {error}")
        });
        assert_eq!(outcomes.len(), 2, "{scenario}");
        assert!(
            outcomes.iter().all(|outcome| outcome.signed_in),
            "{scenario}"
        );
        match scenario {
            "corrupt" => assert_eq!(fs::read(&times_file).unwrap(), b"not json"),
            "unreadable" => assert!(times_file.is_dir()),
            "staging" => {
                assert!(staged.is_dir());
                assert!(!times_file.exists());
            }
            _ => unreachable!(),
        }
        let done: serde_json::Value =
            serde_json::from_slice(&fs::read(state_dir.join(LOGINS_DONE)).unwrap()).unwrap();
        assert_eq!(
            done,
            serde_json::json!([["cached", "vault"], ["pending", "vault"]]),
            "{scenario}"
        );
    }
}
