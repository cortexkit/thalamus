use super::*;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;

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

struct Fixture {
    scratch: Scratch,
    config: HostConfig,
}

impl Fixture {
    fn new(options: serde_json::Value) -> Self {
        let root = thalamus_core::test_scratch_dir("opencode-host");
        fs::create_dir_all(&root).unwrap();
        let scratch = Scratch(root);
        let executable = scratch.path().join("opencode");
        fs::write(&executable, include_str!("fake_opencode.py")).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(scratch.path().join("options.json"), options.to_string()).unwrap();
        let config = HostConfig {
            executable,
            state_dir: scratch.path().join("launch"),
            inventory_dir: scratch.path().join("inventory"),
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
    assert_eq!(persisted.schema, 1);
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
            &persisted.port.to_string(),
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
async fn unaccepted_version_is_refused_and_stopped() {
    let fixture = Fixture::new(serde_json::json!({"version": "1.18.36"}));
    let result = start(fixture.config.clone()).await;
    assert!(
        matches!(result.as_ref().err().map(error_cause), Some(HostError::VersionRefused(version)) if version == "1.18.36"),
        "unaccepted version must be refused, not admitted"
    );
    assert!(
        fixture.records().is_empty(),
        "refused server must be stopped before removing its inventory"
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
    let result = terminate(&stale, || unrelated.0.try_wait().map(|_| ()));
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
    let started = Instant::now();
    host.shutdown().await.unwrap();
    assert!(started.elapsed() >= SHUTDOWN_GRACE);
    assert!(read_identity(pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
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
async fn sweep_reaps_orphans_removes_gone_and_keeps_live_owner() {
    let fixture = Fixture::new(serde_json::json!({}));
    let mut host = start(fixture.config.clone()).await.unwrap();
    let first = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (first.reaped, first.removed, first.refused.len()),
        (0, 0, 0)
    );
    assert!(read_identity(host.record().unwrap().process.pid)
        .unwrap()
        .is_some());
    let mut record = host.record().unwrap().clone();
    let path = host.record_path().unwrap().to_path_buf();
    record.owner.start += "-dead-owner";
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (report.reaped, report.removed, report.refused.len()),
        (1, 0, 0)
    );
    host.shutdown().await.unwrap();
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let report = sweep(fixture.config.inventory_dir.clone()).await.unwrap();
    assert_eq!(
        (report.reaped, report.removed, report.refused.len()),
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
    assert_eq!(
        report.reaped, 0,
        "foreign record must not grant kill authority"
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
    assert_eq!(report.reaped, 0);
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
async fn readiness_deadline_stops_failed_host() {
    let fixture = Fixture::new(serde_json::json!({"healthy": false}));
    let config = fixture.config.clone();
    let host = tokio::task::spawn_blocking(move || prepare_spawn(config))
        .await
        .unwrap()
        .unwrap();
    let pid = host.record().unwrap().process.pid;
    // Start the short test deadline after spawn so shared-machine scheduling cannot
    // turn this readiness/cleanup assertion into a measurement of process creation speed.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
    assert!(matches!(
        admit(host, deadline).await.err().as_ref().map(error_cause),
        Some(HostError::StartupTimeout)
    ));
    assert!(read_identity(pid).unwrap().is_none());
    assert!(fixture.records().is_empty());
}

#[tokio::test]
async fn cancelling_start_reaps_the_inventoried_process() {
    let fixture = Fixture::new(serde_json::json!({"delay": 10}));
    let config = fixture.config.clone();
    let task = tokio::spawn(async move { start(config).await });
    let path = tokio::time::timeout(Duration::from_secs(3), async {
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
    tokio::time::timeout(Duration::from_secs(1), async {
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
async fn startup_sweeps_previous_dead_owner_before_admission() {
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
    assert!(read_identity(record.process.pid).unwrap().is_none());
    assert_ne!(record.process, next.record().unwrap().process);
    assert_eq!(fixture.records().len(), 1);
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
        prepare_spawn_inner(config, None, Some(reader))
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

#[tokio::test]
async fn magic_context_launch_is_explicit_and_strips_supervised_identity() {
    const CHILD: &str = "THALAMUS_HOST_ENV_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "host::tests::magic_context_launch_is_explicit_and_strips_supervised_identity",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("SUBC_MODULE_ID", "supervised-harness")
            .env("SUBC_TEST_SECRET", "not-an-opencode-identity")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let fixture = Fixture::new(serde_json::json!({}));
    let mc = MagicContextLaunch {
        host_runner: fixture.config.executable.with_file_name("host-runner.js"),
        project_root: fixture.config.executable.parent().unwrap().to_path_buf(),
        connection_file: fixture
            .config
            .executable
            .with_file_name("subc-connection.json"),
        storage_dir: fixture.config.executable.with_file_name("mc-store"),
        config_path: fixture
            .config
            .executable
            .with_file_name("magic-context.jsonc"),
    };
    fs::write(&mc.host_runner, "export const fixture = true;").unwrap();
    fs::write(&mc.config_path, "{}").unwrap();
    let plugin = fixture.config.executable.with_file_name("plugin.mjs");
    fs::write(&plugin, "export default async () => ({});").unwrap();
    let mut host = start_managed(
        fixture.config.clone(),
        BridgeLaunch {
            plugin,
            url: "http://127.0.0.1:12345".into(),
            token: "fixture-only".into(),
            providers: serde_json::json!({}),
            magic_context: Some(mc.clone()),
            native_tools: false,
        },
    )
    .await
    .unwrap();
    let env: serde_json::Value = serde_json::from_slice(
        &fs::read(host.record().unwrap().state_dir.join("captured.json")).unwrap(),
    )
    .unwrap();
    assert!(
        !env.as_object()
            .unwrap()
            .keys()
            .any(|key| key.starts_with("SUBC_")),
        "private OpenCode inherited supervised SUBC identity"
    );
    assert_eq!(
        env["THALAMUS_MAGIC_CONTEXT_HOST_RUNNER"],
        mc.host_runner.to_str().unwrap()
    );
    assert_eq!(
        env["MAGIC_CONTEXT_STORAGE_DIR"],
        mc.storage_dir.to_str().unwrap()
    );
    assert_eq!(
        env["MAGIC_CONTEXT_CONFIG_PATH"],
        mc.config_path.to_str().unwrap()
    );
    assert_ne!(
        env["XDG_CONFIG_HOME"],
        mc.config_path.parent().unwrap().to_str().unwrap()
    );
    host.shutdown().await.unwrap();
}
