#![cfg(target_os = "linux")]
use super::*;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owner_sigkill_stops_a_hung_version_probe() {
    use thalamus_harness::test_support::owner_death;
    let fixture = Fixture::new();
    let Some(ready) = owner_death::run(
        "host::tests::owner_sigkill_stops_a_hung_version_probe",
        &fixture.root,
    ) else {
        return;
    };
    let pid_file = fixture.root.join("version-probe.pid");
    let script = format!("#!/bin/sh\nif [ \"$1\" = --version ]; then\ntrap '' TERM\nprintf '%s' \"$$\" > '{}'\nexec /bin/sleep 8\nfi\nexit 64\n", pid_file.display());
    write_fixture_executable(&fixture.plan.executable, &script, || {});
    let plan = fixture.plan.clone();
    let task = tokio::spawn(async move { start(plan).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let pid = loop {
        if let Ok(text) = fs::read_to_string(&pid_file) {
            if let Ok(pid) = text.parse::<u32>() {
                break pid;
            }
        }
        assert!(
            !task.is_finished(),
            "version probe ended before publication"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "version probe never started"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    owner_death::publish_and_park(&ready, &[read_identity(pid).unwrap().unwrap()]);
}

#[tokio::test]
async fn owner_sigkill_stops_the_private_claude_group() {
    use thalamus_harness::test_support::owner_death;
    let fixture = Fixture::new();
    let Some(ready) = owner_death::run(
        "host::tests::owner_sigkill_stops_the_private_claude_group",
        &fixture.root,
    ) else {
        return;
    };
    fixture.fake("2.1.291 (Claude Code)", "trap '' TERM; exec sleep 8");
    let host = start(fixture.plan.clone()).await.unwrap();
    owner_death::publish_and_park(&ready, std::slice::from_ref(&host.record.process));
}

async fn signal_ack(signal: i32) {
    let fixture = Fixture::new();
    fixture.fake("2.1.291 (Claude Code)", "trap '' TERM; exec sleep 8");
    let host = start(fixture.plan.clone()).await.unwrap();
    let group = host.group.clone();
    thalamus_harness::test_support::assert_supervisor_signal_ack(
        signal,
        |signal| signal_group(&group, signal),
        || {
            group.reap().unwrap();
        },
    );
    stop(host).await.unwrap();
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

struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    plan: LaunchPlan,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let project = root.join("project");
        let mod_dir = root.join("plugin");
        fs::create_dir(&project).unwrap();
        fs::create_dir(&mod_dir).unwrap();
        fs::write(mod_dir.join("original"), "immutable").unwrap();
        let executable = root.join("claude");
        let plan = LaunchPlan {
            executable,
            project_root: project,
            data_dir: root.join("data"),
            session: SessionStart::New(Uuid::new_v4()),
            model: "claude-sonnet-4-5".into(),
            mod_dir,
            mcp_config: json!({"mcpServers": {"thalamus": {"type": "http", "url": "http://127.0.0.1:1234/mcp", "headers": {"Authorization": "Bearer opaque-mcp-token"}}}}),
            settings: json!({"permissions": {"allow": ["Bash"]}}),
            disallowed_tools: vec!["CronCreate".into(), "ScheduleWakeup".into()],
            append_system_prompt: Some("module policy".into()),
            gateway_url: "http://127.0.0.1:1234".into(),
            credential: LaunchCredential::opaque_instance("opaque-instance-token".into()).unwrap(),
        };
        let fixture = Self {
            _temp: temp,
            root,
            plan,
        };
        fixture.fake("2.1.291 (Claude Code)", "while IFS= read -r line; do printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\"}'; done");
        fixture
    }
    fn fake(&self, version: &str, body: &str) {
        let script = format!("#!/bin/bash\nif [ \"$1\" = --version ]; then\n /usr/bin/env > \"$HOME/version-env\"\n printf '%s\\n' '{version}'\n exit 0\nfi\n{body}\n");
        write_fixture_executable(&self.plan.executable, &script, || {});
    }
}

// Write executable fixtures in a separate process, not in the multithreaded test runner.
// Even a CLOEXEC writer can be inherited by a concurrent fork until that child execs,
// causing Linux to reject our exec with ETXTBSY. Waiting for the writer process to exit
// leaves no writable descriptor for another test's child to inherit.
// The callback lets the regression pause an unrelated fork at the publication boundary.
fn write_fixture_executable(path: &Path, script: &str, before_write: impl FnOnce()) {
    before_write();
    let status = std::process::Command::new("/bin/sh")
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
                let mut command = std::process::Command::new("/bin/true");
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
        let status = std::process::Command::new(&executable).status();
        assert!(
            status.as_ref().is_ok_and(|status| status.success()),
            "fixture exec must succeed while an unrelated fork is paused: {status:?}"
        );
        drop(paused_child);
    });
}

#[test]
fn private_environment_is_an_allowlist_and_scrubs_tools() {
    let f = Fixture::new();
    let p = prepare(&f.plan).unwrap();
    let expected = BTreeMap::from([
        ("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()),
        (
            "HOME".into(),
            p.launch_dir.join("home").to_string_lossy().into_owned(),
        ),
        (
            "TMPDIR".into(),
            p.launch_dir.join("tmp").to_string_lossy().into_owned(),
        ),
        (
            "CLAUDE_CONFIG_DIR".into(),
            p.config_dir.to_string_lossy().into_owned(),
        ),
        ("ANTHROPIC_BASE_URL".into(), "http://127.0.0.1:1234".into()),
        (
            "ANTHROPIC_API_KEY".into(),
            "thalamus-dummy-not-an-upstream-credential".into(),
        ),
        (
            "ANTHROPIC_CUSTOM_HEADERS".into(),
            "x-ck-instance: opaque-instance-token".into(),
        ),
        ("CLAUDE_CODE_ENABLE_FUNCTION_HOOKS".into(), "1".into()),
        ("CLAUDE_CODE_SUBPROCESS_ENV_SCRUB".into(), "1".into()),
        ("ENABLE_TOOL_SEARCH".into(), "false".into()),
        ("DISABLE_TELEMETRY".into(), "1".into()),
        ("DISABLE_AUTOUPDATER".into(), "1".into()),
        (
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(),
            "1".into(),
        ),
    ]);
    assert_eq!(
        p.env, expected,
        "launch env must contain only the explicit private allowlist, including scrub"
    );
}

#[test]
fn exact_argv_uses_private_files_and_session_mode() {
    let f = Fixture::new();
    let p = prepare(&f.plan).unwrap();
    let mut expected: Vec<String> = [
        "--output-format",
        "stream-json",
        "--verbose",
        "--input-format",
        "stream-json",
        "--permission-prompt-tool",
        "stdio",
        "--model",
        "claude-sonnet-4-5",
        "--setting-sources=",
        "--strict-mcp-config",
        "--plugin-dir",
    ]
    .map(str::to_owned)
    .into();
    expected.extend([
        p.launch_dir.join("mod").to_string_lossy().into_owned(),
        "--settings".into(),
        p.launch_dir
            .join("settings.json")
            .to_string_lossy()
            .into_owned(),
        "--mcp-config".into(),
        p.launch_dir.join("mcp.json").to_string_lossy().into_owned(),
        "--disallowedTools".into(),
        "CronCreate,ScheduleWakeup".into(),
        "--append-system-prompt".into(),
        "module policy".into(),
        "--session-id".into(),
        f.plan.session.id().to_string(),
    ]);
    assert_eq!(p.arguments, expected);
    let mut resume = f.plan.clone();
    resume.session = SessionStart::Resume(resume.session.id());
    let args = arguments(
        &resume,
        Path::new("/mod"),
        Path::new("/settings"),
        Path::new("/mcp"),
    );
    assert_eq!(
        &args[args.len() - 2..],
        &["--resume".to_owned(), resume.session.id().to_string()]
    );
}

#[test]
fn credentials_are_only_in_private_config_not_argv_or_records() {
    let f = Fixture::new();
    let p = prepare(&f.plan).unwrap();
    for secret in [
        "opaque-instance-token",
        "opaque-mcp-token",
        "thalamus-dummy-not-an-upstream-credential",
    ] {
        assert!(
            !p.arguments.iter().any(|a| a.contains(secret)),
            "credential must not appear in argv"
        );
    }
    for name in ["settings.json", "mcp.json"] {
        let path = p.launch_dir.join(name);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let settings: Value =
        serde_json::from_slice(&fs::read(p.launch_dir.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["disableBundledSkills"], true);
    assert_eq!(
        settings["enabledPlugins"],
        json!({"cc-plugin-agents-md@builtin":false,"cc-plugin-plugin-authoring@builtin":false})
    );
    assert!(settings.get("apiKeyHelper").is_none());
    let mcp = fs::read_to_string(p.launch_dir.join("mcp.json")).unwrap();
    assert!(mcp.contains("opaque-mcp-token"));
    assert!(!fs::read_to_string(p.launch_dir.join("settings.json"))
        .unwrap()
        .contains("opaque-instance-token"));
}

#[test]
fn mod_copy_keeps_source_directory_immutable() {
    let f = Fixture::new();
    let p = prepare(&f.plan).unwrap();
    fs::write(p.launch_dir.join("mod/tsconfig.json"), "generated").unwrap();
    fs::create_dir(p.launch_dir.join("mod/.claude-plugin")).unwrap();
    fs::create_dir(p.launch_dir.join("mod/.claude-plugin/types")).unwrap();
    assert_eq!(
        fs::read_to_string(f.plan.mod_dir.join("original")).unwrap(),
        "immutable"
    );
    assert_eq!(fs::read_dir(&f.plan.mod_dir).unwrap().count(), 1);
}

#[test]
fn launch_rejects_credential_helpers_and_header_injection() {
    let mut f = Fixture::new();
    f.plan.settings["apiKeyHelper"] = json!("cat secret");
    assert!(validate(&f.plan).is_err());
    assert!(LaunchCredential::opaque_instance("foo\nx-api-key: secret".into()).is_err());
}

#[tokio::test]
async fn version_gate_accepts_only_pinned_output_in_private_env() {
    let f = Fixture::new();
    let p = prepare(&f.plan).unwrap();
    check_version(&p).await.unwrap();
    let env = fs::read_to_string(p.launch_dir.join("home/version-env")).unwrap();
    for (key, value) in &p.env {
        assert!(env.lines().any(|line| line == format!("{key}={value}")));
    }
    for key in std::env::vars().map(|(k, _)| k) {
        if !p.env.contains_key(&key) && !["PWD", "SHLVL", "_"].contains(&key.as_str()) {
            assert!(
                !env.lines().any(|line| line.starts_with(&format!("{key}="))),
                "inherited {key}"
            );
        }
    }
    for version in [
        "2.1.290 (Claude Code)",
        "2.1.292 (Claude Code)",
        "2.1.291",
        "junk 2.1.291 (Claude Code)",
    ] {
        f.fake(version, "exit 0");
        assert!(
            matches!(check_version(&p).await, Err(HostError::VersionRefused(_))),
            "must refuse {version}"
        );
    }
}

#[tokio::test]
async fn resume_requires_the_project_session_jsonl() {
    let mut f = Fixture::new();
    f.plan.session = SessionStart::Resume(f.plan.session.id());
    assert!(matches!(
        start(f.plan.clone()).await,
        Err(HostError::MissingSession(_))
    ));
    let path = session_file(
        &f.plan.data_dir.join("claude/config"),
        &f.plan.project_root,
        f.plan.session.id(),
    );
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "{\"type\":\"user\"}\n").unwrap();
    let child = start(f.plan.clone()).await.unwrap();
    assert!(child.record.arguments.contains(&"--resume".into()));
    stop(child).await.unwrap();
}

#[tokio::test]
async fn record_is_durable_before_admission_and_live_owner_is_retained() {
    let f = Fixture::new();
    let child = start(f.plan.clone()).await.unwrap();
    let path = record_path(&f.plan.data_dir.join("processes"), &child.record);
    let persisted: ProcessRecord = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(persisted.process, child.record.process);
    assert_eq!(persisted.owner.pid, std::process::id());
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(!fs::read_to_string(path)
        .unwrap()
        .contains("opaque-instance-token"));
    let report = sweep(f.plan.data_dir.join("processes")).await.unwrap();
    assert_eq!((report.orphans.len(), report.removed), (0, 0));
    assert!(matches!(
        start(f.plan.clone()).await,
        Err(HostError::ActiveSession(_))
    ));
    stop(child).await.unwrap();
}

struct ChildGuard(std::process::Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        // Kill the owned test process group on drop, including when an assertion panics.
        // These test helpers never spawn Claude shell tools, so this cannot strand tools.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn stubborn_child() -> (ChildGuard, ProcessIdentity, tempfile::TempDir) {
    let temp = tempfile::tempdir().unwrap();
    let ready = temp.path().join("ready");
    let child = std::process::Command::new("/bin/bash")
        .arg("-c")
        .arg("trap '' TERM; echo ready > \"$1\"; while :; do read -r -t 0.1 line || :; done")
        .arg("fake")
        .arg(&ready)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .unwrap();
    let child = ChildGuard(child);
    let deadline = Instant::now() + Duration::from_secs(3);
    while !ready.exists() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    let process = read_identity(child.0.id()).unwrap().unwrap();
    (child, process, temp)
}

#[test]
fn identity_checked_signals_refuse_reused_pid() {
    let (_child, process, _temp) = stubborn_child();
    let mut stale = process.clone();
    stale.start.push_str("-reused");
    assert!(matches!(
        signal_checked(&stale, identity::TERM),
        Err(HostError::IdentityMismatch(_))
    ));
    assert_eq!(read_identity(process.pid).unwrap().unwrap(), process);
}

#[test]
fn stop_ladder_closes_stdin_then_terms_then_kills() {
    let (mut child, process, _temp) = stubborn_child();
    let mut events = vec!["stdin"];
    drop(child.0.stdin.take());
    let result = stop_ladder(
        process.pid,
        true,
        || Ok(read_identity(process.pid)?.is_some()),
        |signal| {
            events.push(if signal == identity::TERM {
                "term"
            } else {
                "kill"
            });
            signal_checked(&process, signal)
        },
        Duration::from_millis(30),
        Duration::from_millis(30),
    )
    .unwrap();
    assert_eq!(
        events,
        ["stdin", "term", "kill"],
        "stop ladder must send TERM before KILL"
    );
    assert_eq!(result, StopStep::Killed);
}

#[tokio::test]
async fn idle_stdin_eof_stops_without_signals() {
    let f = Fixture::new();
    let child = start(f.plan.clone()).await.unwrap();
    let group = child.group.clone();
    assert!(matches!(
        stop(child).await.unwrap(),
        StopStep::StdinClosed | StopStep::AlreadyGone
    ));
    assert_group_signals_precede_reap(&group);
}

/// Every group signal reached the kernel while the child was still unreaped, and the stop
/// ended with the reap: a signal attempted after the reap shows up as `RefusedAfterReap`.
fn assert_group_signals_precede_reap(group: &identity::OwnedProcess) {
    let journal = group.journal();
    assert_eq!(
        journal.last(),
        Some(&identity::ProcessEvent::Reaped),
        "the stop must end with the reap: {journal:?}"
    );
    assert!(
        journal[..journal.len() - 1]
            .iter()
            .all(|event| matches!(event, identity::ProcessEvent::Signalled(_))),
        "every group signal must come before the reap: {journal:?}"
    );
    assert!(
        journal.contains(&identity::ProcessEvent::Signalled(identity::KILL)),
        "the stop must end the group with KILL: {journal:?}"
    );
}

#[test]
fn sweep_reports_busy_dead_owner_orphan_without_signalling() {
    let f = Fixture::new();
    let p = prepare(&f.plan).unwrap();
    let (mut child, process, _temp) = stubborn_child();
    drop(child.0.stdin.take());
    let mut owner = read_identity(std::process::id()).unwrap().unwrap();
    owner.start.push_str("-dead-owner");
    let record = ProcessRecord {
        module: MODULE.into(),
        schema: 1,
        launch: Uuid::new_v4(),
        process: process.clone(),
        owner,
        executable: p.executable,
        working_dir: p.project_root,
        session_id: p.session_id,
        launch_dir: p.launch_dir,
        config_dir: p.config_dir,
        arguments: p.arguments,
    };
    let path = record_path(&p.inventory_dir, &record);
    persist_record(&path, &record).unwrap();
    // Recovery has no launch authority over a dead owner's child: it reports the orphan,
    // keeps its record, and signals nothing.
    let report = sweep_sync(&p.inventory_dir).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        read_identity(process.pid).unwrap().as_ref(),
        Some(&process),
        "recovery signalled the orphan"
    );
    assert_eq!(report.orphans.len(), 1, "{report:?}");
    assert!(report.orphans[0].alive);
    assert_eq!(report.orphans[0].recorded, process);
    assert!(path.exists(), "the record is the evidence and must stay");
    drop(child);
    let report = sweep_sync(&p.inventory_dir).unwrap();
    assert_eq!((report.orphans.len(), report.removed), (0, 1));
    assert!(!path.exists());
}

#[test]
fn sweep_refuses_foreign_and_reused_identity_records() {
    let f = Fixture::new();
    let p = prepare(&f.plan).unwrap();
    let (_child, process, _temp) = stubborn_child();
    let mut owner = read_identity(std::process::id()).unwrap().unwrap();
    owner.start.push_str("-dead-owner");
    let mut record = ProcessRecord {
        module: "another-module".into(),
        schema: 1,
        launch: Uuid::new_v4(),
        process: process.clone(),
        owner,
        executable: p.executable,
        working_dir: p.project_root,
        session_id: p.session_id,
        launch_dir: p.launch_dir,
        config_dir: p.config_dir,
        arguments: p.arguments,
    };
    let path = record_path(&p.inventory_dir, &record);
    persist_record(&path, &record).unwrap();
    assert_eq!(
        sweep_sync(&p.inventory_dir).unwrap().refused.as_slice(),
        std::slice::from_ref(&path)
    );
    fs::remove_file(&path).unwrap();
    record.module = MODULE.into();
    record.process.start.push_str("-reused");
    persist_record(&path, &record).unwrap();
    assert_eq!(sweep_sync(&p.inventory_dir).unwrap().refused, [path]);
    assert_eq!(read_identity(process.pid).unwrap().unwrap(), process);
}

async fn send_json(stdin: &mut ChildStdin, value: Value) {
    let mut bytes = serde_json::to_vec(&value).unwrap();
    bytes.push(b'\n');
    stdin.write_all(&bytes).await.unwrap();
}
fn user_message(text: &str) -> Value {
    json!({"type":"user", "uuid": Uuid::new_v4(), "session_id":"", "parent_tool_use_id":null,
        "message":{"role":"user", "content":text}})
}
async fn next_frame(lines: &mut tokio::io::Lines<BufReader<ChildStdout>>) -> Value {
    let line = tokio::time::timeout(Duration::from_secs(30), lines.next_line())
        .await
        .expect("Claude Code frame deadline")
        .unwrap()
        .expect("Claude Code stdout ended");
    serde_json::from_str(&line).unwrap()
}
fn tree_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                out.insert(path.strip_prefix(root).unwrap().to_owned(), Vec::new());
                visit(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    fs::read(&path).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

/// Reports what a failed live assertion left running. A record read back from disk and a tool
/// PID another process wrote are not proof that this test created those processes, so they are
/// never signalled.
struct LiveCleanup(PathBuf);
impl Drop for LiveCleanup {
    fn drop(&mut self) {
        if let Ok(entries) = fs::read_dir(self.0.join("processes")) {
            for entry in entries.flatten() {
                if let Ok(bytes) = fs::read(entry.path()) {
                    if let Ok(record) = serde_json::from_slice::<ProcessRecord>(&bytes) {
                        if read_identity(record.process.pid)
                            .is_ok_and(|current| current.as_ref() == Some(&record.process))
                        {
                            eprintln!("Claude Code host left running: {:?}", record.process);
                        }
                    }
                }
            }
        }
        if let Ok(pid) = fs::read_to_string(self.0.join("tool-started")) {
            eprintln!(
                "Claude Code tool process {} may be left running",
                pid.trim()
            );
        }
    }
}

async fn busy_owner(path: &Path) {
    let config: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let data = PathBuf::from(config["data"].as_str().unwrap());
    let plan = LaunchPlan {
        executable: config["bin"].as_str().unwrap().into(),
        project_root: config["project"].as_str().unwrap().into(),
        data_dir: data.clone(),
        session: SessionStart::New(Uuid::parse_str(config["session"].as_str().unwrap()).unwrap()),
        model: "claude-sonnet-4-5".into(),
        mod_dir: config["mod"].as_str().unwrap().into(),
        mcp_config: json!({"mcpServers":{}}),
        settings: json!({"permissions":{"allow":["Bash"]}}),
        disallowed_tools: vec![],
        append_system_prompt: None,
        gateway_url: config["url"].as_str().unwrap().into(),
        credential: LaunchCredential::opaque_instance("opaque-live-instance".into()).unwrap(),
    };
    let mut host = start(plan).await.unwrap();
    let marker = data.join("tool-started");
    send_json(
        &mut host.stdin,
        user_message(&format!(
            "MARK_BASH<<echo $$ > '{}'; sleep 45>>",
            marker.display()
        )),
    )
    .await;
    let mut lines = BufReader::new(host.stdout).lines();
    loop {
        let frame = next_frame(&mut lines).await;
        if frame["type"] == "control_request" {
            assert_eq!(frame["request"]["subtype"], "can_use_tool");
            send_json(
                &mut host.stdin,
                json!({"type":"control_response", "response":{
                "subtype":"success", "request_id":frame["request_id"],
                "response":{"behavior":"allow", "updatedInput":frame["request"]["input"]}}}),
            )
            .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires THALAMUS_CLAUDE_BIN pointing at Claude Code 2.1.291 and local Node; private fake-provider smoke"]
async fn real_claude_private_host_init_eof_and_busy_owner_sweep() {
    // Re-exec as a separate process that launches Claude. Killing that actual owner closes
    // Claude's stdin and ends the task waiting for its exit, leaving only the durable record.
    if let Ok(path) = std::env::var("THALAMUS_CLAUDE_HOST_OWNER_JSON") {
        busy_owner(Path::new(&path)).await;
        return;
    }
    let mut f = Fixture::new();
    f.plan.executable = std::env::var_os("THALAMUS_CLAUDE_BIN")
        .expect("set THALAMUS_CLAUDE_BIN")
        .into();
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    f.plan.mod_dir = repo.join("claude-plugin/thalamus");
    f.plan.mcp_config = json!({"mcpServers":{}});
    f.plan.disallowed_tools.clear();
    f.plan.append_system_prompt = None;
    let before = tree_snapshot(&f.plan.mod_dir);
    let provider_script = f.root.join("provider.mjs");
    fs::write(&provider_script, format!(
        "import {{ startFakeProvider }} from '{}';\nconst p = await startFakeProvider();\nconsole.log(p.url);\nprocess.on('SIGTERM', async () => {{ await p.close(); process.exit(0); }});\n",
        repo.join("probes/claude-code/fake_provider.mjs").display())).unwrap();
    let node =
        std::env::var_os("THALAMUS_NODE_BIN").unwrap_or_else(|| "/opt/homebrew/bin/node".into());
    let mut provider = Command::new(node)
        .arg(&provider_script)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut provider_lines = BufReader::new(provider.stdout.take().unwrap()).lines();
    f.plan.gateway_url = provider_lines.next_line().await.unwrap().unwrap();
    assert!(
        !f.plan.gateway_url.ends_with(":8378"),
        "live smoke must never use the operator gateway"
    );
    let _cleanup = LiveCleanup(f.plan.data_dir.clone());
    let mut host = start(f.plan.clone()).await.unwrap();
    send_json(&mut host.stdin, user_message("HOST_INIT hello")).await;
    let record = host.record.clone();
    let mut lines = BufReader::new(host.stdout).lines();
    let mut init = None;
    loop {
        let frame = next_frame(&mut lines).await;
        if frame["type"] == "system" && frame["subtype"] == "init" {
            init = Some(frame.clone());
        }
        if frame["type"] == "result" {
            assert_eq!(frame["is_error"], false, "{frame}");
            assert!(frame["result"].as_str().unwrap().contains("HOST_INIT"));
            break;
        }
    }
    let init = init.expect("system:init");
    assert_eq!(
        init["plugins"].as_array().unwrap().len(),
        1,
        "managed settings or extra plugins are not admitted: {init}"
    );
    assert_eq!(init["plugins"][0]["name"], "thalamus");
    assert_eq!(init["plugins"][0]["source"], "thalamus@inline");
    assert!(init["skills"]
        .as_array()
        .unwrap()
        .iter()
        .all(|skill| skill == "doctor"));
    let started = Instant::now();
    drop(host.stdin);
    let status = tokio::time::timeout(Duration::from_secs(2), host.exit)
        .await
        .expect("idle stdin EOF exit")
        .unwrap();
    assert!(status.success());
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(read_identity(record.process.pid).unwrap().is_none());
    drop(lines);

    let owner_config = f.root.join("owner.json");
    write_private_json(&owner_config, &json!({"bin": f.plan.executable, "project":f.plan.project_root,
        "data":f.plan.data_dir, "mod":f.plan.mod_dir, "url":f.plan.gateway_url, "session":Uuid::new_v4()})).unwrap();
    let mut owner = ChildGuard(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "host::tests::real_claude_private_host_init_eof_and_busy_owner_sweep",
                "--nocapture",
            ])
            .env_clear()
            .env("THALAMUS_CLAUDE_HOST_OWNER_JSON", &owner_config)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .process_group(0)
            .spawn()
            .unwrap(),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !f.plan.data_dir.join("tool-started").exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "busy shell never started"
        );
        assert!(
            owner.0.try_wait().unwrap().is_none(),
            "owner failed before busy shell"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let inventory = f.plan.data_dir.join("processes");
    let path = fs::read_dir(&inventory)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let orphan: ProcessRecord = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    owner.0.kill().unwrap();
    owner.0.wait().unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        read_identity(orphan.process.pid).unwrap().as_ref(),
        Some(&orphan.process),
        "busy Claude must actually outlive its owner"
    );
    let report = sweep(inventory).await.unwrap();
    assert_eq!(
        report.orphans.len(),
        1,
        "sweep must find and report the busy owner-death orphan"
    );
    assert!(report.orphans[0].alive);
    assert!(report.refused.is_empty());
    assert!(path.exists(), "the record is the evidence and must stay");
    // This test started the owner, whose launch recorded the orphan's creation identity; that
    // record lets the test, not recovery, stop the orphan after rechecking its start time.
    assert!(identity::signal_process(&orphan.process, identity::TERM).unwrap());
    assert_eq!(
        tree_snapshot(&f.plan.mod_dir),
        before,
        "the repository mod tree must be unchanged, including generated types"
    );
    provider.kill().await.unwrap();
    provider.wait().await.unwrap();
}
