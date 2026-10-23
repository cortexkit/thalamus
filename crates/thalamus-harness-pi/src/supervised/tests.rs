use super::*;
use std::os::unix::fs::{symlink, PermissionsExt};

struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    config: host::HostConfig,
    bridge: host::BridgeLaunch,
}

impl Fixture {
    fn new(options: Value) -> Self {
        Self::new_with_before_node_write(options, || {})
    }

    fn new_with_before_node_write(options: Value, before_node_write: impl FnOnce()) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        fs::create_dir(root.join("bin")).unwrap();
        fs::create_dir(root.join("project")).unwrap();
        let bin = root.join("bin");
        fs::write(bin.join("pi.py"), include_str!("fake_pi.py")).unwrap();
        fs::write(
            bin.join("session.json"),
            include_str!("fixtures/session.json"),
        )
        .unwrap();
        fs::write(bin.join("state.json"), include_str!("fixtures/state.json")).unwrap();
        fs::write(bin.join("options.json"), options.to_string()).unwrap();
        let node = format!("#!/bin/sh\nif [ \"$#\" = 1 ] && [ \"$1\" = --version ]; then exec /usr/bin/python3 '{}' --node-version; fi\nexec /usr/bin/python3 \"$@\"\n", bin.join("pi.py").display());
        // Keep writable executable descriptors out of the test runner: another test's
        // fork can inherit one before exec, and Linux then refuses to run this shim
        // with "text file busy" (ETXTBSY).
        thalamus_harness::test_support::write_fixture_executable(
            &bin.join("node"),
            &node,
            before_node_write,
        );
        let extension = root.join("extension.mjs");
        fs::write(&extension, "export default () => {};\n").unwrap();
        let config = host::HostConfig {
            executable: bin.join("pi.py"),
            node: bin.join("node"),
            project_dir: root.join("project"),
            launch_dir: root.join("unused-launch"),
            session_dir: root.join("unused-sessions"),
            inventory_dir: root.join("inventory"),
            provider: "fixture".into(),
            model: "fixture-model".into(),
            models: json!({}),
            system: None,
            disabled_builtins: vec![],
            retry: None,
        };
        let bridge = host::BridgeLaunch {
            extension,
            url: "http://127.0.0.1:9".into(),
            token: "fixture-secret".into(),
        };
        Self {
            _temp: temp,
            root,
            config,
            bridge,
        }
    }

    async fn start(&self) -> Result<PiSessionDriver, Error> {
        PiSessionDriver::start(
            self.config.clone(),
            "bound-native".into(),
            self.root.join("private"),
            self.bridge.clone(),
            Duration::from_secs(1),
        )
        .await
    }

    fn json(&self, path: &str) -> Value {
        serde_json::from_slice(&fs::read(self.root.join(path)).unwrap()).unwrap()
    }

    fn commands(&self) -> Vec<String> {
        fs::read_to_string(self.root.join("bin/commands.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["type"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    fn write_header(&self, name: &str, update: Value) {
        let sessions = self.root.join("private/sessions");
        fs::create_dir_all(&sessions).unwrap();
        let mut header: Value =
            serde_json::from_str(include_str!("fixtures/session.json")).unwrap();
        header["cwd"] = json!(self.config.project_dir);
        for (k, v) in update.as_object().unwrap() {
            header[k] = v.clone();
        }
        fs::write(sessions.join(name), format!("{header}\n")).unwrap();
    }
}

fn refused<T>(result: Result<T, Error>, name: &str) {
    match result {
        Err(Error::Refused(actual)) => assert_eq!(actual, name),
        Err(e) => panic!("expected {name}, got {e}"),
        Ok(_) => panic!("guard accepted {name}"),
    }
}

#[tokio::test]
async fn binding_drift_refuses_before_restart_probe() {
    let f = Fixture::new(json!({}));
    f.start().await.unwrap().shutdown().await.unwrap();
    let mut binding = f.json("private/binding.json");
    binding["harness"] = json!("opencode");
    fs::write(f.root.join("private/binding.json"), binding.to_string()).unwrap();
    refused(f.start().await, "binding_drift");
    assert_eq!(
        fs::read_to_string(f.root.join("bin/actions.jsonl"))
            .unwrap()
            .lines()
            .count(),
        3
    );
}

#[tokio::test]
async fn binding_precedes_external_actions_and_private_launch_is_isolated() {
    let f = Fixture::new(json!({}));
    // Project settings enable compaction and warming; the managed isolation flags
    // must prevent Pi from trusting those overrides.
    fs::create_dir(f.config.project_dir.join(".pi")).unwrap();
    fs::write(
        f.config.project_dir.join(".pi/settings.json"),
        r#"{"compaction":{"enabled":true},"cacheWarming":"streaming"}"#,
    )
    .unwrap();
    let driver = f.start().await.unwrap();
    let binding = driver.binding();
    assert_eq!(binding.harness, "pi");
    assert_eq!(binding.generation, 1);
    assert_eq!(
        binding.exact_session_file,
        Some(binding.session_dir.join("pi-selected.jsonl"))
    );
    assert!(
        !binding.exact_session_file.as_ref().unwrap().exists(),
        "module must not write Pi's session file"
    );
    let actions = fs::read_to_string(f.root.join("bin/actions.jsonl")).unwrap();
    assert_eq!(actions.lines().count(), 3);
    for line in actions.lines() {
        let action: Value = serde_json::from_str(line).unwrap();
        assert_eq!(
            action["binding"]["harness"], "pi",
            "binding was not durable before external action"
        );
        assert_eq!(action["binding"]["native_session_id"], "bound-native");
    }
    let launch = f.json("bin/launch.json");
    let args: Vec<String> = serde_json::from_value(launch["argv"].clone()).unwrap();
    for flag in [
        "--no-extensions",
        "--extension",
        "--no-approve",
        "--no-skills",
        "--no-mcp",
        "--no-context-files",
        "--no-prompt-templates",
    ] {
        assert!(
            args.iter().any(|arg| arg == flag),
            "missing private launch flag {flag}"
        );
    }
    assert_eq!(
        args.iter()
            .filter(|arg| arg.as_str() == "--extension")
            .count(),
        1
    );
    for flag in ["--continue", "--resume", "--session"] {
        assert!(!args.iter().any(|arg| arg == flag));
    }
    let env = launch["env"].as_object().unwrap();
    for (name, leaf) in [
        ("HOME", "home"),
        ("TMPDIR", "tmp"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_DATA_HOME", "data"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_RUNTIME_DIR", "runtime"),
        ("PI_CODING_AGENT_DIR", "agent"),
    ] {
        let path = f.root.join("private/launch-1").join(leaf);
        assert_eq!(env[name], json!(path), "private root missing for {name}");
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    let allowed = [
        "PATH",
        "HOME",
        "TMPDIR",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_RUNTIME_DIR",
        "PI_CODING_AGENT_DIR",
        "PI_OFFLINE",
        "PI_SKIP_VERSION_CHECK",
        "PI_TELEMETRY",
        "THALAMUS_PI_LIFECYCLE_GENERATION",
        "THALAMUS_PI_VERSION",
        "THALAMUS_BRIDGE_URL",
        "THALAMUS_BRIDGE_TOKEN_FD",
        "PWD",
        "OLDPWD",
        "SHLVL",
        "_",
        "LC_CTYPE",
    ];
    // The fake host runs under /usr/bin/python3. On macOS that is the Command Line Tools
    // shim, which adds these keys to its own environment before the fake records it; the
    // launch never sets them, so they say nothing about what the module passed.
    let interpreter_added: &[&str] = if cfg!(target_os = "macos") {
        &[
            "CPATH",
            "LIBRARY_PATH",
            "MANPATH",
            "SDKROOT",
            "__CF_USER_TEXT_ENCODING",
        ]
    } else {
        &[]
    };
    for key in env.keys() {
        assert!(
            allowed.contains(&key.as_str()) || interpreter_added.contains(&key.as_str()),
            "inherited environment: {key}"
        );
    }
    assert!(!serde_json::to_string(env)
        .unwrap()
        .contains("fixture-secret"));
    let settings = f.json("private/launch-1/agent/settings.json");
    assert_eq!(
        settings,
        json!({"compaction":{"enabled":false},"retry":{"enabled":false},"cacheWarming":"off","steeringMode":"all"}),
        "managed settings are not fixed"
    );
    assert_eq!(
        fs::metadata(f.root.join("private/binding.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    refused(f.start().await, "session_already_owned");
    driver.shutdown().await.unwrap();
    assert_eq!(
        fs::read_to_string(f.root.join("bin/eof")).unwrap(),
        "clean EOF"
    );
}

#[test]
#[cfg(target_os = "linux")]
fn node_fixture_executes_while_an_unrelated_child_waits_to_exec() {
    use std::process::Command;

    std::thread::scope(|scope| {
        let mut paused_child = None;
        let f = Fixture::new_with_before_node_write(json!({}), || {
            paused_child = Some(pause_unrelated_child_before_exec(scope));
        });
        // The shim must be executable before another test's fork reaches exec, even
        // if that fork overlapped fixture creation and inherited the runner's fds.
        let status = Command::new(&f.config.node).args(["-c", "pass"]).status();
        assert!(
            status.as_ref().is_ok_and(|status| status.success()),
            "node fixture must execute while an unrelated fork is paused: {status:?}"
        );
        drop(paused_child);
    });
}

#[cfg(target_os = "linux")]
fn pause_unrelated_child_before_exec<'scope, 'env>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
) -> (
    std::io::PipeWriter,
    std::thread::ScopedJoinHandle<'scope, ()>,
) {
    use std::{io, os::fd::AsRawFd, os::unix::process::CommandExt, process::Command};

    let (mut ready, notify) = io::pipe().unwrap();
    let (resume, release) = io::pipe().unwrap();
    let release_fd = release.as_raw_fd();
    let child = scope.spawn(move || {
        let notify_fd = notify.as_raw_fd();
        let resume_fd = resume.as_raw_fd();
        let mut command = Command::new("/bin/true");
        // Only async-signal-safe syscalls run before exec. Closing the release pipe
        // also lets the child proceed when an assertion unwinds the test.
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
    io::Read::read_exact(&mut ready, &mut [0u8]).unwrap();
    (release, child)
}

#[test]
#[cfg(target_os = "linux")]
fn shutdown_releases_ownership_before_an_unrelated_child_execs() {
    const ISOLATED: &str = "THALAMUS_PI_TEST_OWNERSHIP_ISOLATED";
    const DONE: &str = "isolated ownership restart completed";
    if std::env::var(ISOLATED).as_deref() != Ok("1") {
        // A paused fork also retains stdin writers from other tests and prevents EOF.
        // Re-exec first so this deliberately long-lived fork affects only its own Pi.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "supervised::tests::shutdown_releases_ownership_before_an_unrelated_child_execs",
                "--test-threads=1",
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains(DONE),
            "isolated ownership regression failed ({}):\n{stdout}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let f = Fixture::new(json!({}));
    let first = runtime.block_on(f.start()).unwrap();
    std::thread::scope(|scope| {
        // This fork inherits the open owner.lock description but never owns the session.
        let paused_child = pause_unrelated_child_before_exec(scope);
        runtime.block_on(async {
            refused(f.start().await, "session_already_owned");
            first.shutdown().await.unwrap();
            let second = f.start().await.unwrap();
            assert_eq!(second.binding().generation, 2);
            second.shutdown().await.unwrap();
        });
        drop(paused_child);
    });
    println!("{DONE}");
}

#[tokio::test]
async fn no_file_restarts_bound_id_and_one_file_reopens_exact_path() {
    let f = Fixture::new(json!({}));
    let first = f.start().await.unwrap();
    first.shutdown().await.unwrap();
    let second = f.start().await.unwrap();
    assert_eq!(second.binding().generation, 2);
    assert!(f.json("bin/launch.json")["argv"]
        .as_array()
        .unwrap()
        .contains(&json!("--session-id")));
    second.shutdown().await.unwrap();
    // The child, not the module, supplies the first real session file.
    fs::write(f.root.join("bin/options.json"), r#"{"write_session":true}"#).unwrap();
    let third = f.start().await.unwrap();
    let exact = third.binding().exact_session_file.clone().unwrap();
    let bytes = fs::read(&exact).unwrap();
    third.shutdown().await.unwrap();
    let fourth = f.start().await.unwrap();
    let args = f.json("bin/launch.json")["argv"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        args.windows(2)
            .any(|w| w == [json!("--session"), json!(exact)]),
        "restart did not select the exact file"
    );
    assert!(!args.contains(&json!("--session-id")));
    assert_eq!(
        fs::read(exact).unwrap(),
        bytes,
        "driver rewrote native history"
    );
    fourth.shutdown().await.unwrap();
}

#[tokio::test]
async fn header_id_mismatch_is_refused_before_external_action() {
    let f = Fixture::new(json!({}));
    f.write_header("other.jsonl", json!({"id":"wrong-native"}));
    refused(f.start().await, "session_header_id");
    assert!(!f.root.join("bin/actions.jsonl").exists());
}

#[tokio::test]
async fn corrupt_ambiguous_foreign_and_symlink_headers_are_refused() {
    for (kind, expected) in [
        ("corrupt", "session_header_corrupt"),
        ("version", "session_header_corrupt"),
        ("cwd", "session_header_cwd"),
        ("two", "session_ambiguous"),
        ("symlink", "session_header_corrupt"),
    ] {
        let f = Fixture::new(json!({}));
        f.write_header("one.jsonl", json!({}));
        let one = f.root.join("private/sessions/one.jsonl");
        match kind {
            "corrupt" => fs::write(&one, "not json\n").unwrap(),
            "version" => f.write_header("one.jsonl", json!({"version":2})),
            "cwd" => f.write_header("one.jsonl", json!({"cwd": f.root})),
            "two" => f.write_header("two.jsonl", json!({})),
            "symlink" => {
                fs::rename(&one, f.root.join("foreign.jsonl")).unwrap();
                symlink(f.root.join("foreign.jsonl"), one).unwrap();
            }
            _ => unreachable!(),
        }
        refused(f.start().await, expected);
        assert!(!f.root.join("bin/actions.jsonl").exists());
    }
}

#[tokio::test]
async fn resolved_header_cwd_is_accepted() {
    let f = Fixture::new(json!({}));
    symlink(&f.config.project_dir, f.root.join("project-alias")).unwrap();
    f.write_header("one.jsonl", json!({"cwd":f.root.join("project-alias")}));
    f.start().await.unwrap().shutdown().await.unwrap();
}

#[tokio::test]
async fn wrong_pi_and_node_versions_never_launch_rpc() {
    for options in [
        json!({"pi_version":"1.2.9"}),
        json!({"node_version":"v24.20.0"}),
    ] {
        let f = Fixture::new(options);
        assert!(
            matches!(
                f.start().await,
                Err(Error::Host(host::HostError::VersionRefused(_)))
            ),
            "wrong version was accepted"
        );
        assert!(!f.root.join("bin/launch.json").exists());
    }
}

#[tokio::test]
async fn extension_proof_is_required_before_admission() {
    for (options, expected) in [
        (json!({"missing_extension":true}), "extension_missing"),
        (json!({"hello":{"version":"0"}}), "extension_version"),
        (json!({"hello":{"generation":"0"}}), "extension_identity"),
        (json!({"hello":{"capabilities":{}}}), "extension_incapable"),
        (json!({"state":{"sessionId":"other"}}), "session_identity"),
        (
            json!({"state":{"sessionFile":"/tmp/foreign.jsonl"}}),
            "session_path_mismatch",
        ),
    ] {
        let f = Fixture::new(options);
        refused(f.start().await, expected);
        assert!(!f.commands().iter().any(|c| c == "prompt"));
        assert!(
            f.root.join("bin/eof").exists(),
            "startup refusal did not stop child"
        );
    }
}

#[tokio::test]
async fn effective_settings_drift_refuses_admission_and_global_drift_refuses_boundary() {
    let safe = json!({"compaction":{"enabled":false},"retry":{"enabled":false},"cacheWarming":"off","steeringMode":"all"});
    for (key, value) in [
        ("compaction", json!({"enabled":true})),
        ("retry", json!({"enabled":true})),
        ("cacheWarming", json!("streaming")),
        ("steeringMode", json!("one-at-a-time")),
    ] {
        let mut drift = safe.clone();
        drift[key] = value;
        for location in ["effective_settings", "global_settings"] {
            let mut hello = json!({});
            hello[location] = drift.clone();
            let f = Fixture::new(json!({"hello":hello}));
            refused(f.start().await, "settings_drift");
        }
    }
    let f = Fixture::new(json!({}));
    let driver = f.start().await.unwrap();
    let mut drift = safe;
    drift["cacheWarming"] = json!("idle");
    fs::write(
        driver.host.record().agent_dir.join("settings.json"),
        drift.to_string(),
    )
    .unwrap();
    refused(driver.assert_settings().await, "settings_drift");
    refused(driver.shutdown().await, "settings_drift");
    assert!(f.root.join("bin/eof").exists());
}

#[tokio::test]
async fn clear_is_acknowledged_before_abort_and_idle_is_required() {
    let f = Fixture::new(json!({}));
    let driver = f.start().await.unwrap();
    driver.abort_and_drain().await.unwrap();
    let commands = f.commands();
    assert!(
        commands
            .windows(3)
            .any(|c| c == ["clear_queue", "abort", "get_state"]),
        "clear/abort/idle ordering changed"
    );
    driver.shutdown().await.unwrap();
    for (options, expected) in [
        (json!({"refuse":"clear_queue"}), "rpc_command_refused"),
        (json!({"refuse":"abort"}), "rpc_command_refused"),
        (json!({"state":{"isStreaming":true}}), "abort_not_idle"),
    ] {
        let f = Fixture::new(options);
        let driver = f.start().await.unwrap();
        refused(driver.abort_and_drain().await, expected);
        if expected == "rpc_command_refused"
            && f.commands().contains(&"clear_queue".into())
            && !f.commands().contains(&"abort".into())
        {
            assert_eq!(f.commands().last().unwrap(), "clear_queue");
        }
        let _ = driver.shutdown().await;
        assert!(f.root.join("bin/eof").exists());
    }
}

// Cargo-selected wrappers let the mutation runner run a named Node test against
// the extension source.
// They exercise the staged extension's source rather than a Rust reimplementation.
fn extension_test(name: &str) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let output = std::process::Command::new("node")
        .current_dir(root)
        .args([
            "--test",
            "--test-reporter=tap",
            "--test-name-pattern",
            name,
            "pi-extension/thalamus/test/lifecycle.test.mjs",
        ])
        .output()
        .expect("Node is required for managed extension tests");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success()
            && stdout.contains("# pass 1\n")
            && stdout
                .lines()
                .any(|line| line.starts_with("ok ") && line.ends_with(name)),
        "Node test {name} failed or did not run exactly once:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn extension_explicit_abort_fences_swallowed_exceptions() {
    extension_test(
        "managed lifecycle never authorizes model or tool traffic even when Pi swallows exceptions",
    );
}

#[test]
fn extension_checks_effective_and_global_settings() {
    extension_test(
        "managed lifecycle refuses every effective or global settings drift and project trust",
    );
}

#[test]
fn extension_closes_and_scrubs_token_descriptor() {
    extension_test("managed launch scrubs lifecycle variables and closes the real token descriptor before handshake");
}

#[test]
fn extension_vetoes_auxiliary_model_paths() {
    extension_test("managed lifecycle vetoes native compaction warming and uncoordinated branches");
}
