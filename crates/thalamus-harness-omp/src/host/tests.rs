use super::*;
use std::fs;
use std::os::unix::fs::PermissionsExt;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn owner_sigkill_stops_the_private_omp_group() {
    use thalamus_harness::test_support::owner_death;
    let scratch = tempfile::tempdir().unwrap();
    let Some(ready) = owner_death::run(
        "host::tests::owner_sigkill_stops_the_private_omp_group",
        scratch.path(),
    ) else {
        return;
    };
    let host = OmpHost::start(fake(scratch.path(), "owner-death"))
        .await
        .unwrap();
    owner_death::publish_and_park(&ready, &[host.process_identity().clone()]);
}

#[cfg(target_os = "linux")]
async fn signal_ack(signal: i32) {
    let scratch = tempfile::tempdir().unwrap();
    let mut host = OmpHost::start(fake(scratch.path(), "owner-death"))
        .await
        .unwrap();
    let group = host.group.child.process();
    thalamus_harness::test_support::assert_supervisor_signal_ack(
        signal,
        |signal| group.signal(signal),
        || {
            group.reap().unwrap();
        },
    );
    host.stop().unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn term_signal_ack_is_exact() {
    signal_ack(thalamus_harness::process_identity::TERM).await;
}
#[cfg(target_os = "linux")]
#[tokio::test]
async fn kill_signal_ack_is_exact() {
    signal_ack(thalamus_harness::process_identity::KILL).await;
}
#[cfg(target_os = "linux")]
#[tokio::test]
async fn stop_signal_ack_is_exact() {
    signal_ack(thalamus_harness::process_identity::STOP).await;
}

fn configuration(root: &Path) -> HostConfig {
    HostConfig {
        bun: PathBuf::from("/usr/bin/python3"),
        omp_cli: root.join("placeholder"),
        root: root.join("private"),
        model_base_url: "http://127.0.0.1:43210/v1".into(),
    }
}

fn fake(root: &Path, mode: &str) -> HostConfig {
    let runtime = root.join("runtime");
    fs::write(&runtime, include_bytes!("fake_runtime.py")).unwrap();
    fs::set_permissions(&runtime, fs::Permissions::from_mode(0o700)).unwrap();
    let cli = root.join("cli");
    fs::write(&cli, mode).unwrap();
    HostConfig {
        bun: runtime,
        omp_cli: cli,
        ..configuration(root)
    }
}

#[test]
fn exact_pin_only() {
    qualify_version("omp/18.11.1", "1.4.2\n").unwrap();
    for (omp, bun) in [
        ("omp/18.10.4", "1.4.2"),
        ("omp/18.11.2", "1.4.2"),
        ("omp/19.0.0", "1.4.2"),
        ("18.11.1", "1.4.2"),
        ("omp/18.11.1-beta", "1.4.2"),
        ("", "1.4.2"),
        ("omp/18.11.1", "1.4.3"),
        ("omp/18.11.1", ""),
    ] {
        assert!(qualify_version(omp, bun).is_err(), "accepted {omp}/{bun}");
    }
}

#[test]
fn private_config_never_uses_user_home() {
    let scratch = tempfile::tempdir().unwrap();
    let config = configuration(scratch.path());
    let private = config::prepare(&config).unwrap();
    assert_eq!(private.home, private.root.join("home"));
    assert_eq!(private.agent, private.root.join("agent"));
    assert_eq!(private.cwd, private.root.join("cwd"));
    assert_eq!(private.sessions, private.root.join("sessions"));
    for path in [
        "", "home", "agent", "cwd", "sessions", "tmp", "config", "data", "cache", "state",
    ] {
        assert_eq!(
            fs::metadata(private.root.join(path))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
    for (key, name) in [
        ("HOME", "home"),
        ("PI_CODING_AGENT_DIR", "agent"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_DATA_HOME", "data"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_STATE_HOME", "state"),
        ("TMPDIR", "tmp"),
    ] {
        assert_eq!(private.env[key], private.root.join(name).to_string_lossy());
    }
    assert_eq!(private.env.len(), 10);
    for file in ["config.yml", "models.yml"] {
        assert_eq!(
            fs::metadata(private.agent.join(file))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let value: serde_json::Value =
            serde_json::from_slice(&fs::read(private.agent.join(file)).unwrap()).unwrap();
        assert!(value.is_object());
    }
    assert_eq!(fs::read_to_string(private.agent.join("config.yml")).unwrap(),
        serde_json::json!({"compaction":{"enabled":false},"mcp":{"enableProjectConfig":false},"providers":{"openaiWebsockets":"off","openaiLiveSteering":false}}).to_string());
    assert_eq!(fs::read_dir(&private.home).unwrap().count(), 0);
    assert_eq!(fs::read_dir(&private.cwd).unwrap().count(), 0);
    assert!(
        config::prepare(&config).is_err(),
        "must never reuse a state tree"
    );
}

#[test]
fn refuses_gateway_ports_and_non_loopback_models() {
    for url in [
        "http://127.0.0.1:9999/v1",
        "http://127.0.0.1:0/v1",
        "https://api.openai.com/v1",
        "http://localhost:1234/v1",
        "http://127.0.0.1:1234/v1\nanything",
    ] {
        let scratch = tempfile::tempdir().unwrap();
        let mut config = configuration(scratch.path());
        config.model_base_url = url.into();
        assert!(config::prepare(&config).is_err());
        assert!(!config.root.exists());
    }
}

#[test]
fn refuses_ancestor_context_and_mcp_instead_of_reading_them() {
    for name in [
        "AGENTS.md",
        "CLAUDE.md",
        ".mcp.json",
        ".omp",
        ".pi",
        ".claude",
        ".vscode",
    ] {
        let scratch = tempfile::tempdir().unwrap();
        fs::write(scratch.path().join(name), "USER_CONFIG_MUST_NOT_LOAD").unwrap();
        let config = configuration(scratch.path());
        assert!(config::prepare(&config).is_err(), "did not refuse {name}");
        assert!(!config.root.join("agent").exists());
    }
}

#[tokio::test]
async fn fake_host_authenticates_records_session_and_combines_interrupt() {
    let scratch = tempfile::tempdir().unwrap();
    let mut host = OmpHost::start(fake(scratch.path(), "normal"))
        .await
        .unwrap();
    let process = host.process_identity().clone();
    let native = host.native_session().clone();
    assert_eq!(native.id, "native-generated-id");
    assert!(native.file.starts_with(&host.private.sessions));
    let saved: NativeSession =
        serde_json::from_slice(&fs::read(host.private.root.join("native-session.json")).unwrap())
            .unwrap();
    assert_eq!(native, saved);
    let capture: serde_json::Value =
        serde_json::from_slice(&fs::read(host.private.root.join("fake-launched")).unwrap())
            .unwrap();
    let env = capture["env"].as_object().unwrap();
    // The fake runtime is /usr/bin/python3. On macOS that is the Xcode shim, which adds
    // these keys to its own environment before the fake captures it; the host never sets
    // them, so they say nothing about what the host passed.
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
    let unexpected: Vec<&String> = env
        .keys()
        .filter(|key| {
            !host.private.env.contains_key(*key)
                // PWD and SHLVL come from the `/bin/sh` supervisor the host launches through
                // (macOS's bash-as-sh sets SHLVL, Linux's dash does not); neither carries data.
                && !["THALAMUS_OMP_TOKEN_FD", "PWD", "SHLVL", "LC_CTYPE"].contains(&key.as_str())
                && !interpreter_added.contains(&key.as_str())
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "host leaked environment keys: {unexpected:?}"
    );
    assert_eq!(env["THALAMUS_OMP_TOKEN_FD"], "4");
    let argv = capture["argv"].to_string();
    assert!(argv.contains("--trusted-extension") && argv.contains("--no-tools"));
    assert!(!argv.contains("--session-id") && !argv.contains("--no-mcp"));
    assert!(matches!(
        host.call(RpcCommand::Prompt {
            message: "hello".into(),
            behavior: rpc::StreamingBehavior::Steer
        })
        .await
        .unwrap(),
        Reply::Accepted
    ));
    assert!(matches!(
        host.next_event().await.unwrap(),
        Frame::PromptResult(_)
    ));
    assert!(matches!(
        host.next_event().await.unwrap(),
        Frame::SessionSettled
    ));
    let Reply::Interrupted(queue) = host.call(RpcCommand::Interrupt).await.unwrap() else {
        panic!("interrupt")
    };
    assert_eq!(queue.follow_up[0].text, "RESTORE_FOLLOW");
    assert!(host
        .call(RpcCommand::Prompt {
            message: " /security scan".into(),
            behavior: rpc::StreamingBehavior::Steer
        })
        .await
        .is_err());
    host.stop().unwrap();
    assert!(
        thalamus_harness::process_identity::read_identity(process.pid)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn wrong_version_and_failed_bridge_never_admit_prompts() {
    for mode in [
        "wrong-version",
        "version-exit-failure",
        "bad-auth",
        "load-failure",
    ] {
        let scratch = tempfile::tempdir().unwrap();
        let config = fake(scratch.path(), mode);
        assert!(
            OmpHost::start(config.clone()).await.is_err(),
            "admitted {mode}"
        );
        assert!(!config.root.join("fake-prompt").exists());
        if mode == "wrong-version" {
            assert!(!config.root.join("fake-launched").exists());
        }
        let record = fs::read(config.root.join("process.json"));
        if matches!(mode, "bad-auth" | "load-failure") {
            assert!(record.is_ok(), "{mode} did not record its spawned process");
        }
        if let Ok(bytes) = record {
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let process: ProcessIdentity =
                serde_json::from_value(value["process"].clone()).unwrap();
            assert!(
                thalamus_harness::process_identity::read_identity(process.pid)
                    .unwrap()
                    .is_none()
            );
        }
    }
}

#[tokio::test]
async fn correlation_failure_and_drop_stop_the_group() {
    let scratch = tempfile::tempdir().unwrap();
    let mut host = OmpHost::start(fake(scratch.path(), "wrong-correlation"))
        .await
        .unwrap();
    let process = host.process_identity().clone();
    assert!(host
        .call(RpcCommand::Prompt {
            message: "hello".into(),
            behavior: rpc::StreamingBehavior::Steer
        })
        .await
        .is_err());
    assert!(
        thalamus_harness::process_identity::read_identity(process.pid)
            .unwrap()
            .is_none()
    );
    let scratch = tempfile::tempdir().unwrap();
    let host = OmpHost::start(fake(scratch.path(), "normal"))
        .await
        .unwrap();
    let process = host.process_identity().clone();
    drop(host);
    assert!(
        thalamus_harness::process_identity::read_identity(process.pid)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
#[ignore = "requires private pinned Bun/OMP binaries; no real model or user config"]
async fn real_omp_private_host() {
    super::live::run().await;
}
