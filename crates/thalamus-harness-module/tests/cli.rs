use cortexkit_test_support::ckdev_binary;
use std::process::{Command, Stdio};
#[path = "support/scratch.rs"]
mod scratch;

#[test]
fn unknown_flag_is_refused_before_any_io() {
    let dir = scratch::scratch("unknown-cli");
    let missing = dir.join("connection-must-not-be-read.json");
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let connection = dir.join("valid-connection.json");
    subc_transport::connection_file::write_atomic(
        &connection,
        &subc_transport::connection_file::ConnectionInfo {
            schema: 1,
            wire_version: Some(2),
            endpoints: vec![subc_transport::connection_file::Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![7; 32],
            daemon_id: [9; 16],
            pid: std::process::id(),
            daemon_ver: "test".into(),
        },
    )
    .unwrap();
    let output = Command::new(&binary)
        .env("XDG_DATA_HOME", dir.join("data"))
        .args([
            std::ffi::OsStr::new("--pi-heads"),
            std::ffi::OsStr::new("--subc"),
            connection.as_os_str(),
            std::ffi::OsStr::new("--unknown-flag"),
        ])
        .output()
        .unwrap();
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "unknown flag opened a daemon socket before refusal"
    );
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unknown argument: --unknown-flag"));
    for prefix in ["--subc", "--version", "--migration-chains"] {
        let mut command = Command::new(&binary);
        command.env("XDG_DATA_HOME", dir.join("data"));
        command.arg(prefix);
        if prefix == "--subc" {
            command.arg(&missing);
        }
        let output = command
            .arg("--unknown-flag")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        assert!(!output.status.success(), "an unknown flag must be refused");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("unknown argument: --unknown-flag"),
            "unknown flag must win before connection or nonce I/O: {error}"
        );
        assert!(output.stdout.is_empty());
        assert!(!missing.exists());
        assert!(
            !dir.join("data").exists(),
            "unknown flags must not initialize logging"
        );
    }
}

#[test]
fn pi_mode_comes_only_from_the_command_line_argument() {
    use std::ffi::OsString;
    use thalamus_harness_module::cli::{parse, Command as Parsed};
    const CHILD: &str = "PI_IDENTITY_CLI_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert_eq!(
            parse(["--subc", "connection.json"].map(OsString::from)).unwrap(),
            Parsed::Run("connection.json".into())
        );
        for args in [
            ["--pi-heads", "--subc", "connection.json"],
            ["--subc", "connection.json", "--pi-heads"],
        ] {
            assert_eq!(
                parse(args.map(OsString::from)).unwrap(),
                Parsed::RunPiHeads("connection.json".into())
            );
        }
        for args in [
            vec!["--pi-heads"],
            vec!["--pi-heads", "--version"],
            vec!["--pi-heads", "--pi-heads", "--subc", "x"],
            vec!["--pi-heads", "--subc", "x", "--bad"],
        ] {
            assert!(parse(args.into_iter().map(OsString::from)).is_err());
        }
        return;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "pi_mode_comes_only_from_the_command_line_argument",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env("SUBC_MODULE_ID", "thalamus-pi")
        .env("THALAMUS_PI_HEADS", "1")
        .env("THALAMUS_HARNESS_MODE", "pi-heads")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[test]
fn version_and_migration_chains_are_offline() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let output = Command::new(&binary).arg("--version").output().unwrap();
    assert!(output.status.success());
    let version = String::from_utf8(output.stdout).unwrap();
    assert!(version.starts_with("ck-thalamus-harness 0.1.0 (") && version.ends_with(")\n"));
    let output = Command::new(&binary)
        .arg("--migration-chains")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!({"harness_app_send":1,"harness_app_send_queue":1,"harness_app_send_run":1,"harness_app_upload":1,"harness_delete":1,"harness_events":1,"harness_head_backup":1,"harness_head_backup_admission":1,"harness_head_backup_checkpoint":1,"harness_head_backup_pause_detail":1,"harness_head_backup_policy":1,"harness_head_backup_receive":1,"harness_head_backup_recovery":1,"harness_head_backup_retention":1,"harness_head_backup_scan":1,"harness_head_backup_scan_file":2,"harness_head_backup_spool":1,"harness_ledger":5,"harness_open":1,"harness_opencode_agent_data":1,"harness_opencode_rows":1,"harness_runner":8,"harness_runner_cleanup":1,"harness_shim":1,"harness_ui":1,"high_water":1,"runner_call_identity":1,"runner_compaction_session":1,"runner_contract":1,"runner_history_floor":1,"runner_media":1,"runner_model_digest":1,"runner_output_refs":1,"runner_retention":1,"runner_session_usage":1,"runner_uploads":1,"runner_user_commands":1,"runner_window":3})
    );
}

#[cfg(unix)]
#[test]
fn scratch_helper_creates_private_directories_under_group_writable_umask() {
    const CHILD_MARKER: &str = "THALAMUS_SCRATCH_UMASK_CHILD";
    if std::env::var_os(CHILD_MARKER).is_some() {
        use std::os::unix::fs::PermissionsExt;

        let previous = unsafe { libc::umask(0) };
        unsafe { libc::umask(previous) };
        assert_eq!(previous & 0o777, 0o002, "child must run under umask 002");

        let path = scratch::scratch("forced-group-writable-umask");
        for dir in [std::env::temp_dir().join("thalamus-tests"), path] {
            let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
            assert_eq!(
                mode, 0o700,
                "expected private 0700 scratch directory: {dir:?}"
            );
        }
        return;
    }

    use std::os::unix::process::CommandExt;
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "scratch_helper_creates_private_directories_under_group_writable_umask",
            "--nocapture",
        ])
        .env(CHILD_MARKER, "1");
    unsafe {
        command.pre_exec(|| {
            libc::umask(0o002);
            Ok(())
        });
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "child check failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
