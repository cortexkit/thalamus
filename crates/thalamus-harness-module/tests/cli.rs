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

/// The module runs as one identity, whatever its environment says: there is no flag or
/// variable that selects a second one, and `--pi-heads`, which once selected
/// thalamus-pi, is refused by name.
#[test]
fn the_module_has_one_identity() {
    use std::ffi::OsString;
    use thalamus_harness_module::cli::{parse, Command as Parsed};
    assert_eq!(
        parse(["--subc", "connection.json"].map(OsString::from)).unwrap(),
        Parsed::Run("connection.json".into())
    );
    for args in [
        vec!["--pi-heads"],
        vec!["--pi-heads", "--subc", "connection.json"],
        vec!["--subc", "connection.json", "--pi-heads"],
    ] {
        let error = parse(args.into_iter().map(OsString::from))
            .unwrap_err()
            .to_string();
        assert!(error.contains("--pi-heads"), "{error}");
    }
    assert_eq!(
        thalamus_harness_module::runner_module("pi"),
        "thalamus-harness"
    );
    assert_eq!(
        thalamus_harness_module::runner_module("opencode2"),
        "thalamus-harness"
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
        serde_json::Value::Object(
            [
                ("harness_delivery_handed", 1_u32),
                ("harness_delivery_landed_text", 1_u32),
                ("harness_delivery_message", 1_u32),
                ("harness_events", 1_u32),
                ("harness_fact_events", 1_u32),
                ("harness_late_results", 1_u32),
                ("harness_ledger", 5_u32),
                ("harness_runner", 8_u32),
                ("harness_runner_cleanup", 1_u32),
                ("harness_shim", 1_u32),
                ("high_water", 1_u32),
                ("runner_agent_streams", 1_u32),
                ("runner_call_identity", 1_u32),
                ("runner_call_times", 1_u32),
                ("runner_compaction_progress", 1_u32),
                ("runner_compaction_session", 1_u32),
                ("runner_deferred_interrupts", 1_u32),
                ("runner_deleted_calls", 1_u32),
                ("runner_display_rules", 1_u32),
                ("runner_entry_indexes", 1_u32),
                ("runner_event_lineage", 1_u32),
                ("runner_forks", 1_u32),
                ("runner_history_floor", 1_u32),
                ("runner_history_rewrite", 1_u32),
                ("runner_media", 1_u32),
                ("runner_media_backfill", 1_u32),
                ("runner_message_numbers", 1_u32),
                ("runner_model_digest", 1_u32),
                ("runner_number_fill", 1_u32),
                ("runner_number_unknown", 1_u32),
                ("runner_output_ref_index", 1_u32),
                ("runner_output_refs", 1_u32),
                ("runner_part_numbers", 1_u32),
                ("runner_part_omissions", 1_u32),
                ("runner_payer_queue", 1_u32),
                ("runner_provider_notice_keys", 1_u32),
                ("runner_reply_view", 1_u32),
                ("runner_request_answers", 1_u32),
                ("runner_step_refusals", 1_u32),
                ("runner_tool_changes", 1_u32),
                ("runner_tool_catalogs", 1_u32),
                ("runner_run_request_facts", 1_u32),
                ("runner_report_acks", 1_u32),
                ("runner_restore_calls", 1_u32),
                ("runner_retention", 1_u32),
                ("runner_routing_outbox", 1_u32),
                ("runner_scenario_copies", 1_u32),
                ("runner_send_events", 1_u32),
                ("runner_session_parts", 1_u32),
                ("runner_session_usage", 1_u32),
                ("runner_signed_floor", 1_u32),
                ("runner_statement_seq", 1_u32),
                ("runner_stop_all", 1_u32),
                ("runner_tool_calls", 1_u32),
                ("runner_tool_call_routes", 1_u32),
                ("runner_uploads", 1_u32),
                ("runner_user_commands", 1_u32),
                ("runner_window", 3_u32),
                ("runner_yielded_calls", 1_u32),
            ]
            .into_iter()
            .map(|(name, version)| (name.to_owned(), serde_json::Value::from(version)))
            .collect()
        )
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

/// `reclaim-lines` reads its arguments whole before it opens anything: an unknown flag
/// is refused with the store's bytes untouched and no `-wal` beside it, and a missing
/// data folder is never created.
#[test]
fn reclaim_lines_refuses_unknown_flags_before_opening_the_store() {
    let dir = scratch::scratch("reclaim-lines-cli");
    let data = dir.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let store = data.join("store.db");
    std::fs::write(&store, b"not opened").unwrap();
    let missing = dir.join("missing");
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    for (folder, flags) in [
        (&data, vec!["--bogus"]),
        (&data, vec!["--dry-run", "--bogus"]),
        (&missing, vec!["--bogus"]),
    ] {
        let output = Command::new(&binary)
            .arg("reclaim-lines")
            .arg("--data")
            .arg(folder)
            .args(flags)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("reclaim-lines: unknown argument: --bogus"),
            "{error}"
        );
        assert!(output.stdout.is_empty());
    }
    assert_eq!(std::fs::read(&store).unwrap(), b"not opened");
    assert!(!data.join("store.db-wal").exists());
    assert!(!missing.exists());
}
