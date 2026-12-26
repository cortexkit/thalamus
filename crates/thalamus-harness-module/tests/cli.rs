use cortexkit_test_support::ckdev_binary;
use std::process::{Command, Stdio};
#[path = "support/scratch.rs"]
mod scratch;

#[path = "cli/doctor.rs"]
mod doctor;
#[path = "cli/harness.rs"]
mod harness;

fn staged_harness() -> std::path::PathBuf {
    ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"))
}

#[test]
fn manifest_flag_prints_registration_json_without_touching_home() {
    let home = tempfile::tempdir().unwrap();
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let output = Command::new(binary)
        .env_clear()
        .env("HOME", home.path())
        .env("XDG_DATA_HOME", home.path().join("data"))
        .env("XDG_CONFIG_HOME", home.path().join("config"))
        .arg("--manifest")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    let mut lines = stdout.lines();
    let line = lines.next().expect("one manifest line");
    assert!(lines.next().is_none(), "{stdout}");
    let manifest: subc_protocol::manifest::ModuleManifest = serde_json::from_str(line).unwrap();
    assert_eq!(manifest.protocol_ver, subc_protocol::PROTOCOL_VERSION);
    // The names `ck` runs this program under are for whoever installs it, so only this
    // output has them.
    let mut expected = serde_json::to_value(thalamus_harness_module::wire::manifest(None)).unwrap();
    expected["cli_faces"] =
        serde_json::json!([{"name": "harness", "binary": "ck-thalamus-harness"}]);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(line).unwrap(),
        expected
    );
    assert!(std::fs::read_dir(home.path()).unwrap().next().is_none());
}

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

/// The log lies beside the store, wherever the system keeps a program's data. Windows sets no
/// `HOME`, and there the module once wrote no log at all.
#[test]
fn the_log_lies_in_the_systems_own_data_folder() {
    let home = tempfile::tempdir().unwrap();
    let mut command = Command::new(staged_harness());
    command.env_clear();
    let data = if cfg!(windows) {
        let local = home.path().join("AppData").join("Local");
        std::fs::create_dir_all(&local).unwrap();
        command
            .env("USERPROFILE", home.path())
            .env("LOCALAPPDATA", &local)
            .env("APPDATA", home.path().join("AppData").join("Roaming"))
            .envs(std::env::var_os("SystemRoot").map(|root| ("SystemRoot", root)));
        local
    } else {
        command.env("HOME", home.path());
        home.path().join(".local/share")
    };
    // The module stops at the missing connection file, after it has opened its log.
    let output = command
        .arg("--subc")
        .arg(home.path().join("connection.json"))
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!output.status.success(), "{output:?}");
    let logs = data.join("cortexkit").join("thalamus-harness").join("logs");
    let mut files = std::fs::read_dir(&logs).unwrap_or_else(|error| panic!("{error}: {output:?}"));
    assert!(files.next().is_some(), "{output:?}");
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
    assert_eq!(thalamus_harness_module::MODULE_ID, "thalamus-harness");
}

#[test]
fn version_and_migration_chains_are_offline() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let output = Command::new(&binary).arg("--version").output().unwrap();
    assert!(output.status.success());
    let version = String::from_utf8(output.stdout).unwrap();
    assert!(
        version.starts_with(concat!(
            "ck-thalamus-harness ",
            env!("CARGO_PKG_VERSION"),
            " ("
        )) && version.ends_with(")\n")
    );
    let output = Command::new(&binary)
        .arg("--migration-chains")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::Value::Object(
            [
                ("thalamus", 1_u32),
                ("thalamus_high_water", 1_u32),
                ("thalamus_ledger", 1_u32),
                ("thalamus_routing_admissions", 1_u32),
                ("thalamus_agent_data", 1_u32),
                ("thalamus_stream_discard", 1_u32),
                ("thalamus_media_boundary", 1_u32),
                ("thalamus_legacy_discard", 1_u32),
                ("thalamus_tool_call_prune", 1_u32),
                ("thalamus_retirement_erase", 1_u32),
                ("thalamus_delivery_session_index", 1_u32),
                ("thalamus_import", 1_u32),
                ("thalamus_budget_release", 1_u32),
                ("thalamus_held_steps", 1_u32),
                ("thalamus_payer_pending_run", 1_u32),
                ("thalamus_block_order", 1_u32),
                ("thalamus_stopped_steps", 1_u32),
                ("thalamus_submit_call_index", 1_u32),
                ("thalamus_import_prepare", 1_u32),
                ("thalamus_import_deletion", 1_u32),
                ("thalamus_tool_result", 1_u32),
                ("thalamus_call_recovery", 1_u32),
                ("thalamus_idle_checks", 1_u32),
                ("thalamus_closed_parts", 1_u32),
                ("thalamus_client_messages", 1_u32),
                ("thalamus_pre_tool", 1_u32),
                ("thalamus_post_tool", 1_u32),
                ("thalamus_step_pictures", 1_u32),
                ("thalamus_journal_position", 1_u32),
                ("thalamus_bring_back", 1_u32),
                ("thalamus_bring_back_chosen_folder", 1_u32),
                ("thalamus_bring_back_held_files", 1_u32),
                ("thalamus_open_turn_notes", 1_u32),
                ("thalamus_ride_refs", 1_u32),
            ]
            .into_iter()
            .map(|(name, version)| (name.to_owned(), serde_json::Value::from(version)))
            .collect()
        )
    );
}

/// The answers that the backup service reads: one object on the last line, and the exit code.
#[test]
fn restore_answers_in_json_and_goes_back() {
    let binary = staged_harness();
    let root = tempfile::tempdir().unwrap();
    let (folder, data) = (root.path().join("backup"), root.path().join("data"));
    let run = |args: &[&std::ffi::OsStr]| {
        let output = Command::new(&binary)
            .arg("restore")
            .args(args)
            .args(["--json".as_ref(), "--into".as_ref(), data.as_os_str()])
            .output()
            .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        let last = stdout.lines().last().unwrap_or_default();
        let answer: serde_json::Value = serde_json::from_str(last).unwrap();
        assert!(!answer["sentence"].as_str().unwrap().is_empty());
        (output.status.code().unwrap(), answer)
    };
    let (code, answer) = run(&[]);
    assert_eq!((code, &answer["code"]), (2, &"usage".into()));
    std::fs::create_dir(&folder).unwrap();
    let (code, answer) = run(&[folder.as_ref()]);
    assert_eq!(code, 1);
    assert_eq!(answer["result"], "refused");
    assert_eq!(answer["code"], "backup-without-store");
    assert_eq!(answer["comes_back"], serde_json::json!([]));
    assert!(answer.get("undo").is_none());

    let store = folder.join("thalamus-harness_store/store.db");
    std::fs::create_dir(store.parent().unwrap()).unwrap();
    rusqlite::Connection::open(&store)
        .unwrap()
        .execute_batch(include_str!("../test-vectors/store-schema-baseline.sql"))
        .unwrap();
    let none = serde_json::json!([{"what": "chats", "count": 0}]);
    let (code, answer) = run(&[folder.as_ref(), "--check".as_ref()]);
    assert_eq!((code, &answer["result"]), (0, &"would_place".into()));
    assert_eq!((&answer["comes_back"], &answer["here_now"]), (&none, &none));
    assert_eq!(answer["code"], "would_place_waiting_not_sent");
    let size = std::fs::metadata(&store).unwrap().len();
    assert_eq!(answer["needs_bytes"], size);
    assert!(answer.get("undo").is_none());
    assert!(!data.join("store.db").exists());

    let (code, answer) = run(&[folder.as_ref()]);
    assert_eq!((code, &answer["result"]), (0, &"placed".into()));
    assert_eq!(answer["code"], "placed_waiting_not_sent");
    assert!(data.join("store.db").exists());
    let undo = std::path::PathBuf::from(answer["undo"].as_str().unwrap());
    let (code, answer) = run(&["--undo".as_ref(), undo.as_ref()]);
    assert_eq!((code, &answer["result"]), (0, &"placed".into()));
    assert_eq!(
        (&answer["code"], &answer["needs_bytes"]),
        (&"undone".into(), &0.into())
    );
    assert!(!data.join("store.db").exists());
    let (code, answer) = run(&["--undo".as_ref(), undo.as_ref()]);
    assert_eq!((code, &answer["code"]), (1, &"undo-folder-used".into()));
}

#[test]
fn restore_install_accepts_the_squash_point_but_refuses_an_older_backup() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let dir = tempfile::tempdir().unwrap();
    let backup = dir.path().join("backup.db");
    let target = dir.path().join("restored");
    let conn = rusqlite::Connection::open(&backup).unwrap();
    conn.execute_batch(include_str!("../test-vectors/store-schema-baseline.sql"))
        .unwrap();
    conn.execute(
        "DELETE FROM cortexkit_schema_version WHERE namespace='harness_ledger' AND version=5",
        [],
    )
    .unwrap();
    drop(conn);
    let install = || {
        Command::new(&binary)
            .arg("restore-install")
            .arg(&backup)
            .arg("--into")
            .arg(&target)
            .arg("--rollback-snapshot")
            .output()
            .unwrap()
    };
    let rejected = install();
    assert_eq!(rejected.status.code(), Some(1), "{rejected:?}");
    assert_eq!(
        String::from_utf8(rejected.stderr).unwrap(),
        "ck-thalamus-harness restore-install: refused: store_before_squash_point: run Thalamus build fed625f31 first; harness_ledger is at version 4, expected 5\n"
    );
    assert!(!target.exists());
    {
        let conn = rusqlite::Connection::open(&backup).unwrap();
        conn.execute(
            "INSERT INTO cortexkit_schema_version VALUES ('harness_ledger', 5, 0)",
            [],
        )
        .unwrap();
    }
    let accepted = install();
    assert!(accepted.status.success(), "{accepted:?}");
    let conn = rusqlite::Connection::open(target.join("store.db")).unwrap();
    for table in [
        "harness_runner_move_stream",
        "harness_runner_move_stream_id",
    ] {
        assert!(
            conn.query_row(
                "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
                [table],
                |_| Ok(())
            )
            .is_ok(),
            "missing {table} after restore-install"
        );
    }
    let recorded: Vec<(String, u32)> = conn.prepare("SELECT namespace, version FROM cortexkit_schema_version WHERE namespace LIKE 'thalamus%' ORDER BY namespace")
        .unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap()
        .collect::<Result<_, _>>().unwrap();
    assert_eq!(
        recorded,
        [
            ("thalamus".into(), 1),
            ("thalamus_agent_data".into(), 1),
            ("thalamus_block_order".into(), 1),
            ("thalamus_bring_back".into(), 1),
            ("thalamus_bring_back_chosen_folder".into(), 1),
            ("thalamus_bring_back_held_files".into(), 1),
            ("thalamus_budget_release".into(), 1),
            ("thalamus_call_recovery".into(), 1),
            ("thalamus_client_messages".into(), 1),
            ("thalamus_closed_parts".into(), 1),
            ("thalamus_delivery_session_index".into(), 1),
            ("thalamus_held_steps".into(), 1),
            ("thalamus_high_water".into(), 1),
            ("thalamus_idle_checks".into(), 1),
            ("thalamus_import".into(), 1),
            ("thalamus_import_deletion".into(), 1),
            ("thalamus_import_prepare".into(), 1),
            ("thalamus_journal_position".into(), 1),
            ("thalamus_ledger".into(), 1),
            ("thalamus_legacy_discard".into(), 1),
            ("thalamus_media_boundary".into(), 1),
            ("thalamus_open_turn_notes".into(), 1),
            ("thalamus_payer_pending_run".into(), 1),
            ("thalamus_post_tool".into(), 1),
            ("thalamus_pre_tool".into(), 1),
            ("thalamus_retirement_erase".into(), 1),
            ("thalamus_ride_refs".into(), 1),
            ("thalamus_routing_admissions".into(), 1),
            ("thalamus_step_pictures".into(), 1),
            ("thalamus_stopped_steps".into(), 1),
            ("thalamus_stream_discard".into(), 1),
            ("thalamus_submit_call_index".into(), 1),
            ("thalamus_tool_call_prune".into(), 1),
            ("thalamus_tool_result".into(), 1),
        ]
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
/// Checks that --help and -h work at every command level without touching files.
#[test]
fn help_census_covers_every_command_path() {
    use thalamus_harness_module::cli as help_table;
    assert!(!help_table::COMMANDS.is_empty());
    let top = help_table::top_usage();
    assert!(top.contains("Usage:"), "{top}");
    assert!(top.contains("Options:"), "{top}");
    assert!(top.contains("Commands:"), "{top}");
    for cmd in help_table::COMMANDS {
        assert!(top.contains(cmd.name), "top lists {}", cmd.name);
        let usage = help_table::command_usage(cmd.name).expect("command help");
        assert!(usage.contains("Usage:"), "{}", cmd.name);
        assert!(usage.contains("Options:"), "{}", cmd.name);
        if cmd.subcommands.is_empty() {
            for opt in cmd.options {
                let flag = opt.spec.split_whitespace().next().unwrap();
                assert!(usage.contains(flag), "{} {}", cmd.name, opt.spec);
            }
        } else {
            assert!(usage.contains("Subcommands:"), "{}", cmd.name);
            for sub in cmd.subcommands {
                assert!(usage.contains(sub.name), "{} {}", cmd.name, sub.name);
                let sub_usage = help_table::subcommand_usage(cmd.name, sub.name).expect("sub help");
                assert!(sub_usage.contains("Usage:"), "{} {}", cmd.name, sub.name);
                for opt in sub.options {
                    let flag = opt.spec.split_whitespace().next().unwrap();
                    assert!(
                        sub_usage.contains(flag),
                        "{} {} {}",
                        cmd.name,
                        sub.name,
                        opt.spec
                    );
                }
            }
        }
    }
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let run_help = |args: &[&str]| {
        let home = tempfile::tempdir().unwrap();
        let mut command = Command::new(&binary);
        command
            .env("HOME", home.path())
            .env("XDG_DATA_HOME", home.path().join("data"))
            .args(args)
            .output()
            .map(|output| (home, output))
            .unwrap()
    };
    for flag in ["--help", "-h"] {
        let (home, output) = run_help(&[flag]);
        assert!(output.status.success(), "top {flag}: {output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("Usage:"), "top {flag}");
        assert!(output.stderr.is_empty());
        assert!(std::fs::read_dir(home.path()).unwrap().next().is_none());
        let (_, output) = run_help(&["--subc", "x", flag]);
        assert!(output.status.success());
        let (_, output) = run_help(&["--bogus", flag]);
        assert!(output.status.success());
    }
    for cmd in help_table::COMMANDS {
        for flag in ["--help", "-h"] {
            for args in [vec![cmd.name, flag], vec![cmd.name, "--bogus", flag]] {
                let (home, output) = run_help(&args);
                assert!(output.status.success(), "{} {flag}: {output:?}", cmd.name);
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(stdout.contains("Usage:"), "{}", cmd.name);
                assert!(stdout.contains(cmd.name), "{}", cmd.name);
                assert!(output.stderr.is_empty());
                assert!(std::fs::read_dir(home.path()).unwrap().next().is_none());
            }
            for sub in cmd.subcommands {
                for args in [
                    vec![cmd.name, sub.name, flag],
                    vec![cmd.name, sub.name, "--bogus", flag],
                ] {
                    let (home, output) = run_help(&args);
                    assert!(
                        output.status.success(),
                        "{} {} {flag}: {output:?}",
                        cmd.name,
                        sub.name
                    );
                    let stdout = String::from_utf8_lossy(&output.stdout);
                    assert!(stdout.contains("Usage:"), "{} {}", cmd.name, sub.name);
                    assert!(output.stderr.is_empty());
                    assert!(std::fs::read_dir(home.path()).unwrap().next().is_none());
                }
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let cases: Vec<Vec<String>> = vec![
        vec!["--bogus".into()],
        vec!["move-sessions".into(), "--bogus".into()],
        vec!["pi-head".into(), "--bogus".into()],
        vec!["pi-head".into(), "list".into(), "--bogus".into()],
        vec!["harness-move".into(), "--bogus".into()],
        vec!["harness-move".into(), "translate".into(), "--bogus".into()],
        vec!["move-sessions".into(), "--json".into()],
    ];
    for args in cases {
        let output = Command::new(&binary)
            .env("HOME", dir.path())
            .args(&args)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        let last = args.last().unwrap();
        assert!(error.contains(last.as_str()), "{args:?}: {error}");
        assert!(
            error.contains("Try 'ck-thalamus-harness"),
            "{args:?}: {error}"
        );
        assert!(output.stdout.is_empty());
    }
}

/// A run that ends with an error leaves the reason in the module's own log, where a report
/// finds it: its standard error goes to the service that started it.
#[test]
fn a_run_that_fails_logs_why() {
    let home = tempfile::tempdir().unwrap();
    let missing = home.path().join("no-connection.json");
    let output = Command::new(staged_harness())
        .env("XDG_DATA_HOME", home.path().join("data"))
        .env("XDG_CONFIG_HOME", home.path().join("config"))
        .arg("--subc")
        .arg(&missing)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let logs = home.path().join("data/cortexkit/thalamus-harness/logs");
    let log: String = std::fs::read_dir(logs)
        .unwrap()
        .map(|file| std::fs::read_to_string(file.unwrap().path()).unwrap())
        .collect();
    let line = log
        .lines()
        .find(|line| line.contains("module_run_failed"))
        .unwrap_or_else(|| panic!("{log}\n{output:?}"));
    assert!(line.contains("error="), "{line}");
}
