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

#[cfg(unix)]
fn closed_reader() -> std::io::PipeWriter {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    writer
}

#[cfg(unix)]
#[test]
fn help_with_an_already_closed_reader_exits_successfully() {
    let output = Command::new(staged_harness())
        .env_clear()
        .arg("--help")
        .stdout(closed_reader())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty(), "{output:?}");
}

#[cfg(unix)]
#[test]
fn version_and_doctor_help_with_an_already_closed_reader_exit_successfully() {
    let binary = staged_harness();
    let home = tempfile::tempdir().unwrap();
    for args in [
        &["--version"][..],
        &["doctor", "--help"],
        &["restore", "--help"],
    ] {
        let output = Command::new(&binary)
            .env_clear()
            .env("HOME", home.path())
            .env("XDG_DATA_HOME", home.path().join("data"))
            .env("XDG_CONFIG_HOME", home.path().join("config"))
            .args(args)
            .stdout(closed_reader())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0), "{args:?}: {output:?}");
        assert!(output.stderr.is_empty(), "{args:?}: {output:?}");
    }
    assert!(std::fs::read_dir(home.path()).unwrap().next().is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn help_reports_a_stdout_error_other_than_a_broken_pipe() {
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let output = Command::new(staged_harness())
        .env_clear()
        .arg("--help")
        .stdout(full)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("output could not be written"), "{error}");
    assert!(!error.contains("panicked"), "{error}");
}

#[cfg(unix)]
#[test]
fn required_documents_fail_cleanly_with_an_already_closed_reader() {
    let binary = staged_harness();
    let home = tempfile::tempdir().unwrap();
    for args in [
        &["--manifest"][..],
        &["--migration-chains"],
        &["--causes"],
        &["doctor", "manifest"],
        &["harness", "--ck-domain"],
    ] {
        let output = Command::new(&binary)
            .env_clear()
            .env("HOME", home.path())
            .env("XDG_DATA_HOME", home.path().join("data"))
            .env("XDG_CONFIG_HOME", home.path().join("config"))
            .args(args)
            .stdout(closed_reader())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!error.contains("panicked"), "{args:?}: {error}");
    }
    assert!(std::fs::read_dir(home.path()).unwrap().next().is_none());
}

#[cfg(unix)]
#[test]
fn a_usage_error_keeps_its_code_with_an_already_closed_stderr_reader() {
    let output = Command::new(staged_harness())
        .env_clear()
        .args(["harness", "--unknown-flag"])
        .stderr(closed_reader())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty());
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
fn causes_print_the_published_bytes_without_opening_state() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let empty = tempfile::tempdir().unwrap();
    let output = Command::new(binary)
        .arg("--causes")
        .current_dir(empty.path())
        .env("XDG_DATA_HOME", empty.path())
        .env("XDG_CONFIG_HOME", empty.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        include_bytes!("../causes/thalamus-harness.json")
    );
    assert!(empty.path().read_dir().unwrap().next().is_none());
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
                ("thalamus-personal-tasks", 1_u32),
                ("thalamus-personal-notices", 1_u32),
                ("thalamus_media_boundary", 1_u32),
                ("thalamus_legacy_discard", 1_u32),
                ("thalamus_fragment_delete", 1_u32),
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
                ("thalamus_restored_sessions", 1_u32),
                ("thalamus_budget_release_run", 1_u32),
                ("thalamus_routing_paid_credits", 1_u32),
                ("thalamus_limits_word", 1_u32),
                ("thalamus_budget_release_owner", 1_u32),
                ("thalamus_tool_result", 1_u32),
                ("thalamus_late_dispatch_epoch", 1_u32),
                ("thalamus_card_withdrawal", 1_u32),
                ("thalamus_head_backup", 1_u32),
                ("thalamus_budget_release_unused", 1_u32),
                ("thalamus_own_signs", 1_u32),
                ("thalamus_call_recovery", 1_u32),
                ("thalamus_late_calls", 1_u32),
                ("thalamus_fetched", 1_u32),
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
/// Codes of `restore` use underscores and the shared names; `restore-install` keeps its own.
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
        let answer = serde_json::from_str::<serde_json::Value>(last);
        (output.status.code().unwrap(), stdout, answer)
    };
    // A wrong call exits 2 with the reason on stderr and no answer line.
    let (code, stdout, answer) = run(&[]);
    assert_eq!(code, 2);
    assert_eq!(stdout, "", "no answer line on a wrong call");
    assert!(answer.is_err());

    std::fs::create_dir(&folder).unwrap();
    let (code, _, answer) = run(&[folder.as_ref()]);
    let answer = answer.unwrap();
    assert_eq!((code, answer["result"].clone()), (1, "refused".into()));
    assert_eq!(answer["code"], "backup_without_store");
    assert!(valid_code(answer["code"].as_str().unwrap()));
    assert_eq!(answer["comes_back"], serde_json::json!([]));
    assert!(answer.get("undo").is_none());

    let store = folder.join("thalamus-harness_store/store.db");
    write_baseline_store(&store);
    let (none, nothing_here) = (
        serde_json::json!([{"what": "chats", "count": 0}]),
        serde_json::json!([]),
    );
    let (code, _, answer) = run(&[folder.as_ref(), "--check".as_ref()]);
    let answer = answer.unwrap();
    assert_eq!(
        (code, answer["result"].clone(), answer["code"].clone()),
        (0, "would_place".into(), "would_place".into())
    );
    assert_eq!(
        (&answer["comes_back"], &answer["here_now"]),
        (&none, &nothing_here)
    );
    let size = std::fs::metadata(&store).unwrap().len();
    assert_eq!(answer["needs_bytes"], size);
    assert!(answer.get("undo").is_none());
    assert!(!data.join("store.db").exists());

    let (code, _, answer) = run(&[folder.as_ref()]);
    let answer = answer.unwrap();
    assert_eq!(
        (code, answer["result"].clone(), answer["code"].clone()),
        (0, "placed".into(), "placed".into())
    );
    assert!(data.join("store.db").exists());
    let undo = std::path::PathBuf::from(answer["undo"].as_str().unwrap());
    let (code, _, answer) = run(&["--undo".as_ref(), undo.as_ref()]);
    let answer = answer.unwrap();
    assert_eq!(
        (code, answer["result"].clone(), answer["code"].clone()),
        (0, "undone".into(), "undone".into())
    );
    assert_eq!(answer["needs_bytes"], 0);
    assert!(!data.join("store.db").exists());

    // Our own undo folder keeps today's refusals on a second `--undo`.
    let (code, _, answer) = run(&["--undo".as_ref(), undo.as_ref()]);
    let answer = answer.unwrap();
    assert_eq!(
        (code, answer["code"].clone()),
        (1, "undo_folder_used".into())
    );
}

fn write_baseline_store(path: &std::path::Path) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(include_str!("../test-vectors/store-schema-baseline.sql"))
        .unwrap();
}

fn valid_code(code: &str) -> bool {
    let mut chars = code.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    code.len() <= 64
        && first.is_ascii_lowercase()
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Every line before the last is a progress line; the last is the answer object.
fn progress_then_answer(stdout: &[u8]) -> (Vec<serde_json::Value>, serde_json::Value) {
    let text = std::str::from_utf8(stdout).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert!(!lines.is_empty(), "expected an answer line on stdout");
    let answer: serde_json::Value =
        serde_json::from_str(lines.last().unwrap()).unwrap_or_else(|error| {
            panic!(
                "last line isn't the answer ({error}): {}",
                lines.last().unwrap()
            )
        });
    assert!(
        answer.get("progress").is_none(),
        "progress after answer: {answer}"
    );
    assert!(answer.get("result").is_some() && answer.get("code").is_some());
    let mut progress = Vec::new();
    for line in &lines[..lines.len() - 1] {
        assert!(line.len() <= 64 * 1024);
        let value: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|error| panic!("line before answer isn't JSON ({error}): {line}"));
        let p = value
            .get("progress")
            .unwrap_or_else(|| panic!("not a progress line: {value}"));
        assert_eq!(value.as_object().unwrap().len(), 1);
        assert!(p["done"].as_u64().is_some(), "done is a number: {p}");
        match p["what"].as_str().unwrap() {
            "bytes" => assert!(p["total"].as_u64().is_some(), "bytes has a total: {p}"),
            "checks" => assert!(p["total"].is_null(), "checks leaves total out: {p}"),
            other => panic!("unexpected what: {other}"),
        }
        progress.push(value);
    }
    (progress, answer)
}

#[test]
fn restore_json_progress_lines_come_before_the_answer_and_never_after() {
    let binary = staged_harness();
    let root = tempfile::tempdir().unwrap();
    let (folder, data) = (root.path().join("backup"), root.path().join("data"));
    write_baseline_store(&folder.join("thalamus-harness_store/store.db"));

    let run = |args: &[&std::ffi::OsStr]| {
        Command::new(&binary)
            .arg("restore")
            .args(args)
            .args(["--json".as_ref(), "--into".as_ref(), data.as_os_str()])
            .output()
            .unwrap()
    };

    let checked = run(&[folder.as_ref(), "--check".as_ref()]);
    assert_eq!(checked.status.code(), Some(0));
    let (progress, answer) = progress_then_answer(&checked.stdout);
    assert_eq!(answer["result"], "would_place");
    assert!(
        progress.len() >= 2,
        "copies and checks both report: {progress:?}"
    );

    let placed = run(&[folder.as_ref()]);
    assert_eq!(placed.status.code(), Some(0));
    let (progress, answer) = progress_then_answer(&placed.stdout);
    assert_eq!(answer["result"], "placed");
    assert!(!progress.is_empty());
    let undo = answer["undo"].as_str().unwrap().to_owned();

    let undone = run(&["--undo".as_ref(), undo.as_ref()]);
    assert_eq!(undone.status.code(), Some(0));
    let (_, answer) = progress_then_answer(&undone.stdout);
    assert_eq!(answer["result"], "undone");

    // A refusal with `--json` also ends with its answer object and nothing after it.
    let missing = root.path().join("missing");
    let refused = run(&[missing.as_ref()]);
    assert_eq!(refused.status.code(), Some(1));
    let (_, answer) = progress_then_answer(&refused.stdout);
    assert_eq!(answer["result"], "refused");

    // Without `--json` nothing new is printed.
    let plain = Command::new(&binary)
        .arg("restore")
        .arg(&folder)
        .arg("--into")
        .arg(&data)
        .output()
        .unwrap();
    assert_eq!(plain.status.code(), Some(0));
    let plain_out = String::from_utf8(plain.stdout).unwrap();
    assert!(!plain_out.contains("\"progress\""), "{plain_out}");
    assert!(
        plain_out.lines().all(|line| !line.starts_with('{')),
        "{plain_out}"
    );

    // A step of a restore run asks the service whether the run is open, and none answers here.
    let of_a_run = Command::new(&binary)
        .arg("restore")
        .arg(&folder)
        .args(["--json", "--run", "rr_1"])
        .env("SUBC_CONNECTION_FILE", root.path().join("no-service.json"))
        .env("XDG_DATA_HOME", root.path().join("elsewhere"))
        .output()
        .unwrap();
    assert_eq!(of_a_run.status.code(), Some(1));
    let (_, answer) = progress_then_answer(&of_a_run.stdout);
    assert_eq!(
        (answer["result"].clone(), answer["code"].clone()),
        ("refused".into(), "run_unknown".into())
    );
    assert!(!root.path().join("elsewhere").exists());
    // The service says where the data lies, so a run names no folder for it.
    let named = run(&[folder.as_ref(), "--run".as_ref(), "rr_1".as_ref()]);
    assert_eq!(named.status.code(), Some(2));

    // A wrong call with `--json` still has no answer line.
    let wrong = run(&[]);
    assert_eq!(wrong.status.code(), Some(2));
    assert!(wrong.stdout.is_empty(), "{:?}", wrong.stdout);
    assert!(!wrong.stderr.is_empty());
}

#[cfg(unix)]
#[test]
fn restore_with_an_already_closed_json_reader_finishes_placement_but_reports_delivery_failure() {
    let binary = staged_harness();
    let root = tempfile::tempdir().unwrap();
    let backup = root.path().join("backup");
    let data = root.path().join("data");
    write_baseline_store(&backup.join("thalamus-harness_store/store.db"));

    let run = |backup: &std::path::Path| {
        Command::new(&binary)
            .env_clear()
            .arg("restore")
            .arg(backup)
            .args(["--json", "--into"])
            .arg(&data)
            .stdout(closed_reader())
            .output()
            .unwrap()
    };
    let output = run(&backup);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(data.join("store.db").is_file());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("completed, but couldn't write the JSON output"),
        "{error}"
    );
    assert!(!error.contains("panicked"), "{error}");

    let output = run(&root.path().join("missing"));
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("restore: refused:"), "{error}");
    assert!(
        error.contains("refused, but couldn't write the JSON output"),
        "{error}"
    );
    assert!(!error.contains("panicked"), "{error}");
}

#[test]
fn restore_answers_update_required_for_a_newer_backup_and_restore_install_keeps_its_words() {
    let binary = staged_harness();
    let root = tempfile::tempdir().unwrap();

    // 1. A newer main store chain.
    let folder = root.path().join("newer-store");
    let store = folder.join("thalamus-harness_store/store.db");
    write_baseline_store(&store);
    {
        let conn = rusqlite::Connection::open(&store).unwrap();
        conn.execute(
            "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix) VALUES ('thalamus', 999, 0)",
            [],
        )
        .unwrap();
    }
    for extra in [Vec::<&str>::new(), vec!["--check"]] {
        let mut args = vec!["restore", folder.to_str().unwrap()];
        args.extend(extra);
        let data_str = root.path().join("data").to_string_lossy().into_owned();
        args.push("--json");
        args.push("--into");
        args.push(&data_str);
        let output = Command::new(&binary).args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        let (_, answer) = progress_then_answer(&output.stdout);
        assert_eq!(answer["result"], "refused");
        assert_eq!(answer["code"], "update_required", "{answer}");
        assert_eq!(
            answer["sentence"],
            "The backup was made by a newer version, so update CortexKit first."
        );
    }
    let installed = Command::new(&binary)
        .arg("restore-install")
        .arg(&store)
        .arg("--into")
        .arg(root.path().join("install-target"))
        .arg("--rollback-snapshot")
        .output()
        .unwrap();
    assert_eq!(installed.status.code(), Some(1));
    let stderr = String::from_utf8(installed.stderr).unwrap();
    assert!(
        stderr.contains("restore-install: refused: namespace-ahead:"),
        "{stderr}"
    );
    assert!(!stderr.contains("update_required"), "{stderr}");

    // 2. A newer payer store.
    let folder_payer = root.path().join("newer-payer");
    write_baseline_store(&folder_payer.join("thalamus-harness_store/store.db"));
    let payer = folder_payer.join("thalamus-harness_payer/payer.db");
    std::fs::create_dir_all(payer.parent().unwrap()).unwrap();
    rusqlite::Connection::open(&payer)
        .unwrap()
        .execute_batch(
            "CREATE TABLE cortexkit_schema_version (namespace TEXT NOT NULL, version INTEGER NOT NULL, applied_at_unix INTEGER NOT NULL, PRIMARY KEY (namespace, version));
             INSERT INTO cortexkit_schema_version VALUES ('payer', 999, 0);",
        )
        .unwrap();
    let output = Command::new(&binary)
        .arg("restore")
        .arg(&folder_payer)
        .arg("--json")
        .arg("--into")
        .arg(root.path().join("data-payer"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let (_, answer) = progress_then_answer(&output.stdout);
    assert_eq!(
        answer["code"], "update_required",
        "payer store must give update_required: {answer}"
    );

    // 3. `entries[].formats` with a number higher than what this program reads.
    let stores: serde_json::Value =
        serde_json::from_str(include_str!("../../../scripts/release/stores.json")).unwrap();
    let current = stores["store.db"].as_u64().unwrap();
    let folder_formats = root.path().join("formats-folder");
    write_baseline_store(&folder_formats.join("thalamus-harness_store/store.db"));
    for (number, expected_result, expected_code) in [
        (current + 1000, "refused", "update_required"),
        (current, "would_place", "would_place"),
    ] {
        let description = serde_json::json!({
            "format": "engram-restore/v1",
            "module": "thalamus-harness",
            "entries": [{"id": "thalamus-harness/store", "path": "thalamus-harness_store",
                         "formats": {"store.db": number}}]
        });
        std::fs::write(folder_formats.join("restore.json"), description.to_string()).unwrap();
        let output = Command::new(&binary)
            .arg("restore")
            .arg(&folder_formats)
            .arg("--check")
            .arg("--json")
            .arg("--into")
            .arg(root.path().join("data-formats"))
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(if expected_result == "refused" { 1 } else { 0 })
        );
        let (_, answer) = progress_then_answer(&output.stdout);
        assert_eq!(answer["result"], expected_result, "{answer}");
        assert_eq!(answer["code"], expected_code, "{answer}");
    }
}

#[test]
fn restore_json_caller_undo_folder_and_duplicate_ids() {
    let binary = staged_harness();
    let root = tempfile::tempdir().unwrap();
    let (folder, data, caller_undo) = (
        root.path().join("backup"),
        root.path().join("data"),
        root.path().join("caller-undo"),
    );
    write_baseline_store(&folder.join("0/store.db"));
    // A store of its own already in `data`, marked by a table the backup lacks.
    let live_before = data.join("store.db");
    write_baseline_store(&live_before);
    rusqlite::Connection::open(&live_before)
        .unwrap()
        .execute("CREATE TABLE marker_from_here (id INTEGER)", [])
        .unwrap();
    std::fs::create_dir(&caller_undo).unwrap();

    let has_marker = |path: &std::path::Path| -> bool {
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='marker_from_here'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
            == 1
    };

    let stores: serde_json::Value =
        serde_json::from_str(include_str!("../../../scripts/release/stores.json")).unwrap();
    let store_format = stores["store.db"].as_u64().unwrap();
    let description = serde_json::json!({
        "format": "engram-restore/v1",
        "module": "thalamus-harness",
        "restore_run": "rr_01JTEST",
        "undo": caller_undo.to_string_lossy(),
        "entries": [{"id": "thalamus-harness/store", "path": "0/store.db",
                     "to": "store.db", "format": "sqlite", "formats": {"store.db": store_format}}]
    });
    std::fs::write(folder.join("restore.json"), description.to_string()).unwrap();

    // A repeated id (even of an entry we don't know) is refused as `folder_unreadable`.
    let mut twice = description.clone();
    twice["entries"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id": "some-other-module/entry", "path": "9"
        }));
    twice["entries"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id": "some-other-module/entry", "path": "10"
        }));
    let twice_file = folder.join("restore.json");
    std::fs::write(&twice_file, twice.to_string()).unwrap();
    let output = Command::new(&binary)
        .arg("restore")
        .arg(&folder)
        .arg("--json")
        .arg("--into")
        .arg(&data)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let (_, answer) = progress_then_answer(&output.stdout);
    assert_eq!(answer["code"], "folder_unreadable", "{answer}");
    assert!(valid_code(answer["code"].as_str().unwrap()));
    assert!(
        has_marker(&live_before),
        "refusal changed nothing in the data folder"
    );

    // Restore with the description that carries `restore_run`, `undo`, `to`, `format`.
    std::fs::write(&twice_file, description.to_string()).unwrap();
    let output = Command::new(&binary)
        .arg("restore")
        .arg(&folder)
        .arg("--json")
        .arg("--into")
        .arg(&data)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let (progress, answer) = progress_then_answer(&output.stdout);
    assert!(!progress.is_empty());
    assert_eq!(answer["result"], "placed");
    assert_eq!(answer["code"], "placed");
    assert_eq!(answer["undo"], caller_undo.to_string_lossy().as_ref());
    assert!(
        !has_marker(&data.join("store.db")),
        "the backup's store was placed"
    );
    assert!(
        has_marker(&caller_undo.join("store.db")),
        "the replaced store is in the named folder"
    );

    // `--undo` on that folder puts it back (`undone`), then answers `nothing`.
    let mut live_after_undo: Option<Vec<u8>> = None;
    for expected in [("undone", "undone"), ("nothing", "nothing")] {
        let output = Command::new(&binary)
            .arg("restore")
            .arg("--undo")
            .arg(&caller_undo)
            .arg("--json")
            .arg("--into")
            .arg(&data)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let (_, answer) = progress_then_answer(&output.stdout);
        assert_eq!(answer["result"], expected.0, "{answer}");
        assert_eq!(answer["code"], expected.1, "{answer}");
        assert!(has_marker(&data.join("store.db")));
        let now_bytes = std::fs::read(data.join("store.db")).unwrap();
        if let Some(before) = &live_after_undo {
            assert_eq!(&now_bytes, before, "the second --undo changes nothing");
        }
        live_after_undo = Some(now_bytes);
    }

    // `--undo` on an empty caller folder answers `nothing` without changing it.
    let empty = root.path().join("empty-undo");
    std::fs::create_dir(&empty).unwrap();
    let output = Command::new(&binary)
        .arg("restore")
        .arg("--undo")
        .arg(&empty)
        .arg("--json")
        .arg("--into")
        .arg(&data)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    let (_, answer) = progress_then_answer(&output.stdout);
    assert_eq!(
        (answer["result"].clone(), answer["code"].clone()),
        ("nothing".into(), "nothing".into())
    );
    assert_eq!(std::fs::read_dir(&empty).unwrap().count(), 0);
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
            ("thalamus_budget_release_owner".into(), 1),
            ("thalamus_budget_release_run".into(), 1),
            ("thalamus_budget_release_unused".into(), 1),
            ("thalamus_call_recovery".into(), 1),
            ("thalamus_card_withdrawal".into(), 1),
            ("thalamus_client_messages".into(), 1),
            ("thalamus_closed_parts".into(), 1),
            ("thalamus_delivery_session_index".into(), 1),
            ("thalamus_fetched".into(), 1),
            ("thalamus_fragment_delete".into(), 1),
            ("thalamus_head_backup".into(), 1),
            ("thalamus_held_steps".into(), 1),
            ("thalamus_high_water".into(), 1),
            ("thalamus_idle_checks".into(), 1),
            ("thalamus_import".into(), 1),
            ("thalamus_import_deletion".into(), 1),
            ("thalamus_import_prepare".into(), 1),
            ("thalamus_journal_position".into(), 1),
            ("thalamus_late_calls".into(), 1),
            ("thalamus_late_dispatch_epoch".into(), 1),
            ("thalamus_ledger".into(), 1),
            ("thalamus_legacy_discard".into(), 1),
            ("thalamus_limits_word".into(), 1),
            ("thalamus_media_boundary".into(), 1),
            ("thalamus_open_turn_notes".into(), 1),
            ("thalamus_own_signs".into(), 1),
            ("thalamus_payer_pending_run".into(), 1),
            ("thalamus_post_tool".into(), 1),
            ("thalamus_pre_tool".into(), 1),
            ("thalamus_restored_sessions".into(), 1),
            ("thalamus_retirement_erase".into(), 1),
            ("thalamus_ride_refs".into(), 1),
            ("thalamus_routing_admissions".into(), 1),
            ("thalamus_routing_paid_credits".into(), 1),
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
        vec!["harness-move".into(), "abort".into(), "--bogus".into()],
        vec!["harness-move".into(), "translate".into()],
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
