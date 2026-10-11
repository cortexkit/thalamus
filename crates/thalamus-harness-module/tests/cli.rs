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
    }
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
        serde_json::json!({"harness_ledger":3})
    );
}
