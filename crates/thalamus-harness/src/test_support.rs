//! Executable fixtures shared by Unix harness tests.

#[cfg(target_os = "linux")]
#[path = "test_support/owner_death.rs"]
pub mod owner_death;

/// Write an executable in a separate process, not in the multithreaded test runner.
/// Even a writer marked close-on-exec can be inherited by a concurrent fork until that
/// child execs, causing Linux to reject our exec with ETXTBSY (text file busy). Waiting
/// for the writer process to exit leaves no writable descriptor for another test's child
/// to inherit. The callback lets regression tests pause an unrelated fork before the
/// fixture-writing process starts.
pub fn write_fixture_executable(path: &std::path::Path, script: &str, before_write: impl FnOnce()) {
    use std::os::unix::fs::PermissionsExt;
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
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

/// Assert that sending `signal` through the adapter reports true while the host
/// group is live, and false after the group has been killed and reaped.
pub fn assert_supervisor_signal_ack<E: std::fmt::Debug>(
    signal: i32,
    mut send: impl FnMut(i32) -> Result<bool, E>,
    reap: impl FnOnce(),
) {
    assert!(send(signal).unwrap(), "live group signal ACK changed");
    let _ = send(crate::process_identity::KILL).unwrap();
    reap();
    assert!(!send(signal).unwrap(), "reaped group signal ACK changed");
}
