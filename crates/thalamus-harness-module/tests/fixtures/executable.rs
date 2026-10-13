// Write executable fixtures in a separate process, not in the multithreaded test runner.
// Even a CLOEXEC writer can be inherited by a concurrent fork until that child execs,
// causing Linux to reject our exec with ETXTBSY. Waiting for the writer process to exit
// leaves no writable descriptor for another test's child to inherit.
// The callback lets the regression inspect the runner's descriptor table before writing.
pub(crate) fn write_fixture_executable(
    path: &std::path::Path,
    script: &str,
    before_write: impl FnOnce(),
) {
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
