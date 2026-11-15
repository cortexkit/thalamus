//! Executable fixtures shared by Unix harness tests.

#[path = "../../../tests/support/executable.rs"]
mod executable;
pub use executable::write_executable;

#[cfg(test)]
mod executable_tests;

#[cfg(target_os = "linux")]
#[path = "test_support/owner_death.rs"]
pub mod owner_death;

/// Let a regression test pause an unrelated fork before publishing an executable.
pub fn write_fixture_executable(path: &std::path::Path, script: &str, before_write: impl FnOnce()) {
    before_write();
    write_executable(path, script.as_bytes()).unwrap();
}

/// Assert that sending `signal` through the adapter reports true while the host
/// is live, and false after the host has been killed and reaped.
pub fn assert_supervisor_signal_ack<E: std::fmt::Debug>(
    signal: i32,
    mut send: impl FnMut(i32) -> Result<bool, E>,
    reap: impl FnOnce(),
) {
    assert!(send(signal).unwrap(), "live host signal ACK changed");
    let _ = send(crate::process_identity::KILL).unwrap();
    reap();
    assert!(!send(signal).unwrap(), "reaped host signal ACK changed");
}
