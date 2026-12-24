//! Harness test counters and executable fixtures.

#[cfg(unix)]
#[path = "../../../tests/support/executable.rs"]
mod executable;
#[cfg(unix)]
pub use executable::write_executable;

/// Write a program that a test starts. A Windows process started meanwhile inherits no open
/// file of this one, so nothing else can hold the new program open.
#[cfg(windows)]
pub fn write_executable(
    path: &std::path::Path,
    mut source: impl std::io::Read,
) -> std::io::Result<()> {
    std::io::copy(&mut source, &mut std::fs::File::create(path)?).map(drop)
}

#[cfg(all(unix, test))]
mod executable_tests;

#[cfg(target_os = "linux")]
#[path = "test_support/owner_death.rs"]
pub mod owner_death;

/// Let a regression test pause an unrelated fork before publishing an executable.
#[cfg(unix)]
pub fn write_fixture_executable(path: &std::path::Path, script: &str, before_write: impl FnOnce()) {
    before_write();
    write_executable(path, script.as_bytes()).unwrap();
}

thread_local! {
    static LEDGER_RECEIPT_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-support")]
pub(crate) fn count_ledger_receipt_read() {
    LEDGER_RECEIPT_READS.set(LEDGER_RECEIPT_READS.get() + 1);
}

/// Point reads attempted on this thread since the last call, including misses.
pub fn take_ledger_receipt_reads() -> u64 {
    LEDGER_RECEIPT_READS.replace(0)
}

/// Assert that sending `signal` through the adapter reports true while the host
/// is live, and false after the host has been killed and reaped.
#[cfg(unix)]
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

#[cfg(windows)]
pub use crate::windows_pipe::test_support::assert_owner_only as assert_owner_only_pipe;

/// CPU time for the test process, across all its threads, in microseconds.
#[cfg(windows)]
pub fn process_cpu_us() -> u64 {
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::Threading::{GetCurrentProcess, GetProcessTimes},
    };
    let [mut created, mut exited, mut kernel, mut user] = [FILETIME::default(); 4];
    // SAFETY: GetCurrentProcess returns a pseudo-handle and the four outputs are writable.
    let ok = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut created,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    };
    assert_ne!(ok, 0, "{}", std::io::Error::last_os_error());
    let ticks = |at: FILETIME| (u64::from(at.dwHighDateTime) << 32) | u64::from(at.dwLowDateTime);
    (ticks(kernel) + ticks(user)) / 10
}

#[cfg(windows)]
pub use crate::process_identity::windows::crash_test_process;
