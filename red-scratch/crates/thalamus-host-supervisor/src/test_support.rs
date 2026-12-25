//! Cross-process monotonic timestamps for owner-death diagnostics with `test-support`.

use std::io::Write;
use std::path::Path;

pub const OWNER_TRACE: &str = "THALAMUS_TEST_OWNER_TRACE";

pub fn owner_event(event: &str) {
    let Some(path) = std::env::var_os(OWNER_TRACE) else {
        return;
    };
    owner_event_at(Path::new(&path), event);
}

pub fn owner_event_at(path: &Path, event: &str) {
    let mut time: libc::timespec = unsafe { std::mem::zeroed() };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut time) };
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let line = format!(
            "{}.{:09} pid={} {event}\n",
            time.tv_sec,
            time.tv_nsec,
            std::process::id()
        );
        let _ = file.write_all(line.as_bytes());
    }
}
