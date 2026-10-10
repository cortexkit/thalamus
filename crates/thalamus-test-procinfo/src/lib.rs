#![deny(unsafe_code)]

#[cfg(target_os = "macos")]
use std::collections::HashMap;

#[cfg(target_os = "macos")]
#[repr(C)]
#[derive(Clone, Copy)]
struct ProcessUidEntry {
    pid: i32,
    uid: u32,
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
unsafe extern "C" {
    fn thalamus_process_uid_snapshot(entries: *mut *mut ProcessUidEntry, count: *mut usize) -> i32;
    fn thalamus_process_uid_snapshot_free(entries: *mut ProcessUidEntry);
}

#[cfg(target_os = "macos")]
struct ProcessUidEntries(*mut ProcessUidEntry);

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
impl Drop for ProcessUidEntries {
    fn drop(&mut self) {
        // SAFETY: this pointer is owned by the C snapshot allocator and is freed once.
        unsafe { thalamus_process_uid_snapshot_free(self.0) };
    }
}

/// Read effective process uids from one KERN_PROC_ALL snapshot without launching a process.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
pub fn process_uids() -> Option<HashMap<u32, u32>> {
    let mut entries = std::ptr::null_mut();
    let mut count = 0;
    // SAFETY: the C helper initializes both outputs and returns a buffer with `count`
    // entries allocated by its matching free function.
    let error = unsafe { thalamus_process_uid_snapshot(&mut entries, &mut count) };
    if error != 0 {
        eprintln!(
            "real-daemon run pruning skipped: KERN_PROC_ALL sysctl failed: {}",
            std::io::Error::from_raw_os_error(error)
        );
        return None;
    }
    if entries.is_null() {
        eprintln!("real-daemon run pruning skipped: sysctl returned no process UID buffer");
        return None;
    }
    let _owned_entries = ProcessUidEntries(entries);
    // SAFETY: the helper allocated at least `count` entries and retains ownership until
    // the guard above drops after this slice is no longer used.
    let entries = unsafe { std::slice::from_raw_parts(entries, count) };
    let mut uids = HashMap::with_capacity(count);
    for entry in entries {
        if entry.pid > 0 {
            uids.insert(entry.pid as u32, entry.uid);
        }
    }
    if uids.is_empty() {
        eprintln!("real-daemon run pruning skipped: sysctl returned no process records");
        None
    } else {
        Some(uids)
    }
}
