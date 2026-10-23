//! Narrow safe wrappers for background-thread priority and store-volume space.
use std::{io, path::Path};

/// Lower only the calling thread. Call this on a dedicated OS thread, never on
/// an executor or blocking-pool thread that will later run unrelated work.
#[cfg(target_os = "linux")]
pub fn lower_thread_priority() -> io::Result<()> {
    // Linux applies PRIO_PROCESS with id zero to the calling thread, not its peers.
    // SAFETY: setpriority takes scalar arguments and retains no pointers.
    if unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 19) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
pub const QOS_CLASS_BACKGROUND: u32 = 0x09;
#[cfg(target_os = "macos")]
unsafe extern "C" {
    fn pthread_set_qos_class_self_np(class: u32, relative_priority: i32) -> i32;
    fn pthread_get_qos_class_np(
        thread: libc::pthread_t,
        class: *mut u32,
        relative_priority: *mut i32,
    ) -> i32;
}
/// Use Darwin's background QoS for both low CPU and throttled disk I/O priority.
#[cfg(target_os = "macos")]
pub fn lower_thread_priority() -> io::Result<()> {
    // SAFETY: this changes only the calling thread and takes scalar arguments.
    let error = unsafe { pthread_set_qos_class_self_np(QOS_CLASS_BACKGROUND, 0) };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error));
    }
    Ok(())
}
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn lower_thread_priority() -> io::Result<()> {
    Err(io::Error::other("background thread priority unsupported"))
}

/// Observe the calling thread's nice value on Linux or QoS class on Darwin.
#[cfg(target_os = "linux")]
pub fn thread_priority() -> io::Result<i32> {
    // SAFETY: errno is thread-local and getpriority takes only scalar arguments.
    unsafe {
        *libc::__errno_location() = 0;
        let priority = libc::getpriority(libc::PRIO_PROCESS, 0);
        if *libc::__errno_location() != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(priority)
    }
}
#[cfg(target_os = "macos")]
pub fn thread_priority() -> io::Result<i32> {
    let (mut class, mut relative) = (0, 0);
    // SAFETY: pthread_self is valid here; both writable outputs live through the call.
    let error =
        unsafe { pthread_get_qos_class_np(libc::pthread_self(), &mut class, &mut relative) };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error));
    }
    Ok(class as i32)
}
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn thread_priority() -> io::Result<i32> {
    Err(io::Error::other("background thread priority unsupported"))
}

/// Available bytes for an ordinary user, excluding filesystem-reserved blocks.
#[cfg(unix)]
pub fn available_bytes(directory: &Path) -> io::Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(directory.as_os_str().as_bytes())?;
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: path is NUL-terminated and info points to sufficient writable storage.
    if unsafe { libc::statvfs(path.as_ptr(), info.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful statvfs initialized the output structure.
    let info = unsafe { info.assume_init() };
    Ok((u128::from(info.f_bavail) * u128::from(info.f_frsize)).min(u128::from(u64::MAX)) as u64)
}
/// Available bytes for the calling user on the volume holding `directory`, after
/// quotas: GetDiskFreeSpaceExW's free-bytes-available-to-caller.
#[cfg(windows)]
pub fn available_bytes(directory: &Path) -> io::Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    extern "system" {
        fn GetDiskFreeSpaceExW(
            directory: *const u16,
            available_to_caller: *mut u64,
            total: *mut u64,
            total_free: *mut u64,
        ) -> i32;
    }
    // Like statvfs, the query refuses a path that doesn't exist.
    std::fs::metadata(directory)?;
    let wide: Vec<u16> = directory.as_os_str().encode_wide().chain([0]).collect();
    let mut available = 0u64;
    // SAFETY: `wide` is NUL-terminated and outlives the call; the two totals may be
    // null, and `available` is writable storage for the one output we read.
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut available,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(available)
}
#[cfg(not(any(unix, windows)))]
pub fn available_bytes(_: &Path) -> io::Result<u64> {
    Err(io::Error::other("store-volume space query unsupported"))
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;
    #[test]
    fn free_space_uses_the_existing_path_and_refuses_a_missing_one() {
        let dir = tempfile::tempdir().unwrap();
        assert!(available_bytes(dir.path()).unwrap() > 0);
        assert!(available_bytes(&dir.path().join("missing")).is_err());
    }
}
