//! Facts about this process's operating-system account and installation that only a
//! system call can give. They live here because the harness module forbids unsafe code.

/// The name of the account this process runs as, from the operating system's account
/// database rather than the inherited `USER` variable. `None` when the database has no
/// entry for the effective user id.
#[cfg(unix)]
pub fn effective_user_name() -> std::io::Result<Option<String>> {
    use std::{ffi::CStr, mem::MaybeUninit, ptr};

    let mut entry = MaybeUninit::<libc::passwd>::uninit();
    let mut result = ptr::null_mut();
    let mut buffer = vec![0u8; 16 * 1024];
    // SAFETY: getpwuid_r writes the entry and its strings into the storage passed to it;
    // `buffer` and `entry` outlive the call.
    let status = unsafe {
        libc::getpwuid_r(
            libc::geteuid(),
            entry.as_mut_ptr(),
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    if status != 0 {
        return Err(std::io::Error::from_raw_os_error(status));
    }
    if result.is_null() {
        return Ok(None);
    }
    // SAFETY: a non-null result points at the initialized entry, whose name is a
    // NUL-terminated string inside `buffer`; it is copied before `buffer` is dropped.
    let name = unsafe { CStr::from_ptr((*result).pw_name) };
    Ok(Some(name.to_string_lossy().into_owned()))
}

/// The Windows directory on the system drive (`GetSystemWindowsDirectoryW`), which a
/// per-user environment can't redirect.
#[cfg(windows)]
pub fn system_windows_directory() -> std::io::Result<String> {
    use windows_sys::Win32::System::SystemInformation::GetSystemWindowsDirectoryW;

    let mut buffer = [0u16; 260];
    // SAFETY: the buffer is writable for exactly the length passed to the call.
    let len =
        unsafe { GetSystemWindowsDirectoryW(buffer.as_mut_ptr(), buffer.len() as u32) } as usize;
    if len == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // A length at or above the buffer's is the size the call needed, not a path.
    if len >= buffer.len() {
        return Err(std::io::Error::other(
            "the Windows directory is longer than the buffer",
        ));
    }
    Ok(String::from_utf16_lossy(&buffer[..len]))
}

#[cfg(all(test, unix))]
mod tests {
    // A container may run under a user id with no account entry, so only a name that
    // is found is checked.
    #[test]
    fn an_account_name_found_is_not_empty() {
        if let Some(name) = super::effective_user_name().unwrap() {
            assert!(!name.is_empty());
        }
    }
}
