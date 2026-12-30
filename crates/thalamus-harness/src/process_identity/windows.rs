use super::{IdentityError, ProcessIdentity};
use std::io;
use std::mem::{size_of, MaybeUninit};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::null_mut;
use windows_sys::Win32::Foundation::{
    LocalFree, ERROR_INSUFFICIENT_BUFFER, FILETIME, HANDLE, WAIT_FAILED, WAIT_OBJECT_0,
    WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::Authorization::ConvertSidToStringSidW;
use windows_sys::Win32::Security::{GetTokenInformation, TokenUser, TOKEN_QUERY, TOKEN_USER};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetProcessTimes, OpenProcess, OpenProcessToken, WaitForSingleObject,
    PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
};

mod file_owner;
mod list;
mod unlink;
pub use file_owner::store_owned_by_current_user;
pub use list::{processes_of_current_user, UserProcess};
pub use unlink::unlink_beneath;

fn open(pid: u32) -> Result<Option<OwnedHandle>, IdentityError> {
    if pid <= 4 {
        return Err(IdentityError::Mismatch(pid));
    }
    // SAFETY: the PID is an input value. The returned process handle, if any, is owned.
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if raw.is_null() {
        return Ok(None);
    }
    // SAFETY: OpenProcess returned a real handle; no other owner will close it.
    Ok(Some(unsafe { OwnedHandle::from_raw_handle(raw) }))
}

pub(super) fn read_identity(pid: u32) -> Result<Option<ProcessIdentity>, IdentityError> {
    let Some(process) = open(pid)? else {
        return Ok(None);
    };
    if wait_for_process(&process, 0)? {
        return Ok(None);
    }
    Ok(Some(identity_for_handle(pid, &process)?))
}

/// Opens and checks the same handle the caller will wait on, so PID reuse after the check
/// cannot redirect the wait. A missing, exited, or replaced process needs no wait.
pub(crate) fn open_recorded(
    recorded: &ProcessIdentity,
) -> Result<Option<OwnedHandle>, IdentityError> {
    let Some(process) = open(recorded.pid)? else {
        return Ok(None);
    };
    if wait_for_process(&process, 0)? || creation_stamp(process.as_raw_handle())? != recorded.start
    {
        return Ok(None);
    }
    Ok(Some(process))
}

pub(super) fn identity_for_handle(pid: u32, process: &OwnedHandle) -> io::Result<ProcessIdentity> {
    let raw = process.as_raw_handle();
    Ok(ProcessIdentity {
        pid,
        start: creation_stamp(raw)?,
        group: 0,
        uid: token_user_sid(raw)?,
    })
}

fn creation_stamp(process: HANDLE) -> io::Result<String> {
    let [mut created, mut exited, mut kernel, mut user] = [FILETIME::default(); 4];
    // SAFETY: process is a live handle; all four outputs are writable FILETIMEs.
    if unsafe { GetProcessTimes(process, &mut created, &mut exited, &mut kernel, &mut user) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(((u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime)).to_string())
}

pub(super) fn current_sid() -> io::Result<String> {
    // SAFETY: GetCurrentProcess returns a pseudo-handle that does not need to be closed.
    token_user_sid(unsafe { GetCurrentProcess() })
}

fn token_user_sid(process: HANDLE) -> io::Result<String> {
    let token = process_token(process)?;
    let (buffer, _) = token_information(&token, TokenUser, size_of::<TOKEN_USER>())?;
    // SAFETY: the successful TokenUser query initialized the aligned TOKEN_USER and its SID.
    let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
    sid_string(user.User.Sid)
}

fn process_token(process: HANDLE) -> io::Result<OwnedHandle> {
    let mut token = null_mut();
    // SAFETY: process is valid and token is a writable handle slot.
    if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: OpenProcessToken returned a real handle owned by this call.
    Ok(unsafe { OwnedHandle::from_raw_handle(token) })
}

fn token_information(
    token: &OwnedHandle,
    class: windows_sys::Win32::Security::TOKEN_INFORMATION_CLASS,
    minimum: usize,
) -> io::Result<(Vec<MaybeUninit<usize>>, usize)> {
    let raw = token.as_raw_handle();
    let mut bytes = 0;
    // SAFETY: a zero-length buffer requests only the required length.
    let result = unsafe { GetTokenInformation(raw, class, null_mut(), 0, &mut bytes) };
    if result == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(error);
        }
    }
    if (bytes as usize) < minimum {
        return Err(io::Error::other("incomplete process token information"));
    }
    // The returned TOKEN_USER contains a pointer, so align its storage to pointer width.
    let mut buffer =
        vec![MaybeUninit::<usize>::uninit(); (bytes as usize).div_ceil(size_of::<usize>())];
    let mut written = 0;
    // SAFETY: buffer has room for `bytes` bytes; written is a writable size output.
    if unsafe { GetTokenInformation(raw, class, buffer.as_mut_ptr().cast(), bytes, &mut written) }
        == 0
    {
        return Err(io::Error::last_os_error());
    }
    if written < minimum as u32 || written > bytes {
        return Err(io::Error::other("incomplete process token information"));
    }
    Ok((buffer, written as usize))
}

fn sid_string(sid: windows_sys::Win32::Security::PSID) -> io::Result<String> {
    let mut text = null_mut();
    // SAFETY: callers pass a SID from a live token buffer or security descriptor.
    if unsafe { ConvertSidToStringSidW(sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful conversion allocated a NUL-terminated UTF-16 SID string.
    let sid = unsafe {
        let mut len = 0;
        while *text.add(len) != 0 {
            len += 1;
        }
        let sid = String::from_utf16(std::slice::from_raw_parts(text, len));
        LocalFree(text.cast());
        sid
    };
    sid.map_err(io::Error::other)
}

pub(crate) fn wait_for_process(process: &OwnedHandle, milliseconds: u32) -> io::Result<bool> {
    // SAFETY: this borrows a live process handle with SYNCHRONIZE access for the full wait.
    match unsafe { WaitForSingleObject(process.as_raw_handle(), milliseconds) } {
        WAIT_OBJECT_0 => Ok(true),
        WAIT_TIMEOUT => Ok(false),
        WAIT_FAILED => Err(io::Error::last_os_error()),
        _ => Err(io::Error::other("unexpected result waiting for a process")),
    }
}

/// Emulate an external crash of a process that the test launched. Only tests with
/// the launch record may call this; it is not a production stop operation.
#[cfg(feature = "test-support")]
pub fn crash_test_process(recorded: &ProcessIdentity) -> Result<bool, IdentityError> {
    use windows_sys::Win32::System::Threading::{TerminateProcess, PROCESS_TERMINATE};

    if recorded.pid <= 4 || recorded.uid != current_sid()? {
        return Err(IdentityError::Mismatch(recorded.pid));
    }
    // SAFETY: the PID is an input value. A successful call returns an owned handle.
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE | PROCESS_TERMINATE,
            0,
            recorded.pid,
        )
    };
    if raw.is_null() {
        let error = io::Error::last_os_error();
        return if error.raw_os_error()
            == Some(windows_sys::Win32::Foundation::ERROR_INVALID_PARAMETER as i32)
        {
            Ok(false)
        } else {
            Err(error.into())
        };
    }
    // SAFETY: OpenProcess returned a real handle; no other owner will close it.
    let process = unsafe { OwnedHandle::from_raw_handle(raw) };
    if wait_for_process(&process, 0)? {
        return Ok(false);
    }
    if identity_for_handle(recorded.pid, &process)? != *recorded {
        return Err(IdentityError::Mismatch(recorded.pid));
    }
    // SAFETY: `process` holds the same handle whose identity was just verified.
    if unsafe { TerminateProcess(process.as_raw_handle(), 1) } == 0 {
        let error = io::Error::last_os_error();
        return if wait_for_process(&process, 0)? {
            Ok(false)
        } else {
            Err(error.into())
        };
    }
    Ok(true)
}
