use super::{current_sid, open, token_user_sid, wait_for_process};
use std::{
    ffi::OsString,
    io,
    mem::size_of,
    os::windows::{
        ffi::OsStringExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::PathBuf,
    ptr::null_mut,
};
use windows_sys::{
    Wdk::System::Threading::{NtQueryInformationProcess, ProcessCommandLineInformation},
    Win32::{
        Foundation::{
            LocalFree, ERROR_NO_MORE_FILES, HANDLE, INVALID_HANDLE_VALUE, UNICODE_STRING,
        },
        System::{
            Diagnostics::ToolHelp::{
                CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W,
                TH32CS_SNAPPROCESS,
            },
            Threading::{QueryFullProcessImageNameW, PROCESS_NAME_WIN32},
        },
        UI::Shell::CommandLineToArgvW,
    },
};

pub struct UserProcess {
    pub pid: u32,
    pub parent: u32,
    pub program: PathBuf,
    /// Arguments excluding argv[0]. A command line is queried only for the requested image names.
    pub arguments: Option<Vec<OsString>>,
}

/// List live processes with the same token user SID as the caller, not merely the same session
/// or group. Inaccessible and exited processes are omitted.
pub fn processes_of_current_user(command_line_names: &[&str]) -> io::Result<Vec<UserProcess>> {
    let uid = current_sid()?;
    // SAFETY: TH32CS_SNAPPROCESS needs no process handle or separate input buffer.
    let raw = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful call returned a fresh, closable handle.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut entry = PROCESSENTRY32W {
        dwSize: size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    let mut processes = Vec::new();
    let mut next: unsafe extern "system" fn(HANDLE, *mut PROCESSENTRY32W) -> i32 = Process32FirstW;
    loop {
        // SAFETY: the owned snapshot is live and `entry` has the required size field.
        if unsafe { next(snapshot.as_raw_handle(), &mut entry) } == 0 {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                Ok(processes)
            } else {
                Err(error)
            };
        }
        next = Process32NextW;
        let pid = entry.th32ProcessID;
        let Some(process) = open(pid).ok().flatten() else {
            continue;
        };
        let raw = process.as_raw_handle();
        if !token_user_sid(raw).is_ok_and(|owner| owner == uid) {
            continue;
        }
        let Some(program) = image_path(raw) else {
            continue;
        };
        let arguments = program.file_name().and_then(|name| {
            let name = name.to_str()?;
            command_line_names
                .iter()
                .any(|candidate| name.eq_ignore_ascii_case(candidate))
                .then(|| command_line(raw))
                .flatten()
        });
        if matches!(wait_for_process(&process, 0), Ok(false)) {
            processes.push(UserProcess {
                pid,
                parent: entry.th32ParentProcessID,
                program,
                arguments,
            });
        }
    }
}

fn image_path(process: HANDLE) -> Option<PathBuf> {
    let mut units = vec![0u16; 32_768];
    let mut count = units.len() as u32;
    // SAFETY: the live process handle has query access and `units` has room for `count` UTF-16 units.
    if unsafe {
        QueryFullProcessImageNameW(process, PROCESS_NAME_WIN32, units.as_mut_ptr(), &mut count)
    } == 0
    {
        return None;
    }
    Some(OsString::from_wide(units.get(..count as usize)?).into())
}

fn command_line(process: HANDLE) -> Option<Vec<OsString>> {
    let mut bytes = 0;
    // SAFETY: a null buffer with zero length asks the kernel only for the necessary size.
    unsafe {
        NtQueryInformationProcess(
            process,
            ProcessCommandLineInformation,
            null_mut(),
            0,
            &mut bytes,
        )
    };
    if bytes as usize <= size_of::<UNICODE_STRING>() || bytes > 128 * 1024 {
        return None;
    }
    // Use aligned, initialized storage so we can bound the returned pointer to this allocation.
    let mut record = vec![0usize; (bytes as usize).div_ceil(size_of::<usize>())];
    let mut written = 0;
    // SAFETY: ProcessCommandLineInformation copies the string into `record`, not into the target
    // process. The live handle and storage remain valid across the call.
    if unsafe {
        NtQueryInformationProcess(
            process,
            ProcessCommandLineInformation,
            record.as_mut_ptr().cast(),
            bytes,
            &mut written,
        )
    } < 0
        || written as usize <= size_of::<UNICODE_STRING>()
        || written > bytes
    {
        return None;
    }
    // SAFETY: the successful query wrote a UNICODE_STRING at the aligned start of `record`.
    let text = unsafe { &*record.as_ptr().cast::<UNICODE_STRING>() };
    let offset = text.Buffer.addr().checked_sub(record.as_ptr().addr())?;
    let len = usize::from(text.Length);
    if len == 0
        || !len.is_multiple_of(2)
        || !offset.is_multiple_of(2)
        || offset < size_of::<UNICODE_STRING>()
        || offset.checked_add(len)? > written as usize
    {
        return None;
    }
    // SAFETY: offset and length were checked against this aligned and initialized allocation.
    let units = unsafe {
        std::slice::from_raw_parts(
            record.as_ptr().cast::<u8>().add(offset).cast::<u16>(),
            len / 2,
        )
    };
    if units.contains(&0) {
        return None;
    }
    let terminated: Vec<_> = units.iter().copied().chain([0]).collect();
    let mut count = 0;
    // SAFETY: the command line is NUL-terminated and count is writable.
    let args = unsafe { CommandLineToArgvW(terminated.as_ptr(), &mut count) };
    if args.is_null() {
        return None;
    }
    // SAFETY: CommandLineToArgvW returns `count` pointers to NUL-terminated strings. Copy them
    // before freeing the entire result with LocalFree.
    let arguments = unsafe {
        let arguments = (1..count)
            .map(|i| {
                let arg = *args.add(i as usize);
                let mut end = 0;
                while *arg.add(end) != 0 {
                    end += 1;
                }
                OsString::from_wide(std::slice::from_raw_parts(arg, end))
            })
            .collect();
        LocalFree(args.cast());
        arguments
    };
    Some(arguments)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_personal_process_list_reads_a_command_line_only_for_allowed_images() {
        let pid = std::process::id();
        let exe = std::env::current_exe().unwrap();
        let image = exe
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_ascii_uppercase();
        let process = |names: &[&str]| {
            processes_of_current_user(names)
                .unwrap()
                .into_iter()
                .find(|process| process.pid == pid)
                .unwrap()
        };
        let hidden = process(&["not-the-running-program.exe"]);
        assert!(hidden.arguments.is_none());
        assert_ne!(hidden.parent, pid);
        assert_eq!(
            hidden.program.canonicalize().unwrap(),
            exe.canonicalize().unwrap()
        );
        let visible = process(&[&image]);
        assert_eq!(
            visible.arguments.unwrap(),
            std::env::args_os().skip(1).collect::<Vec<_>>()
        );
    }
}
