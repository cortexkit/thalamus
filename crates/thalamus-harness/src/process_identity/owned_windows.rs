use super::{windows, IdentityError, ProcessIdentity, KEEPER_GRACE, REAP_MARGIN};
use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::mem::{size_of, MaybeUninit};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::ExitStatusExt;
use std::path::Path;
use std::process::ExitStatus;
use std::ptr::{null, null_mut};
use std::time::{Duration, Instant};
use windows_sys::Win32::Foundation::{DuplicateHandle, DUPLICATE_SAME_ACCESS, HANDLE};
use windows_sys::Win32::Globalization::{
    CompareStringOrdinal, CSTR_EQUAL, CSTR_GREATER_THAN, CSTR_LESS_THAN,
};
use windows_sys::Win32::Storage::FileSystem::{GetFileType, FILE_TYPE_PIPE};
use windows_sys::Win32::System::Console::{GenerateConsoleCtrlEvent, CTRL_BREAK_EVENT};
use windows_sys::Win32::System::JobObjects::{
    CreateJobObjectW, JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Threading::{
    CreateProcessW, DeleteProcThreadAttributeList, GetCurrentProcess, GetExitCodeProcess,
    InitializeProcThreadAttributeList, ResumeThread, TerminateProcess, UpdateProcThreadAttribute,
    CREATE_NEW_PROCESS_GROUP, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT,
    EXTENDED_STARTUPINFO_PRESENT, INFINITE, LPPROC_THREAD_ATTRIBUTE_LIST, PROCESS_INFORMATION,
    PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROC_THREAD_ATTRIBUTE_JOB_LIST, STARTF_USESTDHANDLES,
    STARTUPINFOEXW,
};

/// The child ends of the standard streams. Each must be a real, inheritable handle
/// opened with access appropriate for the stream.
pub struct WindowsStdio<'a> {
    pub stdin: BorrowedHandle<'a>,
    pub stdout: BorrowedHandle<'a>,
    pub stderr: BorrowedHandle<'a>,
}

/// Launch inputs for a keeper. Stdout, stderr, stdin and the explicitly listed
/// handles are the only handles the child can inherit from the keeper.
pub struct WindowsLaunch<'a> {
    /// Absolute path to a native executable. Does not resolve a shell command or batch file.
    pub executable: &'a Path,
    /// Arguments excluding argv[0], quoted for the Windows C runtime argument parser.
    pub args: &'a [OsString],
    /// Complete environment, or `None` to inherit the keeper's environment.
    pub environment: Option<&'a [(OsString, OsString)]>,
    pub working_dir: Option<&'a Path>,
    pub stdio: WindowsStdio<'a>,
    /// Additional real, inheritable handles. The child sees their original handle values.
    /// Do not use broad handle inheritance in concurrent launches from the keeper.
    pub inherited_handles: &'a [BorrowedHandle<'a>],
}

/// The launch-only authority to stop a Windows host and all its descendants. The job
/// is private to the keeper; dropping its last handle also ends its processes.
#[derive(Debug)]
pub struct WindowsOwnedChild {
    job: OwnedHandle,
    process: OwnedHandle,
    identity: ProcessIdentity,
}

impl WindowsOwnedChild {
    /// Starts the host in a private process group and a nested job with no breakaway.
    /// The kernel assigns the job at process creation, before any child can spawn.
    /// The job-list attribute requires Windows 10 / Windows Server 2016 or later.
    /// Records the captured identity before the host runs. If recording fails, the
    /// job's kill-on-close limit ends the still-suspended host.
    pub fn spawn_recorded(
        launch: WindowsLaunch<'_>,
        record: impl FnOnce(&ProcessIdentity) -> io::Result<()>,
    ) -> Result<Self, IdentityError> {
        Self::spawn_recorded_inner(launch, None, record)
    }

    /// Like [`Self::spawn_recorded`], but also exposes `pipe` as C runtime (CRT)
    /// descriptor 3 in the child. All four descriptors must be inheritable pipe handles.
    pub fn spawn_recorded_with_pipe_fd3(
        launch: WindowsLaunch<'_>,
        pipe: BorrowedHandle<'_>,
        record: impl FnOnce(&ProcessIdentity) -> io::Result<()>,
    ) -> Result<Self, IdentityError> {
        Self::spawn_recorded_inner(launch, Some(pipe), record)
    }

    fn spawn_recorded_inner(
        launch: WindowsLaunch<'_>,
        pipe_fd3: Option<BorrowedHandle<'_>>,
        record: impl FnOnce(&ProcessIdentity) -> io::Result<()>,
    ) -> Result<Self, IdentityError> {
        let job = create_job()?;
        let (process, thread, pid) = spawn_process(
            launch,
            Some(&job),
            CREATE_NEW_PROCESS_GROUP | CREATE_SUSPENDED,
            pipe_fd3,
        )?;
        if pid <= 4 {
            return Err(IdentityError::Mismatch(pid));
        }
        let identity = windows::identity_for_handle(pid, &process)?;
        record(&identity)?;
        // SAFETY: `thread` owns the initial thread of the suspended child.
        if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Self {
            job,
            process,
            identity,
        })
    }

    pub fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    /// Observes the leader's exit, not the disappearance of all processes in the job.
    pub fn try_wait(&self) -> io::Result<Option<ExitStatus>> {
        try_wait(&self.process)
    }

    /// Waits for the leader to exit. Use [`Self::stop`] to end its entire job.
    pub fn wait(&self) -> io::Result<ExitStatus> {
        wait(&self.process)
    }
}

/// A holder or keeper re-exec. No private job is created, and the child never breaks away
/// from the daemon's job. Closing this handle leaves the helper running in that job.
#[derive(Debug)]
pub struct WindowsHelperChild {
    process: OwnedHandle,
    pid: u32,
}

impl WindowsHelperChild {
    /// Start a helper with only its standard streams and the explicit inherited handles.
    pub fn spawn(launch: WindowsLaunch<'_>) -> io::Result<Self> {
        let (process, _, pid) = spawn_process(launch, None, 0, None)?;
        Ok(Self { process, pid })
    }

    pub fn id(&self) -> u32 {
        self.pid
    }

    pub fn identity(&self) -> Result<ProcessIdentity, IdentityError> {
        Ok(windows::identity_for_handle(self.pid, &self.process)?)
    }

    pub fn try_wait(&self) -> io::Result<Option<ExitStatus>> {
        try_wait(&self.process)
    }

    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        wait(&self.process)
    }

    /// End just this helper (for example, one that was never released to launch its host).
    pub fn kill(&self) -> io::Result<()> {
        if self.pid <= 4 {
            return Err(invalid("refusing to terminate a system process"));
        }
        // SAFETY: this is the live kernel handle returned by this helper's creation.
        check(unsafe { TerminateProcess(self.process.as_raw_handle(), 1) })
    }
}

/// Make only the duplicate inheritable. The original stays private to this process.
pub fn windows_inheritable(handle: BorrowedHandle<'_>) -> io::Result<OwnedHandle> {
    duplicate_inheritable(handle.as_raw_handle())
}

/// Duplicate a launch pipe from a raw handle value supplied to a fresh helper. Duplicating
/// rather than adopting it means a bad argument cannot close some unrelated live handle.
pub fn windows_forward_pipe(value: usize) -> io::Result<OwnedHandle> {
    use windows_sys::Win32::Foundation::{GetHandleInformation, HANDLE_FLAG_INHERIT};
    let handle = value as HANDLE;
    let mut flags = 0;
    // SAFETY: these Win32 queries accept raw untrusted values and fail for invalid handles.
    check(unsafe { GetHandleInformation(handle, &mut flags) })?;
    if flags & HANDLE_FLAG_INHERIT == 0 || unsafe { GetFileType(handle) } != FILE_TYPE_PIPE {
        return Err(invalid("expected an inherited launch pipe"));
    }
    duplicate_inheritable(handle)
}

fn duplicate_inheritable(handle: HANDLE) -> io::Result<OwnedHandle> {
    let mut duplicate = null_mut();
    // SAFETY: DuplicateHandle validates the input and initializes the output on success.
    unsafe {
        let process = GetCurrentProcess();
        check(DuplicateHandle(
            process,
            handle,
            process,
            &mut duplicate,
            0,
            1,
            DUPLICATE_SAME_ACCESS,
        ))?;
        Ok(OwnedHandle::from_raw_handle(duplicate))
    }
}

fn spawn_process(
    launch: WindowsLaunch<'_>,
    job: Option<&OwnedHandle>,
    flags: u32,
    pipe_fd3: Option<BorrowedHandle<'_>>,
) -> io::Result<(OwnedHandle, OwnedHandle, u32)> {
    if !launch.executable.is_absolute() {
        return Err(invalid("host executable path must be absolute"));
    }
    let executable = wide_z(launch.executable.as_os_str())?;
    let mut command = command_line(launch.executable, launch.args)?;
    let environment = launch.environment.map(environment_block).transpose()?;
    let working_dir = launch
        .working_dir
        .map(|dir| wide_z(dir.as_os_str()))
        .transpose()?;
    let jobs = job.map(|job| [job.as_raw_handle()]);
    let stdio = [launch.stdio.stdin, launch.stdio.stdout, launch.stdio.stderr];
    let crt_fds = pipe_fd3
        .map(|pipe| crt_pipe_descriptors([stdio[0], stdio[1], stdio[2], pipe]))
        .transpose()?;
    let mut handles = Vec::new();
    for raw in stdio
        .iter()
        .chain(launch.inherited_handles)
        .chain(pipe_fd3.iter())
        .map(AsRawHandle::as_raw_handle)
    {
        if !handles.contains(&raw) {
            handles.push(raw);
        }
    }
    let mut attributes = AttributeList::new()?;
    if let Some(jobs) = &jobs {
        attributes.add(PROC_THREAD_ATTRIBUTE_JOB_LIST, jobs)?;
    }
    attributes.add(PROC_THREAD_ATTRIBUTE_HANDLE_LIST, &handles)?;
    let mut crt_fds = crt_fds;
    let startup = startup_info(stdio, attributes.raw, crt_fds.as_mut());
    let mut info = PROCESS_INFORMATION::default();
    // SAFETY: strings and environment are terminated, the command line is writable, and
    // the attributes, handle arrays and optional CRT table stay live throughout the call.
    // Win32 validates that the borrowed handles are inheritable. `info` is writable.
    let created = unsafe {
        CreateProcessW(
            executable.as_ptr(),
            command.as_mut_ptr(),
            null(),
            null(),
            1,
            flags | CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT,
            environment
                .as_ref()
                .map_or(null(), |env| env.as_ptr().cast()),
            working_dir.as_ref().map_or(null(), |dir| dir.as_ptr()),
            (&startup as *const STARTUPINFOEXW).cast(),
            &mut info,
        )
    };
    if created == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful creation returned two distinct handles owned by this call.
    let (process, thread) = unsafe {
        (
            OwnedHandle::from_raw_handle(info.hProcess),
            OwnedHandle::from_raw_handle(info.hThread),
        )
    };
    Ok((process, thread, info.dwProcessId))
}

const CRT_TABLE_SIZE: usize = size_of::<i32>() + 4 + 4 * size_of::<HANDLE>();

fn crt_pipe_descriptors(pipes: [BorrowedHandle<'_>; 4]) -> io::Result<[u8; CRT_TABLE_SIZE]> {
    // Match libuv's Windows child stdio table (src/win/process-stdio.c): an int
    // count, a byte of CRT flags per descriptor, then packed HANDLEs in fd order.
    // FOPEN | FPIPE is the flag byte libuv uses for a connected pipe.
    let mut table = [0; CRT_TABLE_SIZE];
    let (count, rest) = table.split_at_mut(size_of::<i32>());
    count.copy_from_slice(&4_i32.to_ne_bytes());
    let (flags, handles) = rest.split_at_mut(4);
    flags.fill(0x01 | 0x08);
    for (pipe, slot) in pipes
        .into_iter()
        .zip(handles.as_chunks_mut::<{ size_of::<HANDLE>() }>().0)
    {
        let handle = pipe.as_raw_handle();
        // SAFETY: the borrowed handle is live and GetFileType only inspects it.
        if unsafe { GetFileType(handle) } != FILE_TYPE_PIPE {
            return Err(invalid("CRT descriptors require pipe handles"));
        }
        slot.copy_from_slice(&(handle as usize).to_ne_bytes());
    }
    Ok(table)
}

fn startup_info(
    stdio: [BorrowedHandle<'_>; 3],
    attributes: LPPROC_THREAD_ATTRIBUTE_LIST,
    crt_fds: Option<&mut [u8; CRT_TABLE_SIZE]>,
) -> STARTUPINFOEXW {
    let mut startup = STARTUPINFOEXW::default();
    startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup.StartupInfo.hStdInput = stdio[0].as_raw_handle();
    startup.StartupInfo.hStdOutput = stdio[1].as_raw_handle();
    startup.StartupInfo.hStdError = stdio[2].as_raw_handle();
    startup.lpAttributeList = attributes;
    if let Some(table) = crt_fds {
        startup.StartupInfo.cbReserved2 = CRT_TABLE_SIZE as u16;
        startup.StartupInfo.lpReserved2 = table.as_mut_ptr();
    }
    startup
}

fn try_wait(process: &OwnedHandle) -> io::Result<Option<ExitStatus>> {
    if windows::wait_for_process(process, 0)? {
        Ok(Some(exit_status(process)?))
    } else {
        Ok(None)
    }
}

fn wait(process: &OwnedHandle) -> io::Result<ExitStatus> {
    windows::wait_for_process(process, INFINITE)?;
    exit_status(process)
}

fn exit_status(process: &OwnedHandle) -> io::Result<ExitStatus> {
    let mut code = 0;
    // SAFETY: the retained process handle is valid and code is a writable DWORD.
    check(unsafe { GetExitCodeProcess(process.as_raw_handle(), &mut code) })?;
    Ok(ExitStatus::from_raw(code))
}

/// How far the stop ladder had to go. These names are also used in stop logs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowsStopStep {
    AlreadyGone,
    StdinClosed,
    Terminated,
    Killed,
}

impl WindowsOwnedChild {
    /// Closes the keeper's host stdin, gives the job time to empty, then tries a console
    /// break and waits again before terminating the whole job. `close_stdin` must drop all
    /// of the keeper's copies of the input writer; it must not wait for the host to exit.
    /// A keeper without a shared console cannot deliver the break. A failed attempt is
    /// logged and does not prevent the final job termination.
    pub fn stop(&mut self, close_stdin: impl FnOnce()) -> io::Result<WindowsStopStep> {
        self.stop_with(close_stdin, |step, error| {
            let mut stderr = io::stderr().lock();
            if let Some(error) = error {
                let _ = writeln!(stderr, "host stop {step:?}: {error}");
            } else {
                let _ = writeln!(stderr, "host stop {step:?}");
            }
        })
    }

    /// Stops a job only if the request names its exact launch identity. A record is
    /// not stop authority by itself and is never used to open a termination handle.
    pub fn stop_recorded(
        &mut self,
        recorded: &ProcessIdentity,
        close_stdin: impl FnOnce(),
    ) -> Result<WindowsStopStep, IdentityError> {
        if *recorded != self.identity {
            return Err(IdentityError::Mismatch(recorded.pid));
        }
        Ok(self.stop(close_stdin)?)
    }

    fn stop_with(
        &mut self,
        close_stdin: impl FnOnce(),
        mut log: impl FnMut(WindowsStopStep, Option<&io::Error>),
    ) -> io::Result<WindowsStopStep> {
        if self.is_stopped()? {
            return Ok(WindowsStopStep::AlreadyGone);
        }
        close_stdin();
        log(WindowsStopStep::StdinClosed, None);
        if self.wait_stopped(KEEPER_GRACE)? {
            return Ok(WindowsStopStep::StdinClosed);
        }
        let sent = self.send_break();
        log(WindowsStopStep::Terminated, sent.as_ref().err());
        if self.wait_stopped(KEEPER_GRACE)? {
            return Ok(WindowsStopStep::Terminated);
        }
        let killed = self.terminate_job();
        log(WindowsStopStep::Killed, killed.as_ref().err());
        killed?;
        self.wait_emptied()?;
        Ok(WindowsStopStep::Killed)
    }

    /// Ends the job at once and waits until it is empty, for a host with nothing left to
    /// lose. [`Self::stop`] first gives the host time to end by itself.
    pub fn end_job(&mut self) -> io::Result<()> {
        if self.is_stopped()? {
            return Ok(());
        }
        self.terminate_job()?;
        self.wait_emptied()
    }

    fn terminate_job(&self) -> io::Result<()> {
        // SAFETY: the private job handle belongs to this launch, not a computed PID list.
        check(unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) })
    }

    fn wait_emptied(&self) -> io::Result<()> {
        if self.wait_stopped(REAP_MARGIN)? {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "host job did not empty",
        ))
    }

    fn send_break(&self) -> io::Result<()> {
        if windows::wait_for_process(&self.process, 0)? {
            return Err(io::Error::other("host group leader has exited"));
        }
        // SAFETY: the launch created this group, and the retained process handle keeps its
        // PID from being recycled. It is never 0, which would broadcast to the whole console.
        check(unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, self.identity.pid) })
    }

    fn is_stopped(&self) -> io::Result<bool> {
        let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: the job is live and the output buffer fits the requested accounting class.
        check(unsafe {
            QueryInformationJobObject(
                self.job.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                null_mut(),
            )
        })?;
        // Job accounting can reach zero before a terminated process handle signals.
        Ok(accounting.ActiveProcesses == 0 && windows::wait_for_process(&self.process, 0)?)
    }

    fn wait_stopped(&self, grace: Duration) -> io::Result<bool> {
        let deadline = Instant::now() + grace;
        loop {
            if self.is_stopped()? {
                return Ok(true);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(false);
            }
            std::thread::sleep(remaining.min(Duration::from_millis(10)));
        }
    }
}

fn create_job() -> io::Result<OwnedHandle> {
    // SAFETY: null attributes make the unnamed job handle non-inheritable.
    let raw = unsafe { CreateJobObjectW(null(), null()) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: creation returned a real handle owned by this call.
    let job = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: raw names the owned job; the buffer fits its extended limit information.
    check(unsafe {
        SetInformationJobObject(
            raw,
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    })?;
    Ok(job)
}

struct AttributeList<'a> {
    raw: LPPROC_THREAD_ATTRIBUTE_LIST,
    _buffer: Vec<MaybeUninit<usize>>,
    _values: std::marker::PhantomData<&'a [HANDLE]>,
}

impl<'a> AttributeList<'a> {
    fn new() -> io::Result<Self> {
        let mut bytes = 0;
        // SAFETY: null list requests the required storage size for two attributes.
        unsafe { InitializeProcThreadAttributeList(null_mut(), 2, 0, &mut bytes) };
        if bytes == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buffer = vec![MaybeUninit::<usize>::uninit(); bytes.div_ceil(size_of::<usize>())];
        let raw = buffer.as_mut_ptr().cast();
        // SAFETY: raw points at aligned storage of at least the requested size.
        check(unsafe { InitializeProcThreadAttributeList(raw, 2, 0, &mut bytes) })?;
        Ok(Self {
            raw,
            _buffer: buffer,
            _values: std::marker::PhantomData,
        })
    }

    fn add(&mut self, kind: u32, handles: &'a [HANDLE]) -> io::Result<()> {
        // SAFETY: these attributes accept an array of HANDLEs, which remains borrowed for
        // the lifetime of the list. The API does not mutate the array.
        check(unsafe {
            UpdateProcThreadAttribute(
                self.raw,
                0,
                kind as usize,
                handles.as_ptr().cast_mut().cast(),
                std::mem::size_of_val(handles),
                null_mut(),
                null(),
            )
        })
    }
}

impl Drop for AttributeList<'_> {
    fn drop(&mut self) {
        // SAFETY: the attribute list was initialized successfully and its storage is still live.
        unsafe { DeleteProcThreadAttributeList(self.raw) };
    }
}

fn check(result: i32) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

fn wide_z(value: &OsStr) -> io::Result<Vec<u16>> {
    let mut units: Vec<_> = value.encode_wide().collect();
    if units.contains(&0) {
        return Err(invalid("Windows launch string contains NUL"));
    }
    units.push(0);
    Ok(units)
}

fn command_line(executable: &Path, args: &[OsString]) -> io::Result<Vec<u16>> {
    const QUOTE: u16 = b'"' as u16;
    const SLASH: u16 = b'\\' as u16;
    let mut line = vec![QUOTE];
    // argv[0] has its own parsing rule: quotes surround the executable path, and
    // backslashes are literal. Quotes cannot be part of a Windows executable path.
    for unit in executable.as_os_str().encode_wide() {
        if unit == 0 || unit == QUOTE {
            return Err(invalid("invalid character in Windows executable path"));
        }
        line.push(unit);
    }
    line.push(QUOTE);
    for arg in args {
        line.extend([b' ' as u16, QUOTE]);
        let mut slashes = 0;
        for unit in arg.encode_wide() {
            match unit {
                0 => return Err(invalid("Windows argument contains NUL")),
                SLASH => slashes += 1,
                _ => {
                    // Only backslashes immediately before a quote are escapes.
                    let escapes = if unit == QUOTE {
                        2 * slashes + 1
                    } else {
                        slashes
                    };
                    line.extend(std::iter::repeat_n(SLASH, escapes));
                    line.push(unit);
                    slashes = 0;
                }
            }
        }
        line.extend(std::iter::repeat_n(SLASH, 2 * slashes));
        line.push(QUOTE);
    }
    line.push(0);
    Ok(line)
}

fn environment_block(entries: &[(OsString, OsString)]) -> io::Result<Vec<u16>> {
    let mut entries = entries
        .iter()
        .map(|(name, value)| {
            let name = wide_z(name)?;
            if name.len() == 1 || name.contains(&(b'=' as u16)) {
                return Err(invalid("invalid Windows environment variable name"));
            }
            Ok((name, wide_z(value)?))
        })
        .collect::<io::Result<Vec<_>>>()?;
    entries.sort_by(|(left, _), (right, _)| compare_names(left, right));
    if entries
        .windows(2)
        .any(|pair| compare_names(&pair[0].0, &pair[1].0).is_eq())
    {
        return Err(invalid("duplicate Windows environment variable name"));
    }
    let mut block = Vec::new();
    for (mut name, value) in entries {
        *name.last_mut().expect("name has a terminator") = b'=' as u16;
        block.extend(name);
        block.extend(value);
    }
    if block.is_empty() {
        block.push(0);
    }
    block.push(0);
    Ok(block)
}

fn compare_names(left: &[u16], right: &[u16]) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    // SAFETY: both names are NUL-terminated. Windows compares environment names in
    // case-insensitive ordinal order, independently of the current locale.
    match unsafe { CompareStringOrdinal(left.as_ptr(), -1, right.as_ptr(), -1, 1) } {
        CSTR_LESS_THAN => Ordering::Less,
        CSTR_GREATER_THAN => Ordering::Greater,
        CSTR_EQUAL => Ordering::Equal,
        _ => unreachable!("CompareStringOrdinal failed on valid input"),
    }
}

/// Resolve a configured command's environment for [`WindowsLaunch`]. Command does not
/// expose whether `env_clear` was called, so the launcher states that policy explicitly.
pub fn windows_launch_environment(
    command: &std::process::Command,
    clear: bool,
) -> io::Result<Vec<(OsString, OsString)>> {
    let mut entries = Vec::new();
    if !clear {
        for (name, value) in std::env::vars_os() {
            entries.push((wide_z(&name)?, name, value));
        }
    }
    for (name, value) in command.get_envs() {
        let wide = wide_z(name)?;
        entries.retain(|(key, _, _)| !compare_names(key, &wide).is_eq());
        if let Some(value) = value {
            entries.push((wide, name.to_owned(), value.to_owned()));
        }
    }
    Ok(entries
        .into_iter()
        .map(|(_, name, value)| (name, value))
        .collect())
}

#[cfg(test)]
mod tests;
