use crate::diagnostic::{self, Call};
use crate::{control, Environment, ExitNotice, WatchOptions, START, SUPERVISOR_ARGUMENT};
use std::collections::BTreeMap;
use std::ffi::{CString, OsString};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus};
use std::time::Duration;

struct ExecImage {
    executable: CString,
    _args: Vec<CString>,
    _env: Vec<CString>,
    argv: Vec<*const libc::c_char>,
    envp: Vec<*const libc::c_char>,
}

// The pointers refer only to the immutable CString buffers owned by this image.
// Moving the image does not move those buffers; no pointer is dereferenced in Rust.
unsafe impl Send for ExecImage {}
unsafe impl Sync for ExecImage {}

impl ExecImage {
    #[allow(clippy::too_many_arguments)]
    fn new(
        command: &Command,
        executable: &Path,
        build_identity: &str,
        owner: RawFd,
        exit: RawFd,
        inherited: &[RawFd],
        environment: Environment,
        options: &WatchOptions,
        private_group: bool,
    ) -> io::Result<Self> {
        let cstring = |value: &std::ffi::OsStr| {
            CString::new(value.as_bytes()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "host_supervisor_argument_contains_nul",
                )
            })
        };
        let executable = cstring(executable.as_os_str())?;
        let mut args = vec![
            executable.clone(),
            CString::new(SUPERVISOR_ARGUMENT).unwrap(),
            CString::new(build_identity).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "host_supervisor_identity_contains_nul",
                )
            })?,
            CString::new(owner.to_string()).unwrap(),
            CString::new(exit.to_string()).unwrap(),
            CString::new(std::process::id().to_string()).unwrap(),
            CString::new(
                inherited
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            )
            .unwrap(),
            cstring(
                options
                    .stop_report
                    .as_deref()
                    .map_or(std::ffi::OsStr::new(""), |path| path.as_os_str()),
            )?,
            CString::new(if private_group {
                "private-group"
            } else if options.keeper {
                "keeper"
            } else {
                "owner"
            })
            .unwrap(),
            cstring(command.get_program())?,
        ];
        for argument in command.get_args() {
            args.push(cstring(argument)?);
        }
        let mut values: BTreeMap<OsString, OsString> = match environment {
            Environment::Inherit => std::env::vars_os().collect(),
            Environment::Clear => BTreeMap::new(),
        };
        for (key, value) in command.get_envs() {
            if let Some(value) = value {
                values.insert(key.into(), value.into());
            } else {
                values.remove(key);
            }
        }
        #[cfg(feature = "test-support")]
        if let Some(path) = std::env::var_os(crate::test_support::OWNER_TRACE) {
            values.insert(crate::test_support::OWNER_TRACE.into(), path);
        }
        let mut env = Vec::new();
        for (key, value) in values {
            let mut bytes = key.as_bytes().to_vec();
            bytes.push(b'=');
            bytes.extend_from_slice(value.as_bytes());
            env.push(CString::new(bytes).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "host_supervisor_environment_contains_nul",
                )
            })?);
        }
        let mut argv = args.iter().map(|value| value.as_ptr()).collect::<Vec<_>>();
        argv.push(std::ptr::null());
        let mut envp = env.iter().map(|value| value.as_ptr()).collect::<Vec<_>>();
        envp.push(std::ptr::null());
        Ok(Self {
            executable,
            _args: args,
            _env: env,
            argv,
            envp,
        })
    }

    unsafe fn exec(&self) -> io::Error {
        libc::execve(
            self.executable.as_ptr(),
            self.argv.as_ptr(),
            self.envp.as_ptr(),
        );
        io::Error::last_os_error()
    }
}

pub struct PreparedWatch {
    owner: UnixStream,
    watcher: UnixStream,
    exit_reader: UnixStream,
    exit_writer: UnixStream,
    _null: OwnedFd,
}

/// A descriptor's device and inode: what tells one open file from another, whatever the number.
type FileIdentity = (libc::dev_t, libc::ino_t);

/// The file open at `fd`, or `None` when it is closed or can't be read. fstat is
/// async-signal-safe, so this also runs in the forked child before exec.
fn file_identity(fd: RawFd) -> Option<FileIdentity> {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    (unsafe { libc::fstat(fd, &mut stat) } == 0).then_some((stat.st_dev, stat.st_ino))
}

/// Points each of the forked child's standard descriptors that still names one of the module's
/// own standard streams at the null device. A supervisor or host that kept the module's stdout
/// or stderr would hold the daemon's log pipe for an instance that has already exited, so the
/// daemon's reader for it would never reach end of file. Descriptors the host's command routed
/// elsewhere (a pipe, a log file) are left alone. Runs between fork and exec, so it makes only
/// async-signal-safe calls.
fn detach_module_stdio(module: &[Option<FileIdentity>; 3], null: RawFd) -> io::Result<()> {
    for fd in 0..3 {
        let Some(current) = file_identity(fd) else {
            continue;
        };
        if module.contains(&Some(current)) && unsafe { libc::dup2(null, fd) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

impl PreparedWatch {
    /// Append after the host's fd-routing hooks. Only fstat, dup2, fcntl and execve
    /// run between std's fork and the fresh supervisor image.
    pub fn install(
        command: &mut Command,
        executable: &Path,
        build_identity: &str,
        inherited: &[RawFd],
        environment: Environment,
    ) -> io::Result<Self> {
        Self::install_with(
            command,
            executable,
            build_identity,
            inherited,
            environment,
            &WatchOptions::default(),
        )
    }

    /// [`Self::install`] with what the supervisor does beyond its stop ladder: write a stop
    /// report, or run as a holder's keeper.
    pub fn install_with(
        command: &mut Command,
        executable: &Path,
        build_identity: &str,
        inherited: &[RawFd],
        environment: Environment,
        options: &WatchOptions,
    ) -> io::Result<Self> {
        Self::install_mode(
            command,
            executable,
            build_identity,
            inherited,
            environment,
            options,
            false,
        )
    }

    /// An installer check runs in a private process group that ends when its owner leaves.
    /// Managed hosts instead stay in the module's group and only their own PID is signalled.
    pub fn install_private_group(
        command: &mut Command,
        executable: &Path,
        build_identity: &str,
        environment: Environment,
    ) -> io::Result<Self> {
        Self::install_mode(
            command,
            executable,
            build_identity,
            &[],
            environment,
            &WatchOptions::default(),
            true,
        )
    }

    fn install_mode(
        command: &mut Command,
        executable: &Path,
        build_identity: &str,
        inherited: &[RawFd],
        environment: Environment,
        options: &WatchOptions,
        private_group: bool,
    ) -> io::Result<Self> {
        if inherited.iter().any(|fd| *fd < 3) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "host_supervisor_invalid_inherited_fd",
            ));
        }
        let pair = || -> io::Result<(UnixStream, UnixStream)> {
            let above = |stream: UnixStream| -> io::Result<UnixStream> {
                let fd = unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 64) };
                if fd < 0 {
                    return Err(diagnostic::announce(
                        Call::Duplicate,
                        io::Error::last_os_error(),
                    ));
                }
                Ok(UnixStream::from(unsafe { OwnedFd::from_raw_fd(fd) }))
            };
            let (a, b) = UnixStream::pair()?;
            Ok((above(a)?, above(b)?))
        };
        let (owner, watcher) = pair()?;
        // The peer cannot close yet: both endpoints are still ours. Set the
        // per-read startup deadline before any supervisor process can run.
        owner
            .set_read_timeout(Some(Duration::from_secs(30)))
            .map_err(|error| diagnostic::announce(Call::ReadTimeout, error))?;
        let (exit_reader, exit_writer) = pair()?;
        #[cfg(all(feature = "test-support", target_os = "linux"))]
        crate::test_support::owner_event(&format!(
            "owner endpoint={} watcher={}",
            std::fs::read_link(format!("/proc/self/fd/{}", owner.as_raw_fd()))?.display(),
            std::fs::read_link(format!("/proc/self/fd/{}", watcher.as_raw_fd()))?.display(),
        ));
        let owner_fd = watcher.as_raw_fd();
        let exit_fd = exit_writer.as_raw_fd();
        let module_stdio = [0, 1, 2].map(file_identity);
        // Above 64, like the protocol sockets, so no fd-routing hook the host's command ran
        // before this one can have reused the number for one of its own files.
        let device = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/null")?;
        let null = unsafe { libc::fcntl(device.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 64) };
        if null < 0 {
            return Err(diagnostic::announce(
                Call::Duplicate,
                io::Error::last_os_error(),
            ));
        }
        drop(device);
        let null = unsafe { OwnedFd::from_raw_fd(null) };
        let null_fd = null.as_raw_fd();
        let image = ExecImage::new(
            command,
            executable,
            build_identity,
            owner_fd,
            exit_fd,
            inherited,
            environment,
            options,
            private_group,
        )?;
        unsafe {
            command.pre_exec(move || {
                // No setsid: the supervisor and its host stay in the module's process group
                // and session, the containment the daemon keeps across a restart and ends on
                // a terminal stop. Only the supervisor's own death watch and stop ladder end
                // the host earlier.
                detach_module_stdio(&module_stdio, null_fd)?;
                if libc::fcntl(owner_fd, libc::F_SETFD, 0) < 0
                    || libc::fcntl(exit_fd, libc::F_SETFD, 0) < 0
                {
                    return Err(io::Error::last_os_error());
                }
                Err(image.exec())
            });
        }
        Ok(Self {
            owner,
            watcher,
            exit_reader,
            exit_writer,
            _null: null,
        })
    }

    pub fn finish(self, supervisor: Child) -> io::Result<(OwnerWatch, u32)> {
        let mut watch = self.handshake(supervisor)?;
        let pid = watch.host_pid()?;
        Ok((watch, pid))
    }

    /// A keeper's startup: the handshake alone. The keeper forks no host until
    /// [`OwnerWatch::fork_host`] asks, so its launcher can record the keeper first; a
    /// launcher that dies before asking leaves a keeper that exits without a host.
    pub fn finish_keeper(self, keeper: Child) -> io::Result<OwnerWatch> {
        self.handshake(keeper)
    }

    fn handshake(self, supervisor: Child) -> io::Result<OwnerWatch> {
        drop(self.watcher);
        drop(self.exit_writer);
        let mut watch = OwnerWatch {
            socket: Some(self.owner),
            supervisor: Some(supervisor),
            exit: ExitNotice::new(self.exit_reader)?,
        };
        match watch.read() {
            Ok(crate::BUILD_MATCH) => {}
            Ok(crate::OWNER_WATCH_UNAVAILABLE) => {
                return Err(watch.startup_error(
                    io::Error::other("host_supervisor_owner_watch_unavailable"),
                    "registering module death watch",
                ));
            }
            Ok(word) => {
                watch.close_owner();
                return Err(watch.startup_error(
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected handshake word {word}"),
                    ),
                    "before handshake",
                ));
            }
            Err(error) => return Err(watch.startup_error(error, "before handshake")),
        }
        Ok(watch)
    }
}

#[derive(Debug)]
pub struct OwnerWatch {
    socket: Option<UnixStream>,
    supervisor: Option<Child>,
    exit: ExitNotice,
}

impl OwnerWatch {
    /// The host's PID, which the supervisor publishes once it has forked the host.
    fn host_pid(&mut self) -> io::Result<u32> {
        let pid = match self.read() {
            Ok(pid) => pid,
            Err(error) => return Err(self.startup_error(error, "before host PID")),
        };
        if pid <= 0 {
            let _ = self.exit.diagnostic();
            return Err(if pid < 0 {
                io::Error::from_raw_os_error(-pid)
            } else {
                io::Error::other("host_supervisor_invalid_host_pid")
            });
        }
        Ok(pid as u32)
    }

    /// Ask a keeper ([`PreparedWatch::finish_keeper`]) to fork its host, and answer the
    /// host's PID. The host waits, unexecuted, for [`Self::start`].
    pub fn fork_host(&mut self) -> io::Result<u32> {
        self.socket
            .as_mut()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotConnected,
                    "host_supervisor_startup_closed",
                )
            })?
            .write_all(&crate::FORK.to_ne_bytes())
            .map_err(|error| diagnostic::announce(Call::ProtocolWrite, error))?;
        self.host_pid()
    }

    /// The supervisor's own exit, once it has exited: a keeper that ends before reporting
    /// its host's exit has lost the host, which it no longer stops.
    pub fn supervisor_exit(&mut self) -> io::Result<Option<ExitStatus>> {
        match self.supervisor.as_mut() {
            Some(child) => child.try_wait(),
            None => Ok(None),
        }
    }

    /// The supervisor's PID: a keeper's, which its holder records.
    pub fn supervisor_pid(&self) -> Option<u32> {
        self.supervisor.as_ref().map(Child::id)
    }

    fn startup_error(&mut self, error: io::Error, phase: &str) -> io::Error {
        let waited = if error.kind() == io::ErrorKind::UnexpectedEof {
            self.wait_supervisor().map(Some)
        } else {
            self.supervisor.as_mut().unwrap().try_wait()
        };
        let (status, mut detail) = match waited {
            Ok(status) => (status, format!("{phase}: {error}")),
            Err(wait_error) => (
                None,
                format!("{phase}: {error}; exit status unavailable: {wait_error}"),
            ),
        };
        if let Ok(Some(failure)) = self.exit.diagnostic() {
            detail.push_str(&format!("; failed call: {failure}"));
        }
        // EOF alone says nothing about compatibility. Only the dedicated exit
        // code proves that this image rejected the caller's build identity.
        if status.is_some_and(|status| status.code() == Some(crate::VERSION_SKEW_EXIT_CODE)) {
            return io::Error::other(crate::VersionSkew);
        }
        io::Error::other(crate::StartupFailed { status, detail })
    }
    /// Release exec only after the module has recorded the still-waitable child's
    /// kernel identity. Even a fast --version process cannot disappear first.
    pub fn start(&mut self) -> io::Result<()> {
        let socket = self.socket.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotConnected,
                "host_supervisor_startup_closed",
            )
        })?;
        socket
            .write_all(&START.to_ne_bytes())
            .map_err(|error| diagnostic::announce(Call::ProtocolWrite, error))?;
        let reply = self
            .read()
            .map_err(|error| self.startup_error(error, "before exec acknowledgement"))?;
        // The peer can already be closed after its ACK. macOS rejects socket
        // option changes then, and this temporary socket is discarded anyway.
        crate::close_startup(&mut self.socket);
        if reply < 0 {
            let _ = self.exit.diagnostic();
            return Err(io::Error::from_raw_os_error(-reply));
        }
        Ok(())
    }
    fn read(&mut self) -> io::Result<i32> {
        let mut bytes = [0; 4];
        self.socket
            .as_mut()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotConnected,
                    "host_supervisor_startup_closed",
                )
            })?
            .read_exact(&mut bytes)?;
        Ok(i32::from_ne_bytes(bytes))
    }
    fn command(&mut self, command: i32) -> io::Result<i32> {
        let child = self.supervisor.as_mut().unwrap();
        // try_wait and kill are serialized by this unique Child handle. An exited
        // but unreaped supervisor still reserves its PID until this check reaps it.
        if child.try_wait()?.is_some() {
            return self.exit.after_supervisor_exit();
        }
        if unsafe { libc::kill(child.id() as libc::pid_t, command) } < 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                return Ok(0);
            }
            return Err(diagnostic::announce(Call::SupervisorSignal, error));
        }
        self.exit.acknowledgement(command)
    }
    pub fn signal(&mut self, signal: i32) -> io::Result<bool> {
        let command = control::command(signal)?;
        control::ack(self.command(command)?)
    }
    /// SIGKILL to the host's own PID, for the module's plain kill of its child.
    pub fn kill_host(&mut self) -> io::Result<()> {
        let reply = self.command(control::KILL_HOST)?;
        if reply < 0 {
            return Err(io::Error::from_raw_os_error(-reply));
        }
        Ok(())
    }
    pub fn peek_exit(&mut self) -> io::Result<Option<ExitStatus>> {
        self.exit.peek()
    }
    pub fn exit_notice(&self) -> ExitNotice {
        self.exit.clone()
    }
    pub fn supervisor_id(&self) -> u32 {
        self.supervisor.as_ref().unwrap().id()
    }
    pub fn close_owner(&mut self) {
        crate::close_startup(&mut self.socket);
        if let Some(child) = self.supervisor.as_mut() {
            if matches!(child.try_wait(), Ok(None)) {
                unsafe {
                    libc::kill(child.id() as libc::pid_t, control::STOP);
                }
            }
        }
    }
    pub fn wait_supervisor(&mut self) -> io::Result<ExitStatus> {
        self.supervisor.as_mut().unwrap().wait()
    }
    pub fn try_reap(&mut self) -> io::Result<Option<ExitStatus>> {
        let Some(status) = self.peek_exit()? else {
            return Ok(None);
        };
        self.close_owner();
        self.wait_supervisor()?;
        self.exit.after_supervisor_exit()?;
        Ok(Some(status))
    }

    /// Tests only: close the module's end of the startup socket and nothing else, as a
    /// module that lost the socket without dying would, so the supervisor sees startup EOF
    /// alone, with no STOP signal and no module death.
    #[cfg(feature = "test-support")]
    pub fn close_startup_only_for_test(&mut self) {
        crate::close_startup(&mut self.socket);
    }

    #[cfg(feature = "test-support")]
    pub fn startup_copy_for_test(&self) -> io::Result<UnixStream> {
        self.socket
            .as_ref()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotConnected,
                    "host_supervisor_startup_closed",
                )
            })?
            .try_clone()
    }
}

impl Drop for OwnerWatch {
    fn drop(&mut self) {
        self.close_owner();
        if let Some(mut child) = self.supervisor.take() {
            if child.try_wait().ok().flatten().is_none() {
                let _ = std::thread::Builder::new()
                    .name("host-supervisor-reaper".into())
                    .spawn(move || {
                        let _ = child.wait();
                    });
            }
        }
    }
}
