use crate::diagnostic::{self, Call};
use crate::{control, Environment, ExitNotice, START, SUPERVISOR_ARGUMENT};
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
    fn new(
        command: &Command,
        executable: &Path,
        build_identity: &str,
        owner: RawFd,
        exit: RawFd,
        inherited: &[RawFd],
        environment: Environment,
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
}

impl PreparedWatch {
    /// Append after the host's fd-routing hooks. Only fcntl, setsid and execve
    /// run between std's fork and the fresh supervisor image.
    pub fn install(
        command: &mut Command,
        executable: &Path,
        build_identity: &str,
        inherited: &[RawFd],
        environment: Environment,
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
        let image = ExecImage::new(
            command,
            executable,
            build_identity,
            owner_fd,
            exit_fd,
            inherited,
            environment,
        )?;
        unsafe {
            command.pre_exec(move || {
                // The supervisor must survive signals to the module's own group.
                if libc::setsid() < 0 {
                    return Err(io::Error::last_os_error());
                }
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
        })
    }

    pub fn finish(self, supervisor: Child) -> io::Result<(OwnerWatch, u32)> {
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
        let pid = match watch.read() {
            Ok(pid) => pid,
            Err(error) => return Err(watch.startup_error(error, "before host PID")),
        };
        if pid <= 0 {
            let _ = watch.exit.diagnostic();
            return Err(if pid < 0 {
                io::Error::from_raw_os_error(-pid)
            } else {
                io::Error::other("host_supervisor_invalid_host_pid")
            });
        }
        Ok((watch, pid as u32))
    }
}

#[derive(Debug)]
pub struct OwnerWatch {
    socket: Option<UnixStream>,
    supervisor: Option<Child>,
    exit: ExitNotice,
}

impl OwnerWatch {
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
    pub fn kill_leader(&mut self) -> io::Result<()> {
        let reply = self.command(control::KILL_LEADER)?;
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
