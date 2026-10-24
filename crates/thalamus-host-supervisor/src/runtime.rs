use crate::{errno, EXITED, KILL_LEADER, PEEK, REAP, RUNNING, START};
use std::ffi::OsString;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

static SIGNAL_PIPE: AtomicI32 = AtomicI32::new(-1);

extern "C" fn child_signal(signal: i32) {
    let saved = errno();
    let byte = if signal == libc::SIGALRM { 2u8 } else { 1u8 };
    unsafe {
        libc::write(
            SIGNAL_PIPE.load(Ordering::Relaxed),
            (&byte as *const u8).cast(),
            1,
        );
        #[cfg(target_os = "linux")]
        {
            *libc::__errno_location() = saved;
        }
        #[cfg(target_os = "macos")]
        {
            *libc::__error() = saved;
        }
    }
}

fn pipe(nonblocking: bool) -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let raw = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    let above = |fd: OwnedFd| -> io::Result<OwnedFd> {
        let duplicate = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 64) };
        if duplicate < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(duplicate) };
        if nonblocking
            && unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(fd)
    };
    Ok((above(raw.0)?, above(raw.1)?))
}

fn word(fd: RawFd, value: i32) -> io::Result<()> {
    let bytes = value.to_ne_bytes();
    let mut used = 0;
    while used < bytes.len() {
        let n = unsafe { libc::write(fd, bytes[used..].as_ptr().cast(), bytes.len() - used) };
        if n < 0 && errno() == libc::EINTR {
            continue;
        }
        if n <= 0 {
            return Err(io::Error::last_os_error());
        }
        used += n as usize;
    }
    Ok(())
}

/// Only a successful fork constructs this authority. A child not yet in its own
/// session is signalled by its positive PID, never by the inherited group.
struct UnreapedChild {
    pid: libc::pid_t,
    grouped: bool,
    reaped: bool,
    status: i32,
}

impl UnreapedChild {
    fn new(pid: libc::pid_t) -> Self {
        assert!(pid > 1);
        Self {
            pid,
            grouped: false,
            reaped: false,
            status: RUNNING,
        }
    }
    fn peek(&mut self) -> io::Result<i32> {
        if self.status != RUNNING {
            return Ok(self.status);
        }
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let result = unsafe {
            libc::waitid(
                libc::P_PID,
                self.pid as _,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if result < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { info.si_pid() } != 0 {
            self.status = if info.si_code == libc::CLD_EXITED {
                (unsafe { info.si_status() }) << 8
            } else {
                unsafe { info.si_status() }
            };
        }
        Ok(self.status)
    }
    fn signal(&self, signal: i32) -> i32 {
        if self.reaped {
            return 0;
        }
        let target = if self.grouped { -self.pid } else { self.pid };
        if unsafe { libc::kill(target, signal) } == 0 {
            return 1;
        }
        let error = errno();
        if error == libc::ESRCH || (cfg!(target_os = "macos") && error == libc::EPERM) {
            0
        } else {
            -error
        }
    }
    fn reap(&mut self) -> io::Result<i32> {
        if !self.reaped {
            loop {
                if unsafe { libc::waitpid(self.pid, &mut self.status, 0) } >= 0 {
                    break;
                }
                if errno() != libc::EINTR {
                    return Err(io::Error::last_os_error());
                }
            }
            self.reaped = true;
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event(&format!("reaped child={}", self.pid));
        }
        Ok(self.status)
    }
    fn stop(&mut self) -> io::Result<i32> {
        #[cfg(feature = "test-support")]
        crate::test_support::owner_event(&format!("SIGTERM child={}", self.pid));
        self.signal(libc::SIGTERM);
        let deadline = Instant::now() + Duration::from_millis(500);
        while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            let timeout = remaining.as_millis().max(1).min(i32::MAX as u128) as i32;
            unsafe {
                libc::poll(std::ptr::null_mut(), 0, timeout);
            }
        }
        #[cfg(feature = "test-support")]
        crate::test_support::owner_event(&format!("SIGKILL child={}", self.pid));
        self.signal(libc::SIGKILL);
        self.reap()
    }
}

struct Config {
    owner: RawFd,
    exit: RawFd,
    inherited: Vec<RawFd>,
    command: Command,
}

impl Config {
    fn parse(args: Vec<OsString>) -> io::Result<Self> {
        let fd = |value: &OsString| {
            value
                .to_str()
                .and_then(|value| value.parse::<i32>().ok())
                .filter(|fd| *fd >= 3)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "host_supervisor_invalid_descriptor",
                    )
                })
        };
        if args.len() < 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "host_supervisor_missing_command",
            ));
        }
        let owner = fd(&args[0])?;
        let exit = fd(&args[1])?;
        let list = args[2].to_str().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "host_supervisor_invalid_descriptor_list",
            )
        })?;
        let inherited = if list.is_empty() {
            Vec::new()
        } else {
            list.split(',')
                .map(|value| fd(&OsString::from(value)))
                .collect::<io::Result<Vec<_>>>()?
        };
        if owner == exit || inherited.iter().any(|fd| *fd == owner || *fd == exit) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "host_supervisor_descriptor_collision",
            ));
        }
        let mut command = Command::new(&args[3]);
        command.args(&args[4..]);
        Ok(Self {
            owner,
            exit,
            inherited,
            command,
        })
    }
}

pub(super) fn entry(args: Vec<OsString>) -> i32 {
    match Config::parse(args).and_then(|config| {
        // The caller's compiled identity was checked before reaching this entry.
        // The acknowledgement identifies a compatible peer. Its absence is a
        // startup failure unless the image explicitly exits with version skew.
        word(config.owner, crate::BUILD_MATCH)?;
        run(config)
    }) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("host_supervisor_failed: {error}");
            1
        }
    }
}

fn run(mut config: Config) -> io::Result<()> {
    // Exec has already discarded the module's CLOEXEC listeners, database handles,
    // allocator state and threads. This image has only the intended launch fds.
    for fd in [config.owner, config.exit] {
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    let mut owner = unsafe { UnixStream::from_raw_fd(config.owner) };
    owner.set_nonblocking(true)?;
    let exit = unsafe { OwnedFd::from_raw_fd(config.exit) };
    let (signal_read, signal_write) = pipe(true)?;
    let (setup_read, setup_write) = pipe(false)?;
    let (gate_read, gate_write) = pipe(false)?;
    if unsafe { libc::fcntl(setup_read.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    SIGNAL_PIPE.store(signal_write.as_raw_fd(), Ordering::Relaxed);
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = child_signal as *const () as usize;
        action.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut action.sa_mask);
        if libc::sigaction(libc::SIGCHLD, &action, std::ptr::null_mut()) < 0 {
            return Err(io::Error::last_os_error());
        }
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        let mut unblocked: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut unblocked);
        libc::sigaddset(&mut unblocked, libc::SIGCHLD);
        libc::sigprocmask(libc::SIG_UNBLOCK, &unblocked, std::ptr::null_mut());
    }
    #[cfg(feature = "test-support")]
    let pause_before_session = std::env::var_os("THALAMUS_TEST_STOP_BEFORE_SESSION").is_some();
    #[cfg(not(feature = "test-support"))]
    let pause_before_session = false;
    #[cfg(feature = "test-support")]
    if pause_before_session {
        unsafe {
            libc::signal(libc::SIGALRM, child_signal as *const () as usize);
            libc::alarm(8);
        }
    }
    // This fork happens only in the fresh, single-threaded image. No module heap,
    // mutex or async runtime survives into either branch.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        let error = io::Error::last_os_error();
        let _ = word(
            owner.as_raw_fd(),
            -error.raw_os_error().unwrap_or(libc::EIO),
        );
        return Err(error);
    }
    if pid == 0 {
        unsafe {
            libc::close(owner.as_raw_fd());
            libc::close(exit.as_raw_fd());
            libc::close(signal_read.as_raw_fd());
            libc::close(signal_write.as_raw_fd());
            libc::close(setup_read.as_raw_fd());
            libc::close(gate_write.as_raw_fd());
            libc::signal(libc::SIGCHLD, libc::SIG_DFL);
            if pause_before_session {
                libc::raise(libc::SIGSTOP);
            }
            if libc::setsid() < 0 {
                let _ = word(setup_write.as_raw_fd(), -errno());
                libc::_exit(127);
            }
        }
        let _ = word(setup_write.as_raw_fd(), 0);
        let mut permit = [0u8; 4];
        let mut used = 0;
        while used < permit.len() {
            let n = unsafe {
                libc::read(
                    gate_read.as_raw_fd(),
                    permit[used..].as_mut_ptr().cast(),
                    permit.len() - used,
                )
            };
            if n < 0 && errno() == libc::EINTR {
                continue;
            }
            if n <= 0 {
                unsafe {
                    libc::_exit(127);
                }
            }
            used += n as usize;
        }
        unsafe {
            libc::close(gate_read.as_raw_fd());
        }
        let error = config.command.exec();
        let _ = word(
            setup_write.as_raw_fd(),
            -error.raw_os_error().unwrap_or(libc::EIO),
        );
        unsafe {
            libc::_exit(127);
        }
    }
    let mut child = UnreapedChild::new(pid);
    drop(setup_write);
    drop(gate_read);
    for fd in config.inherited.iter().copied().chain(0..3) {
        unsafe {
            libc::close(fd);
        }
    }
    #[cfg(feature = "test-support")]
    if let Some(path) = std::env::var_os("THALAMUS_TEST_STARTUP_RECORD") {
        std::fs::write(path, format!("{} {}\n", std::process::id(), pid))?;
    }
    let result = supervise(
        &mut owner,
        exit.as_raw_fd(),
        &mut child,
        signal_read.as_raw_fd(),
        setup_read.as_raw_fd(),
        gate_write,
    );
    if !child.reaped {
        let _ = child.stop();
    }
    result
}

fn supervise(
    owner: &mut UnixStream,
    exit: RawFd,
    child: &mut UnreapedChild,
    signals: RawFd,
    setup: RawFd,
    gate: OwnedFd,
) -> io::Result<()> {
    let owner_fd = owner.as_raw_fd();
    let mut gate = Some(gate);
    let mut setup_fd = setup;
    let mut setup_bytes = Vec::new();
    let mut commands = Vec::new();
    let mut published = false;
    let mut start_requested = false;
    loop {
        let mut ready = [
            libc::pollfd {
                fd: owner_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: signals,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: setup_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let result = unsafe { libc::poll(ready.as_mut_ptr(), ready.len() as _, -1) };
        if result < 0 {
            if errno() == libc::EINTR {
                continue;
            }
            return Err(io::Error::last_os_error());
        }
        // This descriptor is watched even before setsid or exec has completed.
        // The child is already ours, so pre-session cleanup targets only its PID.
        if ready[0].revents != 0 {
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event("owner poll woke");
            let mut buffer = [0; 256];
            loop {
                match owner.read(&mut buffer) {
                    Ok(0) => {
                        #[cfg(feature = "test-support")]
                        crate::test_support::owner_event("owner EOF");
                        let status = child.stop()?;
                        let _ = word(exit, status);
                        return Ok(());
                    }
                    Ok(n) => commands.extend_from_slice(&buffer[..n]),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
            while commands.len() >= 4 {
                let request = i32::from_ne_bytes(commands[..4].try_into().unwrap());
                commands.drain(..4);
                if request == START {
                    if !published || start_requested {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "host_supervisor_invalid_start",
                        ));
                    }
                    start_requested = true;
                    word(gate.as_ref().unwrap().as_raw_fd(), 1)?;
                    gate.take();
                    continue;
                }
                let reply = match request {
                    PEEK => child.peek()?,
                    REAP => {
                        let status = child.stop()?;
                        let _ = word(exit, status);
                        word(owner_fd, status)?;
                        return Ok(());
                    }
                    KILL_LEADER => {
                        if child.reaped {
                            0
                        } else if unsafe { libc::kill(child.pid, libc::SIGKILL) } == 0 {
                            1
                        } else {
                            -errno()
                        }
                    }
                    signal if signal > 0 => child.signal(signal),
                    _ => -libc::EINVAL,
                };
                word(owner_fd, reply)?;
            }
        }
        if ready[1].revents != 0 {
            let mut bytes = [0u8; 64];
            loop {
                let n = unsafe { libc::read(signals, bytes.as_mut_ptr().cast(), bytes.len()) };
                if n < 0 && errno() == libc::EINTR {
                    continue;
                }
                if n <= 0 {
                    break;
                }
                #[cfg(feature = "test-support")]
                if bytes[..n as usize].contains(&2) {
                    // Test builds only: when THALAMUS_TEST_STOP_BEFORE_SESSION holds
                    // the host stopped before setsid, an 8-second alarm stops it here.
                    // A deliberate-break replay that disables the owner-EOF handling
                    // therefore still can't leave a stopped host behind.
                    let status = child.stop()?;
                    let _ = word(exit, status);
                    return Ok(());
                }
            }
        }
        if ready[2].revents != 0 {
            let mut bytes = [0u8; 32];
            let mut closed = false;
            loop {
                let n = unsafe { libc::read(setup_fd, bytes.as_mut_ptr().cast(), bytes.len()) };
                if n < 0 && errno() == libc::EINTR {
                    continue;
                }
                if n < 0 && errno() == libc::EAGAIN {
                    break;
                }
                if n < 0 {
                    return Err(io::Error::last_os_error());
                }
                if n == 0 {
                    closed = true;
                    break;
                }
                setup_bytes.extend_from_slice(&bytes[..n as usize]);
            }
            while setup_bytes.len() >= 4 {
                let stage = i32::from_ne_bytes(setup_bytes[..4].try_into().unwrap());
                setup_bytes.drain(..4);
                if stage == 0 {
                    child.grouped = true;
                    if !published {
                        word(owner_fd, child.pid)?;
                        published = true;
                    }
                } else {
                    let status = child.stop()?;
                    let _ = word(exit, status);
                    word(owner_fd, stage)?;
                    return Ok(());
                }
            }
            if closed {
                if !published || !start_requested {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "host_supervisor_setup_closed_before_exec",
                    ));
                }
                setup_fd = -1;
                word(owner_fd, 0)?;
            }
        }
        let status = child.peek()?;
        if status != RUNNING {
            let _ = word(exit, status);
            child.stop()?;
            if published {
                let _ = word(owner_fd, EXITED);
                let _ = word(owner_fd, status);
            } else {
                let _ = word(owner_fd, -libc::ECHILD);
            }
            return Ok(());
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
