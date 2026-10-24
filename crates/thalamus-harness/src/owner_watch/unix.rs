use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, Command, ExitStatus};

const PEEK: i32 = -1;
const REAP: i32 = -2;
const KILL_LEADER: i32 = -3;
const RUNNING: i32 = i32::MIN;
const EXITED: i32 = i32::MIN + 1;

/// The module's connection to a supervisor; it grants no authority over a PID
/// supplied by a caller. All requests refer to the child forked by that supervisor.
#[derive(Debug)]
pub(crate) struct OwnerWatch {
    socket: UnixStream,
    supervisor: Child,
    status: Option<ExitStatus>,
}

pub(crate) struct PreparedWatch {
    owner: UnixStream,
    watcher: UnixStream,
}

impl PreparedWatch {
    /// Must be the last pre-exec hook: only the host returns from it.
    pub(crate) fn install(command: &mut Command) -> io::Result<Self> {
        // Keep clear of stdio and the adapters' explicitly installed token/status
        // descriptors (3/4/5), even when the module starts with standard fds closed.
        let above_stdio = |socket: UnixStream| -> io::Result<UnixStream> {
            let fd = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 64) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(UnixStream::from(unsafe { OwnedFd::from_raw_fd(fd) }))
        };
        let (owner, watcher) = UnixStream::pair()?;
        let owner = above_stdio(owner)?;
        let watcher = above_stdio(watcher)?;
        let owner_fd = owner.as_raw_fd();
        let watcher_fd = watcher.as_raw_fd();
        let max_fd = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
        if max_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        unsafe {
            command.pre_exec(move || {
                // The supervisor must survive signals to the module's own group.
                if libc::setsid() < 0 {
                    return Err(io::Error::last_os_error());
                }
                // Inherited SIG_IGN/SA_NOCLDWAIT would release the host PID without
                // an explicit reap, so clear it before there is any child to exit.
                libc::signal(libc::SIGCHLD, libc::SIG_DFL);
                let pid = libc::fork();
                if pid < 0 {
                    return Err(io::Error::last_os_error());
                }
                if pid == 0 {
                    libc::close(owner_fd);
                    libc::close(watcher_fd);
                    // The host, not the supervisor, leads the private session.
                    if libc::setsid() < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    return Ok(());
                }
                supervise(watcher_fd, UnreapedChild::new(pid), max_fd as i32);
            });
        }
        Ok(Self { owner, watcher })
    }

    pub(crate) fn finish(self, supervisor: Child) -> io::Result<(OwnerWatch, u32)> {
        drop(self.watcher);
        let mut watch = OwnerWatch {
            socket: self.owner,
            supervisor,
            status: None,
        };
        let pid = watch.read()?;
        if pid <= 0 {
            return Err(io::Error::other("supervisor returned an invalid host PID"));
        }
        Ok((watch, pid as u32))
    }
}

impl OwnerWatch {
    fn read(&mut self) -> io::Result<i32> {
        let mut bytes = [0; 4];
        self.socket.read_exact(&mut bytes)?;
        Ok(i32::from_ne_bytes(bytes))
    }

    fn request(&mut self, request: i32) -> io::Result<i32> {
        if self.status.is_none() {
            // A spontaneous exit may have closed the supervisor just before this
            // write. Its final status packet still remains readable in the socket.
            let write = self.socket.write_all(&request.to_ne_bytes());
            let reply = self.read().map_err(|read| write.err().unwrap_or(read))?;
            if reply != EXITED {
                return Ok(reply);
            }
            self.status = Some(ExitStatus::from_raw(self.read()?));
        }
        Ok(match request {
            PEEK | REAP => self.status.unwrap().into_raw(),
            _ => 0,
        })
    }

    pub(crate) fn signal(&mut self, signal: i32) -> io::Result<bool> {
        let reply = self.request(signal)?;
        if reply < 0 {
            return Err(io::Error::from_raw_os_error(-reply));
        }
        Ok(reply != 0)
    }

    pub(crate) fn kill_leader(&mut self) -> io::Result<()> {
        let reply = self.request(KILL_LEADER)?;
        if reply < 0 {
            return Err(io::Error::from_raw_os_error(-reply));
        }
        Ok(())
    }

    pub(crate) fn peek_exit(&mut self) -> io::Result<Option<ExitStatus>> {
        let raw = self.request(PEEK)?;
        Ok((raw != RUNNING).then(|| ExitStatus::from_raw(raw)))
    }

    pub(crate) fn try_reap(&mut self) -> io::Result<Option<ExitStatus>> {
        if self.peek_exit()?.is_none() {
            return Ok(None);
        }
        let raw = self.request(REAP)?;
        self.supervisor.wait()?;
        Ok(Some(ExitStatus::from_raw(raw)))
    }
}

impl Drop for OwnerWatch {
    fn drop(&mut self) {
        // shutdown closes the owner side even while this object still owns its fd.
        let _ = self.socket.shutdown(std::net::Shutdown::Both);
        // A detached reaper owns only the supervisor we launched, never the host PID.
        // No thread is needed once the normal stop already collected it.
        if self.supervisor.try_wait().ok().flatten().is_none() {
            // The supervisor is short-lived after EOF; a later wait by the OS at module
            // exit is safe too, so failure to start the reaper grants no signal authority.
            let pid = self.supervisor.id() as libc::pid_t;
            let _ = std::thread::Builder::new()
                .name("host-supervisor-reaper".into())
                .spawn(move || unsafe {
                    let mut status = 0;
                    while libc::waitpid(pid, &mut status, 0) < 0 && *errno() == libc::EINTR {}
                });
        }
    }
}

/// Fork-local ownership core. No allocation or locks: the only constructor consumes
/// the positive result of fork, and the final group signal must precede `reap`.
/// OwnedProcessGroup delegates to this core through OwnerWatch for watched launches.
struct UnreapedChild {
    pid: libc::pid_t,
    reaped: bool,
    status: i32,
}

impl UnreapedChild {
    unsafe fn new(pid: libc::pid_t) -> Self {
        Self {
            pid,
            reaped: false,
            status: RUNNING,
        }
    }

    unsafe fn peek(&mut self) -> i32 {
        if self.status != RUNNING {
            return self.status;
        }
        let mut info: libc::siginfo_t = std::mem::zeroed();
        if libc::waitid(
            libc::P_PID,
            self.pid as _,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        ) == 0
            && info.si_pid() != 0
        {
            self.status = if info.si_code == libc::CLD_EXITED {
                info.si_status() << 8
            } else {
                info.si_status()
            };
        }
        self.status
    }

    unsafe fn signal(&self, signal: i32) -> i32 {
        if self.reaped {
            return 0;
        }
        if libc::kill(-self.pid, signal) == 0 {
            return 1;
        }
        let error = *errno();
        if error == libc::ESRCH || (cfg!(target_os = "macos") && error == libc::EPERM) {
            0
        } else {
            -error
        }
    }

    unsafe fn reap(&mut self) -> i32 {
        if !self.reaped {
            while libc::waitpid(self.pid, &mut self.status, 0) < 0 {
                if *errno() != libc::EINTR {
                    libc::_exit(1);
                }
            }
            self.reaped = true;
        }
        self.status
    }

    unsafe fn stop(&mut self) -> i32 {
        self.signal(libc::SIGTERM);
        grace();
        self.signal(libc::SIGKILL);
        self.reap()
    }
}

// Only async-signal-safe libc operations run below: the module may have forked
// while another thread held allocator, runtime, or application locks.
unsafe fn supervise(socket: i32, mut child: UnreapedChild, max_fd: i32) -> ! {
    libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    libc::signal(libc::SIGCHLD, libc::SIG_DFL);
    close_except(socket, max_fd);
    // Owner death can happen before the host reaches setsid. Do not signal a
    // group until the child has established it; an early exec failure has none.
    while libc::getpgid(child.pid) != child.pid {
        if child.peek() != RUNNING {
            child.reap();
            libc::_exit(1);
        }
        libc::poll(std::ptr::null_mut(), 0, 1);
    }
    if !write_word(socket, child.pid) {
        child.stop();
        libc::_exit(0);
    }
    loop {
        let mut poll = libc::pollfd {
            fd: socket,
            events: libc::POLLIN | libc::POLLHUP,
            revents: 0,
        };
        // Socket EOF wakes immediately. Only spontaneous host exit needs a timeout:
        // exec failure makes std Command::spawn wait for this supervisor to exit.
        let available = libc::poll(&mut poll, 1, 50);
        if available < 0 {
            if *errno() == libc::EINTR {
                continue;
            }
            child.stop();
            libc::_exit(1);
        }
        if available == 0 {
            if child.peek() != RUNNING {
                let status = child.stop();
                write_word(socket, EXITED);
                write_word(socket, status);
                libc::_exit(0);
            }
            continue;
        }
        let mut request = [0u8; 4];
        let mut read = 0;
        while read < request.len() {
            let n = libc::read(
                socket,
                request[read..].as_mut_ptr().cast(),
                request.len() - read,
            );
            if n < 0 && *errno() == libc::EINTR {
                continue;
            }
            if n <= 0 {
                child.stop();
                libc::_exit(0);
            }
            read += n as usize;
        }
        let request = i32::from_ne_bytes(request);
        let reply = match request {
            PEEK => child.peek(),
            REAP => child.stop(),
            KILL_LEADER => {
                if child.reaped {
                    0
                } else if libc::kill(child.pid, libc::SIGKILL) == 0 {
                    1
                } else {
                    -*errno()
                }
            }
            signal if signal > 0 => child.signal(signal),
            _ => -libc::EINVAL,
        };
        if !write_word(socket, reply) {
            child.stop();
            libc::_exit(0);
        }
        if request == REAP {
            libc::_exit(0);
        }
    }
}

unsafe fn write_word(socket: i32, word: i32) -> bool {
    let bytes = word.to_ne_bytes();
    let mut written = 0;
    while written < bytes.len() {
        let n = libc::write(
            socket,
            bytes[written..].as_ptr().cast(),
            bytes.len() - written,
        );
        if n < 0 && *errno() == libc::EINTR {
            continue;
        }
        if n <= 0 {
            return false;
        }
        written += n as usize;
    }
    true
}

unsafe fn close_except(socket: i32, max_fd: i32) {
    #[cfg(target_os = "linux")]
    {
        let low = socket == 0
            || libc::syscall(libc::SYS_close_range, 0u32, (socket - 1) as u32, 0u32) == 0;
        let high = libc::syscall(libc::SYS_close_range, (socket + 1) as u32, u32::MAX, 0u32) == 0;
        if low && high {
            return;
        }
    }
    for fd in 0..max_fd {
        if fd != socket {
            libc::close(fd);
        }
    }
}

unsafe fn grace() {
    let mut start: libc::timespec = std::mem::zeroed();
    libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut start);
    loop {
        let mut now: libc::timespec = std::mem::zeroed();
        libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now);
        if (now.tv_sec - start.tv_sec) * 1_000_000_000 + now.tv_nsec - start.tv_nsec >= 500_000_000
        {
            break;
        }
        libc::poll(std::ptr::null_mut(), 0, 10);
    }
}

unsafe fn errno() -> *mut i32 {
    #[cfg(target_os = "linux")]
    {
        libc::__errno_location()
    }
    #[cfg(target_os = "macos")]
    {
        libc::__error()
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
