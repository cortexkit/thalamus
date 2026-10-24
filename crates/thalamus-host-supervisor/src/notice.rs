use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct State {
    input: UnixStream,
    bytes: [u8; 4],
    used: usize,
    status: Option<i32>,
    closed: bool,
}

/// A persistent readable exit notification, independent of the command socket.
/// Waiters can block without holding the lock needed by the stop ladder.
#[derive(Clone, Debug)]
pub struct ExitNotice(Arc<Mutex<State>>, RawFd);

impl ExitNotice {
    pub(crate) fn new(input: UnixStream) -> io::Result<Self> {
        input.set_nonblocking(true)?;
        let fd = input.as_raw_fd();
        Ok(Self(
            Arc::new(Mutex::new(State {
                input,
                bytes: [0; 4],
                used: 0,
                status: None,
                closed: false,
            })),
            fd,
        ))
    }

    pub fn peek(&self) -> io::Result<Option<ExitStatus>> {
        let mut state = self
            .0
            .lock()
            .map_err(|_| io::Error::other("host_exit_notice_lock_poisoned"))?;
        if let Some(status) = state.status {
            return Ok(Some(ExitStatus::from_raw(status)));
        }
        while state.used < 4 && !state.closed {
            let mut bytes = [0; 4];
            let need = 4 - state.used;
            match state.input.read(&mut bytes[..need]) {
                Ok(0) => state.closed = true,
                Ok(n) => {
                    let offset = state.used;
                    state.bytes[offset..offset + n].copy_from_slice(&bytes[..n]);
                    state.used += n;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        if state.used == 4 {
            let raw = i32::from_ne_bytes(state.bytes);
            state.status = Some(raw);
            return Ok(Some(ExitStatus::from_raw(raw)));
        }
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "host_supervisor_exit_notice_closed",
        ))
    }

    pub fn wait(&self) -> io::Result<ExitStatus> {
        loop {
            if let Some(status) = self.peek()? {
                return Ok(status);
            }
            let mut ready = libc::pollfd {
                fd: self.1,
                events: libc::POLLIN,
                revents: 0,
            };
            let result = unsafe { libc::poll(&mut ready, 1, -1) };
            if result < 0 && super::errno() != libc::EINTR {
                return Err(io::Error::last_os_error());
            }
        }
    }

    /// Independent readiness registration for concurrent async waiters. The
    /// shared state still consumes and caches the one status word exactly once.
    pub fn registration_fd(&self) -> io::Result<OwnedFd> {
        let fd = unsafe { libc::fcntl(self.1, libc::F_DUPFD_CLOEXEC, 3) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

impl AsRawFd for ExitNotice {
    fn as_raw_fd(&self) -> RawFd {
        self.1
    }
}
