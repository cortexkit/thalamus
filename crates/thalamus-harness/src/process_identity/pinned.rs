//! A process pinned by a Linux pidfd: a kernel handle that names one process for its whole
//! life. A signal sent through it reaches that process, or nothing once it has ended; a
//! later process given the same pid is never reached. A signal sent by pid alone can't make
//! that promise once nothing holds the process unreaped: between reading its identity and
//! sending, it can end, be reaped by whatever parents it, and its pid go to another process.
//!
//! The handle is opened while the process can't be reaped, for example while its parent
//! holds it, and is checked against the identity recorded for it before it is trusted.

use super::{current_uid, positive_target, read_identity, verify_recorded};
use super::{IdentityError, ProcessIdentity};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

/// The lowest number the handle is moved to, as the keeper does with its own descriptors,
/// so it never takes one of the low numbers a launch hands to a child on purpose.
const HIGH_FD: RawFd = 64;

/// One process, held by a verified pidfd ([`PinnedProcess::open`]).
#[derive(Debug)]
pub struct PinnedProcess {
    fd: OwnedFd,
    identity: ProcessIdentity,
}

/// Why a process couldn't be pinned.
#[derive(Debug)]
pub enum PinError {
    /// This system offers no pidfd at all: a kernel before 5.3 has no `pidfd_open`
    /// (ENOSYS), and a seccomp profile may refuse it (ENOSYS or EPERM; the call itself has
    /// no permission check). No process can be pinned here.
    Unavailable(io::Error),
    /// A handle was opened but doesn't provably name the recorded process, or the opening
    /// failed for another reason (the process already gone, no descriptor left).
    Refused(IdentityError),
}

impl std::fmt::Display for PinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(error) => write!(f, "this system offers no pidfd: {error}"),
            Self::Refused(error) => write!(f, "{error}"),
        }
    }
}

impl From<IdentityError> for PinError {
    fn from(error: IdentityError) -> Self {
        Self::Refused(error)
    }
}

impl PinnedProcess {
    /// Pin the process `recorded` names: open a pidfd for its pid, then read the identity
    /// at that pid again and compare it with `recorded`. A match proves the handle names
    /// the recorded process: a process that took the pid after the handle was opened would
    /// carry a later start time than one recorded before. A process gone by then, or
    /// another at its pid, refuses.
    pub fn open(recorded: &ProcessIdentity) -> Result<Self, PinError> {
        Self::open_with(recorded, current_uid()?, open_pidfd, read_identity)
    }

    /// [`Self::open`] with the handle's opening and the identity read passed in, so tests
    /// can drive the decision with fakes.
    pub(super) fn open_with(
        recorded: &ProcessIdentity,
        uid: u32,
        open: impl FnOnce(i32) -> io::Result<OwnedFd>,
        read: impl FnOnce(u32) -> Result<Option<ProcessIdentity>, IdentityError>,
    ) -> Result<Self, PinError> {
        let target = positive_target(recorded.pid)?;
        let fd = open(target).map_err(|error| match error.raw_os_error() {
            Some(libc::ENOSYS | libc::EPERM) => PinError::Unavailable(error),
            _ => PinError::Refused(error.into()),
        })?;
        let Some(current) = read(recorded.pid)? else {
            return Err(IdentityError::Mismatch(recorded.pid).into());
        };
        verify_recorded(recorded, &current, uid)?;
        Ok(Self {
            fd,
            identity: recorded.clone(),
        })
    }

    /// The identity the handle was verified against.
    pub fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    /// Send `signal` through the handle. `Ok(false)` means the process has ended and
    /// nothing was signalled.
    pub fn signal(&self, signal: i32) -> Result<bool, IdentityError> {
        self.signal_with(signal, send_through)
    }

    /// [`Self::signal`] with the kernel call passed in, so tests can record it.
    pub(super) fn signal_with(
        &self,
        signal: i32,
        send: impl FnOnce(RawFd, i32) -> i32,
    ) -> Result<bool, IdentityError> {
        if send(self.fd.as_raw_fd(), signal) == 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::ESRCH) => Ok(false),
            _ => Err(error.into()),
        }
    }
}

/// A pidfd for `pid`, close-on-exec, so no process this one starts inherits it.
fn open_pidfd(pid: i32) -> io::Result<OwnedFd> {
    // SAFETY: pidfd_open takes a pid and flags, and answers a new descriptor or -1.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as RawFd;
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a descriptor the call above just opened, owned by nothing else.
    let opened = unsafe { OwnedFd::from_raw_fd(raw) };
    // SAFETY: fcntl duplicates a descriptor this function owns.
    let high = unsafe { libc::fcntl(opened.as_raw_fd(), libc::F_DUPFD_CLOEXEC, HIGH_FD) };
    if high < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `high` is a descriptor fcntl just made, owned by nothing else.
    Ok(unsafe { OwnedFd::from_raw_fd(high) })
}

/// pidfd_send_signal through `fd`, with no signal information and no flags.
fn send_through(fd: RawFd, signal: i32) -> i32 {
    // SAFETY: the call takes a descriptor, a signal number, a null info pointer and flags.
    unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd,
            signal,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        ) as i32
    }
}
