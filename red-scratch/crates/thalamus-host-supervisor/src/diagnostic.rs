use std::fmt;
use std::io;

macro_rules! calls {
    ($($name:ident = $id:literal => $label:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug)]
        #[repr(u16)]
        pub(crate) enum Call { $($name = $id),+ }
        impl Call {
            fn label(self) -> &'static str { match self { $(Self::$name => $label),+ } }
            fn decode(id: u16) -> Option<Self> { match id { $($id => Some(Self::$name)),+, _ => None } }
        }
    };
}

calls! {
    Duplicate = 1 => "fcntl F_DUPFD_CLOEXEC",
    CloseOnExec = 2 => "fcntl F_SETFD FD_CLOEXEC",
    Nonblocking = 3 => "fcntl F_SETFL O_NONBLOCK",
    Pipe = 4 => "pipe",
    Fork = 5 => "fork",
    Exec = 7 => "Command::exec (host child)",
    WaitObserve = 8 => "waitid WEXITED WNOWAIT",
    WaitReap = 9 => "waitpid (host reap)",
    HostSignal = 10 => "kill (host)",
    HostKill = 11 => "kill SIGKILL (host)",
    SupervisorSignal = 12 => "kill (supervisor control)",
    ProtocolWrite = 13 => "write (supervisor protocol)",
    OwnerRead = 14 => "read (startup socket)",
    SetupRead = 15 => "read (exec setup pipe)",
    GateRead = 16 => "read (host startup gate)",
    Pidfd = 17 => "pidfd_open (module)",
    Kqueue = 18 => "kqueue",
    ProcessFilter = 19 => "kevent EVFILT_PROC NOTE_EXIT",
    SignalFilter = 20 => "kevent EVFILT_SIGNAL",
    ReadFilter = 21 => "kevent EVFILT_READ",
    KeventWait = 22 => "kevent (wait)",
    Poll = 23 => "poll (supervisor events)",
    MaskRead = 24 => "sigprocmask (read inherited mask)",
    MaskBlock = 25 => "sigprocmask SIG_BLOCK",
    MaskUnblock = 26 => "sigprocmask SIG_UNBLOCK",
    MaskRestore = 27 => "sigprocmask SIG_SETMASK (host child)",
    SignalAction = 28 => "sigaction SA_SIGINFO",
    SignalDefault = 29 => "signal SIG_DFL (host child)",
    SignalDelete = 30 => "sigdelset (host child mask)",
    SignalFd = 31 => "signalfd",
    SignalRead = 32 => "read (signal records)",
    ReadTimeout = 33 => "setsockopt SO_RCVTIMEO (startup timeout)",
    SocketNonblocking = 35 => "UnixStream::set_nonblocking (startup socket)",
    ParentDeathSignal = 36 => "prctl PR_SET_PDEATHSIG (keeper)",
}

/// A call label carried separately from the unchanged numeric errno reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CallFailure {
    pub operation: &'static str,
    pub errno: i32,
    call: u16,
}

impl CallFailure {
    pub(crate) fn new(call: Call, errno: i32) -> Self {
        Self {
            operation: call.label(),
            errno,
            call: call as u16,
        }
    }

    pub(crate) fn encode(self) -> i32 {
        ((self.call as u32) << 16 | (self.errno as u32 & 0xffff)) as i32
    }

    pub(crate) fn decode(value: i32) -> io::Result<Self> {
        let call = Call::decode((value as u32 >> 16) as u16)
            .ok_or_else(|| io::Error::other("host_supervisor_unknown_failed_call"))?;
        Ok(Self::new(call, value & 0xffff))
    }

    pub(crate) fn from_error(error: &io::Error) -> Option<Self> {
        error
            .get_ref()
            .and_then(|source| source.downcast_ref::<Self>())
            .copied()
    }

    pub(crate) fn announce(self) {
        log_line!("host_supervisor_call_failed: {self}");
    }
}

impl fmt::Display for CallFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {} (errno={})",
            self.operation,
            io::Error::from_raw_os_error(self.errno),
            self.errno
        )
    }
}
impl std::error::Error for CallFailure {}

pub(crate) fn context(call: Call, error: io::Error) -> io::Error {
    let failure = CallFailure::from_error(&error)
        .unwrap_or_else(|| CallFailure::new(call, error.raw_os_error().unwrap_or(libc::EIO)));
    io::Error::new(error.kind(), failure)
}

pub(crate) fn last(call: Call) -> io::Error {
    context(call, io::Error::last_os_error())
}
pub(crate) fn announce(call: Call, error: io::Error) -> io::Error {
    CallFailure::from_error(&error)
        .unwrap_or_else(|| CallFailure::new(call, errno(&error)))
        .announce();
    error
}
pub(crate) fn errno(error: &io::Error) -> i32 {
    CallFailure::from_error(error).map_or_else(
        || error.raw_os_error().unwrap_or(libc::EIO),
        |failure| failure.errno,
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn failed_call_round_trips_without_changing_errno() {
        let failure = super::CallFailure::new(super::Call::Exec, libc::EINVAL);
        assert_eq!(
            super::CallFailure::decode(failure.encode()).unwrap(),
            failure
        );
        assert_eq!(failure.operation, "Command::exec (host child)");
        assert_eq!(failure.errno, libc::EINVAL);
        assert!(failure.to_string().contains("errno=22"));
    }
}
