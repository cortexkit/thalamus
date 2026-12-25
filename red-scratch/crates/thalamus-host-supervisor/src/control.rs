use std::io;

// The module commands its supervisor with catchable signals, since SIGKILL and
// SIGSTOP can't be caught and forwarded. Only the supervisor signals the host: it
// holds the unreaped host, so the host's PID can't be reused meanwhile. The host
// shares the module's process group, so every forwarded signal goes to the host's
// own PID, never to a group. STOP (SIGTERM) runs the stop ladder and exits. TERM,
// KILL and PAUSE forward SIGTERM, SIGKILL and SIGSTOP to the host, and KILL_HOST
// sends it SIGKILL for the module's plain kill. EXIT, DONE and DIAGNOSTIC (a failed
// call the supervisor reports) are tags in reply frames on the notification
// socket, not signals.
pub(crate) const STOP: i32 = libc::SIGTERM;
pub(crate) const TERM: i32 = libc::SIGUSR1;
pub(crate) const KILL: i32 = libc::SIGUSR2;
pub(crate) const PAUSE: i32 = libc::SIGURG;
pub(crate) const KILL_HOST: i32 = libc::SIGWINCH;
// A keeper asks the kernel for this signal when its holder's main thread ends (Linux
// `PR_SET_PDEATHSIG`). It carries no sender, so the keeper acts on it only once its parent
// is no longer the holder.
pub(crate) const PARENT_DEATH: i32 = libc::SIGHUP;
pub(crate) const EXIT: i32 = 0;
pub(crate) const DONE: i32 = -1;
pub(crate) const DIAGNOSTIC: i32 = -2;

pub(crate) fn signals() -> &'static [i32] {
    #[cfg(feature = "test-support")]
    {
        &[
            STOP,
            TERM,
            KILL,
            PAUSE,
            KILL_HOST,
            PARENT_DEATH,
            libc::SIGCHLD,
            libc::SIGALRM,
        ]
    }
    #[cfg(not(feature = "test-support"))]
    {
        &[
            STOP,
            TERM,
            KILL,
            PAUSE,
            KILL_HOST,
            PARENT_DEATH,
            libc::SIGCHLD,
        ]
    }
}

pub(crate) fn command(signal: i32) -> io::Result<i32> {
    match signal {
        libc::SIGTERM => Ok(TERM),
        libc::SIGKILL => Ok(KILL),
        libc::SIGSTOP => Ok(PAUSE),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "host_supervisor_unsupported_signal",
        )),
    }
}

pub(crate) fn host_signal(command: i32) -> Option<i32> {
    match command {
        TERM => Some(libc::SIGTERM),
        KILL => Some(libc::SIGKILL),
        PAUSE => Some(libc::SIGSTOP),
        _ => None,
    }
}

pub(crate) fn ack(reply: i32) -> io::Result<bool> {
    if reply < 0 {
        Err(io::Error::from_raw_os_error(-reply))
    } else {
        Ok(reply != 0)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn acknowledgements_preserve_true_false_and_errno() {
        assert!(super::ack(1).unwrap());
        assert!(!super::ack(0).unwrap());
        for error in [libc::EPERM, libc::EINVAL, libc::ESRCH] {
            assert_eq!(super::ack(-error).unwrap_err().raw_os_error(), Some(error));
        }
    }
}
