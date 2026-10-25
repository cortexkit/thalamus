use std::io;

// SIGKILL and SIGSTOP cannot be caught. Send catchable commands to the module's own
// unreaped supervisor instead; only that process can signal its host group.
pub(crate) const STOP: i32 = libc::SIGTERM;
pub(crate) const TERM: i32 = libc::SIGUSR1;
pub(crate) const KILL: i32 = libc::SIGUSR2;
pub(crate) const PAUSE: i32 = libc::SIGURG;
pub(crate) const KILL_LEADER: i32 = libc::SIGWINCH;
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
            KILL_LEADER,
            libc::SIGCHLD,
            libc::SIGALRM,
        ]
    }
    #[cfg(not(feature = "test-support"))]
    {
        &[STOP, TERM, KILL, PAUSE, KILL_LEADER, libc::SIGCHLD]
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
