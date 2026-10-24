use std::collections::VecDeque;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct State {
    input: UnixStream,
    bytes: [u8; 8],
    used: usize,
    status: Option<i32>,
    closed: bool,
    finished: bool,
    acknowledgements: VecDeque<(i32, i32)>,
    diagnostic: Option<crate::CallFailure>,
}

impl State {
    fn receive(&mut self) -> io::Result<()> {
        while !self.closed && !self.finished {
            let mut bytes = [0; 8];
            let need = 8 - self.used;
            match self.input.read(&mut bytes[..need]) {
                Ok(0) => self.closed = true,
                Ok(n) => {
                    let offset = self.used;
                    self.bytes[offset..offset + n].copy_from_slice(&bytes[..n]);
                    self.used += n;
                    if self.used == 8 {
                        let tag = i32::from_ne_bytes(self.bytes[..4].try_into().unwrap());
                        let value = i32::from_ne_bytes(self.bytes[4..].try_into().unwrap());
                        match tag {
                            crate::control::DIAGNOSTIC => {
                                let failure = crate::CallFailure::decode(value)?;
                                failure.announce();
                                self.diagnostic = Some(failure);
                            }
                            crate::control::EXIT => self.status = Some(value),
                            crate::control::DONE => {
                                if self.status.is_none() {
                                    return Err(io::Error::other(
                                        "host_supervisor_cleanup_without_exit_status",
                                    ));
                                }
                                self.finished = true;
                            }
                            tag if crate::control::host_signal(tag).is_some()
                                || tag == crate::control::KILL_LEADER =>
                            {
                                self.acknowledgements.push_back((tag, value));
                            }
                            _ => return Err(io::Error::other("host_supervisor_invalid_reply")),
                        }
                        self.used = 0;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        if self.used != 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "host_supervisor_partial_reply",
            ));
        }
        Ok(())
    }
}

/// The module's side of the supervisor's reply socket: queued command
/// acknowledgements and the host exit status, cached once read. Status waiters
/// (`peek`, `wait`, `registration_fd`) poll without holding the lock. A command
/// waiter keeps it while waiting for its acknowledgement, so status reads wait
/// until that reply arrives.
#[derive(Clone, Debug)]
pub struct ExitNotice(Arc<Mutex<State>>, RawFd);

impl ExitNotice {
    /// Most recent call-labelled supervisor failure, without changing errno replies.
    pub fn diagnostic(&self) -> io::Result<Option<crate::CallFailure>> {
        let mut state = self
            .0
            .lock()
            .map_err(|_| io::Error::other("host_exit_notice_lock_poisoned"))?;
        state.receive()?;
        Ok(state.diagnostic)
    }
    pub(crate) fn new(input: UnixStream) -> io::Result<Self> {
        input.set_nonblocking(true)?;
        let fd = input.as_raw_fd();
        Ok(Self(
            Arc::new(Mutex::new(State {
                input,
                bytes: [0; 8],
                used: 0,
                status: None,
                closed: false,
                finished: false,
                acknowledgements: VecDeque::new(),
                diagnostic: None,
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
        state.receive()?;
        if let Some(raw) = state.status {
            return Ok(Some(ExitStatus::from_raw(raw)));
        }
        if !state.closed {
            return Ok(None);
        }
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "host_supervisor_exit_notice_closed",
        ))
    }

    pub(crate) fn acknowledgement(&self, command: i32) -> io::Result<i32> {
        let mut state = self
            .0
            .lock()
            .map_err(|_| io::Error::other("host_exit_notice_lock_poisoned"))?;
        loop {
            state.receive()?;
            if let Some(index) = state
                .acknowledgements
                .iter()
                .position(|(tag, _)| *tag == command)
            {
                return Ok(state.acknowledgements.remove(index).unwrap().1);
            }
            if state.finished && state.status.is_some() {
                return Ok(0);
            }
            if state.closed {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "host_supervisor_exited_before_ack",
                ));
            }
            // Keep the lock while polling. If it were released, a status waiter could
            // read this acknowledgement off the socket into the queue just before
            // poll(), and poll would then wait for bytes that have already arrived.
            self.readable()?;
        }
    }

    pub(crate) fn after_supervisor_exit(&self) -> io::Result<i32> {
        let mut state = self
            .0
            .lock()
            .map_err(|_| io::Error::other("host_exit_notice_lock_poisoned"))?;
        state.receive()?;
        if state.finished && state.status.is_some() {
            Ok(0)
        } else {
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "host_supervisor_exited_before_ack",
            ))
        }
    }

    fn readable(&self) -> io::Result<()> {
        let mut ready = libc::pollfd {
            fd: self.1,
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            if unsafe { libc::poll(&mut ready, 1, -1) } >= 0 {
                return Ok(());
            }
            if super::errno() != libc::EINTR {
                return Err(io::Error::last_os_error());
            }
        }
    }

    pub fn wait(&self) -> io::Result<ExitStatus> {
        loop {
            if let Some(status) = self.peek()? {
                return Ok(status);
            }
            self.readable()?;
        }
    }

    /// Independent readiness registration for concurrent async waiters. The
    /// shared state consumes reply frames and caches the host status exactly once.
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn failed_call_context_keeps_the_command_errno() {
        let (input, mut output) = UnixStream::pair().unwrap();
        let notice = ExitNotice::new(input).unwrap();
        let failure = crate::CallFailure::new(crate::diagnostic::Call::GroupSignal, libc::EPERM);
        for (tag, value) in [
            (crate::control::DIAGNOSTIC, failure.encode()),
            (crate::control::TERM, -libc::EPERM),
        ] {
            output.write_all(&tag.to_ne_bytes()).unwrap();
            output.write_all(&value.to_ne_bytes()).unwrap();
        }
        assert_eq!(
            notice.acknowledgement(crate::control::TERM).unwrap(),
            -libc::EPERM
        );
        assert_eq!(notice.diagnostic().unwrap(), Some(failure));
    }

    fn replies(command: i32) {
        let (input, mut output) = UnixStream::pair().unwrap();
        let notice = ExitNotice::new(input).unwrap();
        for expected in [1i32, 0, -libc::EPERM, -libc::EINVAL, -libc::ESRCH] {
            output.write_all(&command.to_ne_bytes()).unwrap();
            output.write_all(&expected.to_ne_bytes()).unwrap();
            let actual = notice.acknowledgement(command).unwrap();
            assert_eq!(actual, expected);
            if expected < 0 {
                assert_eq!(
                    crate::control::ack(actual).unwrap_err().raw_os_error(),
                    Some(-expected)
                );
            } else {
                assert_eq!(crate::control::ack(actual).unwrap(), expected == 1);
            }
        }
    }
    #[test]
    fn term_reply_preserves_bool_and_errno() {
        replies(crate::control::TERM);
    }
    #[test]
    fn kill_reply_preserves_bool_and_errno() {
        replies(crate::control::KILL);
    }
    #[test]
    fn stop_reply_preserves_bool_and_errno() {
        replies(crate::control::PAUSE);
    }

    #[test]
    fn status_reader_preserves_a_command_ack() {
        let (input, mut output) = UnixStream::pair().unwrap();
        let notice = ExitNotice::new(input).unwrap();
        output
            .write_all(&crate::control::TERM.to_ne_bytes())
            .unwrap();
        output.write_all(&1i32.to_ne_bytes()).unwrap();
        assert!(notice.peek().unwrap().is_none());
        assert_eq!(notice.acknowledgement(crate::control::TERM).unwrap(), 1);
    }

    #[test]
    fn exit_status_without_cleanup_is_not_a_false_signal_ack() {
        let (input, mut output) = UnixStream::pair().unwrap();
        let notice = ExitNotice::new(input).unwrap();
        output
            .write_all(&crate::control::EXIT.to_ne_bytes())
            .unwrap();
        output.write_all(&0i32.to_ne_bytes()).unwrap();
        output.shutdown(std::net::Shutdown::Both).unwrap();
        drop(output);
        assert!(notice.peek().unwrap().is_some());
        assert_eq!(
            notice
                .acknowledgement(crate::control::TERM)
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            notice.after_supervisor_exit().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn cleanup_completion_is_a_terminal_reply() {
        let (input, mut output) = UnixStream::pair().unwrap();
        let notice = ExitNotice::new(input).unwrap();
        for (tag, value) in [
            (crate::control::EXIT, 0i32),
            (crate::control::DONE, 0),
            (99, 99),
        ] {
            output.write_all(&tag.to_ne_bytes()).unwrap();
            output.write_all(&value.to_ne_bytes()).unwrap();
        }
        assert_eq!(notice.after_supervisor_exit().unwrap(), 0);
        assert_eq!(notice.peek().unwrap().unwrap().code(), Some(0));
    }

    #[test]
    fn completion_without_exit_status_is_refused() {
        let (input, mut output) = UnixStream::pair().unwrap();
        let notice = ExitNotice::new(input).unwrap();
        output
            .write_all(&crate::control::DONE.to_ne_bytes())
            .unwrap();
        output.write_all(&0i32.to_ne_bytes()).unwrap();
        assert_eq!(
            notice.after_supervisor_exit().unwrap_err().to_string(),
            "host_supervisor_cleanup_without_exit_status"
        );
    }
}
