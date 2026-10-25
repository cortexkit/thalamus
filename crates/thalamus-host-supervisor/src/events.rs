use crate::control;
use crate::diagnostic::{self, Call};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

fn high(fd: OwnedFd) -> io::Result<OwnedFd> {
    let duplicate = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 64) };
    if duplicate < 0 {
        return Err(diagnostic::last(Call::Duplicate));
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duplicate) })
}

pub(crate) struct ModuleDeath {
    fd: OwnedFd,
    pid: libc::pid_t,
}

impl ModuleDeath {
    pub(crate) fn register(pid: libc::pid_t) -> io::Result<Self> {
        #[cfg(feature = "test-support")]
        if std::env::var_os("THALAMUS_TEST_OWNER_WATCH_UNAVAILABLE").is_some() {
            return Err(io::Error::from_raw_os_error(libc::ENOSYS));
        }
        #[cfg(target_os = "linux")]
        let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) as RawFd };
        #[cfg(target_os = "linux")]
        let call = Call::Pidfd;
        #[cfg(target_os = "macos")]
        let raw = unsafe { libc::kqueue() };
        #[cfg(target_os = "macos")]
        let call = Call::Kqueue;
        if raw < 0 {
            return Err(diagnostic::last(call));
        }
        let fd = high(unsafe { OwnedFd::from_raw_fd(raw) })?;
        #[cfg(target_os = "macos")]
        {
            let event = libc::kevent {
                ident: pid as _,
                filter: libc::EVFILT_PROC,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_ONESHOT,
                fflags: libc::NOTE_EXIT,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            if unsafe {
                libc::kevent(
                    fd.as_raw_fd(),
                    &event,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            } < 0
            {
                return Err(diagnostic::last(Call::ProcessFilter));
            }
        }
        Ok(Self { fd, pid })
    }

    pub(crate) fn pid(&self) -> libc::pid_t {
        self.pid
    }

    pub(crate) fn attach_signals(&self) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        for &signal in control::signals() {
            let event = libc::kevent {
                ident: signal as _,
                filter: libc::EVFILT_SIGNAL,
                flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            if unsafe {
                libc::kevent(
                    self.fd.as_raw_fd(),
                    &event,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            } < 0
            {
                return Err(diagnostic::last(Call::SignalFilter));
            }
        }
        Ok(())
    }

    pub(crate) fn wait(&self, ready: &mut [libc::pollfd; 4]) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        let result = unsafe { libc::poll(ready.as_mut_ptr(), ready.len() as _, -1) };
        #[cfg(target_os = "macos")]
        let result = {
            let changes: Vec<_> = ready[..3]
                .iter()
                .filter(|p| p.fd >= 0)
                .map(|p| libc::kevent {
                    ident: p.fd as _,
                    filter: libc::EVFILT_READ,
                    flags: libc::EV_ADD | libc::EV_ENABLE | libc::EV_ONESHOT,
                    fflags: 0,
                    data: 0,
                    udata: std::ptr::null_mut(),
                })
                .collect();
            let mut events: [libc::kevent; 16] = unsafe { std::mem::zeroed() };
            let count = unsafe {
                libc::kevent(
                    self.fd.as_raw_fd(),
                    changes.as_ptr(),
                    changes.len() as _,
                    events.as_mut_ptr(),
                    events.len() as _,
                    std::ptr::null(),
                )
            };
            if count >= 0 {
                for event in &events[..count as usize] {
                    let ident = event.ident;
                    let filter = event.filter;
                    let flags = event.flags;
                    #[cfg(feature = "test-support")]
                    let fflags = event.fflags;
                    let data = event.data;
                    #[cfg(feature = "test-support")]
                    crate::test_support::owner_event(&format!(
                        "kevent ident={} filter={} flags={} fflags={} data={}",
                        ident, filter, flags, fflags, data
                    ));
                    if flags & libc::EV_ERROR != 0 {
                        let call = match filter {
                            libc::EVFILT_PROC => Call::ProcessFilter,
                            libc::EVFILT_SIGNAL => Call::SignalFilter,
                            _ => Call::ReadFilter,
                        };
                        return Err(diagnostic::context(
                            call,
                            io::Error::from_raw_os_error(data as i32),
                        ));
                    }
                    if filter == libc::EVFILT_PROC && ident == self.pid as _ {
                        ready[3].revents = libc::POLLIN;
                    } else if filter == libc::EVFILT_SIGNAL {
                        ready[1].revents = libc::POLLIN;
                    } else {
                        for p in &mut ready[..3] {
                            if p.fd >= 0 && ident == p.fd as _ {
                                p.revents = libc::POLLIN;
                            }
                        }
                    }
                }
            }
            count
        };
        if result < 0 {
            #[cfg(target_os = "linux")]
            let call = Call::Poll;
            #[cfg(target_os = "macos")]
            let call = Call::KeventWait;
            Err(diagnostic::last(call))
        } else {
            Ok(())
        }
    }
}

impl AsRawFd for ModuleDeath {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) struct SignalEvent {
    pub(crate) signal: i32,
    pub(crate) sender: libc::pid_t,
}

#[cfg(target_os = "macos")]
static SIGNAL_PIPE: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);

#[cfg(target_os = "macos")]
extern "C" fn record_signal(signal: i32, info: *mut libc::siginfo_t, _: *mut libc::c_void) {
    // EVFILT_SIGNAL supplies counts, not the sender. Write the signal number and
    // the sender's pid as one pipe record, smaller than PIPE_BUF so the write is
    // atomic, so only signals the module sent become host commands.
    let saved = crate::errno();
    unsafe {
        let event = SignalEvent {
            signal,
            sender: (*info).si_pid(),
        };
        libc::write(
            SIGNAL_PIPE.load(std::sync::atomic::Ordering::Relaxed),
            (&event as *const SignalEvent).cast(),
            std::mem::size_of::<SignalEvent>(),
        );
        *libc::__error() = saved;
    }
}

pub(crate) struct Signals {
    fd: OwnedFd,
    #[cfg(target_os = "macos")]
    writer: OwnedFd,
    mask: libc::sigset_t,
}

impl Signals {
    pub(crate) fn new() -> io::Result<Self> {
        let mut set: libc::sigset_t = unsafe { std::mem::zeroed() };
        let mut mask: libc::sigset_t = unsafe { std::mem::zeroed() };
        unsafe { libc::sigemptyset(&mut set) };
        for &signal in control::signals() {
            unsafe { libc::sigaddset(&mut set, signal) };
        }
        #[cfg(target_os = "linux")]
        {
            if unsafe { libc::sigprocmask(libc::SIG_BLOCK, &set, &mut mask) } < 0 {
                return Err(diagnostic::last(Call::MaskBlock));
            }
            let raw = unsafe { libc::signalfd(-1, &set, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK) };
            if raw < 0 {
                return Err(diagnostic::last(Call::SignalFd));
            }
            Ok(Self {
                fd: high(unsafe { OwnedFd::from_raw_fd(raw) })?,
                mask,
            })
        }
        #[cfg(target_os = "macos")]
        {
            if unsafe { libc::sigprocmask(0, std::ptr::null(), &mut mask) } < 0 {
                return Err(diagnostic::last(Call::MaskRead));
            }
            let (fd, writer) = crate::runtime::pipe(true)?;
            SIGNAL_PIPE.store(writer.as_raw_fd(), std::sync::atomic::Ordering::Relaxed);
            for &signal in control::signals() {
                unsafe {
                    let mut action: libc::sigaction = std::mem::zeroed();
                    action.sa_sigaction = record_signal as *const () as usize;
                    action.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
                    libc::sigemptyset(&mut action.sa_mask);
                    if libc::sigaction(signal, &action, std::ptr::null_mut()) < 0 {
                        return Err(diagnostic::last(Call::SignalAction));
                    }
                }
            }
            if unsafe { libc::sigprocmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut()) } < 0 {
                return Err(diagnostic::last(Call::MaskUnblock));
            }
            Ok(Self { fd, writer, mask })
        }
    }

    pub(crate) fn read(&self) -> io::Result<Vec<SignalEvent>> {
        let mut events = Vec::new();
        loop {
            #[cfg(target_os = "linux")]
            let mut event: libc::signalfd_siginfo = unsafe { std::mem::zeroed() };
            #[cfg(target_os = "macos")]
            let mut event = SignalEvent {
                signal: 0,
                sender: 0,
            };
            let size = std::mem::size_of_val(&event);
            let count = unsafe {
                libc::read(
                    self.fd.as_raw_fd(),
                    std::ptr::from_mut(&mut event).cast(),
                    size,
                )
            };
            if count < 0 {
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => return Ok(events),
                    _ => return Err(diagnostic::context(Call::SignalRead, error)),
                }
            }
            if count == 0 {
                return Ok(events);
            }
            if count as usize != size {
                return Err(io::Error::other("host_supervisor_invalid_signal_record"));
            }
            #[cfg(target_os = "linux")]
            let event = SignalEvent {
                signal: event.ssi_signo as i32,
                sender: event.ssi_pid as libc::pid_t,
            };
            events.push(event);
        }
    }

    // The host must not inherit the supervisor's blocked control signals or handlers.
    pub(crate) unsafe fn restore_child(&self) -> io::Result<()> {
        let mut mask = self.mask;
        for &signal in control::signals() {
            if libc::sigdelset(&mut mask, signal) < 0 {
                return Err(diagnostic::last(Call::SignalDelete));
            }
            if libc::signal(signal, libc::SIG_DFL) == libc::SIG_ERR {
                return Err(diagnostic::last(Call::SignalDefault));
            }
        }
        if libc::sigprocmask(libc::SIG_SETMASK, &mask, std::ptr::null_mut()) < 0 {
            return Err(diagnostic::last(Call::MaskRestore));
        }
        libc::close(self.fd.as_raw_fd());
        #[cfg(target_os = "macos")]
        libc::close(self.writer.as_raw_fd());
        Ok(())
    }
}

impl AsRawFd for Signals {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}
