use crate::diagnostic::{self, Call};
use crate::{
    control, errno,
    events::{ModuleDeath, Signals},
    RUNNING, START,
};
use std::ffi::OsString;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::Instant;

pub(crate) fn pipe(nonblocking: bool) -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
        return Err(diagnostic::last(Call::Pipe));
    }
    let raw = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    let above = |fd: OwnedFd| -> io::Result<OwnedFd> {
        let duplicate = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 64) };
        if duplicate < 0 {
            return Err(diagnostic::last(Call::Duplicate));
        }
        let fd = unsafe { OwnedFd::from_raw_fd(duplicate) };
        if nonblocking
            && unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0
        {
            return Err(diagnostic::last(Call::Nonblocking));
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
            return Err(diagnostic::last(Call::ProtocolWrite));
        }
        used += n as usize;
    }
    Ok(())
}

fn frame(fd: RawFd, tag: i32, value: i32) -> io::Result<()> {
    word(fd, tag)?;
    word(fd, value)
}

fn report_failure(fd: RawFd, error: &io::Error) {
    if let Some(failure) = crate::CallFailure::from_error(error) {
        let _ = frame(fd, control::DIAGNOSTIC, failure.encode());
    }
}

fn setup_failure(fd: RawFd, error: &io::Error) {
    let failure = crate::CallFailure::from_error(error)
        .unwrap_or_else(|| crate::CallFailure::new(Call::Exec, diagnostic::errno(error)));
    let _ = frame(fd, -failure.errno, failure.encode());
}

fn completed(fd: RawFd, status: i32) {
    let _ = frame(fd, control::EXIT, status);
    let _ = frame(fd, control::DONE, 0);
}

/// Only a successful fork constructs this authority. Managed hosts stay in the module's
/// group and can be signalled only by their own PID. A check can own a separate group.
struct UnreapedChild {
    pid: libc::pid_t,
    reaped: bool,
    status: i32,
    group: Group,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Group {
    Shared,
    AwaitingSetup,
    Private,
}

// SIGCHLD also describes stops and continuations. A nonzero PID alone is not
// proof that the child exited and cannot authorize terminal group cleanup.
fn terminal_status(code: i32, status: i32) -> Option<i32> {
    match code {
        libc::CLD_EXITED => Some(status << 8),
        libc::CLD_KILLED | libc::CLD_DUMPED => Some(status),
        _ => None,
    }
}

impl UnreapedChild {
    fn new(pid: libc::pid_t) -> Self {
        assert!(pid > 1);
        Self {
            pid,
            reaped: false,
            status: RUNNING,
            group: Group::Shared,
        }
    }
    fn peek(&mut self) -> io::Result<i32> {
        if self.status != RUNNING {
            return Ok(self.status);
        }
        loop {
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
                let error = diagnostic::last(Call::WaitObserve);
                #[cfg(feature = "test-support")]
                crate::test_support::owner_event(&format!(
                    "waitid failed child={} error={error}",
                    self.pid
                ));
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
            let observed = unsafe { info.si_pid() };
            if observed != 0 {
                let status = unsafe { info.si_status() };
                #[cfg(feature = "test-support")]
                crate::test_support::owner_event(&format!(
                    "waitid child={} observed={observed} code={} status={status}",
                    self.pid, info.si_code
                ));
                if observed == self.pid {
                    if let Some(status) = terminal_status(info.si_code, status) {
                        self.status = status;
                    }
                }
            }
            return Ok(self.status);
        }
    }
    fn signal(&self, signal: i32) -> i32 {
        // SAFETY: kill takes plain integers; `signal_with` passes only this child's own PID.
        self.signal_with(signal, |pid, signal| unsafe { libc::kill(pid, signal) })
    }
    /// The signal decision with the kernel call passed in, so tests can record what would be
    /// sent. Only the child's own PID above init is ever a target: never 0, 1 or a negative
    /// number, which would name the module's group, init or every process of this user.
    fn signal_with(&self, signal: i32, send: impl FnOnce(libc::pid_t, i32) -> i32) -> i32 {
        if self.reaped {
            return 0;
        }
        if self.pid <= 1 {
            return -libc::EINVAL;
        }
        if send(self.pid, signal) == 0 {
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
            self.signal_private_group(rustix::process::Signal::KILL);
            loop {
                if unsafe { libc::waitpid(self.pid, &mut self.status, 0) } >= 0 {
                    break;
                }
                if errno() != libc::EINTR {
                    return Err(diagnostic::last(Call::WaitReap));
                }
            }
            self.reaped = true;
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event(&format!("reaped child={}", self.pid));
        }
        Ok(self.status)
    }

    fn signal_private_group(&self, signal: rustix::process::Signal) -> bool {
        use rustix::process::{getpgrp, kill_process_group};
        // The setup acknowledgement proves our own fork created this group. Even after
        // waitid(WNOWAIT) reports exit, the unreaped leader's number stays reserved, so
        // it cannot name another group's leader. After reaping it we never signal it again.
        let Some(group) = self.private_group(getpgrp()) else {
            return false;
        };
        let _ = kill_process_group(group, signal);
        true
    }

    fn private_group(
        &self,
        supervisor_group: rustix::process::Pid,
    ) -> Option<rustix::process::Pid> {
        use rustix::process::Pid;
        if self.reaped || self.group != Group::Private || self.pid <= 1 {
            return None;
        }
        Pid::from_raw(self.pid).filter(|group| *group != supervisor_group)
    }
    fn stop(&mut self, mut report: Option<&mut StopReport>) -> io::Result<i32> {
        if let Some(report) = report.as_mut() {
            report.record("before_sigterm");
        }
        #[cfg(feature = "test-support")]
        crate::test_support::owner_event(&format!("SIGTERM child={}", self.pid));
        if !self.signal_private_group(rustix::process::Signal::TERM) {
            self.signal(libc::SIGTERM);
        }
        let deadline = Instant::now() + crate::KEEPER_GRACE;
        while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            let timeout = remaining.as_millis().max(1).min(i32::MAX as u128) as i32;
            unsafe {
                libc::poll(std::ptr::null_mut(), 0, timeout);
            }
        }
        if let Some(report) = report {
            report.record("before_sigkill");
        }
        #[cfg(feature = "test-support")]
        crate::test_support::owner_event(&format!("SIGKILL child={}", self.pid));
        if self.group != Group::Private {
            self.signal(libc::SIGKILL);
        }
        self.reap()
    }
}

/// The stop report a launch asked for, written before each signal of a stop
/// ([`crate::stop_report`]).
struct StopReport {
    path: std::path::PathBuf,
    report: crate::stop_report::Report,
}

impl StopReport {
    fn record(&mut self, phase: &'static str) {
        self.report.record(&self.path, phase);
    }
}

struct Config {
    owner: RawFd,
    exit: RawFd,
    module_pid: libc::pid_t,
    inherited: Vec<RawFd>,
    stop_report: Option<std::path::PathBuf>,
    keeper: bool,
    private_group: bool,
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
        if args.len() < 7 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "host_supervisor_missing_command",
            ));
        }
        let owner = fd(&args[0])?;
        let exit = fd(&args[1])?;
        let module_pid = args[2]
            .to_str()
            .and_then(|s| s.parse::<libc::pid_t>().ok())
            .filter(|pid| *pid > 0)
            .ok_or_else(|| io::Error::other("host_supervisor_invalid_module_pid"))?;
        let list = args[3].to_str().ok_or_else(|| {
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
        let stop_report = (!args[4].is_empty()).then(|| std::path::PathBuf::from(&args[4]));
        let (keeper, private_group) = match args[5].to_str() {
            Some("owner") => (false, false),
            Some("keeper") => (true, false),
            Some("private-group") => (false, true),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "host_supervisor_invalid_mode",
                ))
            }
        };
        let mut command = Command::new(&args[6]);
        command.args(&args[7..]);
        Ok(Self {
            owner,
            exit,
            module_pid,
            inherited,
            stop_report,
            keeper,
            private_group,
            command,
        })
    }
}

pub(super) fn entry(args: Vec<OsString>) -> i32 {
    match Config::parse(args).and_then(|config| {
        #[cfg(feature = "test-support")]
        let mut config = config;
        #[cfg(feature = "test-support")]
        if let Some(path) = std::env::var_os("THALAMUS_TEST_BEFORE_OWNER_WATCH") {
            let gate: RawFd = std::env::var("THALAMUS_TEST_OWNER_WATCH_GATE")
                .unwrap()
                .parse()
                .unwrap();
            std::fs::write(path, std::process::id().to_string())?;
            unsafe {
                libc::alarm(8);
                let mut byte = 0u8;
                while libc::read(gate, (&mut byte as *mut u8).cast(), 1) < 0
                    && errno() == libc::EINTR
                {}
                libc::alarm(0);
                libc::close(gate);
            }
            config.inherited.retain(|fd| *fd != gate);
        }
        // A keeper's parent is its holder, which launched it from its main thread. On Linux
        // the kernel signals the keeper when that thread ends, beside the PID watch below;
        // either one runs the stop ladder. Set before the watch registers, so a holder that
        // ends in between is caught by the parent check that follows it.
        #[cfg(target_os = "linux")]
        if config.keeper
            && unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, crate::control::PARENT_DEATH) } < 0
        {
            let error = diagnostic::last(Call::ParentDeathSignal);
            report_failure(config.exit, &error);
            let _ = word(config.owner, crate::OWNER_WATCH_UNAVAILABLE);
            return Err(io::Error::other(format!(
                "host_supervisor_owner_watch_unavailable: {error}"
            )));
        }
        let module_death = match ModuleDeath::register(config.module_pid) {
            Ok(watch) => watch,
            Err(error) => {
                report_failure(config.exit, &error);
                let _ = word(config.owner, crate::OWNER_WATCH_UNAVAILABLE);
                return Err(io::Error::other(format!(
                    "host_supervisor_owner_watch_unavailable: {error}"
                )));
            }
        };
        #[cfg(feature = "test-support")]
        crate::test_support::owner_event("kernel module-death watch registered");
        // A reused PID can be watched successfully. It must still be our parent
        // after registration, before any host process is created.
        if unsafe { libc::getppid() } != config.module_pid {
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event("module died before death-watch registration");
            return Ok(());
        }
        // The caller's compiled identity was checked before reaching this entry.
        // The acknowledgement identifies a compatible peer. Its absence is a
        // startup failure unless the image explicitly exits with version skew.
        word(config.owner, crate::BUILD_MATCH)?;
        run(config, module_death)
    }) {
        Ok(()) => 0,
        Err(error) => {
            log_line!("host_supervisor_failed: {error}");
            1
        }
    }
}

fn run(config: Config, module_death: ModuleDeath) -> io::Result<()> {
    let exit = unsafe { OwnedFd::from_raw_fd(config.exit) };
    let result = run_inner(config, module_death, exit.as_raw_fd());
    if let Err(error) = &result {
        report_failure(exit.as_raw_fd(), error);
    }
    result
}

fn run_inner(mut config: Config, module_death: ModuleDeath, exit: RawFd) -> io::Result<()> {
    // Exec has already discarded the module's CLOEXEC listeners, database handles,
    // allocator state and threads. This image has only the intended launch fds.
    for fd in [config.owner, config.exit] {
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(diagnostic::last(Call::CloseOnExec));
        }
    }
    let mut owner = unsafe { UnixStream::from_raw_fd(config.owner) };
    if config.keeper {
        // A keeper forks its host only when its holder asks, after the holder has
        // recorded this keeper. A holder that ends first leaves nothing to fork.
        let mut word = [0u8; 4];
        match owner.read_exact(&mut word) {
            Ok(()) if i32::from_ne_bytes(word) == crate::FORK => {}
            Ok(()) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "host_supervisor_invalid_fork_command",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                #[cfg(feature = "test-support")]
                crate::test_support::owner_event("keeper's holder left before asking for a host");
                return Ok(());
            }
            Err(error) => return Err(diagnostic::context(Call::OwnerRead, error)),
        }
    }
    owner
        .set_nonblocking(true)
        .map_err(|error| diagnostic::context(Call::SocketNonblocking, error))?;
    let signals = Signals::new()?;
    module_death.attach_signals()?;
    let (setup_read, setup_write) = pipe(false)?;
    let (gate_read, gate_write) = pipe(false)?;
    if unsafe { libc::fcntl(setup_read.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0 {
        return Err(diagnostic::last(Call::Nonblocking));
    }
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }
    #[cfg(feature = "test-support")]
    let pause_before_setup = std::env::var_os("THALAMUS_TEST_STOP_BEFORE_SETUP").is_some();
    #[cfg(not(feature = "test-support"))]
    let pause_before_setup = false;
    #[cfg(feature = "test-support")]
    if pause_before_setup {
        unsafe {
            libc::alarm(8);
        }
    }
    // This fork happens only in the fresh, single-threaded image. No module heap,
    // mutex or async runtime survives into either branch.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        let error = diagnostic::last(Call::Fork);
        report_failure(exit, &error);
        let _ = word(owner.as_raw_fd(), -diagnostic::errno(&error));
        return Err(error);
    }
    if pid == 0 {
        unsafe {
            libc::close(owner.as_raw_fd());
            libc::close(exit);
            if let Err(error) = signals.restore_child() {
                setup_failure(setup_write.as_raw_fd(), &error);
                libc::_exit(127);
            }
            libc::close(module_death.as_raw_fd());
            libc::close(setup_read.as_raw_fd());
            libc::close(gate_write.as_raw_fd());
            if libc::signal(libc::SIGCHLD, libc::SIG_DFL) == libc::SIG_ERR {
                setup_failure(
                    setup_write.as_raw_fd(),
                    &diagnostic::last(Call::SignalDefault),
                );
                libc::_exit(127);
            }
            if pause_before_setup {
                libc::raise(libc::SIGSTOP);
            }
        }
        // Only a short-lived check gets a session of its own. Managed hosts keep the
        // daemon's containment and must end with it on a terminal stop.
        if config.private_group {
            if let Err(error) = rustix::process::setsid() {
                setup_failure(setup_write.as_raw_fd(), &error.into());
                std::process::exit(127);
            }
        }
        let _ = frame(setup_write.as_raw_fd(), 0, 0);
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
                if n < 0 {
                    setup_failure(setup_write.as_raw_fd(), &diagnostic::last(Call::GateRead));
                }
                unsafe {
                    libc::_exit(127);
                }
            }
            used += n as usize;
        }
        unsafe {
            libc::close(gate_read.as_raw_fd());
        }
        let error = diagnostic::context(Call::Exec, config.command.exec());
        setup_failure(setup_write.as_raw_fd(), &error);
        unsafe {
            libc::_exit(127);
        }
    }
    let mut child = UnreapedChild::new(pid);
    if config.private_group {
        child.group = Group::AwaitingSetup;
    }
    let mut report = config.stop_report.take().map(|path| StopReport {
        path,
        report: crate::stop_report::Report::new(pid),
    });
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
        Some(owner),
        exit,
        &mut child,
        &signals,
        setup_read.as_raw_fd(),
        gate_write,
        &module_death,
        &mut report,
        config.keeper,
    );
    if !child.reaped {
        #[cfg(feature = "test-support")]
        crate::test_support::owner_event(&format!(
            "stop reason=supervisor return without reap result={result:?}"
        ));
        let _ = child.stop(report.as_mut());
    }
    result
}

#[allow(clippy::too_many_arguments)]
fn supervise(
    mut owner: Option<UnixStream>,
    exit: RawFd,
    child: &mut UnreapedChild,
    signals: &Signals,
    setup: RawFd,
    gate: OwnedFd,
    module_death: &ModuleDeath,
    report: &mut Option<StopReport>,
    keeper: bool,
) -> io::Result<()> {
    let mut gate = Some(gate);
    let mut setup_fd = setup;
    // Test builds only: a keeper may be told to leave its PID watch on the holder unread, so
    // a test can show the kernel's parent-death signal alone stops the host.
    #[cfg(feature = "test-support")]
    let parent_signal_only =
        keeper && std::env::var_os("THALAMUS_TEST_KEEPER_PARENT_SIGNAL_ONLY").is_some();
    #[cfg(not(feature = "test-support"))]
    let parent_signal_only = false;
    let mut setup_bytes = Vec::new();
    let mut commands = Vec::new();
    let mut published = false;
    let mut start_requested = false;
    loop {
        let owner_fd = owner.as_ref().map_or(-1, AsRawFd::as_raw_fd);
        let mut ready = [
            libc::pollfd {
                fd: owner_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: signals.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: setup_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: if parent_signal_only {
                    -1
                } else {
                    module_death.as_raw_fd()
                },
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        if let Err(error) = module_death.wait(&mut ready) {
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        if ready[3].revents != 0 {
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event("kernel module-death event");
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event("stop reason=kernel module death");
            let status = child.stop(report.as_mut())?;
            completed(exit, status);
            return Ok(());
        }
        // This descriptor is watched even before exec has completed. The child is
        // already ours. Before setup acknowledges a private group, only its PID is safe.
        if ready[0].revents != 0 {
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event("owner poll woke");
            let mut buffer = [0; 256];
            loop {
                match owner.as_mut().unwrap().read(&mut buffer) {
                    Ok(0) => {
                        #[cfg(feature = "test-support")]
                        crate::test_support::owner_event("owner EOF");
                        #[cfg(feature = "test-support")]
                        crate::test_support::owner_event("stop reason=startup connection closed");
                        let status = child.stop(report.as_mut())?;
                        completed(exit, status);
                        return Ok(());
                    }
                    Ok(n) => commands.extend_from_slice(&buffer[..n]),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(diagnostic::context(Call::OwnerRead, e)),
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
                    #[cfg(feature = "test-support")]
                    if std::env::var_os("THALAMUS_TEST_EXIT_BEFORE_EXEC_ACK").is_some() {
                        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                        loop {
                            if unsafe {
                                libc::waitid(
                                    libc::P_PID,
                                    child.pid as _,
                                    &mut info,
                                    libc::WEXITED | libc::WNOWAIT,
                                )
                            } >= 0
                            {
                                break;
                            }
                            if errno() != libc::EINTR {
                                return Err(diagnostic::last(Call::WaitObserve));
                            }
                        }
                    }
                    continue;
                }
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "host_supervisor_invalid_startup_command",
                ));
            }
        }
        if ready[1].revents != 0 {
            for event in signals.read()? {
                #[cfg(feature = "test-support")]
                crate::test_support::owner_event(&format!(
                    "control received signal={} sender={} module={}",
                    event.signal,
                    event.sender,
                    module_death.pid()
                ));
                #[cfg(feature = "test-support")]
                if event.signal == libc::SIGALRM {
                    crate::test_support::owner_event("stop reason=test startup alarm");
                    // Test builds only: when THALAMUS_TEST_STOP_BEFORE_SETUP holds
                    // the host stopped before its setup report, an 8-second alarm stops
                    // it here. The alarm bounds this stopped host even if the kernel
                    // module-death handling is deliberately disabled.
                    let status = child.stop(report.as_mut())?;
                    completed(exit, status);
                    return Ok(());
                }
                if keeper && event.signal == control::PARENT_DEATH {
                    // The kernel's parent-death signal names no sender. It counts only once
                    // the holder really is gone: this keeper's parent is no longer it.
                    if unsafe { libc::getppid() } == module_death.pid() {
                        continue;
                    }
                    #[cfg(feature = "test-support")]
                    crate::test_support::owner_event("stop reason=keeper parent death signal");
                    let status = child.stop(report.as_mut())?;
                    completed(exit, status);
                    return Ok(());
                }
                if event.sender != module_death.pid() {
                    continue;
                }
                if event.signal == control::STOP {
                    #[cfg(feature = "test-support")]
                    crate::test_support::owner_event("stop reason=module STOP command");
                    let status = child.stop(report.as_mut())?;
                    completed(exit, status);
                    return Ok(());
                }
                let reply = if let Some(signal) = control::host_signal(event.signal) {
                    let reply = child.signal(signal);
                    #[cfg(feature = "test-support")]
                    crate::test_support::owner_event(&format!(
                        "forward host signal={signal} pid={} result={reply}",
                        child.pid
                    ));
                    reply
                } else if event.signal == control::KILL_HOST {
                    child.signal(libc::SIGKILL)
                } else {
                    continue;
                };
                if reply < 0 {
                    let call = if event.signal == control::KILL_HOST {
                        Call::HostKill
                    } else {
                        Call::HostSignal
                    };
                    report_failure(
                        exit,
                        &diagnostic::context(call, io::Error::from_raw_os_error(-reply)),
                    );
                }
                frame(exit, event.signal, reply)?;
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
                    return Err(diagnostic::last(Call::SetupRead));
                }
                if n == 0 {
                    closed = true;
                    break;
                }
                setup_bytes.extend_from_slice(&bytes[..n as usize]);
            }
            while setup_bytes.len() >= 8 {
                let stage = i32::from_ne_bytes(setup_bytes[..4].try_into().unwrap());
                let call = i32::from_ne_bytes(setup_bytes[4..8].try_into().unwrap());
                setup_bytes.drain(..8);
                if stage == 0 {
                    if !published {
                        if child.group == Group::AwaitingSetup {
                            child.group = Group::Private;
                        }
                        word(owner_fd, child.pid)?;
                        published = true;
                    }
                } else {
                    let failure = crate::CallFailure::decode(call)?;
                    #[cfg(feature = "test-support")]
                    crate::test_support::owner_event(&format!(
                        "stop reason=host setup failure {failure}"
                    ));
                    report_failure(
                        exit,
                        &io::Error::new(io::Error::from_raw_os_error(-stage).kind(), failure),
                    );
                    let status = child.stop(report.as_mut())?;
                    completed(exit, status);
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
                crate::close_startup(&mut owner);
            }
        }
        let status = child.peek()?;
        if status != RUNNING {
            // Exit can race the exec pipe's readiness snapshot. Drain its success
            // or errno before reporting an exit, including a fast version probe.
            if owner.is_some() && setup_fd >= 0 {
                continue;
            }
            #[cfg(feature = "test-support")]
            crate::test_support::owner_event(&format!(
                "stop reason=terminal child status={status}"
            ));
            let _ = frame(exit, control::EXIT, status);
            #[cfg(feature = "test-support")]
            if std::env::var_os("THALAMUS_TEST_EXIT_BEFORE_GROUP_CLEANUP").is_some() {
                unsafe {
                    libc::_exit(73);
                }
            }
            // The leader has already ended. Reaping kills any remaining private group
            // members first, without making a managed holder wait through the stop ladder.
            child.reap()?;
            let _ = frame(exit, control::DONE, 0);
            if owner.is_some() {
                let _ = word(owner_fd, -libc::ECHILD);
            }
            return Ok(());
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;

#[cfg(test)]
mod signal_tests {
    use super::{Group, UnreapedChild};

    /// Only the child's own PID above init may reach kill(2): 0 is the caller's own group, 1 is
    /// init, and a negative number is a whole group or, at -1, every process of this user.
    #[test]
    fn the_host_signal_targets_only_its_own_pid_above_init() {
        for pid in [1, 0, -1, -4100, i32::MIN] {
            let child = UnreapedChild {
                pid,
                reaped: false,
                status: crate::RUNNING,
                group: Group::Shared,
            };
            let mut sent = Vec::new();
            let reply = child.signal_with(libc::SIGKILL, |target, signal| {
                sent.push((target, signal));
                0
            });
            assert_eq!(reply, -libc::EINVAL, "pid {pid}");
            assert!(sent.is_empty(), "pid {pid} reached kill: {sent:?}");
        }
        let child = UnreapedChild::new(4100);
        let mut sent = Vec::new();
        let reply = child.signal_with(libc::SIGTERM, |target, signal| {
            sent.push((target, signal));
            0
        });
        assert_eq!(reply, 1);
        assert_eq!(sent, [(4100, libc::SIGTERM)]);
    }

    #[test]
    fn a_private_group_requires_its_own_setup_and_an_unreaped_leader() {
        use rustix::process::Pid;
        let supervisor_group = Pid::from_raw(4200).unwrap();
        let mut child = UnreapedChild::new(4100);
        for group in [Group::Shared, Group::AwaitingSetup] {
            child.group = group;
            assert_eq!(child.private_group(supervisor_group), None);
        }
        child.group = Group::Private;
        assert_eq!(child.private_group(Pid::from_raw(child.pid).unwrap()), None);
        child.status = 0;
        assert_eq!(child.private_group(supervisor_group), Pid::from_raw(4100));
        child.reaped = true;
        assert_eq!(child.private_group(supervisor_group), None);
        child.reaped = false;
        for pid in [1, 0, -1, -4100, i32::MIN] {
            child.pid = pid;
            assert_eq!(child.private_group(supervisor_group), None);
        }
    }
}

#[cfg(test)]
mod status_tests {
    #[test]
    fn nonterminal_child_statuses_do_not_report_exit() {
        for code in [0, libc::CLD_STOPPED, libc::CLD_CONTINUED, libc::CLD_TRAPPED] {
            assert_eq!(
                super::terminal_status(code, libc::SIGSTOP),
                None,
                "code={code}"
            );
        }
        assert_eq!(super::terminal_status(libc::CLD_EXITED, 23), Some(23 << 8));
        assert_eq!(
            super::terminal_status(libc::CLD_KILLED, libc::SIGKILL),
            Some(libc::SIGKILL)
        );
        assert_eq!(
            super::terminal_status(libc::CLD_DUMPED, libc::SIGSEGV),
            Some(libc::SIGSEGV)
        );
    }
}
