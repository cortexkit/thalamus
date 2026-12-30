//! Launch-only authority to signal one child process.
//!
//! A supervisor may signal a process it launched, but only while that process is still its own
//! unreaped child: until the child is reaped, the kernel cannot hand its PID to another
//! process. [`OwnedProcess`] is that authority. It is created only by a launch
//! ([`OwnedChild::spawn_watched_with`], [`OwnedChild::spawn`] and their async forms), which reads
//! the child's identity from the spawn result. Nothing builds one from a file, a process table
//! or a message, it cannot be deserialized, and it stops granting anything once the child is
//! reaped: every reap and every signal take the same lock, and a signal after the reap is
//! refused without reaching the kernel.
//!
//! It signals the child's own PID and never a process group. A launched child stays in the
//! module's process group and session, the containment the daemon keeps and ends, so a signal
//! to the child's group would reach the module and every other process the module started.
//! Each signal also re-reads the child's identity and goes ahead only while it still matches
//! the one recorded at launch (see [`super::signal_process`]).

#[cfg(not(windows))]
use super::{read_identity, verify_recorded};
use super::{IdentityError, ProcessIdentity};
use std::io;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, MutexGuard};

/// The most journal entries one process keeps. A stop ladder sends a handful of signals, so this
/// bounds memory without losing the entries a stop-order check reads.
const JOURNAL_LIMIT: usize = 64;

/// What happened to an owned process, in order. Supervisor tests read this to prove that every
/// signal came before the process was reaped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessEvent {
    /// A signal passed the identity check and was handed to the kernel.
    Signalled(i32),
    /// A signal was refused because the process had already been reaped.
    RefusedAfterReap(i32),
    /// The process was reaped; from here on its PID may belong to someone else.
    Reaped,
}

#[derive(Debug)]
// The spawn methods can only construct an owned child on Linux and macOS.
#[cfg_attr(windows, allow(dead_code, clippy::large_enum_variant))]
enum Child {
    Sync(std::process::Child),
    Async(tokio::process::Child),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Watched(crate::owner_watch::OwnerWatch),
}

#[derive(Debug)]
struct Reapable {
    child: Child,
    status: Option<ExitStatus>,
    journal: Vec<ProcessEvent>,
}

impl Reapable {
    fn record(&mut self, event: ProcessEvent) {
        if self.journal.len() < JOURNAL_LIMIT {
            self.journal.push(event);
        }
    }

    fn try_reap(&mut self) -> io::Result<Option<ExitStatus>> {
        if let Some(status) = self.status {
            return Ok(Some(status));
        }
        let status = match &mut self.child {
            Child::Sync(child) => child.try_wait(),
            Child::Async(child) => child.try_wait(),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            Child::Watched(child) => child.try_reap(),
        }?;
        if let Some(status) = status {
            self.status = Some(status);
            self.record(ProcessEvent::Reaped);
        }
        Ok(status)
    }
}

impl Drop for Reapable {
    fn drop(&mut self) {
        // Collect an exited child so it does not stay a zombie; a running one is left alone,
        // as dropping a standard library child would.
        let _ = self.try_reap();
    }
}

/// Authority to signal one launched process, held only by the launch that created it.
#[derive(Clone, Debug)]
pub struct OwnedProcess {
    identity: ProcessIdentity,
    reapable: Arc<Mutex<Reapable>>,
}

impl OwnedProcess {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn new(identity: ProcessIdentity, child: Child) -> Self {
        Self {
            identity,
            reapable: Arc::new(Mutex::new(Reapable {
                child,
                status: None,
                journal: Vec::new(),
            })),
        }
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, Reapable>> {
        self.reapable
            .lock()
            .map_err(|_| io::Error::other("owned process lock poisoned"))
    }

    /// The process's identity as read right after spawn.
    pub fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    /// The signals and reap so far, oldest first; at most `JOURNAL_LIMIT` are kept.
    pub fn journal(&self) -> Vec<ProcessEvent> {
        self.lock()
            .map(|reapable| reapable.journal.clone())
            .unwrap_or_default()
    }

    /// Whether the process has been reaped, after which it can never be signalled again.
    pub fn is_reaped(&self) -> bool {
        self.lock()
            .map(|reapable| reapable.status.is_some())
            .unwrap_or(true)
    }

    /// The process's exit status if it has exited, without reaping it. The process stays a
    /// zombie that reserves its PID until [`Self::try_reap`] or [`Self::reap`].
    pub fn peek_exit(&self) -> io::Result<Option<ExitStatus>> {
        #[cfg(not(windows))]
        let mut reapable = self.lock()?;
        #[cfg(windows)]
        let reapable = self.lock()?;
        if let Some(status) = reapable.status {
            return Ok(Some(status));
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Child::Watched(child) = &mut reapable.child {
            return child.peek_exit();
        }
        wait_exit(self.identity.pid, true)
    }

    /// Blocks until the process exits, without reaping it. The lock is not held while blocked,
    /// so the stop ladder can still signal the process meanwhile.
    pub fn wait_for_exit(&self) -> io::Result<ExitStatus> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(notice) = self.watched_exit_notice()? {
            return notice.wait();
        }
        loop {
            if let Some(status) = self.peek_exit()? {
                return Ok(status);
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn watched_exit_notice(&self) -> io::Result<Option<thalamus_host_supervisor::ExitNotice>> {
        Ok(match &self.lock()?.child {
            Child::Watched(child) => Some(child.exit_notice()),
            _ => None,
        })
    }

    /// Reaps the process if it has exited. Every signal must come before this.
    pub fn try_reap(&self) -> io::Result<Option<ExitStatus>> {
        self.lock()?.try_reap()
    }

    /// Waits for the process to exit and reaps it, polling so a concurrent signal can still take
    /// the lock between polls.
    pub fn reap(&self) -> io::Result<ExitStatus> {
        self.wait_for_exit()?;
        loop {
            if let Some(status) = self.try_reap()? {
                return Ok(status);
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// Signals this one process, never its group. `Ok(false)` means nothing was left to signal:
    /// the process was already reaped, or it has exited and only its zombie is left. A live
    /// process whose identity no longer matches the launch record is refused with
    /// [`IdentityError::Mismatch`] before anything reaches the kernel.
    pub fn signal(&self, signal: i32) -> Result<bool, IdentityError> {
        let mut reapable = self.lock()?;
        if reapable.status.is_some() {
            reapable.record(ProcessEvent::RefusedAfterReap(signal));
            return Ok(false);
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let sent = {
            let uid = super::current_uid()?;
            match &mut reapable.child {
                // The supervisor holds the unreaped host and signals that one PID for us.
                Child::Watched(child) => super::signal_process_with(
                    &self.identity,
                    signal,
                    uid,
                    read_identity,
                    |_, signal| child.signal(signal),
                ),
                _ => super::signal_process_with(
                    &self.identity,
                    signal,
                    uid,
                    read_identity,
                    super::dispatch,
                ),
            }
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let sent: Result<bool, IdentityError> = {
            let _ = signal;
            Err(IdentityError::UnsupportedPlatform)
        };
        if matches!(sent, Ok(true)) {
            reapable.record(ProcessEvent::Signalled(signal));
        }
        sent
    }

    /// SIGKILL to the process, like the standard library's kill; nothing once it has been reaped.
    fn kill(&self) -> io::Result<()> {
        let mut reapable = self.lock()?;
        if reapable.status.is_some() {
            return Ok(());
        }
        match &mut reapable.child {
            Child::Sync(child) => child.kill(),
            Child::Async(child) => child.start_kill(),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            Child::Watched(child) => child.kill_host(),
        }
    }
}

/// The process's exit status once it has exited, leaving it unreaped. With `poll` this returns
/// `None` at once while the process runs; without it, this blocks until the process exits.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn wait_exit(pid: u32, poll: bool) -> io::Result<Option<ExitStatus>> {
    use std::os::unix::process::ExitStatusExt;
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let flags = libc::WEXITED | libc::WNOWAIT | if poll { libc::WNOHANG } else { 0 };
    // SAFETY: waitid writes only into `info`. WNOWAIT leaves the child waitable, so this
    // observes an exit without releasing the PID.
    let waited = unsafe { libc::waitid(libc::P_PID, pid as libc::id_t, &mut info, flags) };
    if waited < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: waitid filled a SIGCHLD record (or left it zeroed when nothing has exited).
    let (child, status) = unsafe { (info.si_pid(), info.si_status()) };
    if child == 0 {
        return Ok(None);
    }
    let raw = if info.si_code == libc::CLD_EXITED {
        status << 8
    } else {
        status
    };
    Ok(Some(ExitStatus::from_raw(raw)))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn wait_exit(_: u32, _: bool) -> io::Result<Option<ExitStatus>> {
    Err(io::Error::other("owned processes are unsupported here"))
}

/// Reads a just-launched child's identity and requires a PID above init that this user owns. It
/// does not ask the child to lead a group: a launched child stays in the module's group.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn capture(pid: u32) -> Result<ProcessIdentity, IdentityError> {
    let identity = read_identity(pid)?.ok_or(IdentityError::Mismatch(pid))?;
    verify_recorded(&identity, &identity, super::current_uid()?)?;
    Ok(identity)
}

/// A launched child, with its pipes taken out so they can move independently of the authority
/// to signal it.
#[derive(Debug)]
pub struct OwnedChild {
    process: OwnedProcess,
    pub stdin: Option<std::process::ChildStdin>,
    pub stdout: Option<std::process::ChildStdout>,
    pub stderr: Option<std::process::ChildStderr>,
}

impl OwnedChild {
    /// Launch under a private supervisor that watches the module process's PID.
    /// Startup uses a temporary socket; later commands signal our unreaped
    /// supervisor child, with replies on a separate notification socket.
    pub fn spawn_watched(command: &mut std::process::Command) -> Result<Self, IdentityError> {
        Self::spawn_watched_with(command, &[], super::HostEnvironment::Inherit)
    }

    /// `environment` states the command's env_clear policy, which std Command
    /// cannot expose. `inherited_fds` lists only the host's token/status handles.
    pub fn spawn_watched_with(
        command: &mut std::process::Command,
        inherited_fds: &[i32],
        environment: super::HostEnvironment,
    ) -> Result<Self, IdentityError> {
        Self::spawn_watched_recorded(
            command,
            inherited_fds,
            environment,
            &super::WatchOptions::default(),
            |_| Ok(()),
        )
    }

    /// [`Self::spawn_watched_with`], with `options` for the supervisor, and `record` called
    /// with the child's identity once it is captured and before START lets the child exec.
    /// A launch that must survive the module's death in a record (so the next instance
    /// knows which process to wait for) writes it there: a kill at any point leaves either
    /// no host running or a record of it. When `record` fails, the child is killed before
    /// it ever execs and the launch fails.
    pub fn spawn_watched_recorded(
        command: &mut std::process::Command,
        inherited_fds: &[i32],
        environment: super::HostEnvironment,
        options: &super::WatchOptions,
        record: impl FnOnce(&ProcessIdentity) -> io::Result<()>,
    ) -> Result<Self, IdentityError> {
        Self::spawn_watched_mode(command, inherited_fds, environment, options, record, false)
    }

    fn spawn_watched_mode(
        command: &mut std::process::Command,
        inherited_fds: &[i32],
        environment: super::HostEnvironment,
        options: &super::WatchOptions,
        record: impl FnOnce(&ProcessIdentity) -> io::Result<()>,
        private_group: bool,
    ) -> Result<Self, IdentityError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let target = crate::owner_watch::supervisor_target()?;
            let watch = if private_group {
                crate::owner_watch::PreparedWatch::install_private_group(
                    command,
                    &target.executable,
                    &target.identity,
                    environment,
                )?
            } else {
                crate::owner_watch::PreparedWatch::install_with(
                    command,
                    &target.executable,
                    &target.identity,
                    inherited_fds,
                    environment,
                    options,
                )?
            };
            let mut supervisor = command.spawn()?;
            let stdin = supervisor.stdin.take();
            let stdout = supervisor.stdout.take();
            let stderr = supervisor.stderr.take();
            let (mut watch, pid) = watch.finish(supervisor)?;
            let identity = match capture(pid) {
                Ok(identity) => identity,
                Err(error) => {
                    let _ = watch.kill_host();
                    return Err(error);
                }
            };
            if let Err(error) = record(&identity) {
                let _ = watch.kill_host();
                return Err(error.into());
            }
            watch.start()?;
            Ok(Self {
                process: OwnedProcess::new(identity, Child::Watched(watch)),
                stdin,
                stdout,
                stderr,
            })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (
                command,
                inherited_fds,
                environment,
                options,
                record,
                private_group,
            );
            Err(IdentityError::UnsupportedPlatform)
        }
    }

    /// Spawns `command` as a plain child, without a supervisor. The child stays in this
    /// process's group and session, so the command must not ask for a group or session of its
    /// own: that would take it out of the module's containment.
    pub fn spawn(command: &mut std::process::Command) -> Result<Self, IdentityError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let mut child = command.spawn()?;
            let identity = match capture(child.id()) {
                Ok(identity) => identity,
                Err(error) => {
                    // The unreaped child still reserves its PID, so killing it directly is safe.
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(error);
                }
            };
            let stdin = child.stdin.take();
            let stdout = child.stdout.take();
            let stderr = child.stderr.take();
            Ok(Self {
                process: OwnedProcess::new(identity, Child::Sync(child)),
                stdin,
                stdout,
                stderr,
            })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = command;
            Err(IdentityError::UnsupportedPlatform)
        }
    }

    /// Tests only: spawns `command` as the leader of a new session. A test's module stand-in
    /// runs this way so that whatever it launches stays in a group and session of its own,
    /// apart from the test runner's. Production code never leaves the module's containment, so
    /// it has no way to reach this. The command must not also ask for a process group: `setsid`
    /// refuses a process that already leads one.
    #[cfg(any(test, feature = "test-support"))]
    pub fn spawn_in_new_session(
        command: &mut std::process::Command,
    ) -> Result<Self, IdentityError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            use std::os::unix::process::CommandExt;
            // SAFETY: runs in the forked child before exec and calls only setsid, which is
            // async-signal-safe.
            unsafe {
                command.pre_exec(new_session);
            }
        }
        Self::spawn(command)
    }

    /// The authority to signal this child; clones share the same reap state.
    pub fn process(&self) -> OwnedProcess {
        self.process.clone()
    }

    pub fn id(&self) -> u32 {
        self.process.identity.pid
    }

    pub fn peek_exit(&self) -> io::Result<Option<ExitStatus>> {
        self.process.peek_exit()
    }

    /// Blocks until the child exits, without reaping it.
    pub fn wait_for_exit(&self) -> io::Result<ExitStatus> {
        self.process.wait_for_exit()
    }

    /// Reaps the child if it has exited; afterwards it can no longer be signalled.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.process.try_reap()
    }

    /// Waits for the child to exit and reaps it.
    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        self.process.reap()
    }

    /// SIGKILL to the child alone.
    pub fn kill(&mut self) -> io::Result<()> {
        self.process.kill()
    }
}

/// [`OwnedChild`] for a Tokio child.
#[derive(Debug)]
pub struct OwnedAsyncChild {
    process: OwnedProcess,
    pub stdin: Option<tokio::process::ChildStdin>,
    pub stdout: Option<tokio::process::ChildStdout>,
    pub stderr: Option<tokio::process::ChildStderr>,
}

impl OwnedAsyncChild {
    /// A check owns a private process group, including processes the checked app starts.
    pub fn spawn_watched_private_group(
        command: &mut tokio::process::Command,
        environment: super::HostEnvironment,
    ) -> Result<Self, IdentityError> {
        Self::from_watched(OwnedChild::spawn_watched_mode(
            command.as_std_mut(),
            &[],
            environment,
            &super::WatchOptions::default(),
            |_| Ok(()),
            true,
        )?)
    }

    /// Ask the supervisor to stop what it owns. The caller can wait for cleanup or drop the
    /// child; losing the owner is enough for the supervisor to finish the same stop.
    pub fn start_watched_stop(&self) -> io::Result<()> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Child::Watched(watch) = &mut self.process.lock()?.child {
            watch.close_owner();
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "child has no supervisor",
        ))
    }

    /// Tokio pipes with the same private supervisor as [`OwnedChild::spawn_watched`].
    pub fn spawn_watched(command: &mut tokio::process::Command) -> Result<Self, IdentityError> {
        Self::spawn_watched_with(command, &[], super::HostEnvironment::Inherit)
    }

    pub fn spawn_watched_with(
        command: &mut tokio::process::Command,
        inherited_fds: &[i32],
        environment: super::HostEnvironment,
    ) -> Result<Self, IdentityError> {
        Self::spawn_watched_recorded(
            command,
            inherited_fds,
            environment,
            &super::WatchOptions::default(),
            |_| Ok(()),
        )
    }

    /// Tokio pipes with [`OwnedChild::spawn_watched_recorded`].
    pub fn spawn_watched_recorded(
        command: &mut tokio::process::Command,
        inherited_fds: &[i32],
        environment: super::HostEnvironment,
        options: &super::WatchOptions,
        record: impl FnOnce(&ProcessIdentity) -> io::Result<()>,
    ) -> Result<Self, IdentityError> {
        Self::from_watched(OwnedChild::spawn_watched_recorded(
            command.as_std_mut(),
            inherited_fds,
            environment,
            options,
            record,
        )?)
    }

    fn from_watched(mut child: OwnedChild) -> Result<Self, IdentityError> {
        Ok(Self {
            process: child.process(),
            stdin: child
                .stdin
                .take()
                .map(tokio::process::ChildStdin::from_std)
                .transpose()?,
            stdout: child
                .stdout
                .take()
                .map(tokio::process::ChildStdout::from_std)
                .transpose()?,
            stderr: child
                .stderr
                .take()
                .map(tokio::process::ChildStderr::from_std)
                .transpose()?,
        })
    }

    /// Spawns `command` as a plain child in this process's group; see [`OwnedChild::spawn`].
    pub fn spawn(command: &mut tokio::process::Command) -> Result<Self, IdentityError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let mut child = command.spawn()?;
            let captured = child
                .id()
                .ok_or(IdentityError::Mismatch(0))
                .and_then(capture);
            let identity = match captured {
                Ok(identity) => identity,
                Err(error) => {
                    // Tokio reaps a killed child it no longer holds, so the PID stays reserved
                    // until the kill has landed.
                    let _ = child.start_kill();
                    return Err(error);
                }
            };
            let stdin = child.stdin.take();
            let stdout = child.stdout.take();
            let stderr = child.stderr.take();
            Ok(Self {
                process: OwnedProcess::new(identity, Child::Async(child)),
                stdin,
                stdout,
                stderr,
            })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = command;
            Err(IdentityError::UnsupportedPlatform)
        }
    }

    /// The authority to signal this child; clones share the same reap state.
    pub fn process(&self) -> OwnedProcess {
        self.process.clone()
    }

    /// The child's PID until it is reaped, like `tokio::process::Child::id`.
    pub fn id(&self) -> Option<u32> {
        (!self.process.is_reaped()).then_some(self.process.identity.pid)
    }

    /// Waits until the child exits, without reaping it.
    pub async fn wait_for_exit(&self) -> io::Result<ExitStatus> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(notice) = self.process.watched_exit_notice()? {
            let ready = tokio::io::unix::AsyncFd::new(notice.registration_fd()?)?;
            loop {
                if let Some(status) = notice.peek()? {
                    return Ok(status);
                }
                ready.readable().await?.clear_ready();
            }
        }
        loop {
            if let Some(status) = self.process.peek_exit()? {
                return Ok(status);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.process.try_reap()
    }

    /// Waits for the child to exit and reaps it.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.wait_for_exit().await?;
        let process = self.process.clone();
        tokio::task::spawn_blocking(move || process.reap())
            .await
            .map_err(|error| io::Error::other(error.to_string()))?
    }

    /// SIGKILL to the child alone.
    pub fn start_kill(&mut self) -> io::Result<()> {
        self.process.kill()
    }
}

/// Only [`OwnedChild::spawn_in_new_session`] reaches this, and only tests can call that.
#[cfg(all(
    any(test, feature = "test-support"),
    any(target_os = "linux", target_os = "macos")
))]
fn new_session() -> io::Result<()> {
    // SAFETY: setsid takes no arguments and is async-signal-safe.
    if unsafe { libc::setsid() } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
