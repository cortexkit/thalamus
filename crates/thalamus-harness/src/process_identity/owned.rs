//! Launch-only authority to signal a process group.
//!
//! A supervisor may signal the process group of a session it created, but only while the
//! session leader is still its own unreaped child: until the leader is reaped, the kernel can
//! hand neither its PID nor its group number to another process. [`OwnedProcessGroup`] is that
//! authority. It is created only by [`OwnedChild::spawn`] or [`OwnedAsyncChild::spawn`], which
//! start the child in a new session and read its identity from the spawn result. Nothing builds
//! one from a file, a process table or a message, it cannot be deserialized, and it stops
//! granting anything once the leader is reaped: every reap and every group signal take the same
//! lock, and a signal after the reap is refused without reaching the kernel.

use super::{read_identity, verify_recorded, IdentityError, ProcessIdentity};
use std::io;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, MutexGuard};

/// The most journal entries one group keeps. A stop ladder sends a handful of signals, so this
/// bounds memory without losing the entries a stop-order check reads.
const JOURNAL_LIMIT: usize = 64;

/// What happened to a group, in order. Supervisor tests read this to prove that every group
/// signal came before the leader was reaped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GroupEvent {
    /// A group signal reached the kernel.
    Signalled(i32),
    /// A group signal was refused because the leader had already been reaped.
    RefusedAfterReap(i32),
    /// The leader was reaped; from here on the group number may belong to someone else.
    Reaped,
}

#[derive(Debug)]
enum Child {
    Sync(std::process::Child),
    Async(tokio::process::Child),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Watched(crate::owner_watch::OwnerWatch),
}

#[derive(Debug)]
struct Leader {
    child: Child,
    status: Option<ExitStatus>,
    journal: Vec<GroupEvent>,
}

impl Leader {
    fn record(&mut self, event: GroupEvent) {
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
            self.record(GroupEvent::Reaped);
        }
        Ok(status)
    }
}

impl Drop for Leader {
    fn drop(&mut self) {
        // Collect an exited leader so it does not stay a zombie; a running one is left alone,
        // as dropping a standard library child would.
        let _ = self.try_reap();
    }
}

/// Authority to signal one session's process group, held only by the launch that created it.
#[derive(Clone, Debug)]
pub struct OwnedProcessGroup {
    identity: ProcessIdentity,
    leader: Arc<Mutex<Leader>>,
}

impl OwnedProcessGroup {
    fn new(identity: ProcessIdentity, child: Child) -> Self {
        Self {
            identity,
            leader: Arc::new(Mutex::new(Leader {
                child,
                status: None,
                journal: Vec::new(),
            })),
        }
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, Leader>> {
        self.leader
            .lock()
            .map_err(|_| io::Error::other("process group leader lock poisoned"))
    }

    /// The leader's identity as read right after spawn.
    pub fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    /// The signals and reap so far, oldest first; at most `JOURNAL_LIMIT` are kept.
    pub fn journal(&self) -> Vec<GroupEvent> {
        self.lock()
            .map(|leader| leader.journal.clone())
            .unwrap_or_default()
    }

    /// Whether the leader has been reaped, after which this group can never be signalled again.
    pub fn is_reaped(&self) -> bool {
        self.lock()
            .map(|leader| leader.status.is_some())
            .unwrap_or(true)
    }

    /// The leader's exit status if it has exited, without reaping it. The leader stays a zombie
    /// that reserves its PID and group number until [`Self::try_reap`] or [`Self::reap`].
    pub fn peek_exit(&self) -> io::Result<Option<ExitStatus>> {
        let mut leader = self.lock()?;
        if let Some(status) = leader.status {
            return Ok(Some(status));
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Child::Watched(child) = &mut leader.child {
            return child.peek_exit();
        }
        wait_exit(self.identity.pid, true)
    }

    /// Blocks until the leader exits, without reaping it. The lock is not held while blocked,
    /// so the stop ladder can still signal the group meanwhile.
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

    /// Reaps the leader if it has exited. Every group signal must come before this.
    pub fn try_reap(&self) -> io::Result<Option<ExitStatus>> {
        self.lock()?.try_reap()
    }

    /// Waits for the leader to exit and reaps it, polling so a concurrent signal can still take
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

    /// Signals the whole group. `Ok(false)` means nothing was left to signal: the leader was
    /// already reaped, or the group has no member that can still receive a signal.
    pub fn signal(&self, signal: i32) -> Result<bool, IdentityError> {
        let mut leader = self.lock()?;
        let reaped = leader.status.is_some();
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let sent = if let Child::Watched(child) = &mut leader.child {
            if reaped {
                Ok(false)
            } else {
                child.signal(signal).map_err(IdentityError::Io)
            }
        } else {
            signal_group_with(
                &self.identity,
                reaped,
                signal,
                super::current_uid()?,
                read_identity,
                super::dispatch,
            )
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let sent: Result<bool, IdentityError> = {
            let _ = (reaped, signal);
            Err(IdentityError::UnsupportedPlatform)
        };
        if reaped {
            leader.record(GroupEvent::RefusedAfterReap(signal));
        } else if sent.is_ok() {
            leader.record(GroupEvent::Signalled(signal));
        }
        sent
    }

    /// SIGKILL to the leader alone, never its group; nothing once it has been reaped.
    fn kill_leader(&self) -> io::Result<()> {
        let mut leader = self.lock()?;
        if leader.status.is_some() {
            return Ok(());
        }
        match &mut leader.child {
            Child::Sync(child) => child.kill(),
            Child::Async(child) => child.start_kill(),
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            Child::Watched(child) => child.kill_leader(),
        }
    }
}

/// The group-signal decision, with the identity read and the kernel call passed in so tests
/// can drive it with recording fakes. A reaped leader grants nothing. A live leader must still
/// be the recorded one; a leader that has exited but is unreaped (a zombie, which reads as
/// gone) still reserves its group number, so the group may be signalled.
pub(super) fn signal_group_with(
    identity: &ProcessIdentity,
    reaped: bool,
    signal: i32,
    uid: u32,
    read: impl FnOnce(u32) -> Result<Option<ProcessIdentity>, IdentityError>,
    send: impl FnOnce(i32, i32) -> io::Result<bool>,
) -> Result<bool, IdentityError> {
    if reaped {
        return Ok(false);
    }
    verify_recorded(identity, identity, uid)?;
    if let Some(current) = read(identity.pid)? {
        verify_recorded(identity, &current, uid)?;
    }
    let target = i32::try_from(identity.group)
        .map_err(|_| IdentityError::Mismatch(identity.group))?
        .checked_neg()
        .ok_or(IdentityError::Mismatch(identity.group))?;
    Ok(send(target, signal)?)
}

/// The leader's exit status once it has exited, leaving it unreaped. With `poll` this returns
/// `None` at once while the leader runs; without it, this blocks until the leader exits.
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
    Err(io::Error::other("process sessions are unsupported here"))
}

/// Reads the new leader's identity and requires it to lead its own group as this user.
fn capture(pid: u32) -> Result<ProcessIdentity, IdentityError> {
    let identity = read_identity(pid)?.ok_or(IdentityError::Mismatch(pid))?;
    verify_recorded(&identity, &identity, super::current_uid()?)?;
    Ok(identity)
}

/// A child started as the leader of a new session, with its pipes taken out so they can move
/// independently of the authority to signal its group.
#[derive(Debug)]
pub struct OwnedChild {
    group: OwnedProcessGroup,
    pub stdin: Option<std::process::ChildStdin>,
    pub stdout: Option<std::process::ChildStdout>,
    pub stderr: Option<std::process::ChildStderr>,
}

impl OwnedChild {
    /// Launches under a freshly exec'd supervisor. The module owns only a socket;
    /// signals and reaps execute in the fresh process that actually forked the host.
    /// Closing the socket also runs the bounded stop ladder after module death.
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
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let target = crate::owner_watch::supervisor_target()?;
            let watch = crate::owner_watch::PreparedWatch::install(
                command,
                &target.executable,
                &target.identity,
                inherited_fds,
                environment,
            )?;
            let mut supervisor = command.spawn()?;
            let stdin = supervisor.stdin.take();
            let stdout = supervisor.stdout.take();
            let stderr = supervisor.stderr.take();
            let (mut watch, pid) = watch.finish(supervisor)?;
            let identity = match capture(pid) {
                Ok(identity) => identity,
                Err(error) => {
                    let _ = watch.kill_leader();
                    return Err(error);
                }
            };
            watch.start()?;
            Ok(Self {
                group: OwnedProcessGroup::new(identity, Child::Watched(watch)),
                stdin,
                stdout,
                stderr,
            })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (command, inherited_fds, environment);
            Err(IdentityError::UnsupportedPlatform)
        }
    }

    /// Spawns `command` as the leader of a new session. The command must not also ask for a
    /// process group: `setsid` refuses a process that already leads one.
    pub fn spawn(command: &mut std::process::Command) -> Result<Self, IdentityError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            use std::os::unix::process::CommandExt;
            // SAFETY: runs in the forked child before exec and calls only setsid, which is
            // async-signal-safe.
            unsafe {
                command.pre_exec(new_session);
            }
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
                group: OwnedProcessGroup::new(identity, Child::Sync(child)),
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

    /// The authority to signal this child's group; clones share the same reap state.
    pub fn group(&self) -> OwnedProcessGroup {
        self.group.clone()
    }

    pub fn id(&self) -> u32 {
        self.group.identity.pid
    }

    pub fn peek_exit(&self) -> io::Result<Option<ExitStatus>> {
        self.group.peek_exit()
    }

    /// Blocks until the child exits, without reaping it.
    pub fn wait_for_exit(&self) -> io::Result<ExitStatus> {
        self.group.wait_for_exit()
    }

    /// Reaps the child if it has exited; afterwards its group can no longer be signalled.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.group.try_reap()
    }

    /// Waits for the child to exit and reaps it.
    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        self.group.reap()
    }

    /// SIGKILL to the child alone.
    pub fn kill(&mut self) -> io::Result<()> {
        self.group.kill_leader()
    }
}

/// [`OwnedChild`] for a Tokio child.
#[derive(Debug)]
pub struct OwnedAsyncChild {
    group: OwnedProcessGroup,
    pub stdin: Option<tokio::process::ChildStdin>,
    pub stdout: Option<tokio::process::ChildStdout>,
    pub stderr: Option<tokio::process::ChildStderr>,
}

impl OwnedAsyncChild {
    /// Tokio pipes with the same socket-owned supervisor as [`OwnedChild::spawn_watched`].
    pub fn spawn_watched(command: &mut tokio::process::Command) -> Result<Self, IdentityError> {
        Self::spawn_watched_with(command, &[], super::HostEnvironment::Inherit)
    }

    pub fn spawn_watched_with(
        command: &mut tokio::process::Command,
        inherited_fds: &[i32],
        environment: super::HostEnvironment,
    ) -> Result<Self, IdentityError> {
        let mut child =
            OwnedChild::spawn_watched_with(command.as_std_mut(), inherited_fds, environment)?;
        Ok(Self {
            group: child.group(),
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

    /// Spawns `command` as the leader of a new session; see [`OwnedChild::spawn`].
    pub fn spawn(command: &mut tokio::process::Command) -> Result<Self, IdentityError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            // SAFETY: as in `OwnedChild::spawn`.
            unsafe {
                command.pre_exec(new_session);
            }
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
                group: OwnedProcessGroup::new(identity, Child::Async(child)),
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

    pub fn group(&self) -> OwnedProcessGroup {
        self.group.clone()
    }

    /// The child's PID until it is reaped, like `tokio::process::Child::id`.
    pub fn id(&self) -> Option<u32> {
        (!self.group.is_reaped()).then_some(self.group.identity.pid)
    }

    /// Waits until the child exits, without reaping it.
    pub async fn wait_for_exit(&self) -> io::Result<ExitStatus> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(notice) = self.group.watched_exit_notice()? {
            let ready = tokio::io::unix::AsyncFd::new(notice.registration_fd()?)?;
            loop {
                if let Some(status) = notice.peek()? {
                    return Ok(status);
                }
                ready.readable().await?.clear_ready();
            }
        }
        loop {
            if let Some(status) = self.group.peek_exit()? {
                return Ok(status);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.group.try_reap()
    }

    /// Waits for the child to exit and reaps it.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.wait_for_exit().await?;
        let group = self.group.clone();
        tokio::task::spawn_blocking(move || group.reap())
            .await
            .map_err(|error| io::Error::other(error.to_string()))?
    }

    /// SIGKILL to the child alone.
    pub fn start_kill(&mut self) -> io::Result<()> {
        self.group.kill_leader()
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn new_session() -> io::Result<()> {
    // SAFETY: setsid takes no arguments and is async-signal-safe.
    if unsafe { libc::setsid() } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
