//! Kernel process identity and identity-checked signalling, shared by every host adapter.
//!
//! On Unix, signal only what you can prove you created, and only that one
//! process, never a process group. A host signals its own child only through [`OwnedProcess`],
//! which only a launch creates and which stops granting anything once the child is reaped.
//! Launched children stay in the module's process group and session, the containment the daemon
//! keeps and ends, so a group signal would reach the module itself. A test that recorded a
//! process's identity (PID, kernel start stamp, process group and owning user) when it created
//! that process may signal that one process through [`signal_process`], which re-reads the
//! identity immediately before the signal, so a PID the kernel has handed to a different process
//! never inherits authority from a stale record. A process that no caller holds unreaped is
//! signalled on Linux only through a `PinnedProcess`, a pidfd opened while it still was and
//! checked against its record. Records read back after a restart are reported,
//! never signalled (see `recovery`). Every signal sent by pid passes one sink that accepts only a single
//! process above init: 0, 1 and every negative target (a group, or at -1 every process this user
//! may signal) are refused.
//!
//! On Windows, [`WindowsOwnedChild`] keeps the job handle from launch, so teardown can end
//! the host and its descendants without looking for them by PID.
//!
//! On Linux the owner is the task's effective uid from `/proc/<pid>/status`, never the owner of
//! the `/proc/<pid>/stat` file, because Linux reports root as that file's owner while a task is
//! exiting (see `procfs`).
//!
//! The OpenCode, Pi and Claude Code hosts each used to carry their own copy of this code, in a
//! `src/host/identity.rs` file that was removed when this shared module replaced them. Where
//! each part came from:
//! - the record type, `current_uid`, the macOS `proc_pidinfo` read and the detached tool-group
//!   scan (`child_group_leaders`, `started_after`, `candidate_children`) are the OpenCode
//!   host's;
//! - the Linux `/proc` read is the Claude Code host's: it takes the owner from
//!   `/proc/<pid>/status`, treats ESRCH as "gone", and re-reads the stat file after the owner.
//!   The OpenCode and Pi copies took the owner of the `/proc/<pid>/stat` file instead, and so
//!   misjudged an exiting process as owned by root;
//! - the Pi copy was OpenCode's without the parent PID, so nothing of it is kept separately.
//!
//! The macOS zombie check compares `pbi_status` with `libc::SZOMB` without a cast: both are
//! already `u32`, and Clippy rejects the cast (`unnecessary_cast`), on macOS only.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::io;

#[cfg(any(target_os = "linux", all(test, not(windows))))]
mod procfs;
#[cfg(windows)]
pub(crate) mod windows;

/// A process's identity. Records that other builds read embed it (a holder's record, an
/// inventory record), so it ignores fields it doesn't know: a later build may add one, a
/// boot id say, and an earlier build rolled back to must still read what the later wrote.
/// Nothing an unknown field says can grant authority; every check compares the four fields
/// below.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub pid: u32,
    /// Linux boot UUID plus start ticks, macOS kernel start seconds and microseconds, or
    /// Windows creation time (100 ns ticks since 1601, in decimal).
    pub start: String,
    /// Unix process group; zero on Windows, where a group is known only to the launcher.
    pub group: u32,
    pub uid: ProcessOwner,
}

impl ProcessIdentity {
    /// The kernel's creation time in Unix milliseconds. Linux identities from a previous
    /// boot cannot be placed on the current boot's clock.
    pub fn started_at_ms(&self) -> Option<u64> {
        started_at_ms(&self.start)
    }
}

#[cfg(target_os = "linux")]
fn started_at_ms(start: &str) -> Option<u64> {
    let (boot, ticks) = start.rsplit_once(':')?;
    if std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .ok()?
        .trim()
        != boot
    {
        return None;
    }
    let ticks: u64 = ticks.parse().ok()?;
    let rate = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok()?;
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let boot: u64 = stat
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .parse()
        .ok()?;
    boot.checked_mul(1000)?
        .checked_add(ticks.checked_mul(1000)?.checked_div(rate)?)
}

#[cfg(target_os = "macos")]
fn started_at_ms(start: &str) -> Option<u64> {
    let (seconds, micros) = start.split_once(':')?;
    seconds
        .parse::<u64>()
        .ok()?
        .checked_mul(1000)?
        .checked_add(micros.parse::<u64>().ok()? / 1000)
}

#[cfg(windows)]
fn started_at_ms(start: &str) -> Option<u64> {
    let ticks: u64 = start.parse().ok()?;
    (ticks / 10_000).checked_sub(11_644_473_600_000)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn started_at_ms(_: &str) -> Option<u64> {
    None
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
#[test]
fn process_birth_time_places_a_new_child_on_the_wall_clock() {
    use std::process::{Command, Stdio};
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = || {
        u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    let before = now();
    let mut child = OwnedChild::spawn(
        Command::new("sh")
            .args(["-c", "read line"])
            .stdin(Stdio::piped()),
    )
    .unwrap();
    let identity = read_identity(child.id()).unwrap().unwrap();
    let born = identity.started_at_ms().unwrap();
    let after = now();
    child.kill().unwrap();
    child.wait().unwrap();
    // Linux's boot time is rounded to seconds in /proc/stat.
    assert!(
        (before.saturating_sub(1_000)..=after + 1_000).contains(&born),
        "{identity:?}: {born} not near {before}–{after}"
    );
}

#[cfg(all(test, windows))]
#[test]
fn process_birth_time_converts_windows_filetime_to_unix_milliseconds() {
    assert_eq!(started_at_ms("116444736123456789"), Some(12_345));
    assert_eq!(started_at_ms("116444735999999999"), None);
}

/// Unix effective UID or Windows token user SID in string form.
#[cfg(windows)]
pub type ProcessOwner = String;
#[cfg(not(windows))]
pub type ProcessOwner = u32;

mod owned;
#[cfg(windows)]
mod owned_windows;
#[cfg(target_os = "linux")]
mod pinned;
mod recovery;
pub use owned::{OwnedAsyncChild, OwnedChild, OwnedProcess, ProcessEvent};
#[cfg(windows)]
pub use owned_windows::{
    windows_forward_pipe, windows_inheritable, windows_launch_environment, WindowsHelperChild,
    WindowsLaunch, WindowsOwnedChild, WindowsStdio, WindowsStopStep,
};
#[cfg(target_os = "linux")]
pub use pinned::{PinError, PinnedProcess};
pub use recovery::{recovery_snapshot, report_recovery, RecoveryReport};
pub use thalamus_host_supervisor::Environment as HostEnvironment;
pub use thalamus_host_supervisor::{WatchOptions, KEEPER_GRACE, REAP_MARGIN};
#[cfg(windows)]
pub use windows::{
    processes_of_current_user, store_owned_by_current_user, unlink_beneath, UserProcess,
};

/// Why an identity could not be read or does not grant signalling authority. Each host maps
/// these onto its own error type's variants of the same names.
#[derive(Debug)]
pub enum IdentityError {
    Io(io::Error),
    /// The kernel returned data this module cannot parse.
    InvalidRecord(String),
    /// The PID is out of range, or the live process is not the recorded one.
    Mismatch(u32),
    UnsupportedPlatform,
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "process identity I/O: {e}"),
            Self::InvalidRecord(e) => write!(f, "invalid process identity: {e}"),
            Self::Mismatch(pid) => write!(f, "process {pid} is not the recorded process"),
            Self::UnsupportedPlatform => write!(f, "process identity is unsupported here"),
        }
    }
}

impl std::error::Error for IdentityError {}

impl From<io::Error> for IdentityError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

pub const TERM: i32 = 15;
pub const KILL: i32 = 9;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub const STOP: i32 = libc::SIGSTOP;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub const STOP: i32 = 17;

pub fn current_uid() -> Result<ProcessOwner, IdentityError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        Ok(unsafe { libc::geteuid() })
    }
    #[cfg(windows)]
    {
        Ok(windows::current_sid()?)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        Err(IdentityError::UnsupportedPlatform)
    }
}

/// Uses kernel data directly: spawning ps here can stall the lifecycle for tens of seconds.
/// `None` means the process is gone, including a Unix zombie or a Windows PID that
/// `OpenProcess` could not open.
pub fn read_identity(pid: u32) -> Result<Option<ProcessIdentity>, IdentityError> {
    #[cfg(not(windows))]
    {
        Ok(read_process(pid)?.map(|(identity, _)| identity))
    }
    #[cfg(windows)]
    {
        windows::read_identity(pid)
    }
}

/// A process identity together with its current parent PID.
#[cfg(not(windows))]
fn read_process(pid: u32) -> Result<Option<(ProcessIdentity, u32)>, IdentityError> {
    if pid <= 1 || pid > i32::MAX as u32 {
        return Err(IdentityError::Mismatch(pid));
    }
    #[cfg(target_os = "linux")]
    {
        procfs::read_process(pid, &procfs::LiveProc)
    }
    #[cfg(target_os = "macos")]
    {
        let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let size = std::mem::size_of::<libc::proc_bsdinfo>();
        let read = unsafe {
            libc::proc_pidinfo(
                pid as i32,
                libc::PROC_PIDTBSDINFO,
                0,
                (&mut info as *mut libc::proc_bsdinfo).cast(),
                size as i32,
            )
        };
        if read == 0 {
            let error = io::Error::last_os_error();
            if matches!(error.raw_os_error(), Some(libc::ESRCH) | Some(libc::ENOENT)) {
                return Ok(None);
            }
            return Err(error.into());
        }
        if read as usize != size || info.pbi_pid != pid {
            return Err(IdentityError::InvalidRecord(
                "incomplete proc_pidinfo identity".into(),
            ));
        }
        if info.pbi_status == libc::SZOMB {
            return Ok(None);
        }
        Ok(Some((
            ProcessIdentity {
                pid,
                start: format!("{}:{}", info.pbi_start_tvsec, info.pbi_start_tvusec),
                group: info.pbi_pgid,
                uid: info.pbi_uid,
            },
            info.pbi_ppid,
        )))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        Err(IdentityError::UnsupportedPlatform)
    }
}

/// Signals the one process `process` names, through the launch-only capability. `Ok(false)`
/// means nothing was left to signal: the process was already reaped, or it has exited and only
/// its zombie remains.
pub fn signal_owned_process(process: &OwnedProcess, signal: i32) -> Result<bool, IdentityError> {
    process.signal(signal)
}

/// Signals one process, never its group, and only while the process at the recorded PID still
/// has the recorded start time, group and user. `Ok(false)` means no signal was delivered:
/// the process is gone (or, on macOS, refused it as a zombie would).
///
/// This is for a test or fixture that recorded the identity when it created the process. An
/// identity found by looking at the process table, or read back by a later module instance,
/// is not proof of creation and must not be passed here.
pub fn signal_process(recorded: &ProcessIdentity, signal: i32) -> Result<bool, IdentityError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        signal_process_with(recorded, signal, current_uid()?, read_identity, dispatch)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (recorded, signal);
        Err(IdentityError::UnsupportedPlatform)
    }
}

/// The single-process decision of [`signal_process`] and [`OwnedProcess::signal`], with the
/// identity read and the kernel call passed in so tests can drive it with recording fakes.
#[cfg(not(windows))]
fn signal_process_with(
    recorded: &ProcessIdentity,
    signal: i32,
    uid: u32,
    read: impl FnOnce(u32) -> Result<Option<ProcessIdentity>, IdentityError>,
    send: impl FnOnce(i32, i32) -> io::Result<bool>,
) -> Result<bool, IdentityError> {
    let target = positive_target(recorded.pid)?;
    let Some(current) = read(recorded.pid)? else {
        return Ok(false);
    };
    verify_recorded(recorded, &current, uid)?;
    Ok(send(target, signal)?)
}

/// A PID as a positive `kill` target: 0 means the caller's own process group, 1 is init, and
/// a value past `i32::MAX` wraps to a negative number, which names a group or, at -1, every
/// process the caller may signal.
#[cfg(not(windows))]
fn positive_target(pid: u32) -> Result<i32, IdentityError> {
    match i32::try_from(pid) {
        Ok(target) if target > 1 => Ok(target),
        _ => Err(IdentityError::Mismatch(pid)),
    }
}

/// Signals a test's own child, never its group, and nothing once it has been reaped.
pub fn signal_child(child: &mut std::process::Child, signal: i32) -> Result<bool, IdentityError> {
    if child.try_wait()?.is_some() {
        return Ok(false);
    }
    // The child is unreaped, so the identity read here is the child's own.
    let Some(recorded) = read_identity(child.id())? else {
        return Ok(false);
    };
    signal_process(&recorded, signal)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn dispatch(target: i32, signal: i32) -> io::Result<bool> {
    // SAFETY: kill takes plain integers; `dispatch_with` has refused the special targets.
    dispatch_with(target, signal, |target, signal| unsafe {
        libc::kill(target, signal)
    })
}

/// The one place a signal reaches the kernel. It accepts only a single process above init and
/// refuses 0 (the caller's own group), 1 (init) and every negative target: a negative number
/// names a whole process group, which for a launched child is the module's own, and -1 names
/// every process the caller may signal.
///
/// Besides ESRCH (no such process), macOS can answer EPERM for a process that has exited and
/// not yet been reaped. Callers have just proven the target is a process of this user, which
/// can't otherwise refuse us, so on macOS EPERM also means nothing is left to signal.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn dispatch_with(target: i32, signal: i32, send: impl FnOnce(i32, i32) -> i32) -> io::Result<bool> {
    if target <= 1 {
        return Err(io::Error::other(format!("refused signal target {target}")));
    }
    if send(target, signal) == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ESRCH) => Ok(false),
        #[cfg(target_os = "macos")]
        Some(libc::EPERM) => Ok(false),
        _ => Err(error),
    }
}

/// The compare every signal must pass: the live identity must equal the record in every field
/// (a different start stamp at the same PID is a reused PID, and a different group means the
/// process is no longer where it was launched), the record must name a PID above init that fits
/// a signed PID, and the process must belong to the user doing the signalling. It does not ask
/// the process to lead a group: launched children share the module's.
#[cfg(not(windows))]
fn verify_recorded(
    recorded: &ProcessIdentity,
    current: &ProcessIdentity,
    uid: u32,
) -> Result<(), IdentityError> {
    positive_target(recorded.pid)?;
    if *current != *recorded || recorded.uid != uid {
        return Err(IdentityError::Mismatch(recorded.pid));
    }
    Ok(())
}

/// Orders two start stamps from the same machine and boot: both platforms record two integers
/// (macOS seconds and microseconds; Linux boot id and start ticks, where only equal boot ids
/// compare). Anything unparsable is "not after", which excludes the process.
#[cfg(not(windows))]
fn started_after(child: &str, parent: &str) -> bool {
    let split = |stamp: &str| -> Option<(String, u64)> {
        let (head, tail) = stamp.rsplit_once(':')?;
        Some((head.to_owned(), tail.parse().ok()?))
    };
    let (Some((child_head, child_tail)), Some((parent_head, parent_tail))) =
        (split(child), split(parent))
    else {
        return false;
    };
    if cfg!(target_os = "macos") {
        match (child_head.parse::<u64>(), parent_head.parse::<u64>()) {
            (Ok(c), Ok(p)) => (c, child_tail) >= (p, parent_tail),
            _ => false,
        }
    } else {
        child_head == parent_head && child_tail >= parent_tail
    }
}

/// Whether the process `recorded` names is proven gone: an identity read succeeded and found
/// no process at its PID (a zombie reads as gone), or one whose start time differs, which is
/// another process that reused the PID. On macOS a process of another user at the PID is one,
/// too ([`belongs_to_another_user`]). Any other failed read is never proof, and neither is a live
/// process with the same PID and start time whose other fields differ. On Windows an
/// `OpenProcess` failure counts as absence; failing to inspect an opened handle does not.
/// A reused PID grants no authority to stop a process.
pub fn proven_gone(recorded: &ProcessIdentity) -> bool {
    #[cfg(not(windows))]
    {
        proven_gone_with(recorded, read_identity)
    }
    #[cfg(windows)]
    {
        // Reading the token SID is unnecessary here and could fail while creation time is readable.
        matches!(windows::open_recorded(recorded), Ok(None))
    }
}

/// [`proven_gone`] with the identity read passed in, so tests can make it fail.
pub fn proven_gone_with(
    recorded: &ProcessIdentity,
    read: impl FnOnce(u32) -> Result<Option<ProcessIdentity>, IdentityError>,
) -> bool {
    match read(recorded.pid) {
        Ok(None) => true,
        Ok(Some(current)) => current.start != recorded.start,
        #[cfg(target_os = "macos")]
        Err(IdentityError::Io(error)) => belongs_to_another_user(recorded, &error),
        Err(_) => false,
    }
}

/// Whether `error`, from reading the identity at `recorded`'s PID, says that a process of
/// another user has the PID now. macOS hides such a process's start time, but `recorded` was
/// this user's, so it is another process. After a person logs out and in again, the system's
/// own processes easily take the PIDs of hosts that ended with the logout.
#[cfg(target_os = "macos")]
fn belongs_to_another_user(recorded: &ProcessIdentity, error: &io::Error) -> bool {
    let Ok(target) = positive_target(recorded.pid) else {
        return false;
    };
    let denied = |error: &io::Error| error.raw_os_error() == Some(libc::EPERM);
    // Signal 0 only asks. A process of this user never answers it with EPERM while it runs.
    denied(error)
        && current_uid().is_ok_and(|uid| uid == recorded.uid)
        && unsafe { libc::kill(target, 0) } == -1
        && denied(&io::Error::last_os_error())
}

/// The parent's live direct children that started after it and belong to this user, each
/// with its identity (`group == pid` when it leads a group of its own). A stop that signals
/// the parent's PID alone leaves them running; they were found by scanning the process
/// table, not created by us, so they are only ever reported, never signalled.
#[cfg(not(windows))]
pub fn direct_children(parent: &ProcessIdentity) -> Result<Vec<ProcessIdentity>, IdentityError> {
    let uid = current_uid()?;
    let mut children = Vec::new();
    for pid in candidate_children(parent.pid)? {
        let Ok(Some((child, parent_pid))) = read_process(pid) else {
            continue;
        };
        if parent_pid == parent.pid
            && child.uid == uid
            && started_after(&child.start, &parent.start)
        {
            children.push(child);
        }
    }
    children.sort_by_key(|child| child.pid);
    Ok(children)
}

/// The parent's direct children that lead their own process group. A host whose tools run
/// detached in new groups (OpenCode 2 starts each shell tool that way) leaves those tools
/// running when the host itself is stopped. They were found by scanning the process table, not
/// created by us, so they are only ever reported, never signalled. A candidate qualifies when
/// its parent PID is the parent's, it started after the parent, it belongs to this user and it
/// leads a group other than the parent's; the parent's own live identity is not re-read here.
#[cfg(not(windows))]
pub fn child_group_leaders(
    parent: &ProcessIdentity,
) -> Result<Vec<ProcessIdentity>, IdentityError> {
    let uid = current_uid()?;
    let mut leaders = Vec::new();
    for pid in candidate_children(parent.pid)? {
        // A candidate that exits or cannot be read mid-scan is not provably ours: skip it.
        let Ok(Some((child, parent_pid))) = read_process(pid) else {
            continue;
        };
        if parent_pid == parent.pid
            && child.uid == uid
            && child.group == child.pid
            && child.group != parent.group
            && started_after(&child.start, &parent.start)
        {
            leaders.push(child);
        }
    }
    Ok(leaders)
}

#[cfg(windows)]
pub fn direct_children(_: &ProcessIdentity) -> Result<Vec<ProcessIdentity>, IdentityError> {
    Err(IdentityError::UnsupportedPlatform)
}

#[cfg(windows)]
pub fn child_group_leaders(_: &ProcessIdentity) -> Result<Vec<ProcessIdentity>, IdentityError> {
    Err(IdentityError::UnsupportedPlatform)
}

/// PIDs that may be children of `parent`; each is re-read and its parent PID re-checked.
#[cfg(not(windows))]
fn candidate_children(parent: u32) -> Result<Vec<u32>, IdentityError> {
    #[cfg(target_os = "linux")]
    {
        let _ = parent;
        let mut pids = Vec::new();
        for entry in std::fs::read_dir("/proc")? {
            if let Some(pid) = entry?
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
            {
                pids.push(pid);
            }
        }
        Ok(pids)
    }
    #[cfg(target_os = "macos")]
    {
        // Leave headroom so children forked between the size query and the read still fit; the
        // caller re-reads every candidate, so an overlong or zero-padded buffer is harmless.
        let mut buffer = vec![0i32; 4096];
        let bytes = (buffer.len() * std::mem::size_of::<i32>()) as i32;
        let read =
            unsafe { libc::proc_listchildpids(parent as i32, buffer.as_mut_ptr().cast(), bytes) };
        if read < 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(buffer
            .into_iter()
            .filter(|pid| *pid > 0)
            .map(|pid| pid as u32)
            .collect())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = parent;
        Err(IdentityError::UnsupportedPlatform)
    }
}

#[cfg(test)]
mod record_tests;
#[cfg(all(test, not(windows)))]
mod tests;
