//! Kernel process identity and identity-checked signalling, shared by every host adapter.
//!
//! A host records the identity of each process it launches (PID, kernel start stamp, process
//! group and owning user) and re-reads that identity immediately before every signal. A PID the
//! kernel has handed to a different process therefore never inherits signalling authority from
//! a stale record.
//!
//! On Linux the owner is the task's effective uid from `/proc/<pid>/status`, never the owner of
//! the `/proc/<pid>/stat` file, because Linux reports root as that file's owner while a task is
//! exiting (see `procfs`).
//!
//! The OpenCode, Pi and Claude Code hosts each used to carry their own copy of this code, in a
//! `src/host/identity.rs` file that was removed when this shared module replaced them. Where
//! each part came from:
//! - the record type, `current_uid`, the macOS `proc_pidinfo` read, `signal_checked` and the
//!   detached tool-group scan (`child_group_leaders`, `started_after`, `candidate_children`)
//!   are the OpenCode host's;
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

#[cfg(any(target_os = "linux", test))]
mod procfs;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessIdentity {
    pub pid: u32,
    /// Linux boot UUID plus start ticks, or macOS kernel start seconds and microseconds.
    pub start: String,
    pub group: u32,
    pub uid: u32,
}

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

pub fn current_uid() -> Result<u32, IdentityError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        Ok(unsafe { libc::geteuid() })
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        Err(IdentityError::UnsupportedPlatform)
    }
}

/// Uses kernel data directly: spawning ps here can stall the lifecycle for tens of seconds.
/// `None` means the process is gone, including a zombie waiting to be reaped.
pub fn read_identity(pid: u32) -> Result<Option<ProcessIdentity>, IdentityError> {
    Ok(read_process(pid)?.map(|(identity, _)| identity))
}

/// A process identity together with its current parent PID.
fn read_process(pid: u32) -> Result<Option<(ProcessIdentity, u32)>, IdentityError> {
    if pid == 0 || pid > i32::MAX as u32 {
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

/// Signals the recorded process group only while the live process at the recorded PID is still
/// the recorded one. Returns `false` when the process is already gone.
///
/// The group is private to the recorded leader. If that leader disappeared, group ownership
/// is ambiguous, so neither descendants nor a reused group number may be signalled.
pub fn signal_checked(recorded: &ProcessIdentity, signal: i32) -> Result<bool, IdentityError> {
    let Some(current) = read_identity(recorded.pid)? else {
        return Ok(false);
    };
    verify_recorded(recorded, &current, current_uid()?)?;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        Ok(signal_owned_group(recorded.group, signal)?)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = signal;
        Err(IdentityError::UnsupportedPlatform)
    }
}

/// Signals a process group that this user's own child leads. `Ok(false)` means no member was
/// left to signal.
///
/// Besides ESRCH (the group no longer exists), macOS answers EPERM when every member of the
/// group has exited but the leader is not yet reaped, which is exactly the state an owner
/// keeps on purpose so the PID and group number can't be reused. A group of our own processes
/// can't otherwise refuse us, so on macOS EPERM also means nothing is left. Linux signals a
/// zombie-only group successfully, so it never takes that branch.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn signal_owned_group(group: u32, signal: i32) -> io::Result<bool> {
    if group == 0 || group > i32::MAX as u32 {
        return Err(io::Error::other("invalid process group"));
    }
    if unsafe { libc::kill(-(group as i32), signal) } == 0 {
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

/// The compare that grants signalling authority: the live identity must equal the record in
/// every field (a different start stamp at the same PID is a reused PID), the record must name
/// a group leader, and the process must belong to the user doing the signalling.
fn verify_recorded(
    recorded: &ProcessIdentity,
    current: &ProcessIdentity,
    uid: u32,
) -> Result<(), IdentityError> {
    if *current != *recorded || recorded.group != recorded.pid || recorded.uid != uid {
        return Err(IdentityError::Mismatch(recorded.pid));
    }
    Ok(())
}

/// Orders two start stamps from the same machine and boot: both platforms record two integers
/// (macOS seconds and microseconds; Linux boot id and start ticks, where only equal boot ids
/// compare). Anything unparsable is "not after", which excludes the process.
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

/// The parent's direct children that lead their own process group. A host whose tools run
/// detached in new groups (OpenCode 2 starts each shell tool that way) needs these, because
/// killing the parent's group alone leaves those tools running under PID 1. Only children of
/// the identity-checked, still-alive parent qualify, started after it and owned by this user;
/// the parent's group itself is excluded.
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

/// PIDs that may be children of `parent`; each is re-read and its parent PID re-checked.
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
mod tests;
