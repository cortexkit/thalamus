use super::HostError;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessIdentity {
    pub pid: u32,
    /// Linux boot UUID plus start ticks, or macOS kernel start seconds and microseconds.
    pub start: String,
    pub group: u32,
    pub uid: u32,
}

pub(super) const TERM: i32 = 15;
pub(super) const KILL: i32 = 9;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) const STOP: i32 = libc::SIGSTOP;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) const STOP: i32 = 17;

pub(super) fn current_uid() -> Result<u32, HostError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        Ok(unsafe { libc::geteuid() })
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        Err(HostError::UnsupportedPlatform)
    }
}

/// Uses kernel data directly: spawning ps here can stall the lifecycle for tens of seconds.
pub(super) fn read_identity(pid: u32) -> Result<Option<ProcessIdentity>, HostError> {
    Ok(read_process(pid)?.map(|(identity, _)| identity))
}

/// A process identity together with its current parent PID.
fn read_process(pid: u32) -> Result<Option<(ProcessIdentity, u32)>, HostError> {
    if pid == 0 || pid > i32::MAX as u32 {
        return Err(HostError::IdentityMismatch(pid));
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        let path = format!("/proc/{pid}/stat");
        let stat = match std::fs::read_to_string(&path) {
            Ok(stat) => stat,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        // comm is parenthesized and may itself contain spaces or closing parentheses.
        let fields: Vec<_> = stat
            .rsplit_once(") ")
            .ok_or_else(|| HostError::InvalidRecord("invalid proc stat".into()))?
            .1
            .split_whitespace()
            .collect();
        if fields.first() == Some(&"Z") || fields.first() == Some(&"X") {
            return Ok(None);
        }
        let field = |i: usize| {
            fields
                .get(i)
                .ok_or_else(|| HostError::InvalidRecord("short proc stat".into()))
        };
        let parent = field(1)?
            .parse()
            .map_err(|_| HostError::InvalidRecord("invalid parent process".into()))?;
        let group = field(2)?
            .parse()
            .map_err(|_| HostError::InvalidRecord("invalid process group".into()))?;
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let uid = match std::fs::metadata(&path) {
            Ok(metadata) => metadata.uid(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(Some((
            ProcessIdentity {
                pid,
                start: format!("{}:{}", boot.trim(), field(19)?),
                group,
                uid,
            },
            parent,
        )))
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
            let error = std::io::Error::last_os_error();
            if matches!(error.raw_os_error(), Some(libc::ESRCH) | Some(libc::ENOENT)) {
                return Ok(None);
            }
            return Err(error.into());
        }
        if read as usize != size || info.pbi_pid != pid {
            return Err(HostError::InvalidRecord(
                "incomplete proc_pidinfo identity".into(),
            ));
        }
        if info.pbi_status == libc::SZOMB as u32 {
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
        let _ = pid;
        Err(HostError::UnsupportedPlatform)
    }
}

/// The group is private to the recorded leader. If that leader disappeared, group ownership
/// is ambiguous, so neither descendants nor a reused group number may be signalled.
pub(super) fn signal_checked(recorded: &ProcessIdentity, signal: i32) -> Result<bool, HostError> {
    let Some(current) = read_identity(recorded.pid)? else {
        return Ok(false);
    };
    if current != *recorded || recorded.group != recorded.pid || recorded.uid != current_uid()? {
        return Err(HostError::IdentityMismatch(recorded.pid));
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        if unsafe { libc::kill(-(recorded.group as i32), signal) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                return Ok(false);
            }
            return Err(error.into());
        }
        Ok(true)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = signal;
        Err(HostError::UnsupportedPlatform)
    }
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

/// The server's direct children that lead their own process group. OpenCode 2 starts each
/// shell tool detached in a new group, so killing the server's group alone leaves those tools
/// running under PID 1. Only children of the identity-checked, still-alive server qualify,
/// started after it and owned by this user; the server group itself is excluded.
pub(super) fn child_group_leaders(
    parent: &ProcessIdentity,
) -> Result<Vec<ProcessIdentity>, HostError> {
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
fn candidate_children(parent: u32) -> Result<Vec<u32>, HostError> {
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
            return Err(std::io::Error::last_os_error().into());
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
        Err(HostError::UnsupportedPlatform)
    }
}
