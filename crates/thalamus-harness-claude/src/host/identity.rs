// Copied from thalamus-harness-opencode/src/host/identity.rs. Kernel start stamps prevent
// a stale process ledger from signalling a different process that reused the same PID.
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

fn read_process(pid: u32) -> Result<Option<(ProcessIdentity, u32)>, HostError> {
    if pid == 0 || pid > i32::MAX as u32 {
        return Err(HostError::IdentityMismatch(pid));
    }
    #[cfg(target_os = "linux")]
    {
        let path = format!("/proc/{pid}/stat");
        let stat = match std::fs::read_to_string(&path) {
            Ok(stat) => stat,
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    || e.raw_os_error() == Some(libc::ESRCH) =>
            {
                return Ok(None)
            }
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
        // procfs file ownership becomes root while a task is exiting, even before its
        // state is Z. Read the task's effective UID instead of that transient file owner.
        let status = match std::fs::read_to_string(format!("/proc/{pid}/status")) {
            Ok(status) => status,
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    || e.raw_os_error() == Some(libc::ESRCH) =>
            {
                return Ok(None)
            }
            Err(e) => return Err(e.into()),
        };
        let uid = status
            .lines()
            .find_map(|line| line.strip_prefix("Uid:"))
            .and_then(|ids| ids.split_whitespace().nth(1))
            .and_then(|id| id.parse().ok())
            .ok_or_else(|| HostError::InvalidRecord("invalid proc uid".into()))?;
        // Re-read the start stamp after status so PID reuse between the two reads refuses
        // signalling authority; a task that has become a zombie is already gone.
        let after = match std::fs::read_to_string(&path) {
            Ok(stat) => stat,
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    || e.raw_os_error() == Some(libc::ESRCH) =>
            {
                return Ok(None)
            }
            Err(e) => return Err(e.into()),
        };
        let after_fields: Vec<_> = after
            .rsplit_once(") ")
            .ok_or_else(|| HostError::InvalidRecord("invalid proc stat".into()))?
            .1
            .split_whitespace()
            .collect();
        if after_fields.first() == Some(&"Z") || after_fields.first() == Some(&"X") {
            return Ok(None);
        }
        if after_fields.get(19) != fields.get(19) || after_fields.get(2) != fields.get(2) {
            return Err(HostError::IdentityMismatch(pid));
        }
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
