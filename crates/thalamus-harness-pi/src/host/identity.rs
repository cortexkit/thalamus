//! Kernel process identity and identity-checked signalling.
//!
//! Copied from the OpenCode host (`thalamus-harness-opencode/src/host/identity.rs`) so the
//! two adapters can be built independently; both copies are meant to move into the shared
//! `thalamus-harness` crate together. Keep the logic identical to the original until then.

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
        let group = field(2)?
            .parse()
            .map_err(|_| HostError::InvalidRecord("invalid process group".into()))?;
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let uid = match std::fs::metadata(&path) {
            Ok(metadata) => metadata.uid(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(Some(ProcessIdentity {
            pid,
            start: format!("{}:{}", boot.trim(), field(19)?),
            group,
            uid,
        }))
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
        Ok(Some(ProcessIdentity {
            pid,
            start: format!("{}:{}", info.pbi_start_tvsec, info.pbi_start_tvusec),
            group: info.pbi_pgid,
            uid: info.pbi_uid,
        }))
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
