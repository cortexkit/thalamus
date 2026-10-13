//! The Linux `/proc` identity read, written against a small source trait so tests can present
//! kernel states a live process shows only for an instant, such as a task that is exiting but
//! not yet a zombie, when Linux reports root as the owner of its `/proc/<pid>/*` files.
//!
//! Compiled on Linux, and in tests on every platform: the parsing is plain text handling, so
//! that exiting-task case is checked wherever the tests run.

use super::{IdentityError, ProcessIdentity};
use std::io;

/// The `/proc` reads the Linux identity needs.
pub(super) trait ProcSource {
    fn read(&self, path: &str) -> io::Result<String>;
    /// The owner of a procfs file. Production never trusts this as a task's user: Linux reports
    /// root as the owner of `/proc/<pid>/*` while a task is exiting, before it is a zombie. It
    /// stays on the trait so tests can present that root owner and show it is not used.
    #[cfg_attr(not(test), allow(dead_code))]
    fn file_owner(&self, path: &str) -> io::Result<u32>;
}

/// The real `/proc` of the running kernel.
#[cfg(target_os = "linux")]
pub(super) struct LiveProc;

#[cfg(target_os = "linux")]
impl ProcSource for LiveProc {
    fn read(&self, path: &str) -> io::Result<String> {
        std::fs::read_to_string(path)
    }

    fn file_owner(&self, path: &str) -> io::Result<u32> {
        use std::os::unix::fs::MetadataExt;
        Ok(std::fs::metadata(path)?.uid())
    }
}

/// A process that disappears between listing and reading reports ENOENT or ESRCH; both mean
/// the process is gone, not that the read failed.
fn gone_as_none<T>(read: io::Result<T>) -> Result<Option<T>, IdentityError> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(libc::ESRCH) => {
            Ok(None)
        }
        Err(e) => Err(e.into()),
    }
}

/// The `/proc/<pid>/stat` fields after the command name: index 0 is the state, 1 the parent
/// PID, 2 the process group and 19 the start time in clock ticks since boot.
struct Stat<'a> {
    fields: Vec<&'a str>,
}

impl<'a> Stat<'a> {
    /// `None` for a zombie or dead task, which is already gone as far as signalling goes.
    fn parse(stat: &'a str) -> Result<Option<Self>, IdentityError> {
        // comm is parenthesized and may itself contain spaces or closing parentheses.
        let fields: Vec<_> = stat
            .rsplit_once(") ")
            .ok_or_else(|| IdentityError::InvalidRecord("invalid proc stat".into()))?
            .1
            .split_whitespace()
            .collect();
        if fields.first() == Some(&"Z") || fields.first() == Some(&"X") {
            return Ok(None);
        }
        Ok(Some(Self { fields }))
    }

    fn field(&self, i: usize) -> Result<&'a str, IdentityError> {
        self.fields
            .get(i)
            .copied()
            .ok_or_else(|| IdentityError::InvalidRecord("short proc stat".into()))
    }
}

/// The task's effective user from the `Uid:` line of `/proc/<pid>/status` (real, effective,
/// saved, filesystem). The credentials stay in place until the task is released, so this is
/// right for an exiting task too, unlike the owner of the procfs files.
fn status_uid(pid: u32, source: &impl ProcSource) -> Result<Option<u32>, IdentityError> {
    let Some(status) = gone_as_none(source.read(&format!("/proc/{pid}/status")))? else {
        return Ok(None);
    };
    status
        .lines()
        .find_map(|line| line.strip_prefix("Uid:"))
        .and_then(|ids| ids.split_whitespace().nth(1))
        .and_then(|id| id.parse().ok())
        .map(Some)
        .ok_or_else(|| IdentityError::InvalidRecord("invalid proc uid".into()))
}

/// A process identity together with its current parent PID, or `None` when it is gone.
pub(super) fn read_process(
    pid: u32,
    source: &impl ProcSource,
) -> Result<Option<(ProcessIdentity, u32)>, IdentityError> {
    let path = format!("/proc/{pid}/stat");
    let Some(text) = gone_as_none(source.read(&path))? else {
        return Ok(None);
    };
    let Some(stat) = Stat::parse(&text)? else {
        return Ok(None);
    };
    let parent = stat
        .field(1)?
        .parse()
        .map_err(|_| IdentityError::InvalidRecord("invalid parent process".into()))?;
    let group = stat
        .field(2)?
        .parse()
        .map_err(|_| IdentityError::InvalidRecord("invalid process group".into()))?;
    let boot = source.read("/proc/sys/kernel/random/boot_id")?;
    let Some(uid) = status_uid(pid, source)? else {
        return Ok(None);
    };
    // Re-read the stat file after status. A changed start time or process group means the PID
    // may have been reused between the reads, so this identity is a mismatch rather than
    // trusted. A task that has become a zombie in the meantime is already gone.
    let Some(text_after) = gone_as_none(source.read(&path))? else {
        return Ok(None);
    };
    let Some(after) = Stat::parse(&text_after)? else {
        return Ok(None);
    };
    if after.fields.get(19) != stat.fields.get(19) || after.fields.get(2) != stat.fields.get(2) {
        return Err(IdentityError::Mismatch(pid));
    }
    Ok(Some((
        ProcessIdentity {
            pid,
            start: format!("{}:{}", boot.trim(), stat.field(19)?),
            group,
            uid,
        },
        parent,
    )))
}
