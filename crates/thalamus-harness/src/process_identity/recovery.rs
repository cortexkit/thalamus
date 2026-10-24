//! What a starting module found of hosts launched by an earlier instance.
//!
//! A host's inventory record outlives the module that launched it, but the record is only
//! evidence. Group-signal authority exists only while the launching module still holds the
//! unreaped child (see [`super::OwnedProcessGroup`]); after a restart there is no child, only an
//! identity read back from a file, and a PID or group number read from a file may already belong
//! to someone else. So recovery never signals. It reports each recorded host, whether a process
//! with the recorded kernel start time and user is still running at that PID, and how old the
//! record is, and it keeps the record so a person can stop that host by hand.

use super::{read_identity, IdentityError, ProcessIdentity};
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};

/// One retained host inventory record and what the kernel says about it now.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RecoveryReport {
    /// The adapter whose inventory holds the record, such as `opencode`.
    pub host: String,
    pub inventory: PathBuf,
    pub recorded: ProcessIdentity,
    /// The process now at the recorded PID, if any.
    pub current: Option<ProcessIdentity>,
    /// A process is running at the recorded PID with the recorded start time, group and user:
    /// the host from the earlier instance is still alive.
    pub alive: bool,
    /// Why the current process could not be read, when it could not.
    pub inspection_error: Option<String>,
    /// Seconds since the record was last written, which happens right after launch.
    pub age_seconds: Option<u64>,
}

fn reports() -> &'static Mutex<BTreeMap<PathBuf, RecoveryReport>> {
    static REPORTS: OnceLock<Mutex<BTreeMap<PathBuf, RecoveryReport>>> = OnceLock::new();
    REPORTS.get_or_init(Default::default)
}

/// Every orphaned host reported since this process started, for the module's status.
pub fn recovery_snapshot() -> Vec<RecoveryReport> {
    reports()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .values()
        .cloned()
        .collect()
}

/// Reports a host recorded by an earlier module instance. Reads only; never signals. The first
/// report of each record in this process is also logged.
pub fn report_recovery(host: &str, path: &Path, recorded: &ProcessIdentity) -> RecoveryReport {
    let report = observe(host, path, recorded, read_identity);
    let mut reports = reports().lock().unwrap_or_else(PoisonError::into_inner);
    if !reports.contains_key(path) {
        eprintln!(
            "{host} host from an earlier module instance left running and not signalled \
             (stop it by hand if it is still alive): {report:?}"
        );
    }
    reports.insert(path.to_owned(), report.clone());
    report
}

pub(super) fn observe(
    host: &str,
    path: &Path,
    recorded: &ProcessIdentity,
    read: impl FnOnce(u32) -> Result<Option<ProcessIdentity>, IdentityError>,
) -> RecoveryReport {
    let (current, inspection_error) = match read(recorded.pid) {
        Ok(current) => (current, None),
        Err(error) => (None, Some(error.to_string())),
    };
    RecoveryReport {
        host: host.to_owned(),
        inventory: path.to_owned(),
        recorded: recorded.clone(),
        alive: current.as_ref() == Some(recorded),
        current,
        inspection_error,
        age_seconds: std::fs::metadata(path)
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|written| written.elapsed().ok())
            .map(|age| age.as_secs()),
    }
}
