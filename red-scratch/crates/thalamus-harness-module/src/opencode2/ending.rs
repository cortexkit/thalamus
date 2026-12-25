//! The record that an ended OpenCode 2 server's runs are still to end.
//!
//! When the shared server ends, the runs on it end only once the next server is reached
//! (`Opencode2Host::client_for`): a prompt the ended server was handed may still wait in
//! the session's inbox, which outlives it in its data folder, and only a running server can
//! say whether it stored that prompt and withdraw it. Its end evidence, though, is its
//! holder's record, which the next server's holder replaces at the same path. So that
//! evidence is first copied here, beside the holder records: the ended holder's identity
//! and the reason its runs end with. Every reach that finds this file ends those runs,
//! through the server it has, before it hands that server out, and the file goes only
//! once they have ended. A module that dies in between leaves it for the next instance,
//! which does the same with the server it adopts.
//!
//! It is not a holder record: its name doesn't end in `.json`, which every reader of the
//! holders folder takes for one. It lives outside the store and changes nothing in it, so
//! an older build a store is rolled back to opens that store unchanged.

use std::{io, path::Path, path::PathBuf};

use serde::{Deserialize, Serialize};
use thalamus_harness::process_identity::ProcessIdentity;

/// The runs of the server `holder` kept are still to end, with `reason`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Ending {
    pub(crate) holder: ProcessIdentity,
    pub(crate) reason: String,
}

/// Where the record of `host_id`'s ending lives in the holders folder `dir`.
pub(crate) fn path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.ending"))
}

/// The ending recorded at `path`; `None` when there is none. A record that can't be read
/// is an error, never taken for none: the runs it names may still be open.
pub(crate) fn read(path: &Path) -> io::Result<Option<Ending>> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Record `ending` at `path`, unless an ending is recorded there already: the runs of an
/// earlier server that never ended are the ones still open, and keep their own reason.
pub(crate) fn record(path: &Path, ending: &Ending) -> io::Result<()> {
    if read(path)?.is_some() {
        return Ok(());
    }
    if let Some(dir) = path.parent() {
        thalamus_holder::record::private_dir(dir)?;
    }
    let mut bytes = serde_json::to_vec_pretty(ending)?;
    bytes.push(b'\n');
    thalamus_holder::record::write_private_atomically(path, &bytes)
}

/// Remove the ending recorded at `path` once the runs of `holder` have ended. An ending
/// recorded there for another holder stays.
pub(crate) fn clear(path: &Path, holder: &ProcessIdentity) -> io::Result<()> {
    if read(path)?.is_some_and(|ending| ending.holder == *holder) {
        std::fs::remove_file(path)?;
        if let Some(dir) = path.parent() {
            thalamus_harness::files::sync_dir(dir)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(pid: u32) -> ProcessIdentity {
        thalamus_harness::process_identity::read_identity(std::process::id())
            .unwrap()
            .map(|mut identity| {
                identity.pid = pid;
                identity
            })
            .unwrap()
    }

    /// The first ending recorded stays until its own holder's runs end, readable by this
    /// user alone; another holder's ending neither replaces nor clears it.
    #[test]
    fn the_first_ending_stays_until_its_own_runs_end() {
        let dir = tempfile::tempdir().unwrap();
        let path = path(dir.path(), "opencode2");
        assert_eq!(read(&path).unwrap(), None);
        let first = Ending {
            holder: identity(11),
            reason: "host_exited".into(),
        };
        let second = Ending {
            holder: identity(12),
            reason: "holder_lost".into(),
        };
        record(&path, &first).unwrap();
        record(&path, &second).unwrap();
        assert_eq!(read(&path).unwrap(), Some(first.clone()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        clear(&path, &second.holder).unwrap();
        assert_eq!(read(&path).unwrap(), Some(first.clone()));
        clear(&path, &first.holder).unwrap();
        assert_eq!(read(&path).unwrap(), None);
        assert!(
            !path.to_string_lossy().ends_with(".json"),
            "readers of the holders folder take every .json file for a holder record"
        );
    }
}
