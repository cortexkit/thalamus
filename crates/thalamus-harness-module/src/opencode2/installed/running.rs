//! The installed versions that running servers were started from. A server outlives the
//! module instance that started it, so a file beside its holder's record names its version,
//! and the next instance keeps that version from being deleted too.

use crate::{
    harness_install::{InstallStore, VersionDirectoryId, VersionPin},
    opencode2::held::{HOST_ID, WORKERS_HOST_ID},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};
use thalamus_holder::record::{self, Absence};

/// Not `.json`: every such file in the folder is read as a holder record.
const EXTENSION: &str = "installed-version";

#[derive(Serialize, Deserialize)]
struct Note {
    version: String,
    directory: VersionDirectoryId,
}

fn path(root: &Path, holder: &str) -> PathBuf {
    thalamus_holder::holders_dir(root).join(format!("{holder}.{EXTENSION}"))
}

/// By holder id, what keeps its server's version.
#[derive(Default)]
pub(crate) struct Running(Mutex<BTreeMap<String, Arc<VersionPin>>>);

impl Running {
    fn held(&self) -> MutexGuard<'_, BTreeMap<String, Arc<VersionPin>>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Keep `pin` for the server `holder` is about to start. Refused while an earlier one may
    /// still run: the file names one version.
    ///
    /// The file is written first. An instance that starts later without it could delete the
    /// version under the running server.
    pub(in crate::opencode2) fn hold(
        &self,
        root: &Path,
        holder: &str,
        pin: Arc<VersionPin>,
    ) -> io::Result<()> {
        if !gone(root, holder) {
            return Err(io::Error::other("an earlier server isn't proven gone"));
        }
        let note = Note {
            version: pin.version().to_owned(),
            directory: pin.directory_id(),
        };
        record::private_dir(&thalamus_holder::holders_dir(root))?;
        record::write_private_atomically(&path(root, holder), &serde_json::to_vec(&note)?)?;
        self.held().insert(holder.to_owned(), pin);
        Ok(())
    }

    /// Keep the versions of the servers an earlier instance left running. Call it before
    /// anything can install, remove or clean up a version.
    ///
    /// Whether each running server's version is known and kept: only then may versions that
    /// nothing keeps be deleted.
    #[must_use]
    pub(crate) fn hold_carried(&self, root: &Path, store: &InstallStore) -> bool {
        let mut all = true;
        for holder in [HOST_ID, WORKERS_HOST_ID] {
            let note = match std::fs::read(path(root, holder)) {
                Ok(bytes) => serde_json::from_slice::<Note>(&bytes).map_err(io::Error::from),
                // Its server ran a program that config.json names.
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => Err(error),
            };
            if gone(root, holder) {
                continue;
            }
            let pin = note.map_err(|error| error.to_string()).and_then(|note| {
                store
                    .pin_carried(super::OPENCODE, &note.version, note.directory)
                    .map_err(|error| error.to_string())
            });
            match pin {
                Ok(pin) => {
                    self.held().insert(holder.to_owned(), Arc::new(pin));
                }
                Err(error) => {
                    tracing::warn!(target: "opencode2", holder, %error,
                        "the installed version of a running OpenCode 2 server can't be kept");
                    all = false;
                }
            }
        }
        all
    }

    /// Let go of the version of `holder`'s server if that server is proven gone.
    pub(crate) fn release_gone(&self, root: &Path, holder: &str) {
        if self.held().contains_key(holder) && gone(root, holder) {
            self.held().remove(holder);
        }
    }

    /// The folder name of the version `holder`'s server was started from.
    pub(in crate::opencode2) fn version(&self, holder: &str) -> Option<String> {
        Some(self.held().get(holder)?.version().to_owned())
    }
}

fn gone(root: &Path, holder: &str) -> bool {
    let path = record::record_path(&thalamus_holder::holders_dir(root), holder);
    // A record that can't be read proves nothing about the server it names.
    match record::read_record(&path) {
        Ok(Some(record)) => record::absence(&record) == Absence::Gone,
        Ok(None) => true,
        Err(_) => false,
    }
}
