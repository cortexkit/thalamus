//! The installed versions that running servers were started from. A server outlives the
//! module instance that started it, so a file beside its holder's record names its version,
//! and the next instance keeps that version from being deleted too.

use super::own::{CopyPin, Own, SIGN_INS};
use crate::{
    harness_discovery::DiscoverableHarness,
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

/// A build that doesn't know the second form can't read it, and then keeps every version.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Note {
    Installed(Version),
    Own { own: String, sign_ins: Version },
}

#[derive(Serialize, Deserialize)]
struct Version {
    version: String,
    directory: VersionDirectoryId,
}

impl Version {
    fn of(pin: &VersionPin) -> Self {
        Self {
            version: pin.version().to_owned(),
            directory: pin.directory_id(),
        }
    }

    fn pin(
        &self,
        store: &InstallStore,
        harness: DiscoverableHarness,
    ) -> Result<VersionPin, String> {
        store
            .pin_carried(harness, &self.version, self.directory)
            .map_err(|error| error.to_string())
    }
}

/// Keeps the files a server runs from.
pub(crate) enum Kept {
    /// CortexKit's own OpenCode, with its sign-in plugins.
    Installed(VersionPin),
    /// The copy of the person's, and the plugins installed for it.
    Own { copy: CopyPin, sign_ins: VersionPin },
}

impl Kept {
    /// What the server runs, by the names of the folders.
    pub(super) fn version(&self) -> String {
        match self {
            Self::Installed(pin) => pin.version().to_owned(),
            Self::Own { copy, sign_ins } => own_version(copy.folder(), sign_ins.version()),
        }
    }

    fn note(&self) -> Note {
        match self {
            Self::Installed(pin) => Note::Installed(Version::of(pin)),
            Self::Own { copy, sign_ins } => Note::Own {
                own: copy.folder().to_owned(),
                sign_ins: Version::of(sign_ins),
            },
        }
    }
}

pub(super) fn own_version(copy: &str, sign_ins: &str) -> String {
    format!("{copy}+{sign_ins}")
}

fn path(root: &Path, holder: &str) -> PathBuf {
    thalamus_holder::holders_dir(root).join(format!("{holder}.{EXTENSION}"))
}

/// By holder id, what keeps its server's version.
#[derive(Default)]
pub(crate) struct Running(Mutex<BTreeMap<String, Arc<Kept>>>);

impl Running {
    fn held(&self) -> MutexGuard<'_, BTreeMap<String, Arc<Kept>>> {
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
        pin: Arc<Kept>,
    ) -> io::Result<()> {
        if !gone(root, holder) {
            return Err(io::Error::other("an earlier server isn't proven gone"));
        }
        record::private_dir(&thalamus_holder::holders_dir(root))?;
        record::write_private_atomically(&path(root, holder), &serde_json::to_vec(&pin.note())?)?;
        self.held().insert(holder.to_owned(), pin);
        Ok(())
    }

    /// Keep the versions of the servers an earlier instance left running. Call it before
    /// anything can install, remove or clean up a version.
    ///
    /// Whether each running server's version is known and kept: only then may versions that
    /// nothing keeps be deleted.
    #[must_use]
    pub(crate) fn hold_carried(&self, root: &Path, store: &InstallStore, own: &Arc<Own>) -> bool {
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
            let pin = note
                .map_err(|error| error.to_string())
                .and_then(|note| match note {
                    Note::Installed(version) => {
                        version.pin(store, super::OPENCODE).map(Kept::Installed)
                    }
                    Note::Own {
                        own: copy,
                        sign_ins,
                    } => Ok(Kept::Own {
                        copy: own.pin_carried(&copy).map_err(|error| error.to_string())?,
                        sign_ins: sign_ins.pin(store, SIGN_INS)?,
                    }),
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

    /// Let go of the version of `holder`'s server if that server is proven gone. Answers
    /// whether it did.
    pub(crate) fn release_gone(&self, root: &Path, holder: &str) -> bool {
        let release = self.held().contains_key(holder) && gone(root, holder);
        if release {
            self.held().remove(holder);
        }
        release
    }

    /// The folder name of the version `holder`'s server was started from.
    pub(in crate::opencode2) fn version(&self, holder: &str) -> Option<String> {
        Some(self.held().get(holder)?.version())
    }
}

pub(super) fn gone(root: &Path, holder: &str) -> bool {
    let path = record::record_path(&thalamus_holder::holders_dir(root), holder);
    // A record that can't be read proves nothing about the server it names.
    match record::read_record(&path) {
        Ok(Some(record)) => record::absence(&record) == Absence::Gone,
        Ok(None) => true,
        Err(_) => false,
    }
}
