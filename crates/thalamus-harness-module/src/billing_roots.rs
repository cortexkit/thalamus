//! What the per-source billing manifests share: their disk operations, and when Astrocyte no
//! longer needs a finished session's folder. Each source owns its entry schema and identity.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

pub const ROOTS: &str = "roots.json";
/// How long after a session became done Astrocyte's acknowledgement may stay missing
/// before the module's health names the session.
pub const OVERDUE_MS: u64 = 24 * 60 * 60 * 1000;

/// The newest time at which Astrocyte acknowledged each session, as its file for one source
/// lists them. Astrocyte acknowledges a session only after it read a `done` entry, then the
/// session's files to their end, and committed what it found.
pub(crate) type Acknowledged = BTreeMap<String, u64>;

/// Read Astrocyte's acknowledgement file `path`. One that is missing, can't be read or isn't
/// version 1 acknowledges nothing, so nothing is deleted on it.
pub(crate) fn acknowledged(name: &str, path: Option<&Path>) -> Acknowledged {
    #[derive(Deserialize)]
    struct Acks {
        version: u64,
        read_through: Vec<Read>,
    }
    #[derive(Deserialize)]
    struct Read {
        session: String,
        at_ms: u64,
    }
    let kept = |why: String| {
        tracing::debug!(target: "billing", source = name, why, "Astrocyte's acknowledgement file isn't usable; no folder is deleted");
        Acknowledged::new()
    };
    let bytes = match path.map(std::fs::read) {
        None => return Acknowledged::new(),
        Some(Err(error)) if error.kind() == io::ErrorKind::NotFound => return Acknowledged::new(),
        Some(Err(error)) => return kept(error.to_string()),
        Some(Ok(bytes)) => bytes,
    };
    match serde_json::from_slice::<Acks>(&bytes) {
        Ok(acks) if acks.version == 1 => {
            let mut read = Acknowledged::new();
            for entry in acks.read_through {
                let at = read.entry(entry.session).or_insert(entry.at_ms);
                *at = (*at).max(entry.at_ms);
            }
            read
        }
        Ok(acks) => kept(format!("version {}", acks.version)),
        Err(error) => kept(error.to_string()),
    }
}

/// Whether Astrocyte has read `session` to its end after it became done at `done`. No
/// acknowledgements at all mean that Astrocyte isn't installed, and nothing waits for it.
pub(crate) fn read_to_the_end(acks: Option<&Acknowledged>, session: &str, done: u64) -> bool {
    acks.is_none_or(|acks| acks.get(session).is_some_and(|at| *at >= done))
}

pub(crate) struct Source<D> {
    name: &'static str,
    folder: PathBuf,
    document: Mutex<Option<D>>,
}

impl<D: Serialize> Source<D> {
    pub(crate) fn new(name: &'static str, folder: &Path) -> Self {
        Self {
            name,
            folder: folder.to_owned(),
            document: Mutex::new(None),
        }
    }

    pub(crate) fn file(&self) -> PathBuf {
        self.folder.join(ROOTS)
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Option<D>> {
        self.document.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Sync an owner-only temporary file before replacing the manifest. On Unix the
    /// directory is also synced so the replacement survives a crash.
    pub(crate) fn write(&self, document: &D) -> Result<(), String> {
        let temporary = self
            .folder
            .join(format!(".roots-{}.tmp", uuid::Uuid::new_v4()));
        let result = (|| -> io::Result<()> {
            std::fs::create_dir_all(&self.folder)?;
            #[cfg(unix)]
            let mut options = std::fs::OpenOptions::new();
            #[cfg(windows)]
            let mut options = broca_owner_only::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
            }
            let mut file = options.open(&temporary)?;
            file.write_all(&serde_json::to_vec(document)?)?;
            file.sync_all()?;
            std::fs::rename(&temporary, self.file())?;
            sync_directory(&self.folder)
        })();
        result.map_err(|error| {
            let _ = std::fs::remove_file(&temporary);
            format!("{}'s billing roots file wasn't written: {error}", self.name)
        })
    }
}

#[derive(Debug)]
pub(crate) enum ResolveError {
    Redirected(PathBuf),
    Io(io::Error),
}

/// A folder below a canonical root must resolve to the very same path. A symlink to
/// another session's folder, even one inside the root, is not a match.
pub(crate) fn confined_folder(expected: &Path) -> Result<Option<PathBuf>, ResolveError> {
    match expected.canonicalize() {
        Ok(resolved) if resolved == expected => Ok(Some(resolved)),
        Ok(resolved) => Err(ResolveError::Redirected(resolved)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(ResolveError::Io(error)),
    }
}

pub(crate) fn remove_folder(expected: &Path) -> Result<(), ResolveError> {
    if let Some(folder) = confined_folder(expected)? {
        match std::fs::remove_dir_all(folder) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(ResolveError::Io(error)),
        }
    }
    Ok(())
}

pub(crate) use thalamus_harness::files::sync_dir as sync_directory;
