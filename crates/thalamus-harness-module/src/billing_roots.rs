//! Disk operations shared by the per-source billing manifests. Each source owns its
//! entry schema, identity and acknowledgement rules.

use serde::Serialize;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

pub const ROOTS: &str = "roots.json";
pub const DELETE_AFTER_MS: u64 = 60 * 60 * 1000;
pub const OVERDUE_MS: u64 = 24 * 60 * 60 * 1000;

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
