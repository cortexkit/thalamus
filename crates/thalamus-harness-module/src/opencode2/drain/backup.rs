//! Preserve the last database before a different OpenCode executable can open it.

use super::Opencode2Host;
use crate::holder_launch::digest;
use serde::{Deserialize, Serialize};
use std::{
    fs, io,
    io::Write,
    path::{Path, PathBuf},
};
use thalamus_harness::process_identity::ProcessIdentity;
use thalamus_holder::record;

const BACKUP_PREFIX: &str = "opencode.db.before-";
const RECEIPT: &str = "opencode.db.backup-receipt";
/// The folder a copy is made in before it gets its name.
const STAGING_PREFIX: &str = ".opencode-db-copy-";
/// Locked shared by every copy while it runs, and exclusively to delete the folders of
/// copies that were cut off. The operating system releases it when a process ends, however
/// it ends.
const STAGING_LOCK: &str = ".opencode-db-copy.lock";

#[cfg(test)]
mod tests;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Receipt {
    holder: ProcessIdentity,
    executable: String,
}

impl Opencode2Host {
    pub(in crate::opencode2) fn database_backup(
        &self,
        config: &crate::opencode2::Config,
    ) -> impl FnOnce(&str) -> io::Result<()> + Send + 'static {
        let database = self.state_dir.join("data/opencode/opencode.db");
        let root = self.data_root.clone();
        let record_path = self.record_path();
        let config = config.clone();
        let relay = self.module.vault_relay.get().is_some();
        move |version| {
            let apply = || {
                let Some(old) = record::read_record(&record_path)? else {
                    note("none", version);
                    return Ok(());
                };
                match fs::symlink_metadata(&database) {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        note("none", version);
                        return Ok(());
                    }
                    Err(error) => return Err(error),
                    Ok(meta) if !meta.is_file() => {
                        return Err(io::Error::other("database is not a regular file"))
                    }
                    Ok(_) => {}
                }
                let executable = digest::file_digest(&config.executable)?;
                let facts = crate::opencode2::auth_plugins::read_any_server(&root, &old);
                let previous = facts
                    .as_ref()
                    .and_then(|facts| facts.facts["executable"].as_str());
                let case = match previous {
                    Some(previous) if previous == executable => "none",
                    Some(_) => "changed",
                    // A matching complete launch digest also proves the same executable.
                    // In particular, a replacement that didn't reach readiness may not
                    // have written its facts yet; do not overwrite its rollback copy.
                    None if old.digest_algorithm.as_deref() == Some(digest::ALGORITHM)
                        && old.launch_digest
                            == digest::launch_digest(&crate::opencode2::launch_facts(
                                &config, relay,
                            )?) =>
                    {
                        "none"
                    }
                    None => "unverified",
                };
                if case != "none" {
                    preserve(
                        &database,
                        version,
                        &Receipt {
                            holder: old.holder.identity,
                            executable,
                        },
                    )?;
                }
                note(case, version);
                Ok(())
            };
            apply().map_err(|error| {
                io::Error::other(format!(
                    "could not preserve OpenCode database {}: {error}",
                    database.display()
                ))
            })
        }
    }
}

fn note(case: &str, version: &str) {
    tracing::info!(target: "opencode2", case, version, "checked the OpenCode database rollback copy before launch");
}

fn preserve(database: &Path, version: &str, key: &Receipt) -> io::Result<()> {
    if version.is_empty()
        || !version
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
    {
        return Err(io::Error::other(
            "invalid OpenCode version for database copy",
        ));
    }
    let parent = database
        .parent()
        .ok_or_else(|| io::Error::other("database has no parent directory"))?;
    let output = parent.join(format!("{BACKUP_PREFIX}{version}"));
    let receipt = parent.join(RECEIPT);
    let copies = remove_cut_off_copies(parent)?;
    let done = match fs::read(&receipt) {
        Ok(bytes) => {
            serde_json::from_slice::<Receipt>(&bytes).is_ok_and(|candidate| candidate == *key)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error),
    };
    if !done || !fs::symlink_metadata(&output).is_ok_and(|metadata| metadata.is_file()) {
        let stage = Staging::new(parent)?;
        let copy = stage.0.join("database");
        let proof = stage.0.join("receipt");
        checkpoint_wal(database)?;
        copy_database(database, &copy)?;
        let mut file = private_file(&proof)?;
        serde_json::to_writer(&mut file, key)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        // Do not leave a previously published receipt pointing to replaced bytes if
        // the module stops between the two renames. Until the new receipt is durable,
        // the executable is not allowed to open the database.
        match fs::remove_file(&receipt) {
            Ok(()) => sync_dir(parent)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        fs::rename(copy, &output)?;
        sync_dir(parent)?;
        fs::rename(proof, &receipt)?;
        sync_dir(parent)?;
    }
    drop(copies);
    for entry in fs::read_dir(parent)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(BACKUP_PREFIX)
            && entry.path() != output
        {
            fs::remove_file(entry.path())?;
        }
    }
    sync_dir(parent)
}

/// Delete the folders of copies that were cut off when the module or the computer stopped:
/// each can hold a whole database. While another copy runs, nothing is deleted and the next
/// copy tries again. Returns the lock file with a shared lock held: the caller keeps it until
/// its own copy is done, so that no other start deletes that one's folder.
fn remove_cut_off_copies(parent: &Path) -> io::Result<fs::File> {
    let path = parent.join(STAGING_LOCK);
    let lock = match private_file(&path) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            fs::OpenOptions::new().write(true).open(&path)?
        }
        created => created?,
    };
    match lock.try_lock() {
        Ok(()) => {
            for entry in fs::read_dir(parent)? {
                let entry = entry?;
                let name = entry.file_name();
                if name.to_string_lossy().starts_with(STAGING_PREFIX) && entry.file_type()?.is_dir()
                {
                    // One that can't be deleted only takes space: the copy goes on.
                    match fs::remove_dir_all(entry.path()) {
                        Ok(()) => {
                            tracing::info!(target: "opencode2", folder = %entry.path().display(),
                                "deleted an unfinished copy of the OpenCode database");
                        }
                        Err(error) => {
                            tracing::warn!(target: "opencode2", folder = %entry.path().display(), %error,
                                "an unfinished copy of the OpenCode database could not be deleted; the next copy tries again");
                        }
                    }
                }
            }
            lock.unlock()?;
        }
        Err(fs::TryLockError::WouldBlock) => {}
        Err(fs::TryLockError::Error(error)) => return Err(error),
    }
    lock.lock_shared()?;
    Ok(lock)
}

fn checkpoint_wal(database: &Path) -> io::Result<()> {
    let wal = database.with_extension("db-wal");
    match fs::symlink_metadata(&wal) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Ok(meta) if meta.is_file() && meta.len() == 0 => {}
        Ok(meta) if meta.is_file() => {
            // The previous server is proven gone and the next has not yet opened the
            // database. Fold any remaining committed WAL pages into the main copy.
            let checkpoint = || -> Result<_, crate::Error> {
                let db = rusqlite::Connection::open_with_flags(
                    database,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
                )?;
                cortexkit_store::prepare_sqlite_connection(&db)?;
                Ok(db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })?)
            };
            let (busy, frames, checkpointed) = checkpoint()
                .map_err(|error| io::Error::other(format!("WAL checkpoint failed: {error}")))?;
            if busy != 0 || frames < 0 || frames != checkpointed {
                return Err(io::Error::other(format!("WAL checkpoint incomplete: busy={busy}, frames={frames}, checkpointed={checkpointed}")));
            }
            tracing::info!(target: "opencode2", wal = "checkpointed", "prepared the OpenCode database for copying");
            return Ok(());
        }
        Ok(_) => return Err(io::Error::other("database WAL is not a regular file")),
        Err(error) => return Err(error),
    }
    tracing::info!(target: "opencode2", wal = "no_wal", "prepared the OpenCode database for copying");
    Ok(())
}

struct Staging(PathBuf);
impl Staging {
    fn new(parent: &Path) -> io::Result<Self> {
        let path = parent.join(format!("{STAGING_PREFIX}{}", uuid::Uuid::new_v4()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&path)?;
        }
        #[cfg(windows)]
        broca_owner_only::create_dir(&path)?;
        Ok(Self(path))
    }
}
impl Drop for Staging {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn private_file(path: &Path) -> io::Result<fs::File> {
    #[cfg(unix)]
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.write(true).create_new(true).open(path)
}

fn copy_database(source: &Path, target: &Path) -> io::Result<()> {
    // On macOS the standard library's copy clones the file when the volume supports it
    // (APFS), so a large database copies in constant time there too.
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::copy(source, target)?;
        fs::set_permissions(target, fs::Permissions::from_mode(0o600))?;
        fs::File::open(target)?.sync_all()
    }
    #[cfg(not(target_os = "macos"))]
    {
        let mut input = fs::File::open(source)?;
        let mut output = private_file(target)?;
        #[cfg(target_os = "linux")]
        if rustix::fs::ioctl_ficlone(&output, &input).is_ok() {
            return output.sync_all();
        }
        io::copy(&mut input, &mut output)?;
        output.sync_all()
    }
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    match fs::File::open(dir)?.sync_all() {
        Err(error) if matches!(error.raw_os_error(), Some(libc::EINVAL | libc::ENOTSUP)) => Ok(()),
        result => result,
    }
}

#[cfg(windows)]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    // The files themselves were flushed before their atomic renames.
    Ok(())
}
