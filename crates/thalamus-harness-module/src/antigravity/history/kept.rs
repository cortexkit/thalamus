//! Original steps, saved before the agent can empty them.
//!
//! The agent stores a chat's messages only in its journal. Once it has written a
//! checkpoint, it can replace the payload of any step before that checkpoint with a
//! placeholder, right away or many turns later. It leaves the steps after its newest
//! checkpoint alone. So every finished step is saved before the agent starts and before a
//! checkpoint request is answered, and a read of an emptied step gets the saved payload.
//!
//! The rows are the agent's own bytes, so a reader's digest checks don't change. Rows are
//! never deleted here: after an undo a stale one is overwritten once its step is written
//! again, and until then no emptied step asks for it.

use super::{open_steps, Journal, FINAL, MAX_STEP, STEP_CLEARED};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use std::cell::OnceCell;
use std::path::{Path, PathBuf};

/// Beside the agent's home folder, in the session's own folder: the agent doesn't see it,
/// and erasing the session erases it.
pub(super) fn file(journal: &Path) -> PathBuf {
    match (
        super::chat_folder(journal),
        journal.file_stem().and_then(|stem| stem.to_str()),
    ) {
        (Some(folder), Some(id)) => folder.join(format!("{PREFIX}{id}.db")),
        _ => journal.with_extension("kept.db"),
    }
}

const PREFIX: &str = "kept-steps-";

/// Whether `name` is the name of a file of saved steps in a chat's folder.
pub(super) fn is_file(name: &std::ffi::OsStr) -> bool {
    name.to_string_lossy().starts_with(PREFIX)
}

/// The saved payloads one read may need. The file is opened only when the read meets an
/// emptied step.
pub(super) struct Saved<'a> {
    file: &'a Path,
    db: OnceCell<Option<Connection>>,
}

impl<'a> Saved<'a> {
    pub fn new(file: &'a Path) -> Self {
        Self {
            file,
            db: OnceCell::new(),
        }
    }

    pub fn payload(&self, idx: i64) -> Result<Option<Vec<u8>>, String> {
        if self.db.get().is_none() {
            let _ = self.db.set(open_steps(self.file)?);
        }
        let Some(Some(db)) = self.db.get() else {
            return Ok(None);
        };
        saved(db, idx)
    }
}

/// The saved payloads of one chat, for a reader that keeps the file open.
pub(in crate::antigravity) struct Kept {
    file: PathBuf,
    db: Option<Option<Connection>>,
}

impl Kept {
    /// Those of the chat whose step database is `journal`.
    pub fn beside(journal: &Path) -> Self {
        Self {
            file: file(journal),
            db: None,
        }
    }

    pub fn payload(&mut self, idx: i64) -> Result<Option<Vec<u8>>, String> {
        if self.db.is_none() {
            self.db = Some(open_steps(&self.file)?);
        }
        match &self.db {
            Some(Some(db)) => saved(db, idx),
            _ => Ok(None),
        }
    }
}

fn saved(db: &Connection, idx: i64) -> Result<Option<Vec<u8>>, String> {
    db.prepare_cached("SELECT payload FROM steps WHERE idx=?1 AND length(payload)<=?2")
        .and_then(|mut query| {
            query
                .query_row([idx, MAX_STEP], |row| row.get(0))
                .optional()
        })
        .map_err(text)
}

impl Journal {
    /// Save every finished step that isn't saved yet. Returns the newest step up to which
    /// every step is saved or was already emptied, or -1 when there is none.
    pub fn keep(&self) -> Result<i64, String> {
        let Some(journal) = self.open()? else {
            return Ok(-1);
        };
        let failed = |error: String| format!("could not save the chat's steps: {error}");
        let source = journal.unchecked_transaction().map_err(text)?;
        let mut db = create(&self.kept).map_err(failed)?;
        let saved = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(text)?;
        let through = self.append(&source, &saved).map_err(failed)?;
        saved.commit().map_err(|error| failed(error.to_string()))?;
        Ok(through)
    }

    fn append(&self, source: &Transaction<'_>, saved: &Transaction<'_>) -> Result<i64, String> {
        let mut through = self.agreed(source, saved)?;
        let mut rows = source
            .prepare("SELECT idx, step_payload FROM steps WHERE idx>?1 ORDER BY idx")
            .map_err(text)?;
        let mut insert = saved
            .prepare("INSERT OR REPLACE INTO steps(idx, payload) VALUES (?1, ?2)")
            .map_err(text)?;
        let mut rows = rows.query([through]).map_err(text)?;
        while let Some(row) = rows.next().map_err(text)? {
            let idx: i64 = row.get(0).map_err(text)?;
            let payload = row
                .get_ref(1)
                .ok()
                .and_then(|value| value.as_blob().ok())
                .ok_or_else(|| format!("Antigravity step {idx} has no payload"))?;
            // A later step can't stand in for a missing or unfinished one: the caller
            // relies on every step up to the one returned.
            if idx != through + 1 {
                break;
            }
            match self.status(payload)? {
                Some(STEP_CLEARED) => {}
                Some(status) if FINAL.contains(&status) => {
                    insert
                        .execute(rusqlite::params![idx, payload])
                        .map_err(text)?;
                }
                _ => break,
            }
            through = idx;
        }
        Ok(through)
    }

    /// The newest step whose saved payload is still the journal's, or -1. The agent
    /// rewrites its journal only from the end (a resume or an undo), so the first match
    /// ends the search. An emptied step also ends it: there is nothing left to compare,
    /// and only steps that were finished long before are emptied.
    fn agreed(&self, source: &Transaction<'_>, saved: &Transaction<'_>) -> Result<i64, String> {
        let newest = |tx: &Transaction<'_>| {
            tx.query_row("SELECT max(idx) FROM steps", [], |row| {
                row.get::<_, Option<i64>>(0)
            })
            .map_err(text)
        };
        let (Some(stored), Some(kept)) = (newest(source)?, newest(saved)?) else {
            return Ok(-1);
        };
        let point = |tx: &Transaction<'_>, column: &str, idx: i64| {
            tx.prepare_cached(&format!("SELECT {column} FROM steps WHERE idx=?1"))
                .and_then(|mut query| {
                    query
                        .query_row([idx], |row| row.get::<_, Option<Vec<u8>>>(0))
                        .optional()
                })
                .map(Option::flatten)
                .map_err(text)
        };
        for idx in (0..=stored.min(kept)).rev() {
            let Some(current) = point(source, "step_payload", idx)? else {
                continue;
            };
            if self.status(&current)? == Some(STEP_CLEARED)
                || point(saved, "payload", idx)?.as_ref() == Some(&current)
            {
                return Ok(idx);
            }
        }
        Ok(-1)
    }

    fn status(&self, payload: &[u8]) -> Result<Option<u64>, String> {
        Ok(self.decoder.step(payload)?.number("status"))
    }
}

fn create(file: &Path) -> Result<Connection, String> {
    if !file.try_exists().map_err(text)? {
        match crate::private_fs::create_file(file) {
            Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
                return Err(error.to_string())
            }
            _ => {}
        }
    }
    let db = Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(text)?;
    cortexkit_store::prepare_sqlite_connection(&db).map_err(text)?;
    db.busy_timeout(std::time::Duration::from_secs(2))
        .map_err(text)?;
    // The agent may empty the originals as soon as the caller goes on, so a commit has to
    // be on the disk by then. macOS needs `fullfsync` for that.
    db.execute_batch(
        "PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;
         CREATE TABLE IF NOT EXISTS steps(idx INTEGER PRIMARY KEY, payload BLOB NOT NULL);",
    )
    .map_err(text)?;
    Ok(db)
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

#[cfg(test)]
mod tests;
