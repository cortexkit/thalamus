//! The harness module's removals journal: deletions that must stay deleted when an
//! older copy of `store.db` comes back.
//!
//! Engram backs up `store.db` and can restore an older copy. Before this journal, the
//! only records that a runner session expired or was deleted (its tombstone and
//! cleanup receipts), or that a head-backup stream was pruned (the absence of its
//! rows), lived inside that same file, so restoring a copy from before the removal
//! brought the content back and nothing knew it had been removed. cortexkit-store keeps the journal
//! at `<store dir>/removals/journal`, outside `store.db`: every deletion that must
//! never return goes through [`SqliteStore::remove`] with one of the kinds below, and
//! every open replays the records the database has not applied yet through
//! [`Removals::replay`], then finishes any queued session erasures in bounded steps.
//!
//! Every open of this module's store goes through [`open`] (or, for restore-install's
//! scratch copy, [`Removals`] handed to `open_scratch_with_removals`). After the first
//! such open a plain `cortexkit_store::open_sqlite` refuses the store with
//! `RemovalsHandlerRequired`, so an open that forgot the handler fails loudly instead
//! of serving rows the journal removed.

use cortexkit_store::{
    open_sqlite_with_removals, Removal, RemovalRecord, RemovalsHandler, SqliteOpenOptions,
    SqliteStore, StorageDescriptor, StoreError,
};
use rusqlite::{config::DbConfig, Connection, Transaction};

/// A head-backup stream pruned by retention, written by builds that still backed up
/// heads. This build has no head backup, so nothing of a stream is left to erase, but a
/// journal holding such a record must still open.
pub const HEAD_BACKUP_STREAM: &str = "head_backup_stream";

/// A runner session lifetime retired by retention expiry (reason `expired`), or erased
/// directly (reason `deleted`, which only tests do now). Ids are
/// `[session_ref, lineage, expired_at_ms, reason]` (see
/// `runner::retention::removal_ids`): the session reference is derived from the
/// session's binding, so it is the same in every copy of the store.
pub const RUNNER_SESSION: &str = "runner_session";

/// A backup restore can remove an older lifetime after a newer one already
/// existed. The separate kind prevents an older binary from replaying this
/// removal by session name and deleting the newer lifetime.
pub const BACKUP_RESTORE_SESSION: &str = "backup_restore_session";

/// The handler every open of the harness store passes to cortexkit-store.
#[derive(Debug, Clone, Copy, Default)]
pub struct Removals;

/// The one shared handler; a unit struct, so a `'static` reference is free.
pub static REMOVALS: Removals = Removals;

impl RemovalsHandler for Removals {
    /// Runs on every open for each record the database has not applied, including on
    /// restore-install's scratch copy before its migrations run, so each erase skips a
    /// table the copy does not have yet. Database only: files outside `store.db` are the
    /// live path's job.
    fn replay(&self, tx: &Transaction<'_>, record: &RemovalRecord) -> rusqlite::Result<()> {
        match record.kind.as_str() {
            RUNNER_SESSION => crate::runner::replay_removal(tx, &record.ids, record.at_ms),
            BACKUP_RESTORE_SESSION => {
                crate::runner::retention::replay_backup_removal(tx, &record.ids, record.at_ms)
            }
            HEAD_BACKUP_STREAM => Ok(()),
            // A record this build cannot apply must stop the open: serving without it
            // would serve content the journal says was removed. This happens only when
            // a newer build wrote the journal and an older one opens it.
            _ => Err(unsupported_kind(record)),
        }
    }

    /// Removals made before the store kept a journal, so an older copy of the store
    /// loses them too: one record per runner tombstone. Head-backup prunes before the
    /// journal left no trace in the database (the rows were simply deleted), so there is
    /// nothing to backfill for them.
    fn backfill(&self, conn: &Connection) -> rusqlite::Result<Vec<Removal>> {
        Ok(crate::runner::backfill_removals(conn)?
            .into_iter()
            .map(|(kind, ids)| Removal { kind, ids })
            .collect())
    }
}

pub fn unsupported_kind(record: &RemovalRecord) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(
        format!(
            "removals journal record {} has kind {:?}, which this build does not know",
            record.seq, record.kind
        )
        .into(),
    )
}

/// Open the harness store with its removals journal: the journal is created on the
/// first open, and every record the database has not applied is replayed before the
/// store is returned.
pub fn open(descriptor: &StorageDescriptor) -> Result<SqliteStore, StoreError> {
    let store = open_sqlite_with_removals(descriptor, SqliteOpenOptions::default(), &REMOVALS)?;
    flush_checkpoints_fully(&store)?;
    plan_once(&store)?;
    crate::runner::retention::resume_content_erasure(&store)?;
    Ok(store)
}

/// A commit is flushed with a plain fsync and a checkpoint with a full one
/// (`F_FULLFSYNC` on Apple platforms, which also empties the drive's write cache;
/// elsewhere SQLite has no full flush and both pragmas do nothing).
///
/// Every intake batch, send and notice is a commit on the store's one writer, so a
/// full flush per commit (4-7 ms each, measured on Apple hardware) would queue every
/// session behind the disk. A plain fsync keeps a commit through an app crash or a
/// kernel panic. A power loss can still drop the last commits, but because
/// checkpoints are fully flushed, it can't damage the file. cortexkit-store turns both
/// on at open on Apple platforms; this sets the split on the writer, the connection
/// that commits and checkpoints.
pub(crate) fn flush_checkpoints_fully(store: &SqliteStore) -> Result<(), StoreError> {
    store.with_conn(|conn| {
        conn.pragma_update(None, "fullfsync", false)?;
        conn.pragma_update(None, "checkpoint_fullfsync", true)
    })
}

/// Plan each statement once, whatever values it is run with (SQLite's "query planner
/// stability guarantee"), on the writer and on every reader.
///
/// Without it SQLite (3.54) may plan by the bound values. rusqlite clears them when a statement
/// goes back into its cache, and SQLite then prepares the statement again at its next use, so
/// `prepare_cached` saved nothing: that was a seventh of the store's time. A query that needs a
/// partial index has the index's value in its text, not as a parameter.
///
/// Call it before the store's first read: a reader is set up when it opens.
pub(crate) fn plan_once(store: &SqliteStore) -> Result<(), StoreError> {
    fn set(conn: &Connection) -> rusqlite::Result<()> {
        conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
        Ok(())
    }
    store.set_reader_init(|conn| set(conn))?;
    store.with_conn(|conn| set(conn))
}

/// The health or notice reason for a removals-journal error, by name; `None` for an
/// error that is not about the journal. Each names what an operator has to look at:
/// the store refused to serve, and none of these is a success.
pub fn reason(error: &StoreError) -> Option<&'static str> {
    match error {
        StoreError::RemovalsUnreadable { .. } => Some("removals_journal_unreadable"),
        StoreError::RemovalsBehindStore { .. } => Some("removals_journal_behind_store"),
        StoreError::RemovalsMissing { .. } => Some("removals_journal_missing"),
        StoreError::RemovalsOwnerMismatch { .. } => Some("removals_journal_owner_mismatch"),
        StoreError::RemovalsHandlerRequired => Some("removals_handler_required"),
        StoreError::Lease(_)
        | StoreError::UnsupportedBackend(_)
        | StoreError::Migration(_)
        | StoreError::Backend(_)
        | StoreError::Damaged(_)
        | StoreError::StorageFull(_)
        | StoreError::Io(_)
        | StoreError::OwnershipMismatch { .. }
        | StoreError::Fenced { .. } => None,
        // `StoreError` is non-exhaustive; a variant a later cortexkit-store adds is
        // reported by its own text, never treated as success.
        _ => None,
    }
}

/// `error` as the text a refusal or health detail carries: a removals-journal error is
/// prefixed with its reason name, so the name is what an operator searches for.
pub fn describe(error: &StoreError) -> String {
    match reason(error) {
        Some(reason) => format!("{reason}: {error}"),
        None => error.to_string(),
    }
}
