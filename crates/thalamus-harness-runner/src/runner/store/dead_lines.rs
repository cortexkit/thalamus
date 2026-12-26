//! Deleting the dead history lines of live sessions.
//!
//! A session's stored history is keyed by a line (`lineage`), and the session record
//! names its one current line. A rewrite the runner can't make in place moves the session
//! to a new line, written whole, and the line it left is dead: line ids never repeat for
//! a session, so nothing serves that line again. Its rows are deleted here, in an order
//! that leaves, after a stop at any point, a store that this build and earlier builds
//! open:
//!
//! 1. One write deletes the line's window row. [`Store::open`] compares the entry rows of
//!    every line that has a window row, and of every line whose session row is absent,
//!    with the line's catalog row, and refuses the store when they differ. A line of a
//!    live session without a window row is outside that check, so the partial deletes
//!    that follow never fail an open.
//! 2. Writes of at most [`BATCH`] rows each delete the line's per-entry rows
//!    ([`LINE_TABLES`]), the entries themselves last.
//! 3. One write deletes the line's catalog row and marks the transition that left the
//!    line completed.
//!
//! Every write first reads the session's record and does nothing unless the session is
//! still live (not expired, not retired) and the line is still not its current line. A
//! line switch fills its new line and moves the session's pointer in one write, so a
//! delete never meets a half-filled line about to become current. A reader that took the
//! old line's id before the switch finds no rows, as it would find the line's entries
//! moved after any switch, and the history version the switch raised sends it back to
//! the current line.
//!
//! Kept: send and run records, the event log, history-rewrite rows, tombstones, cleanup
//! receipts and message numbers. They are keyed by session, not by line, and have
//! readers of their own. A retired or expired session's lines are retention's to erase,
//! and a catalog row whose session row is absent is left alone.
//!
//! These deletes are not journaled: a store restored from an older copy has its dead
//! lines back, and the same deletes remove them again.
use super::*;
use std::collections::BTreeSet;

/// Rows one write deletes at most, so a session writing meanwhile waits for one short
/// write at most.
pub const BATCH: usize = 5_000;

/// The tables holding a line's per-entry rows, each with its primary key columns after
/// `session_ref, lineage`, in the order step 2 empties them. Entries go last, so a line
/// whose delete stopped part way still has its entries until nothing refers to them.
/// The legacy descriptor table exists only in a store whose descriptors an earlier start
/// hasn't converted yet, so each write deletes from the tables the store has.
const LINE_TABLES: &[(&str, &str)] = &[
    ("harness_runner_window_tag", "mid, part_id"),
    ("harness_runner_entry_part", "mid, native_id"),
    ("harness_runner_media", "sha256, mid, path"),
    ("harness_runner_media_backfill_staged", "ordinal"),
    ("harness_runner_entry_media_legacy", "ordinal"),
    ("harness_runner_entry_media", "ordinal"),
    ("harness_runner_entry_fact", "ordinal"),
    ("harness_runner_run_summary", "run_id"),
    ("harness_runner_entry", "ordinal"),
];

/// Whether each row of `table` belongs to one line, which its `lineage` column names, so that a
/// dead line's rows of it are deleted here.
pub(crate) fn holds_lines(table: &str) -> bool {
    ["harness_runner_window", "harness_runner_lineage"].contains(&table)
        || LINE_TABLES.iter().any(|(name, _)| *name == table)
}

/// The condition, on a session row `s`, for a live session: its record has no expiry and
/// the session is not retired.
macro_rules! live {
    () => {
        "json_extract(s.record,'$.expired_at') IS NULL \
         AND NOT EXISTS(SELECT 1 FROM runner_retention r WHERE r.session=s.session_ref AND r.retired<>0)"
    };
}
pub(crate) const LIVE: &str = live!();

/// True when line `l.lineage` of the session whose row is `s` is dead: the session is
/// live ([`LIVE`]) and its record names another line as current. A record without a
/// line names no current line, and its lines are left alone.
const DEAD: &str = concat!(
    live!(),
    " AND json_extract(s.record,'$.lineage')<>l.lineage"
);

/// The dead lines in `conn`, by session, of every session or only of `session`.
pub fn dead_lines(
    conn: &rusqlite::Connection,
    session: Option<&str>,
) -> rusqlite::Result<Vec<(String, String)>> {
    let mut query = conn.prepare(&format!(
        "SELECT l.session_ref, l.lineage FROM harness_runner_lineage l \
         JOIN harness_runner_session s ON s.session_ref=l.session_ref \
         WHERE (?1 IS NULL OR l.session_ref=?1) AND {DEAD} \
         ORDER BY l.session_ref, l.lineage"
    ))?;
    let lines = query
        .query_map([session], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect();
    lines
}

/// How many rows deleting line `lineage` of `session` removes: its window row, its
/// per-entry rows and its catalog row.
pub fn line_rows(
    conn: &rusqlite::Connection,
    session: &str,
    lineage: &str,
) -> rusqlite::Result<u64> {
    let mut rows = 0;
    for table in ["harness_runner_window", "harness_runner_lineage"]
        .into_iter()
        .chain(present_tables(conn)?.into_iter().map(|(table, _)| table))
    {
        let count: i64 = conn.query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE session_ref=?1 AND lineage=?2"),
            params![session, lineage],
            |r| r.get(0),
        )?;
        rows += count as u64;
    }
    Ok(rows)
}

/// [`LINE_TABLES`] that `conn`'s store has.
fn present_tables(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<Vec<(&'static str, &'static str)>> {
    let mut present = Vec::with_capacity(LINE_TABLES.len());
    for (table, key) in LINE_TABLES {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |r| r.get(0),
        )?;
        if exists {
            present.push((*table, *key));
        }
    }
    Ok(present)
}

/// Whether line `lineage` of `session` is still dead, read in the write about to delete
/// some of its rows.
fn still_dead(tx: &Transaction<'_>, session: &str, lineage: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_session s, (SELECT ?2 AS lineage) l \
             WHERE s.session_ref=?1 AND {DEAD})"
        ),
        params![session, lineage],
        |r| r.get(0),
    )
}

/// Where one line's delete stands: which of its three steps the next write makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Step 1: the window row.
    Window,
    /// Step 2: the per-entry rows, at most a batch per write.
    Rows,
    /// Step 3: the catalog row, once no other row of the line is left.
    Catalog,
    /// Every row of the line is gone.
    Done,
}

/// What one write of a delete did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// It deleted this many rows; the delete has more writes to make.
    More(u64),
    /// It deleted the line's catalog row (and this many rows in all): the line is gone.
    Done(u64),
    /// The line is no longer dead: it is the session's current line again, or the
    /// session is no longer live. Nothing was deleted, and the delete ends here.
    Stopped,
}

/// The delete of one dead line, made one write at a time by [`LineDelete::step`], so a
/// caller can pause between writes or stop after any of them.
#[derive(Clone, Debug)]
pub struct LineDelete {
    pub session_ref: String,
    pub lineage: String,
    pub phase: Phase,
    /// Rows deleted so far.
    pub rows: u64,
    /// Writes made so far, and the longest any of them took.
    pub writes: u64,
    pub longest_write: std::time::Duration,
}

impl LineDelete {
    pub fn new(session_ref: &str, lineage: &str) -> Self {
        Self {
            session_ref: session_ref.to_owned(),
            lineage: lineage.to_owned(),
            phase: Phase::Window,
            rows: 0,
            writes: 0,
            longest_write: std::time::Duration::ZERO,
        }
    }

    /// Make the delete's next write, deleting at most `batch` rows. Each write first
    /// checks that the line is still dead and changes nothing when it isn't.
    pub fn step(&mut self, store: &Store, batch: usize) -> Result<Step, Error> {
        let (session, lineage, phase) =
            (self.session_ref.as_str(), self.lineage.as_str(), self.phase);
        let limit = batch.max(1) as u64;
        #[cfg(any(test, feature = "test-seams"))]
        store.lines_changed.count_query();
        let started = std::time::Instant::now();
        let outcome = store.write(session, |tx| {
            let tx = tx.tx;
            if !still_dead(tx, session, lineage)? {
                return Ok(None);
            }
            Ok(Some(match phase {
                Phase::Window => {
                    let deleted = tx.execute(
                        "DELETE FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2",
                        params![session, lineage],
                    )?;
                    (deleted as u64, Phase::Rows)
                }
                Phase::Rows => {
                    let deleted = delete_rows(tx, session, lineage, limit)?;
                    // A write that deleted fewer rows than it could found every table
                    // empty: each table's delete took fewer rows than it was allowed.
                    let next = if deleted < limit {
                        Phase::Catalog
                    } else {
                        Phase::Rows
                    };
                    (deleted, next)
                }
                Phase::Catalog => catalog(tx, session, lineage)?,
                Phase::Done => (0, Phase::Done),
            }))
        })?;
        self.writes += 1;
        self.longest_write = self.longest_write.max(started.elapsed());
        let Some((deleted, next)) = outcome else {
            return Ok(Step::Stopped);
        };
        self.rows += deleted;
        self.phase = next;
        Ok(match next {
            Phase::Done => Step::Done(self.rows),
            _ => Step::More(deleted),
        })
    }
}

/// Step 2's write: delete at most `limit` of the line's per-entry rows, table by table
/// in [`LINE_TABLES`]' order, so a table is reached only once the ones before it are
/// empty.
fn delete_rows(
    tx: &Transaction<'_>,
    session: &str,
    lineage: &str,
    limit: u64,
) -> rusqlite::Result<u64> {
    let mut deleted = 0;
    for (table, key) in present_tables(tx)? {
        if deleted >= limit {
            break;
        }
        // Every key column is named, so SQLite finds the rows by the primary key.
        deleted += tx.execute(
            &format!(
                "DELETE FROM {table} WHERE (session_ref, lineage, {key}) IN \
                 (SELECT session_ref, lineage, {key} FROM {table} \
                  WHERE session_ref=?1 AND lineage=?2 LIMIT ?3)"
            ),
            params![session, lineage, (limit - deleted) as i64],
        )? as u64;
    }
    Ok(deleted)
}

/// Step 3's write: delete the line's catalog row and mark the transition that left the
/// line completed. A row something wrote to the line since step 2 (a description filled
/// in by a read that still held the line's id) sends the delete back to the step that
/// removes it, so no row outlives the catalog row that names its line.
fn catalog(tx: &Transaction<'_>, session: &str, lineage: &str) -> rusqlite::Result<(u64, Phase)> {
    let left = |table: &str| -> rusqlite::Result<bool> {
        tx.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE session_ref=?1 AND lineage=?2)"),
            params![session, lineage],
            |r| r.get(0),
        )
    };
    if left("harness_runner_window")? {
        return Ok((0, Phase::Window));
    }
    for (table, _) in present_tables(tx)? {
        if left(table)? {
            return Ok((0, Phase::Rows));
        }
    }
    let deleted = tx.execute(
        "DELETE FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2",
        params![session, lineage],
    )?;
    // A transition whose new line is tombstoned belongs to a retired lifetime, and the
    // retention fence refuses any write to it.
    tx.execute(
        "UPDATE harness_runner_transition SET completed=1 \
         WHERE session_ref=?1 AND old_lineage=?2 AND completed=0 \
           AND NOT EXISTS(SELECT 1 FROM harness_runner_tombstone t \
               WHERE t.session_ref=?1 AND t.lineage=harness_runner_transition.new_lineage)",
        params![session, lineage],
    )?;
    Ok((deleted as u64, Phase::Done))
}

/// The sessions whose current line changed since the dead-line task last took them
/// ([`Store::lines_changed`]). The write that moves a session's line raises it, after its
/// commit; while it is empty the task has nothing to do and reads nothing.
#[derive(Default)]
pub(crate) struct Changed {
    sessions: Mutex<BTreeSet<String>>,
    running: std::sync::atomic::AtomicBool,
    /// Store reads and writes the dead-line code made, for tests that check an idle
    /// task makes none.
    #[cfg(any(test, feature = "test-seams"))]
    queries: AtomicU64,
}

impl Changed {
    pub(crate) fn raise(&self, session_ref: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
    }
    /// Whether any session waits for its dead lines to be deleted.
    pub(crate) fn any(&self) -> bool {
        !self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }
    /// The sessions raised so far, leaving none.
    pub(crate) fn take(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.sessions.lock().unwrap_or_else(|p| p.into_inner()))
    }
    /// Claim the one running task, or `None` while another runs. The claim ends when
    /// the returned value is dropped.
    pub(crate) fn start(&self) -> Option<Running<'_>> {
        // Build the claim only after winning the flag: a `Running` made and dropped on the
        // losing path would clear the flag the running task still holds.
        if self.running.swap(true, Ordering::SeqCst) {
            None
        } else {
            Some(Running(self))
        }
    }
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn count_query(&self) {
        self.queries.fetch_add(1, Ordering::SeqCst);
    }
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn queries(&self) -> u64 {
        self.queries.load(Ordering::SeqCst)
    }
}

/// The running dead-line task's claim ([`Changed::start`]).
pub(crate) struct Running<'a>(&'a Changed);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.running.store(false, Ordering::SeqCst);
    }
}

impl Store {
    /// The dead lines of `session_ref`.
    pub(crate) fn dead_lines_of(&self, session_ref: &str) -> Result<Vec<String>, Error> {
        #[cfg(any(test, feature = "test-seams"))]
        self.lines_changed.count_query();
        Ok(self
            .db
            .with_read(|conn| dead_lines(conn, Some(session_ref)))?
            .into_iter()
            .map(|(_, lineage)| lineage)
            .collect())
    }
    /// Raise every session that has a dead line ([`Changed`]), for the pass at start.
    /// Answers how many were raised.
    pub(crate) fn raise_sessions_with_dead_lines(&self) -> Result<usize, Error> {
        #[cfg(any(test, feature = "test-seams"))]
        self.lines_changed.count_query();
        let sessions: BTreeSet<String> = self
            .db
            .with_read(|conn| dead_lines(conn, None))?
            .into_iter()
            .map(|(session, _)| session)
            .collect();
        for session in &sessions {
            self.lines_changed.raise(session);
        }
        Ok(sessions.len())
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[path = "dead_lines_tests.rs"]
pub mod tests;
