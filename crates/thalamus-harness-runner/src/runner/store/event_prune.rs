//! Reclaim the old part of a session's event stream: events of an earlier line, which an
//! attach can no longer read, and events of the current line beyond the newest [`KEPT`].
//! An older snapshot can bring back rows that startup finds again from the persisted
//! anchors, so no removal journal is needed. A detected restore can give a session a
//! new line with no anchor. The pruner leaves it alone, and `start` replays only the
//! events in the restored snapshot; a snapshot taken after a prune has no erased rows.
//!
//! The event that began the current line, its anchor, stays however old it is: every
//! subscription reads it to tell the current line's cursors from an earlier line's.

use super::{dead_lines::LIVE, records::STEP_START_SCAN, retention::erase::ROWS_PER_STEP, *};
use crate::runner::{subscribe::step_in_flight, Runner};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

/// How many of its newest events a session keeps, with the tool changes among them. A busy
/// agent's chat writes about as many in a day. A reader that comes back with an older place
/// is refused `cursor_expired` and reads the session anew (runner contract §7).
pub(super) const KEPT: i64 = 20_000;
// A live attach looks for the start of the step under way among this many events. An older
// build that an undo brings back looks among 10,000.
const _: () = assert!(KEPT >= STEP_START_SCAN && KEPT >= 10_000);
/// How long until the chats with old events are looked for again.
const LIST_EVERY_MS: u64 = 60 * 60 * 1000;
const BATCH_PAUSE: Duration = Duration::from_millis(20);

type Position = (i64, i64);

#[derive(Default)]
struct Progress {
    rows: usize,
    batches: usize,
    longest_hold: Duration,
}

#[derive(Default)]
pub(in crate::runner) struct Queue {
    pending: Mutex<BTreeMap<String, Progress>>,
    running: tokio::sync::Mutex<()>,
    /// When the chats with old events are next looked for, on the runner's clock.
    list_due: std::sync::atomic::AtomicU64,
}

impl Queue {
    pub(super) fn raise(&self, session: &str) {
        self.pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session.to_owned())
            .or_default();
    }
}

/// What a prune leaves of a session's events: those from `tail` on, and the anchor.
struct Keep {
    tail: Position,
    anchor: Position,
}

/// Read the anchor using the lineage index and the tail boundary using only the event
/// primary key. `None` when nothing can be pruned.
fn cutoff(
    conn: &rusqlite::Connection,
    session: &str,
    lineage: &str,
) -> rusqlite::Result<Option<Keep>> {
    let position = |row: &rusqlite::Row<'_>| Ok((row.get(0)?, row.get(1)?));
    let Some(anchor) = conn
        .query_row(LINEAGE_START, [session, lineage], position)
        .optional()?
    else {
        return Ok(None);
    };
    let tail = conn
        .query_row(
            "SELECT wal_seq, sub_index FROM harness_runner_event WHERE session_ref=?1
         ORDER BY wal_seq DESC, sub_index DESC LIMIT 1 OFFSET ?2",
            params![session, KEPT - 1],
            position,
        )
        .optional()?;
    Ok(tail.map(|tail| Keep { tail, anchor }))
}

const LIVE_SESSION: &str = "SELECT session_ref, json_extract(record,'$.lineage')
    FROM harness_runner_session s";
const NOT_ERASING: &str = "NOT EXISTS(SELECT 1 FROM harness_runner_retirement_erase e
    WHERE e.session_ref=s.session_ref)";

#[derive(Debug, PartialEq, Eq)]
enum Batch {
    /// Stop trying until the session is next queued.
    Finished(usize),
    /// The batch used its whole budget; there may be more rows.
    More(usize),
    /// A cut, move or in-flight step must finish before the next attempt.
    Deferred,
}

impl Store {
    fn queue_event_prune_backlog(&self) -> Result<(), Error> {
        let sessions = self.db.with_read(|conn| {
            let mut query =
                conn.prepare(&format!("{LIVE_SESSION} WHERE {LIVE} AND {NOT_ERASING}"))?;
            let mut sessions = query.query([])?;
            let mut backlog = Vec::new();
            while let Some(row) = sessions.next()? {
                let session: String = row.get(0)?;
                let Some(lineage) = row.get::<_, Option<String>>(1)? else {
                    continue;
                };
                if let Some(Keep { tail, anchor }) = cutoff(conn, &session, &lineage)? {
                    let has_prefix = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM harness_runner_event
                           WHERE session_ref=?1 AND (wal_seq,sub_index)<(?2,?3)
                             AND (wal_seq,sub_index)<>(?4,?5))
                         OR EXISTS(SELECT 1 FROM harness_runner_tool_change
                           WHERE session_ref=?1 AND (wal_seq,sub_index)<(?2,?3))",
                        params![session, tail.0, tail.1, anchor.0, anchor.1],
                        |row| row.get::<_, bool>(0),
                    )?;
                    if has_prefix {
                        backlog.push(session);
                    }
                }
            }
            Ok(backlog)
        })?;
        for session in sessions {
            self.event_prune.raise(&session);
        }
        Ok(())
    }

    fn prune_event_batch(&self, session: &str) -> Result<(Batch, Duration), Error> {
        let mut entered = None;
        let result = self.db.with_conn_fenced(|tx| {
            entered = Some(Instant::now());
            let lineage = tx
                .query_row(
                    &format!("{LIVE_SESSION} WHERE s.session_ref=?1 AND {LIVE} AND {NOT_ERASING}"),
                    [session],
                    |row| row.get::<_, Option<String>>(1),
                )
                .optional()?
                .flatten();
            let Some(lineage) = lineage else {
                return Ok(Batch::Finished(0));
            };
            // Prepare reserves the cut while it has this same writer. Check here so a
            // batch queued before the freeze cannot write after it.
            if self.cuts.gate.check_intake(session).is_err() {
                return Ok(Batch::Deferred);
            }
            let Some(Keep { tail, anchor }) = cutoff(tx, session, &lineage)? else {
                return Ok(Batch::Finished(0));
            };
            if step_in_flight(&Tx::detached(tx, session))?.is_some() {
                return Ok(Batch::Deferred);
            }
            let mut rows = tx.execute(
                "DELETE FROM harness_runner_event WHERE rowid IN
                   (SELECT rowid FROM harness_runner_event
                    WHERE session_ref=?1 AND (wal_seq,sub_index)<(?2,?3)
                      AND (wal_seq,sub_index)<>(?5,?6) LIMIT ?4)",
                params![
                    session,
                    tail.0,
                    tail.1,
                    ROWS_PER_STEP as i64,
                    anchor.0,
                    anchor.1
                ],
            )?;
            if rows < ROWS_PER_STEP {
                rows += tx.execute(
                    "DELETE FROM harness_runner_tool_change WHERE session_ref=?1 AND call_key IN
                       (SELECT call_key FROM harness_runner_tool_change
                        WHERE session_ref=?1 AND (wal_seq,sub_index)<(?2,?3) LIMIT ?4)",
                    params![session, tail.0, tail.1, (ROWS_PER_STEP - rows) as i64],
                )?;
            }
            Ok(if rows == ROWS_PER_STEP {
                Batch::More(rows)
            } else {
                Batch::Finished(rows)
            })
        });
        // From entering the writer callback through store return includes the commit,
        // but not time spent waiting for somebody else's write.
        let hold = entered.map_or(Duration::ZERO, |started| started.elapsed());
        if hold > LONG_WRITER_CALL {
            tracing::warn!(target: "runner", session, hold_ms = hold.as_millis() as u64,
                "long event log prune batch");
        }
        Ok((result?, hold))
    }
}

impl Runner {
    /// Look for the chats with old events and prune them.
    pub async fn start_event_prune(&self) {
        let store = self.store.clone();
        match tokio::task::spawn_blocking(move || store.queue_event_prune_backlog()).await {
            Ok(Ok(())) => self.prune_queued_events().await,
            Ok(Err(error)) => {
                tracing::warn!(target: "runner", %error, "event log prune backlog could not be listed")
            }
            Err(error) => {
                tracing::warn!(target: "runner", %error, "event log prune backlog task did not finish")
            }
        }
    }

    /// A chat's events grow old without a change of its line, which is what else queues it.
    pub(in crate::runner) fn list_old_events_later(&self) {
        use std::sync::atomic::Ordering;
        let (due, now) = (&self.store.event_prune.list_due, self.now());
        if now < due.load(Ordering::Relaxed) {
            return;
        }
        due.store(now + LIST_EVERY_MS, Ordering::Relaxed);
        if let Some(runner) = self.self_ref.upgrade() {
            let _task = tokio::spawn(async move { runner.start_event_prune().await });
            #[cfg(test)]
            self.sweep_cleanups.lock().unwrap().push(_task);
        }
    }

    pub(in crate::runner) fn prune_events_later(&self) {
        let queue = &self.store.event_prune;
        if queue
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
        {
            return;
        }
        if let Some(runner) = self.self_ref.upgrade() {
            let _task = tokio::spawn(async move { runner.prune_queued_events().await });
            #[cfg(test)]
            self.sweep_cleanups.lock().unwrap().push(_task);
        }
    }

    async fn prune_queued_events(&self) {
        let queue = &self.store.event_prune;
        let Ok(_running) = queue.running.try_lock() else {
            return;
        };
        let pending = std::mem::take(&mut *queue.pending.lock().unwrap_or_else(|p| p.into_inner()));
        'sessions: for (session, mut progress) in pending {
            loop {
                // Give foreground writers a turn, including between different sessions.
                tokio::time::sleep(BATCH_PAUSE).await;
                let Some(guard) = self.try_lock_quiet(&session) else {
                    break;
                };
                let store = self.store.clone();
                let key = session.clone();
                let result =
                    tokio::task::spawn_blocking(move || store.prune_event_batch(&key)).await;
                drop(guard);
                let (batch, hold) = match result {
                    Ok(Ok(batch)) => batch,
                    Ok(Err(error)) => {
                        tracing::warn!(target: "runner", session, %error, "event log prune batch failed; the next sweep will retry");
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(target: "runner", session, %error, "event log prune task did not finish; the next sweep will retry");
                        break;
                    }
                };
                let rows = match batch {
                    Batch::Finished(rows) | Batch::More(rows) => rows,
                    Batch::Deferred => break,
                };
                if rows > 0 {
                    progress.rows += rows;
                    progress.batches += 1;
                    progress.longest_hold = progress.longest_hold.max(hold);
                }
                if matches!(batch, Batch::Finished(_)) {
                    if progress.rows > 0 {
                        tracing::info!(target: "runner", session, rows = progress.rows,
                            batches = progress.batches, longest_hold_ms = progress.longest_hold.as_millis() as u64,
                            "pruned old event log rows");
                    }
                    continue 'sessions;
                }
            }
            queue
                .pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session, progress);
        }
    }
}

#[cfg(test)]
mod tests;
