//! Resume session-owned content erasure after the tombstone has fenced its writers.

use cortexkit_store::{SqliteStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension};

use super::{Tx, CONTENT_TABLES, STREAM_TABLES};

pub(in crate::runner) const ROWS_PER_STEP: usize = 512;

fn has_worklist(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='harness_runner_retirement_erase')",
        [],
        |r| r.get(0),
    )
}

/// Replay runs before migrations, including on snapshots made before the worklist
/// existed. Install the same idempotent schema without advancing any chain here.
pub(in crate::runner) fn prepare_replay(conn: &Connection) -> rusqlite::Result<()> {
    if !has_worklist(conn)? {
        conn.execute_batch(include_str!("../retirement_erase.sql"))?;
    }
    Ok(())
}

impl Tx<'_> {
    /// Old runners invalidate every unfinished upload when they start. Leave no
    /// header for that update to hit after the retirement fence is installed. The
    /// upload bytes are in the chunk table and are erased in batches.
    pub(in crate::runner) fn remove_unfinished_upload_headers(&self) -> rusqlite::Result<()> {
        if self.has_erase_table("harness_runner_upload")? {
            self.tx.execute(
                "DELETE FROM harness_runner_upload WHERE session_ref=?1 AND committed_at IS NULL",
                [self.session_ref],
            )?;
        }
        Ok(())
    }

    /// A relay that restarts while the worklist is pending must not restore the
    /// retired session's admissions or emit a run finish for them.
    pub(in crate::runner) fn remove_outstanding_routing_admissions(&self) -> rusqlite::Result<()> {
        if self.has_erase_table("harness_runner_routing_admissions")? {
            self.tx.execute(
                "DELETE FROM harness_runner_routing_admissions WHERE session_ref=?1",
                [self.session_ref],
            )?;
        }
        Ok(())
    }

    fn has_erase_table(&self, name: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
            [name],
            |r| r.get(0),
        )
    }

    pub(in crate::runner) fn start_content_erase(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_retirement_erase(session_ref) VALUES (?1)",
            [self.session_ref],
        )?;
        Ok(())
    }

    pub fn content_erase_pending(&self) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_retirement_erase WHERE session_ref=?1)",
            [self.session_ref],
            |r| r.get(0),
        )
    }

    /// Delete at most one batch across all tables. A committed deletion is its own
    /// progress marker; the cursor only avoids revisiting tables already drained.
    pub fn erase_content_step(&self) -> rusqlite::Result<bool> {
        let Some(next) = self
            .tx
            .query_row(
                "SELECT next_table FROM harness_runner_retirement_erase WHERE session_ref=?1",
                [self.session_ref],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        else {
            return Ok(true);
        };
        let tables = || CONTENT_TABLES.iter().chain(STREAM_TABLES).copied();
        // Wrap around before clearing the receipt, so even a changed table order
        // cannot skip work that was still pending when this build took over.
        let skip = tables().position(|table| table == next).unwrap_or(0);
        let mut budget = ROWS_PER_STEP;
        for table in tables().skip(skip).chain(tables().take(skip)) {
            // The row that keeps the name of a chat held which lives on another computer.
            let kept = match table {
                "harness_runner_bring_back" => crate::agent_streams::bring_back::PARKED_ROW,
                _ => "0",
            };
            budget -= delete_batch(self.tx, table, self.session_ref, budget, kept)?;
            if budget == 0 {
                self.tx.execute(
                    "UPDATE harness_runner_retirement_erase SET next_table=?2 WHERE session_ref=?1",
                    params![self.session_ref, table],
                )?;
                return Ok(false);
            }
        }
        self.reclaim_retired_parts()?;
        self.tx.execute(
            "DELETE FROM harness_runner_retirement_erase WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(true)
    }
}

fn delete_batch(
    conn: &Connection,
    table: &str,
    session_ref: &str,
    limit: usize,
    kept: &str,
) -> rusqlite::Result<usize> {
    // Some content tables predate the current schema, and some have no rowid. Use
    // each table's real key so both the bounded selection and the delete can seek.
    let Some(without_rowid) = conn
        .query_row(
            "SELECT wr FROM pragma_table_list(?1) WHERE schema='main'",
            [table],
            |r| r.get::<_, bool>(0),
        )
        .optional()?
    else {
        return Ok(0);
    };
    let key = if without_rowid {
        conn.prepare("SELECT name FROM pragma_table_info(?1) WHERE pk>0 ORDER BY pk")?
            .query_map([table], |r| {
                let name: String = r.get(0)?;
                Ok(format!("\"{}\"", name.replace('"', "\"\"")))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?
            .join(",")
    } else {
        "rowid".into()
    };
    conn.execute(
        &format!(
            "DELETE FROM {table} WHERE ({key}) IN (
                    SELECT {key} FROM {table} WHERE session_ref=?1 AND NOT ({kept}) LIMIT ?2
                 )"
        ),
        params![session_ref, limit as i64],
    )
}

/// Open-time replay and restore-install finish before any active runner sees the
/// copy. Each step still commits separately, so a failed open leaves durable progress.
pub fn resume(store: &SqliteStore) -> Result<(), StoreError> {
    loop {
        let session = store.with_read(|conn| {
            if !has_worklist(conn)? {
                return Ok(None);
            }
            conn.query_row(
                "SELECT session_ref FROM harness_runner_retirement_erase ORDER BY session_ref LIMIT 1",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()
        })?;
        let Some(session) = session else {
            return Ok(());
        };
        while !store.with_conn_fenced(|tx| {
            // Replay may have retired a copy whose old move is still frozen until
            // restore startup. Its cleanup must finish before the store opens.
            crate::agent_data::fences::lifted(tx, || {
                Tx::detached(tx, &session).erase_content_step()
            })
        })? {}
    }
}
