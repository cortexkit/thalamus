//! A move's runner-state frame is journaled alongside the cut's completed replies.
//! Prepare writes the frame; the freeze keeps the runner rows unchanged, so a
//! restarted producer can rebuild the same frame without storing its payload twice.
//! Once Engram confirms it holds the frame durably, the journal keeps the stream end
//! and digest that prepare returned, so export can verify the snapshot locally.

use crate::agent_streams::door::Digest;
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc};

const PREFIX: &str = "internal.runner_state:";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Prefix {
    pub start: u64,
    /// Running stream hash before the frame, for checking a prefix Engram admitted.
    pub hash: String,
    pub len: u64,
    pub frame_digest: String,
}

#[derive(Clone)]
pub(crate) struct Journal(pub Arc<SqliteStore>);

impl Journal {
    pub(crate) fn unfinished(&self, cut: &str, session: &str) -> Result<bool, crate::Error> {
        Ok(self.0.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_move_reply WHERE cut_id=?1 AND op=?2 AND reply='null')",
                params![cut, format!("{PREFIX}{session}")],
                |row| row.get(0),
            )
        })?)
    }

    pub(crate) fn prefix(&self, cut: &str, session: &str) -> Result<Option<Prefix>, crate::Error> {
        let json: Option<String> = self.0.with_read(|conn| {
            conn.query_row(
                "SELECT request FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                params![cut, format!("{PREFIX}{session}")],
                |row| row.get(0),
            )
            .optional()
        })?;
        Ok(json.as_deref().map(serde_json::from_str).transpose()?)
    }

    /// The frame's journal entry and, once Engram covered it, the stream end and
    /// digest that include it. A row whose frame is still being written has no digest.
    pub(crate) fn written(
        &self,
        cut: &str,
        session: &str,
    ) -> Result<Option<(Prefix, Option<Digest>)>, crate::Error> {
        let row: Option<(String, String)> = self.0.with_read(|conn| {
            conn.query_row(
                "SELECT request, reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                params![cut, format!("{PREFIX}{session}")],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
        })?;
        let Some((prefix, reply)) = row else {
            return Ok(None);
        };
        // Only the digest form is written now; anything else means unfinished.
        let digest = serde_json::from_str::<Digest>(&reply).ok();
        Ok(Some((serde_json::from_str(&prefix)?, digest)))
    }

    pub(crate) fn suspended(&self) -> Result<BTreeSet<String>, crate::Error> {
        Ok(self.0.with_read(|conn| {
            conn.prepare(
                "SELECT substr(op, ?1 + 1) FROM runner_move_reply WHERE substr(op, 1, ?1)=?2
                 UNION SELECT f.session_ref FROM runner_move_freeze f
                 JOIN runner_move_cut c ON c.cut_id=f.cut_id WHERE c.step IN ('exported','released')",
            )?
            .query_map(params![PREFIX.len() as i64, PREFIX], |row| row.get(0))?
            .collect()
        })?)
    }

    pub(crate) fn begin(
        &self,
        cut: &str,
        session: &str,
        prefix: &Prefix,
    ) -> Result<bool, crate::Error> {
        let json = serde_json::to_string(prefix)?;
        Ok(self.0.with_conn_fenced(|tx| {
            tx.execute(
                // Only prepare writes the frame, and prepare's cut row stays at 'none'
                // until its reply is recorded.
                "INSERT INTO runner_move_reply SELECT ?1,?2,?3,'null' WHERE EXISTS(
                 SELECT 1 FROM runner_move_cut c JOIN runner_move_freeze f ON f.cut_id=c.cut_id
                 WHERE c.cut_id=?1 AND c.step='none' AND f.session_ref=?4)",
                params![cut, format!("{PREFIX}{session}"), json, session],
            )
            .map(|rows| rows == 1)
        })?)
    }

    pub(crate) fn covered(
        &self,
        cut: &str,
        session: &str,
        digest: &Digest,
    ) -> Result<(), crate::Error> {
        let digest = serde_json::to_string(digest)?;
        self.0.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE runner_move_reply SET reply=?3 WHERE cut_id=?1 AND op=?2",
                params![cut, format!("{PREFIX}{session}"), digest],
            )?;
            Ok(())
        })?;
        Ok(())
    }
}

/// A canceled caller may race abort after handing a command to the producer. Don't
/// thaw unless every write that won that race has been covered.
pub(super) fn clear(conn: &Connection, cut: &str) -> rusqlite::Result<bool> {
    let remaining: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_reply WHERE cut_id=?1
         AND substr(op, 1, ?2)=?3 AND reply='null')",
        params![cut, PREFIX.len() as i64, PREFIX],
        |row| row.get(0),
    )?;
    if remaining {
        return Ok(false);
    }
    conn.execute(
        "DELETE FROM runner_move_reply WHERE cut_id=?1 AND substr(op, 1, ?2)=?3",
        params![cut, PREFIX.len() as i64, PREFIX],
    )?;
    Ok(true)
}

pub(super) fn forget_restored(conn: &Connection, cut: &str, session: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![cut, format!("{PREFIX}{session}")],
    )?;
    Ok(())
}
