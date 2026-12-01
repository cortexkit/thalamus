//! A move's unfinished stream writes live alongside its completed replies. The freeze
//! lets a restarted producer reconstruct the frame without storing its payload twice.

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
                "INSERT INTO runner_move_reply SELECT ?1,?2,?3,'null' WHERE EXISTS(
                 SELECT 1 FROM runner_move_cut c JOIN runner_move_freeze f ON f.cut_id=c.cut_id
                 WHERE c.cut_id=?1 AND c.step='prepared' AND f.session_ref=?4)",
                params![cut, format!("{PREFIX}{session}"), json, session],
            )
            .map(|rows| rows == 1)
        })?)
    }

    pub(crate) fn covered(&self, cut: &str, session: &str) -> Result<(), crate::Error> {
        self.0.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE runner_move_reply SET reply='true' WHERE cut_id=?1 AND op=?2",
                params![cut, format!("{PREFIX}{session}")],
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
