//! A full sweep of the lifetime message index for numbers its session's history no
//! longer holds, for the offline `reclaim-lines` command.
//!
//! The index keeps one number per message for a session's whole life. A number from the
//! first number of the current line's retained window on, whose message the line doesn't
//! hold, names nothing: it is what [`Tx::forget_numbers_off_line`] forgets after a move
//! to a new line, and the same condition ([`super::window::NUMBERS_OFF_LINE`]) is used
//! here. Numbers below the retained window stay: a compaction cut removed those entries
//! from the window, not from the history.
use super::window::NUMBERS_OFF_LINE;
use super::*;
use crate::sqlite_integer::sql_i64;

impl Tx<'_> {
    /// How many numbers of the session [`Tx::forget_numbers_off_line`] would forget for
    /// its line `lineage`.
    pub(crate) fn numbers_off_line(&self, lineage: &str) -> rusqlite::Result<u64> {
        let first = self.window_first(lineage)?;
        let count: i64 = self.tx.query_row(
            &format!("SELECT COUNT(*) FROM harness_runner_message_index WHERE {NUMBERS_OFF_LINE}"),
            params![self.session_ref, lineage, sql_i64(first)?],
            |r| r.get(0),
        )?;
        Ok(count as u64)
    }

    /// Forget at most `limit` of those numbers, answering how many were forgotten. Fewer
    /// than `limit` means none is left.
    pub(crate) fn forget_some_numbers_off_line(
        &self,
        lineage: &str,
        limit: u64,
    ) -> rusqlite::Result<u64> {
        let first = self.window_first(lineage)?;
        let forgotten = self.tx.execute(
            &format!(
                "DELETE FROM harness_runner_message_index WHERE (session_ref, mid) IN \
                 (SELECT session_ref, mid FROM harness_runner_message_index \
                  WHERE {NUMBERS_OFF_LINE} LIMIT ?4)"
            ),
            params![
                self.session_ref,
                lineage,
                sql_i64(first)?,
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
        )?;
        Ok(forgotten as u64)
    }

    /// The session's current line while it is live (not expired, not retired).
    pub(crate) fn live_line(&self) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                &format!(
                    "SELECT json_extract(s.record,'$.lineage') FROM harness_runner_session s \
                     WHERE s.session_ref=?1 AND {}",
                    dead_lines::LIVE
                ),
                [self.session_ref],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
    }
}

/// Every live session with its current line, by session.
pub(crate) fn live_sessions(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<Vec<(String, String)>> {
    let mut query = conn.prepare(&format!(
        "SELECT s.session_ref, json_extract(s.record,'$.lineage') FROM harness_runner_session s \
         WHERE {} AND json_extract(s.record,'$.lineage') IS NOT NULL ORDER BY s.session_ref",
        dead_lines::LIVE
    ))?;
    let sessions = query
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect();
    sessions
}
