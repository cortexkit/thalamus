//! Module-owned tool times survive after the tool lane discards the cached answer.
//! Keep this namespace independent so a previous build can still open the store.
use super::*;
use crate::sqlite_integer::{read_optional_u64, sql_i64};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CallTimes {
    pub dispatched_at: Option<u64>,
    pub answered_at: Option<u64>,
    /// Why the plan's checks kept the call from being sent. Such a call has no times.
    pub refused: Option<String>,
}

impl Tx<'_> {
    pub fn record_call_dispatched_at(&self, key: &str, at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_call_times(session_ref,call_key,dispatched_at) VALUES (?1,?2,?3) \
             ON CONFLICT(session_ref,call_key) DO UPDATE SET dispatched_at=excluded.dispatched_at WHERE dispatched_at IS NULL",
            params![self.session_ref, key, sql_i64(at)?],
        )?;
        Ok(())
    }

    pub fn record_call_answered_at(&self, key: &str, at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_call_times SET answered_at=?3 \
             WHERE session_ref=?1 AND call_key=?2 AND answered_at IS NULL",
            params![self.session_ref, key, sql_i64(at)?],
        )?;
        Ok(())
    }

    pub fn call_times(&self, key: &str) -> rusqlite::Result<CallTimes> {
        self.tx
            .prepare_cached(&format!(
                "SELECT t.dispatched_at,t.answered_at,{} FROM (SELECT 1)
                 LEFT JOIN harness_runner_call_times t ON t.session_ref=?1 AND t.call_key=?2",
                super::pre_tool::REFUSED
            ))?
            .query_row(params![self.session_ref, key], |row| {
                Ok(CallTimes {
                    dispatched_at: read_optional_u64(row, 0)?,
                    answered_at: read_optional_u64(row, 1)?,
                    refused: row.get(2)?,
                })
            })
    }
}
