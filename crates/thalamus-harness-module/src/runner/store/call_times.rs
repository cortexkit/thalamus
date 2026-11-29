//! Module-owned tool times survive after the tool lane discards the cached answer.
//! Keep this namespace independent so a previous build can still open the store.
use super::*;
use crate::sqlite_integer::{read_optional_u64, sql_i64};

pub(crate) const NAMESPACE: &str = "runner_call_times";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_call_times (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), dispatched_at INTEGER, answered_at INTEGER, PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner call times schema ahead".into());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CallTimes {
    pub dispatched_at: Option<u64>,
    pub answered_at: Option<u64>,
}

impl Tx<'_> {
    pub(crate) fn record_call_dispatched_at(&self, key: &str, at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_call_times(session_ref,call_key,dispatched_at) VALUES (?1,?2,?3) \
             ON CONFLICT(session_ref,call_key) DO UPDATE SET dispatched_at=excluded.dispatched_at WHERE dispatched_at IS NULL",
            params![self.session_ref, key, sql_i64(at)?],
        )?;
        Ok(())
    }

    pub(crate) fn record_call_answered_at(&self, key: &str, at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_call_times SET answered_at=?3 \
             WHERE session_ref=?1 AND call_key=?2 AND answered_at IS NULL",
            params![self.session_ref, key, sql_i64(at)?],
        )?;
        Ok(())
    }

    pub(crate) fn call_times(&self, key: &str) -> rusqlite::Result<CallTimes> {
        Ok(self
            .tx
            .query_row(
                "SELECT dispatched_at,answered_at FROM harness_runner_call_times WHERE session_ref=?1 AND call_key=?2",
                params![self.session_ref, key],
                |row| {
                    Ok(CallTimes {
                        dispatched_at: read_optional_u64(row, 0)?,
                        answered_at: read_optional_u64(row, 1)?,
                    })
                },
            )
            .optional()?
            .unwrap_or_default())
    }
}
