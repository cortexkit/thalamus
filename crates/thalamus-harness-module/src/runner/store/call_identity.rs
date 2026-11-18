//! Dispatch facts live beside calls, not inside host message bodies. This namespace
//! is independent so older builds can still open the store after a rollback.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_call_identity";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_call_dispatch (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), module_id TEXT NOT NULL, schema_pin TEXT NOT NULL CHECK(length(schema_pin)>0), PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner call identity schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    pub(crate) fn record_timed_call_dispatch(
        &mut self,
        key: &str,
        module: &str,
        pin: &str,
        at: u64,
    ) -> rusqlite::Result<()> {
        self.record_call_dispatch(key, module, pin)?;
        if matches!(
            self.entry_harness()?.as_deref(),
            Some(crate::pi_head::HARNESS | crate::claude_code::HARNESS)
        ) {
            self.record_call_dispatched_at(key, at)?;
            super::super::subscribe::call_times::dispatched(self, key)?;
        }
        Ok(())
    }

    /// Freeze the provider definition before sending the dispatch intent. A retry
    /// must name the same definition; it cannot overwrite an earlier call's pin.
    pub(crate) fn record_call_dispatch(
        &self,
        key: &str,
        module: &str,
        pin: &str,
    ) -> rusqlite::Result<()> {
        self.tx.execute("INSERT OR IGNORE INTO harness_runner_call_dispatch(session_ref,call_key,module_id,schema_pin) VALUES (?1,?2,?3,?4)", params![self.session_ref,key,module,pin])?;
        if self.call_dispatch(key)? != Some((module.to_owned(), pin.to_owned())) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        Ok(())
    }

    pub(crate) fn call_dispatch(&self, key: &str) -> rusqlite::Result<Option<(String, String)>> {
        self.tx.query_row("SELECT module_id,schema_pin FROM harness_runner_call_dispatch WHERE session_ref=?1 AND call_key=?2", params![self.session_ref,key], |row| Ok((row.get(0)?,row.get(1)?))).optional()
    }
}
