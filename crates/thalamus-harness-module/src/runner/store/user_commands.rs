//! Versioned user-command policy and invocation records, separate from model history.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_user_commands";
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: 1,
    statements: "CREATE TABLE IF NOT EXISTS harness_runner_user_command (
        session_ref TEXT NOT NULL, invocation_id TEXT NOT NULL,
        call_key TEXT NOT NULL, record TEXT NOT NULL, terminal_ms INTEGER,
        PRIMARY KEY(session_ref,invocation_id), UNIQUE(session_ref,call_key));
    CREATE INDEX IF NOT EXISTS harness_runner_command_terminal
        ON harness_runner_user_command(session_ref,terminal_ms) WHERE terminal_ms IS NOT NULL;
    CREATE INDEX IF NOT EXISTS harness_runner_command_due
        ON harness_runner_user_command(session_ref,json_extract(record,'$.next_pull_ms'))
        WHERE invocation_id<>'' AND terminal_ms IS NULL;",
}];

// llm-runner CONTRACT §9.10 retains invocation state for 24 hours after a
// terminal result, or until the session ends, whichever comes first.
const TERMINAL_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;

pub(super) fn enable(store: &SqliteStore) -> Result<(), Error> {
    if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner user command schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    pub(in crate::runner) fn reset_user_commands(&self, interactive: bool) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_user_command WHERE session_ref=?1",
            [self.session_ref],
        )?;
        self.tx.execute(
            "INSERT INTO harness_runner_user_command VALUES (?1,'','',?2,NULL)",
            params![self.session_ref, encode(&interactive)?],
        )?;
        Ok(())
    }
    pub(in crate::runner) fn commands_interactive(&self) -> rusqlite::Result<Option<bool>> {
        let record: Option<String> = self.tx.query_row(
            "SELECT record FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id=''",
            [self.session_ref],|row|row.get(0)).optional()?;
        record.as_deref().map(decode).transpose()
    }
    #[cfg(test)]
    pub(in crate::runner) fn user_commands<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        let mut statement = self.tx.prepare("SELECT record FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id<>'' ORDER BY rowid")?;
        let rows = statement.query_map([self.session_ref], |row| row.get::<_, String>(0))?;
        rows.map(|row| decode(&row?)).collect()
    }
    pub(in crate::runner) fn user_command<T: DeserializeOwned>(
        &self,
        invocation: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx.query_row("SELECT record FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id=?2",
            params![self.session_ref,format!("invoke:{invocation}")],|row|row.get::<_,String>(0)).optional()?.as_deref().map(decode).transpose()
    }
    pub(in crate::runner) fn user_command_key<T: DeserializeOwned>(
        &self,
        key: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx.query_row("SELECT record FROM harness_runner_user_command WHERE session_ref=?1 AND call_key=?2 AND invocation_id<>''",
            params![self.session_ref,key],|row|row.get::<_,String>(0)).optional()?.as_deref().map(decode).transpose()
    }
    pub(in crate::runner) fn commands_expired(&self, now: u64) -> rusqlite::Result<bool> {
        let Some(before) = now.checked_sub(TERMINAL_RETENTION_MS) else {
            return Ok(false);
        };
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_user_command WHERE session_ref=?1 AND terminal_ms IS NOT NULL AND terminal_ms<=?2)",params![self.session_ref,before],|row|row.get(0))
    }
    pub(in crate::runner) fn commands_due(&self, now: u64) -> rusqlite::Result<bool> {
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id<>'' AND terminal_ms IS NULL AND json_extract(record,'$.next_pull_ms')<=?2)",params![self.session_ref,now],|row|row.get(0))
    }
    pub(in crate::runner) fn commands_pending(&self) -> rusqlite::Result<bool> {
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id<>'' AND terminal_ms IS NULL)", [self.session_ref], |row| row.get(0))
    }
    pub(in crate::runner) fn due_user_commands<T: DeserializeOwned>(
        &self,
        now: u64,
    ) -> rusqlite::Result<Vec<T>> {
        let mut statement = self.tx.prepare("SELECT record FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id<>'' AND terminal_ms IS NULL AND json_extract(record,'$.next_pull_ms')<=?2 ORDER BY rowid")?;
        let rows = statement.query_map(params![self.session_ref, now], |row| {
            row.get::<_, String>(0)
        })?;
        rows.map(|row| decode(&row?)).collect()
    }
    pub(in crate::runner) fn put_user_command(
        &self,
        record: &super::super::user_commands::Invocation,
    ) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_user_command VALUES (?1,?2,?3,?4,?5)
            ON CONFLICT(session_ref,invocation_id) DO UPDATE SET record=excluded.record, terminal_ms=excluded.terminal_ms",
            params![self.session_ref,format!("invoke:{}",record.invocation_id),record.call_key,encode(record)?,record.terminal_ms])?;
        Ok(())
    }
    pub(in crate::runner) fn expire_user_commands(&self, now: u64) -> rusqlite::Result<()> {
        let Some(before) = now.checked_sub(TERMINAL_RETENTION_MS) else {
            return Ok(());
        };
        self.tx.execute("DELETE FROM harness_runner_user_command WHERE session_ref=?1 AND terminal_ms IS NOT NULL AND terminal_ms<=?2",params![self.session_ref,before])?;
        Ok(())
    }
}
