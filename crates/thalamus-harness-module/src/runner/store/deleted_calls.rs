//! Content-free call identities for late-results intake after session retirement.
use super::*;
use cortexkit_store::Migration;
use tool_call_records::AwaitedCall;

pub(crate) const NAMESPACE: &str = "runner_deleted_calls";
pub(crate) const VERSION: u32 = 1;
// The ledger's one-hour payload retention is local; a provider can replay for seven days.
const KEPT_MS: u64 = 7 * 24 * 60 * 60 * 1000;

pub(super) fn enable(db: &SqliteStore) -> Result<(), Error> {
    use thalamus_harness::ledger::{LATE_RESULTS_MIGRATIONS, LATE_RESULTS_NAMESPACE};
    // A store opened without the runner's Ledger still needs the trigger's target.
    if db
        .migrate(LATE_RESULTS_NAMESPACE, LATE_RESULTS_MIGRATIONS)?
        .store_ahead()
    {
        return Err("harness late results schema ahead".into());
    }
    if db
        .migrate(
            NAMESPACE,
            &[Migration {
                version: VERSION,
                statements: "CREATE TABLE harness_runner_deleted_call (
            provider TEXT NOT NULL, call_key TEXT NOT NULL, deleted_at INTEGER NOT NULL,
            PRIMARY KEY(provider, call_key)) WITHOUT ROWID;
        CREATE INDEX harness_runner_deleted_call_expiry ON harness_runner_deleted_call(deleted_at);
        CREATE TRIGGER harness_late_result_skip_deleted BEFORE INSERT ON harness_late_result
        WHEN EXISTS(SELECT 1 FROM harness_runner_deleted_call
                    WHERE provider=NEW.provider AND call_key=NEW.call_key)
        BEGIN SELECT RAISE(IGNORE); END;",
            }],
        )?
        .store_ahead()
    {
        return Err("runner deleted calls schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    /// Keep only withdrawal identities, and erase any late payload already in the
    /// ledger, including one that arrived while a withdrawal was in flight. The
    /// trigger skips future payloads without preventing the feed cursor and ACK.
    pub(crate) fn retire_late_results(
        &self,
        calls: &[AwaitedCall],
        now: u64,
    ) -> rusqlite::Result<()> {
        for call in calls {
            self.tx.execute(
                "INSERT INTO harness_runner_deleted_call VALUES (?1,?2,?3)
                 ON CONFLICT(provider,call_key) DO UPDATE SET deleted_at=excluded.deleted_at",
                params![call.provider, call.key, now as i64],
            )?;
        }
        self.tx.execute(
            "DELETE FROM harness_late_result WHERE (provider,call_key) IN (
                SELECT provider,provider_key FROM harness_runner_tool_call WHERE session_ref=?1
                UNION SELECT provider,provider_key FROM harness_runner_yielded_call WHERE session_ref=?1)",
            [self.session_ref],
        )?;
        Ok(())
    }
}

impl Store {
    pub(crate) fn prune_deleted_calls(&self, now: u64) -> Result<(), Error> {
        let before = now.saturating_sub(KEPT_MS) as i64;
        // Avoid taking the store's write lock on every pass with nothing to prune.
        let due = self.db.with_read(|tx| {
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_deleted_call WHERE deleted_at < ?1)",
                [before],
                |row| row.get::<_, bool>(0),
            )
        })?;
        if due {
            self.db.with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_deleted_call WHERE deleted_at < ?1",
                    [before],
                )
            })?;
        }
        Ok(())
    }
}
