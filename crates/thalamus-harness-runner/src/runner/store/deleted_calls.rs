//! Content-free call identities for late-results intake after session retirement.
use super::*;
use tool_call_records::AwaitedCall;

// The ledger's one-hour payload retention is local; a provider can replay for seven days.
const KEPT_MS: u64 = 7 * 24 * 60 * 60 * 1000;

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
        // The provider also keeps a copy of a result it answered directly. What would hold it
        // back until its hooks answered goes with the session, so it is skipped by its key.
        self.tx.execute(
            "INSERT INTO harness_runner_deleted_call
             SELECT provider,provider_key,?2 FROM harness_runner_post_tool WHERE session_ref=?1
             ON CONFLICT(provider,call_key) DO UPDATE SET deleted_at=excluded.deleted_at",
            params![self.session_ref, now as i64],
        )?;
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
    pub fn prune_deleted_calls(&self, now: u64) -> Result<(), Error> {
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
