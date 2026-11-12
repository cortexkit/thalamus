//! Report-consumption identities are retained until the producer no longer queues them.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_report_acks";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_report_acks (session_ref TEXT NOT NULL, key TEXT NOT NULL, restore_epoch TEXT, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,key)) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner report-acks schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    pub(crate) fn report_acked(&self, key: &str, epoch: Option<&str>) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_report_acks WHERE session_ref=?1 AND key=?2 AND restore_epoch IS ?3)",
            params![self.session_ref, key, epoch], |r| r.get(0),
        )
    }

    pub(crate) fn keep_report_ack(
        &self,
        key: &str,
        epoch: Option<&str>,
        now: u64,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_report_acks(session_ref,key,restore_epoch,stored_at) VALUES (?1,?2,?3,?4)",
            params![self.session_ref, key, epoch, now as i64],
        )?;
        Ok(())
    }

    /// A drain carries the producer's whole queue. Keys absent from it can never be
    /// retried, so only those keys may be forgotten, independent of queue length or age.
    pub(crate) fn retain_report_acks(
        &self,
        queued: &std::collections::BTreeSet<String>,
    ) -> rusqlite::Result<()> {
        let mut query = self
            .tx
            .prepare("SELECT key FROM harness_runner_report_acks WHERE session_ref=?1")?;
        let keys = query
            .query_map([self.session_ref], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for key in keys.into_iter().filter(|key| !queued.contains(key)) {
            self.tx.execute(
                "DELETE FROM harness_runner_report_acks WHERE session_ref=?1 AND key=?2",
                params![self.session_ref, key],
            )?;
        }
        Ok(())
    }
}
