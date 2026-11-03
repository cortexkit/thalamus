//! The sessions this store held before the runner moved to llm-runner 0.8. Their
//! records number messages from 0 and carry history lines 0.8 no longer has, and
//! sessions enter 0.8 only by moving in or starting fresh, so each one is retired at the
//! first start of a 0.8 build (`Runner::cut_over`). The migration that adds this
//! namespace lists them as it runs: the store it upgrades is the one being cut over,
//! and a store created by a 0.8 build lists nothing. A copy restored from before the
//! cutover runs the migration again and lists its own sessions.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_contract";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements:
        "CREATE TABLE harness_runner_pre_0_8 (session_ref TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;
INSERT INTO harness_runner_pre_0_8 SELECT session_ref FROM harness_runner_session;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner contract schema ahead".into());
    }
    Ok(())
}

impl Store {
    /// The sessions still to retire because they predate llm-runner 0.8.
    pub(crate) fn pre_contract_sessions(&self) -> Result<Vec<String>, Error> {
        Ok(self.db.with_conn(|c| {
            let mut query =
                c.prepare("SELECT session_ref FROM harness_runner_pre_0_8 ORDER BY session_ref")?;
            let refs = query
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(refs)
        })?)
    }

    /// `session_ref` is retired; the cutover is done with it.
    pub(crate) fn forget_pre_contract(&self, session_ref: &str) -> Result<(), Error> {
        Ok(self.db.with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_pre_0_8 WHERE session_ref=?1",
                [session_ref],
            )
            .map(|_| ())
        })?)
    }
}
