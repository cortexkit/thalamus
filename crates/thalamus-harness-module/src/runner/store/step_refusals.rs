//! Pending model-step refusals survive until observation commits their run's end.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_step_refusals";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_step_refusals (session_ref TEXT PRIMARY KEY, run_id TEXT NOT NULL, reason TEXT NOT NULL, stored_at INTEGER NOT NULL) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner step-refusals schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    pub(crate) fn step_refusal(&self) -> rusqlite::Result<Option<super::super::StepRefusal>> {
        self.tx
            .query_row(
                "SELECT run_id, reason FROM harness_runner_step_refusals WHERE session_ref=?1",
                [self.session_ref],
                |r| {
                    Ok(super::super::StepRefusal {
                        run_id: r.get(0)?,
                        reason: r.get(1)?,
                    })
                },
            )
            .optional()
    }

    pub(crate) fn set_step_refusal(
        &self,
        refusal: Option<&super::super::StepRefusal>,
        now: u64,
    ) -> rusqlite::Result<()> {
        if let Some(refusal) = refusal {
            self.tx.execute(
                "INSERT OR REPLACE INTO harness_runner_step_refusals(session_ref,run_id,reason,stored_at) VALUES (?1,?2,?3,?4)",
                params![self.session_ref, refusal.run_id, refusal.reason, now as i64],
            )?;
        } else {
            self.tx.execute(
                "DELETE FROM harness_runner_step_refusals WHERE session_ref=?1",
                [self.session_ref],
            )?;
        }
        Ok(())
    }
}
