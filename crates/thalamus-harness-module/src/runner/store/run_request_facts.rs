//! The newest run to ask for a model step keeps its request guards across restarts.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_run_request_facts";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_run_request_facts (session_ref TEXT PRIMARY KEY NOT NULL, run_id TEXT NOT NULL, first_request_seen INTEGER NOT NULL, final_step INTEGER NOT NULL, stored_at INTEGER NOT NULL);",
}];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Facts {
    pub run_id: String,
    pub first_request_seen: bool,
    pub final_step: bool,
}

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner run-request facts schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    pub(crate) fn run_request_facts(&self) -> rusqlite::Result<Option<Facts>> {
        self.tx.query_row(
            "SELECT run_id,first_request_seen,final_step FROM harness_runner_run_request_facts WHERE session_ref=?1",
            [self.session_ref], |row| Ok(Facts { run_id: row.get(0)?, first_request_seen: row.get(1)?, final_step: row.get(2)? }),
        ).optional()
    }

    /// Request facts and the answer that lets the host continue commit together.
    /// An old request's replay cannot replace the facts of a newer run.
    pub(crate) fn keep_run_request_facts(&self, answer: &Value, now: u64) -> rusqlite::Result<()> {
        let Some(run) = answer["report"]["run_id"].as_str() else {
            return Ok(());
        };
        let final_step = answer["limits"]["final_step"] == true
            || answer["limits"]["max_output_tokens"].is_u64();
        self.tx.execute(
            "INSERT INTO harness_runner_run_request_facts(session_ref,run_id,first_request_seen,final_step,stored_at) SELECT ?1,?2,1,?3,?4 WHERE EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2) ON CONFLICT(session_ref) DO UPDATE SET run_id=excluded.run_id,first_request_seen=1,final_step=excluded.final_step,stored_at=excluded.stored_at WHERE harness_runner_run_request_facts.run_id=excluded.run_id OR (SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=excluded.run_id)>COALESCE((SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=harness_runner_run_request_facts.run_id),-1)",
            params![self.session_ref, run, final_step, now as i64],
        )?;
        Ok(())
    }

    pub(crate) fn clear_final_request_fact(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_run_request_facts SET final_step=0 WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }
}
