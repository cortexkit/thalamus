//! The newest run to ask for a model step keeps its request guards across restarts.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Facts {
    pub run_id: String,
    pub first_request_seen: bool,
    pub final_step: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RequestLimits {
    pub final_step: bool,
    pub output_capped: bool,
}

impl Tx<'_> {
    pub(crate) fn run_request_facts(&self) -> rusqlite::Result<Option<Facts>> {
        self.tx.query_row(
            "SELECT run_id,first_request_seen,final_step FROM harness_runner_run_request_facts WHERE session_ref=?1",
            [self.session_ref], |row| Ok(Facts { run_id: row.get(0)?, first_request_seen: row.get(1)?, final_step: row.get(2)? }),
        ).optional()
    }

    /// Recover the limits actually answered for this run, not the next step's limits.
    /// The kept step answer encodes the two guards separately, even in older stores.
    pub(crate) fn answered_request_limits(
        &self,
        facts: &Facts,
    ) -> rusqlite::Result<Option<RequestLimits>> {
        use super::entry_codec::opencode2_protocol::{PRE_USER, SURFACE};
        // PRE_USER clears the limit guard but leaves the step answer available for replay.
        let prompted_since: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2 AND stored_at>=facts.stored_at) FROM harness_runner_run_request_facts AS facts WHERE session_ref=?1",
            params![self.session_ref, PRE_USER],
            |row| row.get(0),
        )?;
        if !facts.final_step && prompted_since {
            return Ok(Some(RequestLimits::default()));
        }
        self.tx.query_row(
            "SELECT json_type(answer,'$.limits.final_step') IS 'true', json_type(answer,'$.limits.max_output_tokens') IS 'integer' FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2 AND json_extract(answer,'$.report.run_id')=?3 ORDER BY stored_at DESC, request_id DESC LIMIT 1",
            params![self.session_ref, SURFACE, facts.run_id],
            |row| Ok(RequestLimits { final_step: facts.final_step && row.get::<_, bool>(0)?, output_capped: row.get(1)? }),
        ).optional()
    }

    /// Request facts and the answer that lets the host continue commit together.
    /// An old request's replay cannot replace the facts of a newer run.
    pub(crate) fn keep_run_request_facts(&self, answer: &Value, now: u64) -> rusqlite::Result<()> {
        let Some(run) = answer["report"]["run_id"].as_str() else {
            return Ok(());
        };
        let final_step = answer["limits"]["final_step"] == true;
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
