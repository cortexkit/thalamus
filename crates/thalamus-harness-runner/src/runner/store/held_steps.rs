use super::{decode, encode, params, OptionalExtension, Tx};
use crate::runner::step_events::{step_key, RecordedStep};
use cortexkit_role_llm_runner::run::StepUsage;
use serde::{Deserialize, Serialize};
use thalamus_harness::ledger::RunModel;

#[derive(Deserialize, Serialize)]
struct StoredUsage {
    input_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
    output_tokens: Option<u64>,
    reasoning_tokens: Option<u64>,
}

impl From<StepUsage> for StoredUsage {
    fn from(usage: StepUsage) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            cached_input_tokens: usage.cached_input_tokens,
            cache_write_tokens: usage.cache_write_tokens,
            output_tokens: usage.output_tokens,
            reasoning_tokens: usage.reasoning_tokens,
        }
    }
}

impl From<StoredUsage> for StepUsage {
    fn from(stored: StoredUsage) -> Self {
        let mut usage = Self::unreported();
        usage.input_tokens = stored.input_tokens;
        usage.cached_input_tokens = stored.cached_input_tokens;
        usage.cache_write_tokens = stored.cache_write_tokens;
        usage.output_tokens = stored.output_tokens;
        usage.reasoning_tokens = stored.reasoning_tokens;
        usage
    }
}

/// Owned facts from the check's store snapshot, so the rate lookup needs no lock.
pub struct HeldStepUsage {
    pub provider: String,
    pub model: String,
    pub usage: StepUsage,
}

impl HeldStepUsage {
    /// `tokens` of uncached input for `model`, and no output.
    pub fn of_input(model: &RunModel, tokens: u64) -> Self {
        let mut usage = StepUsage::unreported();
        usage.input_tokens = Some(tokens);
        usage.output_tokens = Some(0);
        Self {
            provider: model.provider.clone(),
            model: model.model.clone(),
            usage,
        }
    }
}

impl Tx<'_> {
    pub(super) fn held_step_placement(
        &self,
        mid: &str,
    ) -> rusqlite::Result<Option<(String, String)>> {
        self.tx
            .prepare_cached(
                "SELECT run_id, admission_id FROM harness_runner_held_step WHERE session_ref=?1 AND mid=?2",
            )?
            .query_row(params![self.session_ref, mid], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()
    }

    pub(super) fn held_step_placement_by_ref(
        &self,
        step_ref: &str,
    ) -> rusqlite::Result<Option<(String, String)>> {
        self.tx
            .prepare_cached(
                "SELECT run_id, admission_id FROM harness_runner_held_step WHERE session_ref=?1 AND step_ref=?2
                 GROUP BY step_ref HAVING COUNT(*)=1",
            )?
            .query_row(params![self.session_ref, step_ref], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()
    }

    pub(super) fn record_held_step(&self, step: &RecordedStep<'_>) -> rusqlite::Result<()> {
        let admission_id: Option<String> = self
            .tx
            .prepare_cached(
                "WITH next(number) AS (
                     SELECT 1+COALESCE(MAX(step_number),0) FROM harness_runner_held_step
                     WHERE session_ref=?1 AND run_id=?2
                 )
                 SELECT COALESCE(
                     (SELECT h.value FROM json_each(json_extract(summary,'$.spend_checks.key_retirements')) h
                      WHERE CAST(h.key AS INTEGER) > next.number ORDER BY CAST(h.key AS INTEGER) LIMIT 1),
                     json_extract(summary,'$.budget_hold.admission_id'))
                 FROM harness_runner_run, next WHERE session_ref=?1 AND run_id=?2",
            )?
            .query_row(params![self.session_ref, step.run_id], |row| row.get(0))
            .optional()?
            .flatten();
        let Some(admission_id) = admission_id else {
            return Ok(());
        };
        let step_ref = self
            .entry_harness()?
            .and_then(|harness| step_key(&harness, step, true).ok());
        // Both the check ordinal and the stored step number pause while there is no hold.
        // They do not restart at a replacement or re-acquisition: routing may use the
        // original admission again, and the check ID must not repeat under that admission.
        self.tx.prepare_cached(
            "INSERT INTO harness_runner_held_step
                (session_ref, mid, step_ref, run_id, step_number, provider, model, usage, admission_id)
             VALUES (?1, ?2, ?3, ?4, 1 + COALESCE((SELECT MAX(step_number)
                     FROM harness_runner_held_step WHERE session_ref=?1 AND run_id=?4), 0),
                     ?5, ?6, ?7, ?8)",
        )?.execute(params![
            self.session_ref, step.mid, step_ref, step.run_id, step.facts.provider,
            step.facts.model, encode(&StoredUsage::from(step.facts.usage))?, admission_id,
        ])?;
        Ok(())
    }

    /// Keep a fork child's native reply attached to the admission even if its billing
    /// report arrives after the ask has stopped owning the hold.
    pub(super) fn record_fork_held_step(
        &self,
        mid: &str,
        run_id: &str,
        ordinal: usize,
        row: &serde_json::Value,
        admission_id: &str,
    ) -> rusqlite::Result<()> {
        let ordinal = i64::try_from(ordinal).map_err(|_| rusqlite::Error::InvalidQuery)?;
        self.tx.prepare_cached(
            "INSERT OR IGNORE INTO harness_runner_held_step
                (session_ref, mid, step_ref, run_id, step_number, provider, model, usage, admission_id)
             VALUES (?1, ?2, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )?.execute(params![
            self.session_ref, mid, run_id, ordinal,
            row["model"]["providerID"].as_str().unwrap_or_default(),
            row["model"]["id"].as_str().unwrap_or_default(),
            encode(&StoredUsage::from(crate::runner::usage::step(row)))?, admission_id,
        ])?;
        Ok(())
    }

    /// Fetch n-1 only if it is the newest stored step in this snapshot. Selecting any
    /// earlier record would let a late step fill the gap for the wrong check ordinal.
    pub fn previous_held_step(
        &self,
        run_id: &str,
        check_ordinal: u64,
    ) -> rusqlite::Result<Option<HeldStepUsage>> {
        let Some(previous) = check_ordinal.checked_sub(1).filter(|n| *n != 0) else {
            return Ok(None);
        };
        let Ok(previous) = i64::try_from(previous) else {
            return Ok(None);
        };
        self.tx
            .prepare_cached(
                "SELECT provider, model, usage FROM (
                     SELECT step_number, provider, model, usage FROM harness_runner_held_step
                     WHERE session_ref=?1 AND run_id=?2 ORDER BY step_number DESC LIMIT 1
                 ) WHERE step_number=?3",
            )?
            .query_row(params![self.session_ref, run_id, previous], |row| {
                Ok(HeldStepUsage {
                    provider: row.get(0)?,
                    model: row.get(1)?,
                    usage: decode::<StoredUsage>(&row.get::<_, String>(2)?)?.into(),
                })
            })
            .optional()
    }
}
