//! A session's durable spend for `session.head`'s `usage` (the `session_usage` group).
//!
//! Each finished model step a run owns is counted once, the first time the runner
//! stores it under a run, in the same transaction as that store, so a head read never
//! walks history. A step is counted by its message id: entries a later lineage keeps
//! (after a cut) carry the same id and are never counted twice, and a revert never
//! takes spend back. History the runner took in without a run, such as an adopted head's
//! window, was never this runner's spend, so the totals start at the first counted run
//! (`since`).
//!
//! Its own namespace, so an older build that doesn't know these tables still opens the
//! store.
use super::*;
use crate::runner::step_events::RecordedStep;
use cortexkit_role_llm_runner::usage::SessionUsage;

pub(crate) const NAMESPACE: &str = "runner_session_usage";
pub(crate) const VERSION: u32 = 1;

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db
        .migrate(
            NAMESPACE,
            &[cortexkit_store::Migration {
                version: VERSION,
                statements: "CREATE TABLE harness_runner_usage_step (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
        CREATE TABLE harness_runner_session_usage (session_ref TEXT PRIMARY KEY, usage TEXT NOT NULL);",
            }],
        )?
        .store_ahead()
    {
        return Err("runner session usage schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    /// Count the step `raw` records, if it is one, under run `run_id`: once per message
    /// id for the session's lifetime. The message is stored at `ordinal` of `lineage`.
    pub(crate) fn count_step(
        &self,
        lineage: &str,
        ordinal: u64,
        mid: &str,
        run_id: &str,
        raw: &str,
    ) -> rusqlite::Result<()> {
        let value: serde_json::Value = serde_json::from_str(raw)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let facts = self.facts_from_body(mid, &value)?;
        self.count_step_facts(&RecordedStep {
            lineage,
            ordinal,
            mid,
            run_id,
            row: &value,
            facts: &facts,
        })
    }

    /// Count `step`, if it is a finished model step, the first time it is stored under a
    /// run, and stage its live hint with this write.
    pub(super) fn count_step_facts(&self, step: &RecordedStep<'_>) -> rusqlite::Result<()> {
        let facts = step.facts;
        if !facts.step {
            return Ok(());
        }
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_usage_step(session_ref,mid) VALUES (?1,?2)",
            params![self.session_ref, step.mid],
        )?;
        if self.tx.changes() == 0 {
            return Ok(());
        }
        // The step's payer row, matched once, the first time the step is stored. A payer
        // fault never costs the step its record.
        if let Err(error) = self.payer_on_step(step.mid, step.row) {
            tracing::warn!(target: "payer", session = %self.session_ref, %error,
                "a stored step could not be matched to its payer row");
        }
        let mut usage = self
            .session_usage()?
            .unwrap_or_else(|| SessionUsage::new(step.run_id));
        usage.record_step(
            &facts.provider,
            &facts.model,
            facts.variant.as_deref(),
            facts.usage,
        );
        self.tx.execute(
            "INSERT INTO harness_runner_session_usage(session_ref,usage) VALUES (?1,?2)
             ON CONFLICT(session_ref) DO UPDATE SET usage=excluded.usage",
            params![self.session_ref, super::encode(&usage)?],
        )?;
        self.stage_step_hint(step);
        Ok(())
    }

    /// Mark `mid` counted when `earlier` is: the same model step, stored again under a new
    /// id (a Claude Code answer first stored under its content hash, now under its
    /// provider message id), so storing it again counts nothing. The mark under `earlier`
    /// stays, so a message stored later under that id doesn't count the step again
    /// either. Whether `mid` was newly marked.
    pub(crate) fn count_step_as(&self, earlier: &str, mid: &str) -> rusqlite::Result<bool> {
        let marked = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_usage_step(session_ref,mid)
             SELECT session_ref,?3 FROM harness_runner_usage_step WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, earlier, mid],
        )?;
        Ok(marked > 0)
    }

    /// Stage `step`'s live hint (`step.finished.v1`) for the publisher to queue once this
    /// write commits (`Store::transact`); a write with no publisher stages nothing. A
    /// session or run record that can't be read costs the hint, never the step's record.
    fn stage_step_hint(&self, step: &RecordedStep<'_>) {
        let Some(hints) = &self.step_hints else {
            return;
        };
        let Ok(Some(session)) = self.session::<crate::runner::SessionRecord>() else {
            return;
        };
        let run = self
            .run_state::<crate::runner::RunRecord>(step.run_id)
            .ok()
            .flatten();
        if let Some(notice) = crate::runner::step_events::notice(&session, run.as_ref(), step) {
            hints.borrow_mut().push(notice);
        }
    }

    /// The index row of the newest user message the lineage holds (one row, never
    /// history), its body there only when the runner holds it: the caller reads the rest
    /// back from the harness after its transaction.
    pub(crate) fn newest_user_index(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<Option<super::entries::Entry>> {
        self.tx
            .query_row(
                &format!(
                    "SELECT {} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND role='user' ORDER BY ordinal DESC LIMIT 1",
                    super::entries::COLUMNS
                ),
                params![self.session_ref, lineage],
                super::entries::extract,
            )
            .optional()
    }

    /// The session's spend so far, or `None` before its first counted step.
    pub(crate) fn session_usage(&self) -> rusqlite::Result<Option<SessionUsage>> {
        self.tx
            .query_row(
                "SELECT usage FROM harness_runner_session_usage WHERE session_ref=?1",
                params![self.session_ref],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|raw| super::decode(&raw))
            .transpose()
    }
}
