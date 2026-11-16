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

#[cfg(test)]
mod tests;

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
        // A finished answer of the run: whatever the relay learned before about the run's
        // account no longer explains how the run ends.
        if facts.completed_step {
            self.answered_runs
                .borrow_mut()
                .insert(step.run_id.to_owned());
        }
        // Match before the hint is staged. On OpenCode 2 and on Pi a report already
        // queued is matched here, so the hint can carry its cache facts. A report that
        // arrives after this write is matched later (Pi, by the provider response id) or
        // left queued (OpenCode 2) and is not put on the hint: the hint is not held for
        // the report, and not republished when the report arrives. A payer fault never
        // costs the step its record.
        let cache = match self.payer_on_step(step.mid, step.row) {
            Ok(cache) => cache,
            Err(error) => {
                tracing::warn!(target: "payer", session = %self.session_ref, %error,
                    "a stored step could not be matched to its payer row");
                super::payer_queue::StepCache::NoReport
            }
        };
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
        self.stage_step_hint(step, &cache);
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
    /// `cache` is what the payer match knew when this write stored the step.
    fn stage_step_hint(&self, step: &RecordedStep<'_>, cache: &super::payer_queue::StepCache) {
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
        let mut causes = hints
            .causes
            .of(self.session_ref, step.run_id, step.lineage, step.ordinal)
            .unwrap_or_else(|| self.unasked_step_causes(&session).unwrap_or_default());
        causes.account_ref = hints
            .routing
            .as_ref()
            .and_then(|relay| {
                relay.run_choice(
                    self.session_ref,
                    step.run_id,
                    &step.facts.provider,
                    &step.facts.model,
                )
            })
            .map(|choice| {
                cortexkit_role_llm_runner::step_events::account_ref(
                    &choice.account_id,
                    &choice.credential_id,
                )
            });
        if let Some(notice) = crate::runner::step_events::notice_with_switches(
            &session,
            run.as_ref(),
            step,
            cache.facts(),
            hints.message_id,
            hints.claude_code_step_key,
            causes,
        ) {
            hints
                .pending
                .borrow_mut()
                .push(crate::runner::step_events::StagedHint {
                    notice,
                    missing_cache: cache.missing(),
                });
        }
    }

    fn unasked_step_causes(
        &self,
        session: &crate::runner::SessionRecord,
    ) -> rusqlite::Result<crate::runner::step_events::causes::Facts> {
        use crate::runner::step_events::causes::{digests, Facts};

        // These hosts ask before changing their request surface, view or floor. An
        // unasked step therefore uses the applied session state, even in a new run.
        // Claude Code's gateway sees the actual requests; never infer its facts here.
        if !matches!(
            session.harness.as_str(),
            crate::opencode2::HARNESS | crate::pi_head::HARNESS
        ) {
            return Ok(Facts::default());
        }
        let surface = crate::runner::session_change::surface(session);
        let (tools_digest, system_digest) = digests(
            surface["system_text"].as_str().unwrap_or_default(),
            &surface["tools"],
        );
        let view: Option<u64> = self
            .tx
            .query_row(
                "SELECT json_extract(views, '$.applied.version') FROM runner_compaction_session WHERE session_ref=?1",
                [self.session_ref],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        Ok(Facts {
            view_version: Some(view.unwrap_or(0)),
            tools_digest: Some(tools_digest),
            system_digest: Some(system_digest),
            signed_floor: self.signed_floor()?.map(|floor| floor.through_mid),
            ..Facts::default()
        })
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
