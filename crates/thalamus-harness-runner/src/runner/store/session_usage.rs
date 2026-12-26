//! A session's durable spend for `session.head`'s `usage` (the `session_usage` group).
//!
//! Each finished model step a run owns is counted once, the first time the runner
//! stores it under a run, in the same transaction as that store, so a head read never
//! walks history. A step is counted by its message id: entries a later lineage keeps
//! (after a cut) carry the same id and are never counted twice, and a revert never
//! takes spend back. History the runner took in without a run, such as an adopted head's
//! window, was never this runner's spend, so the totals start at the first counted run
//! (`since`). Nor were the replies that a change of harness brought along: they name the run
//! that wrote them, and were counted where it ran.
//!
//! Its own namespace, so an older build that doesn't know these tables still opens the
//! store.
use super::*;
use crate::runner::step_events::RecordedStep;
use crate::sqlite_integer::{read_optional_u64, sql_i64};
use cortexkit_role_llm_runner::usage::SessionUsage;

#[cfg(test)]
mod tests;

impl Tx<'_> {
    /// Count the step `raw` records, if it is one, under run `run_id`: once per message
    /// id for the session's lifetime. The message is stored at `ordinal` of `lineage`.
    pub fn count_step(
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
        self.count_step_as_kept(step, false).map(drop)
    }

    /// [`Self::count_step_facts`] for a step whose reply a stop dropped, so that no entry of
    /// it is stored. Answers the facts to count in the run's totals, or `None` for a reply
    /// that was counted before.
    pub(super) fn count_dropped_step(
        &self,
        step: &RecordedStep<'_>,
    ) -> rusqlite::Result<Option<crate::runner::usage::EntryFacts>> {
        self.count_step_as_kept(step, true)
    }

    fn count_step_as_kept(
        &self,
        step: &RecordedStep<'_>,
        dropped: bool,
    ) -> rusqlite::Result<Option<crate::runner::usage::EntryFacts>> {
        if !step.facts.step {
            return Ok(Some(step.facts.clone()));
        }
        if self.brought_run(step.mid)?.as_deref() == Some(step.run_id) {
            return Ok(None);
        }
        self.tx
            .prepare_cached(
                "INSERT OR IGNORE INTO harness_runner_usage_step(session_ref,mid) VALUES (?1,?2)",
            )?
            .execute(params![self.session_ref, step.mid])?;
        if self.tx.changes() == 0 {
            return Ok(None);
        }
        let facts = if step.facts.completed_step {
            step.facts.clone()
        } else {
            self.finalize_stopped_step(step, dropped)?
        };
        let step = RecordedStep {
            facts: &facts,
            ..*step
        };
        self.record_held_step(&step)?;
        if let Some(mid) = step.reply_mid() {
            // Counted steps on the live stream don't supply this reference. Match the
            // stored entry and its run before keeping its id, even on an attribution repair.
            self.tx.prepare_cached(
                "UPDATE harness_runner_run
                 SET record=json_set(record,'$.first_reply',?3),
                     summary=json_set(summary,'$.first_reply',?3)
                 WHERE session_ref=?1 AND run_id=?2 AND json_extract(summary,'$.first_reply') IS NULL
                   AND EXISTS (SELECT 1 FROM harness_runner_entry
                       WHERE session_ref=?1 AND lineage=?4 AND ordinal=?5
                         AND mid=?3 AND run_id=?2 AND origin='host')",
            )?.execute(params![self.session_ref, step.run_id, mid, step.lineage, sql_i64(step.ordinal)?])?;
        }
        let ended = facts.finished_at();
        self.finished_steps
            .borrow_mut()
            .entry((
                step.run_id.to_owned(),
                facts.provider.clone(),
                facts.model.clone(),
                facts.completed_step,
            ))
            .and_modify(|newest| *newest = ended.max(*newest))
            .or_insert(ended);
        // Match before the hint is staged. On OpenCode 2 and on Pi a report already
        // queued is matched here, so the hint can carry its cache facts. A report that
        // arrives after this write is matched later (Pi, by the provider response id) or
        // left queued (OpenCode 2) and is not put on the hint: the hint is not held for
        // the report, and not republished when the report arrives. A payer fault never
        // costs the step its record.
        let cache = match self.payer_on_recorded_step(&step) {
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
        crate::runner::usage::stopped::record(&mut usage.totals, &facts);
        self.tx
            .prepare_cached(
                "INSERT INTO harness_runner_session_usage(session_ref,usage) VALUES (?1,?2)
             ON CONFLICT(session_ref) DO UPDATE SET usage=excluded.usage",
            )?
            .execute(params![self.session_ref, super::encode(&usage)?])?;
        self.stage_step_hint(&step, &cache);
        Ok(Some(facts))
    }

    /// Mark `mid` counted when `earlier` is: the same model step, stored again under a new
    /// id (a Claude Code answer first stored under its content hash, now under its
    /// provider message id), so storing it again counts nothing. The mark under `earlier`
    /// stays, so a message stored later under that id doesn't count the step again
    /// either. If this was the run's first reply, its reference follows the stored entry
    /// to the id readers now see. Returns whether `mid` was newly marked.
    pub(crate) fn count_step_as(
        &self,
        earlier: &str,
        mid: &str,
        run: Option<&str>,
    ) -> rusqlite::Result<bool> {
        let marked = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_usage_step(session_ref,mid)
             SELECT session_ref,?3 FROM harness_runner_usage_step WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, earlier, mid],
        )?;
        if let Some(run) = run {
            self.tx
                .prepare_cached(
                    "UPDATE harness_runner_run
                 SET record=json_set(record,'$.first_reply',?3),
                     summary=json_set(summary,'$.first_reply',?3)
                 WHERE session_ref=?1 AND run_id=?4 AND json_extract(summary,'$.first_reply')=?2",
                )?
                .execute(params![self.session_ref, earlier, mid, run])?;
        }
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
        let Ok(Some(hinted)) = self.hinted_session() else {
            return;
        };
        let session = &hinted.session;
        let run = self
            .run_state::<crate::runner::RunRecord>(step.run_id)
            .ok()
            .flatten();
        let mut causes = hints
            .causes
            .of(self.session_ref, step.run_id, step.lineage, step.ordinal)
            .unwrap_or_else(|| self.unasked_step_causes(&hinted).unwrap_or_default());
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
        let (cache_facts, missing_cache) = if session.harness == crate::runner::host::CLAUDE_CODE {
            // An unreadable run is not proof the run used Claude Code's default policy.
            let report = run.as_ref().and_then(|run| {
                hints
                    .cache_policy
                    .claude_code_step_report(self.session_ref, run.cache.as_ref())
            });
            (report, None)
        } else {
            cache.for_hint(hints.cache_chain)
        };
        if let Some(notice) = crate::runner::step_events::notice_with_switches(
            session,
            run.as_ref(),
            step,
            cache_facts,
            hints.message_id,
            hints.claude_code_step_key,
            causes,
        ) {
            hints
                .pending
                .borrow_mut()
                .push(crate::runner::step_events::StagedHint {
                    notice,
                    missing_cache,
                });
        }
    }

    /// The session's record for a step's hint. A batch can store hundreds of steps, and
    /// the record only changes when its row's text does, which names the record's large
    /// members by their digests: the same text is not decoded again.
    fn hinted_session(&self) -> rusqlite::Result<Option<std::rc::Rc<super::HintedSession>>> {
        let raw: Option<String> = self
            .tx
            .prepare_cached("SELECT record FROM harness_runner_session WHERE session_ref=?1")?
            .query_row([self.session_ref], |row| row.get(0))
            .optional()?;
        let Some(raw) = raw else {
            return Ok(None);
        };
        if let Some(kept) = self
            .hinted_session
            .borrow()
            .as_ref()
            .filter(|kept| kept.raw == raw)
        {
            return Ok(Some(kept.clone()));
        }
        let hinted = std::rc::Rc::new(super::HintedSession {
            session: self.decode_row(&raw)?,
            raw,
            surface: Default::default(),
        });
        self.hinted_session.replace(Some(hinted.clone()));
        Ok(Some(hinted))
    }

    fn unasked_step_causes(
        &self,
        hinted: &super::HintedSession,
    ) -> rusqlite::Result<crate::runner::step_events::causes::Facts> {
        use crate::runner::step_events::causes::{digests, Facts};
        let session = &hinted.session;

        // These hosts ask before changing their request surface, view or floor. An
        // unasked step therefore uses the applied session state, even in a new run.
        // Claude Code's gateway sees the actual requests; never infer its facts here.
        if !matches!(
            session.harness.as_str(),
            crate::runner::host::OPENCODE2 | crate::runner::host::PI
        ) {
            return Ok(Facts::default());
        }
        let (tools_digest, system_digest) = hinted
            .surface
            .get_or_init(|| {
                let surface = crate::runner::session_change::surface(session);
                digests(
                    surface["system_text"].as_str().unwrap_or_default(),
                    &surface["tools"],
                )
            })
            .clone();
        let view: Option<u64> = self
            .tx
            .prepare_cached("SELECT json_extract(views, '$.applied.version') FROM runner_compaction_session WHERE session_ref=?1")?
                .query_row([self.session_ref],
                |row| read_optional_u64(row, 0),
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
    pub fn session_usage(&self) -> rusqlite::Result<Option<SessionUsage>> {
        self.tx
            .prepare_cached("SELECT usage FROM harness_runner_session_usage WHERE session_ref=?1")?
            .query_row(params![self.session_ref], |row| row.get::<_, String>(0))
            .optional()?
            .map(|raw| super::decode(&raw))
            .transpose()
    }
}
