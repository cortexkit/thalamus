use super::{entries, params, OptionalExtension, Tx};
use crate::payer::report::Report;
use crate::runner::{
    step_events::RecordedStep,
    usage::{stopped, EntryFacts},
};
use crate::sqlite_integer::sql_i64;
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

const STOPPED_RECORD: &str =
    "SELECT facts FROM harness_runner_stopped_step WHERE session_ref=?1 AND mid=?2";

#[derive(Clone, Serialize, Deserialize)]
struct Finalized {
    usage: stopped::Usage,
    provider: String,
    model: String,
    timing: Option<crate::bridge::shim_v4::StepTiming>,
    /// Set for a reply that a stop dropped: the session holds no entry of it, so what its
    /// entry would have told a rebuilt run summary is kept here. An older build ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dropped: Option<Box<Dropped>>,
}

/// The facts of a dropped reply that a run's summary reads from an entry otherwise.
#[derive(Clone, Serialize, Deserialize)]
struct Dropped {
    lineage: String,
    /// The number the reply would have had. The next message stored has it.
    ordinal: u64,
    assistant: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    finish: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
    /// The host's own reply reported every counter, so there is nothing to price it by but
    /// what it reported: the step counts as a reported one, as it does with an entry.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    reported: bool,
}

impl Finalized {
    /// Whether this is a record that a stored reply would have, too. The one of a dropped
    /// reply that reported its own usage exists only for its run's totals.
    fn is_stopped_record(&self) -> bool {
        !self
            .dropped
            .as_ref()
            .is_some_and(|dropped| dropped.reported)
    }

    /// The facts of the dropped reply this is the record of, as its entry's would be read.
    fn dropped_facts(self) -> Option<EntryFacts> {
        let dropped = self.dropped.clone()?;
        let mut facts = EntryFacts::none();
        facts.assistant = dropped.assistant;
        facts.finish = dropped.finish;
        facts.variant = dropped.variant;
        let reported = dropped.reported;
        let mut facts = Tx::apply_stopped_facts(facts, self);
        if reported {
            facts.stopped = None;
        }
        Some(facts)
    }
}

/// The stopped-step records of some messages, read ahead of folding them.
#[derive(Default)]
pub(super) struct StoppedRecords(std::collections::HashMap<String, Finalized>);

impl StoppedRecords {
    /// [`Tx::with_stopped_facts`], from the records read.
    pub(super) fn apply(&self, mid: &str, facts: EntryFacts) -> EntryFacts {
        match self.0.get(mid).filter(|_| can_have_stopped(&facts)) {
            Some(record) => Tx::apply_stopped_facts(facts, record.clone()),
            None => facts,
        }
    }
}

/// Only host assistant steps (including their error rows) can have a stopped record.
fn can_have_stopped(facts: &EntryFacts) -> bool {
    facts.assistant || facts.errored || facts.step
}

impl Tx<'_> {
    /// Add the stopped-step records of `mids` to `records`.
    pub(super) fn stopped_records<'m>(
        &self,
        mids: impl IntoIterator<Item = &'m str>,
        records: &mut StoppedRecords,
    ) -> rusqlite::Result<()> {
        let mut query = self.tx.prepare_cached(STOPPED_RECORD)?;
        for mid in mids {
            let record = query
                .query_row(params![self.session_ref, mid], |row| {
                    super::decode(&row.get::<_, String>(0)?)
                })
                .optional()?;
            if let Some(record) = record {
                records.0.insert(mid.to_owned(), record);
            }
        }
        Ok(())
    }

    /// The facts to count `step` with, its stopped-step record written when it needs one.
    /// `dropped` says that the step's reply is not stored: its record then also keeps what
    /// its run's summary would read from the entry.
    pub(super) fn finalize_stopped_step(
        &self,
        step: &RecordedStep<'_>,
        dropped: bool,
    ) -> rusqlite::Result<EntryFacts> {
        let mut facts = step.facts.clone();
        if !facts.step || facts.completed_step {
            return self.with_stopped_facts(step.mid, facts);
        }
        if let Some(record) = self.stopped_record(step.mid)? {
            return Ok(Self::apply_stopped_facts(facts, record));
        }
        let Some(harness) = self.entry_harness()? else {
            return Ok(facts);
        };
        let report = self
            .stopped_step_report(&harness, step)
            .unwrap_or_else(|error| {
                tracing::warn!(target: "payer", session = %self.session_ref, %error,
                "the stopped step could not read its queued attempt report");
                None
            });
        let reported = if harness == crate::runner::host::CLAUDE_CODE {
            if facts.gateway_usage.is_none() {
                facts.gateway_usage = report.as_ref().and_then(Report::total);
            }
            None
        } else {
            report.as_ref().and_then(Report::total)
        };
        if let Some(report) = &report {
            facts.model.clone_from(&report.model);
            facts.reply_marker |= report
                .provider_response_id
                .as_deref()
                .is_some_and(|id| !id.is_empty());
        }
        let usage = stopped::finalize(&harness, step.row, &facts, reported.as_ref(), || {
            self.stopped_request(&harness, step.lineage, step.ordinal, &facts.model)
                .or_else(|error| {
                    tracing::warn!(target: "runner", session = %self.session_ref, %error,
                    "the stopped step could not read the previous request's history");
                    Ok(None)
                })
        })?;
        let reported = transcript_supplies(&facts, &usage);
        if reported && !dropped {
            return Ok(facts);
        }
        let mut record = Finalized {
            usage,
            provider: facts.provider.clone(),
            model: facts.model.clone(),
            timing: facts.step_timing.clone(),
            dropped: None,
        };
        if dropped {
            record.dropped = Some(Box::new(Dropped {
                lineage: step.lineage.to_owned(),
                ordinal: step.ordinal,
                assistant: facts.assistant,
                finish: facts.finish.clone(),
                variant: facts.variant.clone(),
                reported,
            }));
        }
        let response_id = match harness.as_str() {
            crate::runner::host::PI => step.row["message"]["responseId"].as_str(),
            _ => facts.host_message_id.as_deref(),
        }
        .filter(|id| !id.is_empty());
        let step_ref = match harness.as_str() {
            crate::runner::host::CLAUDE_CODE => facts
                .host_request_id
                .clone()
                .or_else(|| response_id.map(str::to_owned)),
            _ => crate::runner::step_events::harness_step_ref(&harness, step.row, step.mid).ok(),
        };
        self.tx.execute(
            "INSERT INTO harness_runner_stopped_step(session_ref,mid,run_id,request_id,response_id,step_ref,facts)
             VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![self.session_ref, step.mid, step.run_id, facts.host_request_id, response_id, step_ref, super::encode(&record)?],
        )?;
        if reported {
            return Ok(facts);
        }
        Ok(Self::apply_stopped_facts(facts, record))
    }

    /// The dropped replies of run `run_id` on `lineage`, oldest first, each with the number
    /// it would have had.
    fn dropped_records(
        &self,
        lineage: &str,
        run_id: &str,
    ) -> rusqlite::Result<Vec<(u64, Finalized)>> {
        let mut query = self.tx.prepare_cached(
            "SELECT facts FROM harness_runner_stopped_step
             WHERE session_ref=?1 AND run_id=?2 AND json_extract(facts,'$.dropped.lineage')=?3",
        )?;
        let mut records = query
            .query_map(params![self.session_ref, run_id, lineage], |row| {
                super::decode::<Finalized>(&row.get::<_, String>(0)?)
            })?
            .map(|record| {
                record.map(|record| (record.dropped.as_ref().map_or(0, |d| d.ordinal), record))
            })
            .collect::<rusqlite::Result<Vec<_>>>()?;
        records.sort_by_key(|(ordinal, _)| *ordinal);
        Ok(records)
    }

    /// The facts of run `run_id`'s dropped replies on `lineage` numbered up to `through`,
    /// oldest first, for a summary folded again from the entries the line holds.
    pub(super) fn dropped_steps(
        &self,
        lineage: &str,
        run_id: &str,
        through: u64,
    ) -> rusqlite::Result<Vec<EntryFacts>> {
        Ok(self
            .dropped_records(lineage, run_id)?
            .into_iter()
            .filter(|(ordinal, _)| *ordinal <= through)
            .filter_map(|(_, record)| record.dropped_facts())
            .collect())
    }

    /// The line keeps only its entries before `keep_end`: a dropped reply that would have
    /// stood behind them leaves its run's totals, as a removed entry does. One that would
    /// have been the next entry stays, since everything before it does.
    pub(super) fn cut_dropped_steps(&self, lineage: &str, keep_end: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_stopped_step SET facts=json_remove(facts,'$.dropped')
             WHERE session_ref=?1 AND json_extract(facts,'$.dropped.lineage')=?2
               AND json_extract(facts,'$.dropped.ordinal')>?3",
            params![self.session_ref, lineage, sql_i64(keep_end)?],
        )?;
        Ok(())
    }

    /// Line `new` is a copy of line `old`, run totals included, and takes its place.
    pub(super) fn rename_dropped_line(&self, old: &str, new: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_stopped_step SET facts=json_set(facts,'$.dropped.lineage',?3)
             WHERE session_ref=?1 AND json_extract(facts,'$.dropped.lineage')=?2",
            params![self.session_ref, old, new],
        )?;
        Ok(())
    }

    /// The session moved from line `old` to line `new`, whose entries keep their numbers:
    /// the dropped replies of the runs that went along stay in those runs' totals.
    pub(in crate::runner) fn move_dropped_steps(
        &self,
        old: &str,
        new: &str,
    ) -> rusqlite::Result<()> {
        let end = self.entry_catalog(new)?.end;
        self.cut_dropped_steps(old, end)?;
        let runs = self
            .tx
            .prepare(
                "SELECT DISTINCT run_id FROM harness_runner_stopped_step
                 WHERE session_ref=?1 AND json_extract(facts,'$.dropped.lineage')=?2",
            )?
            .query_map(params![self.session_ref, old], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        self.rename_dropped_line(old, new)?;
        for run in runs {
            // A run none of whose entries went along has no totals on the new line.
            if let Some(mut summary) = self.run_facts(new, &run)? {
                for facts in self.dropped_steps(new, &run, end)? {
                    summary.fold_dropped(&facts);
                }
                self.put_run_facts(new, &run, &summary)?;
            }
        }
        Ok(())
    }

    fn stopped_record(&self, mid: &str) -> rusqlite::Result<Option<Finalized>> {
        self.tx
            .query_row(STOPPED_RECORD, params![self.session_ref, mid], |row| {
                super::decode(&row.get::<_, String>(0)?)
            })
            .optional()
            .map(|record| record.filter(Finalized::is_stopped_record))
    }

    pub(super) fn stopped_usage_by_ref(
        &self,
        step_ref: &str,
    ) -> rusqlite::Result<Option<stopped::Usage>> {
        self.tx.query_row(
            "SELECT facts FROM harness_runner_stopped_step WHERE session_ref=?1 AND step_ref=?2",
            params![self.session_ref, step_ref], |row| super::decode::<Finalized>(&row.get::<_, String>(0)?),
        ).optional().map(|record| record.filter(Finalized::is_stopped_record).map(|r| r.usage))
    }

    pub(super) fn with_stopped_facts(
        &self,
        mid: &str,
        facts: EntryFacts,
    ) -> rusqlite::Result<EntryFacts> {
        if !can_have_stopped(&facts) {
            return Ok(facts);
        }
        match self.stopped_record(mid)? {
            Some(record) => Ok(Self::apply_stopped_facts(facts, record)),
            None => Ok(facts),
        }
    }

    fn apply_stopped_facts(mut facts: EntryFacts, record: Finalized) -> EntryFacts {
        facts.step = true;
        facts.completed_step = false;
        facts.errored = true;
        facts.step_timing = record.timing;
        facts.usage = stopped::step_counts(&record.usage.counts());
        facts.stopped = Some(record.usage);
        facts.provider = record.provider;
        facts.model = record.model;
        facts
    }

    pub(super) fn stopped_request(
        &self,
        harness: &str,
        lineage: &str,
        ordinal: u64,
        model: &str,
    ) -> rusqlite::Result<Option<stopped::Request>> {
        let mut query = self.tx.prepare(&format!(
            "SELECT {} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 ORDER BY ordinal DESC",
            entries::COLUMNS,
        ))?;
        let tokenizer = stopped::Tokenizer::new(model);
        let mut appended = 0u64;
        let rows = query.query_map(
            params![self.session_ref, lineage, sql_i64(ordinal)?],
            entries::extract,
        )?;
        for row in rows {
            let Some(entry) = self.hydrate_one(Some(row?))? else {
                continue;
            };
            let row = serde_json::from_str(&entry.raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            appended = appended.saturating_add(
                stopped::Content::new(harness, &row, false)
                    .count(&tokenizer, false)
                    .unwrap_or(0),
            );
            if entry.role == "assistant" {
                let facts = self.facts_from_body(&entry.mid, &row)?;
                if facts.completed_step {
                    let usage = facts.usage;
                    return Ok(Some(stopped::Request {
                        previous: usage
                            .input_tokens
                            .unwrap_or(0)
                            .saturating_add(usage.cached_input_tokens.unwrap_or(0))
                            .saturating_add(usage.cache_write_tokens.unwrap_or(0)),
                        cache_read: usage.cached_input_tokens.unwrap_or(0) > 0,
                        appended,
                    }));
                }
            }
        }
        Ok(None)
    }

    /// Keep the native reply's identity so a later report for the same provider response
    /// cannot create another bill after the fork's flight has been removed.
    pub(super) fn remember_fork_cut(
        &self,
        mid: &str,
        run_id: &str,
        row: &crate::payer::report::Row,
        usage: stopped::Usage,
    ) -> rusqlite::Result<()> {
        let record = Finalized {
            usage,
            provider: row.provider.clone(),
            model: row.model.clone(),
            timing: None,
            dropped: None,
        };
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_stopped_step
             (session_ref,mid,run_id,response_id,step_ref,facts) VALUES (?1,?2,?3,?4,?2,?5)",
            params![
                self.session_ref,
                mid,
                run_id,
                row.provider_response_id,
                super::encode(&record)?
            ],
        )?;
        Ok(())
    }

    pub(super) fn billed_fork_cut(&self, response_id: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_stopped_step WHERE session_ref=?1 AND response_id=?2)",
            params![self.session_ref, response_id],
            |row| row.get(0),
        )
    }

    pub(super) fn claude_stopped_for_report(
        &self,
        report: &Report,
    ) -> rusqlite::Result<Option<(String, String, stopped::Usage)>> {
        let matched: Option<(String, String, String)> = self
            .tx
            .query_row(
                "SELECT run_id, step_ref, facts FROM harness_runner_stopped_step
             WHERE session_ref=?1 AND step_ref IS NOT NULL AND (request_id=?2 OR response_id=?3)
             ORDER BY (request_id IS ?2) DESC LIMIT 1",
                params![
                    self.session_ref,
                    report.provider_request_id,
                    report.provider_response_id
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        matched
            .map(|(run_id, step_ref, raw)| {
                let record: Finalized = super::decode(&raw)?;
                Ok(record
                    .is_stopped_record()
                    .then_some((run_id, step_ref, record.usage)))
            })
            .transpose()
            .map(Option::flatten)
    }

    /// Whether the run's last step stopped after its provider began the reply, so its spend
    /// hold must not be released as unspent: the step's estimated counters reach the
    /// billing row, where the Spending Tracker prices it against the hold.
    pub(in crate::runner) fn last_step_stopped_after_reply(
        &self,
        lineage: &str,
        run_id: &str,
    ) -> rusqlite::Result<bool> {
        // A stop that drops a reply ends its run, so no stored step comes after it.
        if let Some((_, dropped)) = self.dropped_records(lineage, run_id)?.pop() {
            return Ok(dropped.is_stopped_record() && dropped.usage.reply_began);
        }
        let newest = self.tx.query_row(
            "SELECT MAX(entry.ordinal) FROM harness_runner_entry AS entry
             JOIN harness_runner_stopped_step AS stopped USING(session_ref, mid)
             WHERE entry.session_ref=?1 AND entry.lineage=?2 AND entry.run_id=?3 AND stopped.run_id=?3",
            params![self.session_ref, lineage, run_id], |row| row.get::<_, Option<i64>>(0),
        )?;
        let Some(newest) = newest else {
            return Ok(false);
        };
        let mut query = self.tx.prepare(&format!(
            "SELECT {} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id=?3
             AND ordinal>=?4 AND role='assistant' ORDER BY ordinal DESC",
            entries::COLUMNS,
        ))?;
        let rows = query.query_map(
            params![self.session_ref, lineage, run_id, newest],
            entries::extract,
        )?;
        for row in rows {
            let row = row?;
            if let Some(record) = self.stopped_record(&row.mid)? {
                return Ok(record.usage.reply_began);
            }
            if let Some(row) = self.hydrate_one(Some(row))? {
                let value = serde_json::from_str(&row.raw)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                if self.facts_from_body(&row.mid, &value)?.step {
                    return Ok(false);
                }
            }
        }
        Ok(false)
    }
}

/// Whether the stored entry already reports every counter `usage` carries, with none
/// estimated. A provider that refuses a reply part-way sends its whole usage with the
/// refusal, and the host stores it: the transcript then supplies the step's usage, as for
/// a completed step, and there is no stopped step to record.
fn transcript_supplies(facts: &EntryFacts, usage: &stopped::Usage) -> bool {
    if usage.estimated().is_some() {
        return false;
    }
    let counts = stopped::step_counts(&usage.counts());
    let stored = &facts.usage;
    stored.input_tokens.is_some()
        && stored.output_tokens.is_some()
        && stored.input_tokens == counts.input_tokens
        && stored.output_tokens == counts.output_tokens
        && stored.cached_input_tokens == counts.cached_input_tokens
        && stored.cache_write_tokens == counts.cache_write_tokens
        && stored.reasoning_tokens == counts.reasoning_tokens
}
