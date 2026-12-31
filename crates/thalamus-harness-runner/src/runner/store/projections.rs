//! Per-run facts and small indexes kept beside the immutable entries, so status, result,
//! page and tool-result readers answer from them instead of parsing the transcript.
//!
//! Every fact here is written in the same transaction as the entry rows it describes:
//! `append_entries` folds each new attributed entry into its run's summary, and a
//! change of an older entry's run (a late delivery receipt, say) rebuilds the summaries
//! of exactly the runs that gained or lost it. A summary records the last ordinal it
//! folded, so a replayed append can never count an entry twice.
use super::{entries::*, params, OptionalExtension, Tx};
use crate::runner::usage::EntryFacts;
use crate::sqlite_integer::{optional_sql_i64, read_optional_u64, read_u64, sql_i64};
use cortexkit_role_llm_runner::run::RunUsage;
use std::collections::BTreeMap;

/// One run's stored summary in one lineage.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunFacts {
    /// Token usage of the run's finished model steps, in ordinal order.
    pub usage: RunUsage,
    /// The prompt of the newest finished main request, not the run's accumulated spend.
    pub(in crate::runner) last_main_prompt: Option<MainPrompt>,
    /// Finished, error-free answers: what the step limit counts.
    pub completed_steps: u64,
    pub start: Option<u64>,
    /// The run's newest entry of any role.
    pub last_entry: Option<u64>,
    /// The run's newest assistant entry without an error: the answer a completed run
    /// reports. A step OpenCode records as aborted or failed after the run has already
    /// completed (the step past a step limit, refused) never replaces it.
    pub final_assistant: Option<u64>,
    /// How the run's newest assistant entry finished, error or not.
    pub final_finish: Option<String>,
    /// The last ordinal folded in.
    pub through: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(in crate::runner) struct MainPrompt {
    pub ordinal: u64,
    input: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
}

impl MainPrompt {
    pub(in crate::runner) fn tokens(self) -> Option<u64> {
        self.input
            .or(self.cache_read)
            .or(self.cache_write)
            .map(|_| {
                self.input
                    .unwrap_or(0)
                    .saturating_add(self.cache_read.unwrap_or(0))
                    .saturating_add(self.cache_write.unwrap_or(0))
            })
    }
}

// Keep the totals at their existing keys so an older reader can still decode the summary.
#[derive(serde::Serialize, serde::Deserialize)]
struct ProjectedUsage<T> {
    #[serde(flatten)]
    totals: T,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_main_prompt: Option<MainPrompt>,
}

impl RunFacts {
    pub(super) fn fold(&mut self, ordinal: u64, facts: EntryFacts) {
        if self.through.is_some_and(|through| ordinal <= through) {
            return;
        }
        self.through = Some(ordinal);
        self.start.get_or_insert(ordinal);
        self.last_entry = Some(ordinal);
        crate::runner::usage::stopped::record(&mut self.usage, &facts);
        if facts.assistant {
            if !facts.errored {
                self.final_assistant = Some(ordinal);
            }
            self.final_finish = facts.finish;
        }
        if facts.completed_step {
            self.completed_steps += 1;
            self.last_main_prompt = Some(MainPrompt {
                ordinal,
                input: facts.usage.input_tokens,
                cache_read: facts.usage.cached_input_tokens,
                cache_write: facts.usage.cache_write_tokens,
            });
        }
    }

    /// Count a reply that a stop dropped. It has no entry, so it moves none of the run's
    /// positions, and the entry that takes its number is still folded.
    pub(super) fn fold_dropped(&mut self, facts: &EntryFacts) {
        crate::runner::usage::stopped::record(&mut self.usage, facts);
        if facts.assistant {
            self.final_finish.clone_from(&facts.finish);
        }
    }
}

/// The unattributed entry `?3` and the unattributed entries answering it, oldest first.
/// Each half reads through its own index (the message id, and the partial index of
/// unattributed entries by parent); written as one `OR`, SQLite walks the whole
/// history line in ordinal order instead.
pub(super) fn unowned_answer_sql() -> String {
    format!(
        "SELECT {COLUMNS} FROM harness_runner_entry \
         WHERE session_ref=?1 AND lineage=?2 AND mid=?3 AND run_id IS NULL \
         UNION ALL \
         SELECT {COLUMNS} FROM harness_runner_entry INDEXED BY harness_runner_unowned_parent \
         WHERE session_ref=?1 AND lineage=?2 AND parent_mid=?3 AND run_id IS NULL AND mid<>?3 \
         ORDER BY ordinal"
    )
}

/// [`Tx::delivered_run`]'s query. `CROSS JOIN` and `+d.id` keep the delivery as the
/// outer loop, as in [`super::records::MESSAGE_SEND_FACTS`].
const DELIVERED_RUN: &str = "SELECT json_extract(s.record,'$.run_id') \
     FROM harness_delivery d INDEXED BY harness_delivery_message \
     CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery \
     WHERE json_extract(d.receipt,'$.host_metadata.message_id')=?2 \
     AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id LIMIT 1";

/// [`Tx::latest_native_user_mid`]'s query.
const LATEST_NATIVE_USER: &str =
    "SELECT mid FROM harness_runner_entry INDEXED BY harness_runner_entry_run \
     WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 AND role='user' AND origin='host' \
     ORDER BY written_at DESC, mid DESC LIMIT 1";

fn parse(raw: &str) -> rusqlite::Result<serde_json::Value> {
    serde_json::from_str(raw).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

/// Where the run facts of a session's entries are read from.
pub(super) enum FactSource {
    /// The body, and what the host's journal reports beside it: a Claude Code message
    /// names neither its model nor its usage.
    Journal(
        &'static dyn super::entry_codec::EntryCodec,
        std::sync::Arc<dyn super::harness_content::HarnessContent>,
    ),
    /// Every other host's body holds its own run facts, read by the session's codec as
    /// intake read them.
    Body(&'static dyn super::entry_codec::EntryCodec),
    /// With no session record there is no host to read the bodies by: the line's entries
    /// count as no step, which a later write of the record corrects.
    Unknown,
}

type Reported = std::collections::HashMap<String, crate::bridge::shim_v4::StepFacts>;

impl FactSource {
    /// What the host's journal reports beside the bodies of `mids`.
    pub(super) fn reported(&self, mids: &[&str]) -> rusqlite::Result<Reported> {
        match self {
            Self::Journal(_, reader) if !mids.is_empty() => reader
                .entry_facts(mids)
                .map_err(rusqlite::Error::InvalidParameterName),
            _ => Ok(Default::default()),
        }
    }

    /// The facts of message `mid` with body `value`, before any stopped-step record of it
    /// is applied; `None` when there is no host to read the body by.
    fn decoded(
        &self,
        mid: &str,
        value: &serde_json::Value,
        reported: &Reported,
    ) -> Option<EntryFacts> {
        let (Self::Journal(codec, _) | Self::Body(codec)) = self else {
            return None;
        };
        let mut facts = super::entry_codec::decode_with_id(*codec, value, mid).run_facts;
        if let Some(reported) = reported.get(mid) {
            crate::runner::window_ingest::fill_step_facts(&mut facts, reported);
        }
        Some(facts)
    }

    /// [`Self::decoded`], from a stored body.
    pub(super) fn facts(
        &self,
        mid: &str,
        raw: &str,
        reported: &Reported,
    ) -> rusqlite::Result<Option<EntryFacts>> {
        Ok(self.decoded(mid, &parse(raw)?, reported))
    }
}

impl Tx<'_> {
    /// Reprojections read host facts from the same source as the message body.
    pub(super) fn facts_from_body(
        &self,
        mid: &str,
        value: &serde_json::Value,
    ) -> rusqlite::Result<EntryFacts> {
        let source = self.fact_source()?;
        match source.decoded(mid, value, &source.reported(&[mid])?) {
            Some(facts) => self.with_stopped_facts(mid, facts),
            None => Ok(EntryFacts::none()),
        }
    }

    /// Where this session's entries' run facts are read from.
    pub(super) fn fact_source(&self) -> rusqlite::Result<FactSource> {
        if matches!(
            self.content_locator()?,
            Some(super::harness_content::ContentLocator::ClaudeCode { .. })
        ) {
            let codec =
                super::entry_codec::for_profile(crate::compaction::ANTHROPIC_SERIALIZER_PROFILE)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
            return Ok(FactSource::Journal(codec, self.content_reader()?));
        }
        Ok(match self.entry_harness()? {
            Some(harness) => FactSource::Body(super::entry_codec::for_harness(&harness)?),
            None => FactSource::Unknown,
        })
    }
    /// The run's newest real host user message, not a synthetic tool-result receipt.
    /// A later run's input must not veto this run's final answer. "Newest" is by when the
    /// host wrote the message (`written_at`), not by arrival: a message the host wrote
    /// earlier can reach the runner after a later one that was steered into the run.
    /// The run index reads only this run's entries; the role index would read every user
    /// message in the history line, which an observation pass does for each active run.
    pub(crate) fn latest_native_user_mid(
        &self,
        lineage: &str,
        run_id: &str,
    ) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                LATEST_NATIVE_USER,
                params![self.session_ref, lineage, run_id],
                |row| row.get(0),
            )
            .optional()
    }

    /// A receipt needs a write when its binding has changed, or when its input or
    /// a direct reply was ingested without an owner before that binding was known.
    pub(crate) fn needs_receipt_attribution(
        &self,
        lineage: &str,
        mid: &str,
        run: &str,
    ) -> rusqlite::Result<bool> {
        if self.needs_mid_owner(mid, run, None)? {
            return Ok(true);
        }
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND mid=?3 AND run_id IS NULL)
             OR EXISTS(SELECT 1 FROM harness_runner_entry INDEXED BY harness_runner_unowned_parent
             WHERE session_ref=?1 AND lineage=?2 AND parent_mid=?3 AND run_id IS NULL)",
            params![self.session_ref, lineage, mid],
            |row| row.get(0),
        )
    }

    /// Record a receipt's owner even before its input can acquire an ordinal.
    /// Repair only that input and its direct replies if they were already ingested.
    pub(crate) fn attribute_receipt(
        &self,
        lineage: &str,
        mid: &str,
        run: &str,
        delivered: Option<&str>,
    ) -> rusqlite::Result<()> {
        if self.keeps_pi_promotion_binding(mid, run)? {
            return Ok(());
        }
        self.bind_mid_owner(mid, run, delivered)?;
        let mut query = self.tx.prepare(&unowned_answer_sql())?;
        let entries = query
            .query_map(params![self.session_ref, lineage, mid], extract)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let entries = self.hydrate(entries)?;
        self.attribute_entries(lineage, run, &entries, Some((mid, delivered)))
    }

    /// Give a user turn stored without an owner to `run`, once whose turn it was is known:
    /// the entry `mid` and every unattributed entry after it, up to the next turn. The
    /// replies of a host whose rows don't name the prompt they answer (Pi, OpenCode 2)
    /// were stored with the owner of the turn before them, and this turn had none, so
    /// they wait unattributed with it. An entry already attributed keeps its run, and a
    /// turn opened by a user entry `codec` reads as no turn (a host's own note) doesn't
    /// end the range. Answers the entries that moved, oldest first, with their bodies.
    pub fn attribute_turn(
        &self,
        lineage: &str,
        mid: &str,
        run: &str,
        codec: &dyn super::entry_codec::EntryCodec,
    ) -> rusqlite::Result<Vec<Entry>> {
        self.bind_mid_owner(mid, run, None)?;
        let Some(start) = self.entry_ordinal(lineage, mid)? else {
            return Ok(Vec::new());
        };
        let tail = self
            .tx
            .prepare(&format!(
                "SELECT {COLUMNS} FROM harness_runner_entry \
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 ORDER BY ordinal"
            ))?
            .query_map(params![self.session_ref, lineage, sql_i64(start)?], extract)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut turn = Vec::new();
        for entry in tail {
            if entry.ordinal > start && entry.role == "user" && entry.origin == "host" {
                let Some(entry) = self.hydrate_one(Some(entry))? else {
                    continue;
                };
                if codec.decode(&parse(&entry.raw)?).turn && !self.continues_turn(&entry.mid)? {
                    break;
                }
                if entry.run_id.is_none() {
                    turn.push(entry);
                }
            } else if entry.run_id.is_none() {
                turn.push(entry);
            }
        }
        let turn = self.hydrate(turn)?;
        self.attribute_entries(lineage, run, &turn, None)?;
        Ok(turn)
    }

    /// Re-read native turn evidence for entries whose bodies don't record it. An entry
    /// without a journal reader has only the codec's classification.
    fn continues_turn(&self, mid: &str) -> rusqlite::Result<bool> {
        if self.content_locator()?.is_none() {
            return Ok(false);
        }
        let facts = self
            .content_reader()?
            .entry_facts(&[mid])
            .map_err(rusqlite::Error::InvalidParameterName)?;
        Ok(facts.get(mid).is_some_and(|facts| facts.continues_turn))
    }

    /// Move unattributed `entries` (oldest first, with their bodies) to `run`, and bring
    /// that run's summary and the line's newest attributed run up to date. `delivered`
    /// names an input among them and how it was delivered, which its row records too.
    fn attribute_entries(
        &self,
        lineage: &str,
        run: &str,
        entries: &[Entry],
        delivered: Option<(&str, Option<&str>)>,
    ) -> rusqlite::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut summary = self.run_facts(lineage, run)?.unwrap_or_default();
        let rebuild = summary
            .through
            .is_some_and(|through| entries[0].ordinal <= through);
        for entry in entries {
            match delivered {
                Some((mid, delivered)) => self.tx.execute("UPDATE harness_runner_entry SET run_id=?4,delivered_as=CASE WHEN mid=?3 THEN ?5 ELSE delivered_as END WHERE session_ref=?1 AND lineage=?2 AND ordinal=?6", params![self.session_ref,lineage,mid,run,delivered,sql_i64(entry.ordinal)?])?,
                None => self.tx.execute("UPDATE harness_runner_entry SET run_id=?3 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?4", params![self.session_ref,lineage,run,sql_i64(entry.ordinal)?])?,
            };
            self.count_step(lineage, entry.ordinal, &entry.mid, run, &entry.raw)?;
            summary.fold(
                entry.ordinal,
                self.facts_from_body(&entry.mid, &parse(&entry.raw)?)?,
            );
        }
        if rebuild {
            self.reproject_runs(lineage, [run])?;
        } else {
            self.put_run_facts(lineage, run, &summary)?;
        }
        self.tx.execute("UPDATE harness_runner_lineage SET latest_attributed_run=(SELECT run_id FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id IS NOT NULL ORDER BY ordinal DESC LIMIT 1) WHERE session_ref=?1 AND lineage=?2",params![self.session_ref,lineage])?;
        Ok(())
    }

    /// The run of the send whose delivery the host stored as `mid`, once its receipt
    /// names that message. Read from the delivery, as [`Tx::message_send_facts`] is.
    pub(crate) fn delivered_run(&self, mid: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(DELIVERED_RUN, params![self.session_ref, mid], |row| {
                row.get(0)
            })
            .optional()
    }

    pub fn run_facts(&self, lineage: &str, run_id: &str) -> rusqlite::Result<Option<RunFacts>> {
        self.tx
            .prepare_cached(
                "SELECT start_ordinal, last_entry_ordinal, final_assistant_ordinal, final_finish,
                    completed_steps, usage, projection_through
                 FROM harness_runner_run_summary WHERE session_ref=?1 AND lineage=?2 AND run_id=?3",
            )?
            .query_row(params![self.session_ref, lineage, run_id], |r| {
                super::records::decoded(super::records::Kind::Run);
                let usage: ProjectedUsage<RunUsage> = super::decode(&r.get::<_, String>(5)?)?;
                Ok(RunFacts {
                    start: read_optional_u64(r, 0)?,
                    last_entry: read_optional_u64(r, 1)?,
                    final_assistant: read_optional_u64(r, 2)?,
                    final_finish: r.get(3)?,
                    completed_steps: read_u64(r, 4)?,
                    usage: usage.totals,
                    last_main_prompt: usage.last_main_prompt,
                    through: read_optional_u64(r, 6)?,
                })
            })
            .optional()
    }

    /// A reply of run `run_id` that the session never shows ended with `finish`. It is the
    /// run's last reason until a reply that is stored gives its own.
    pub(crate) fn note_left_out_finish(
        &self,
        lineage: &str,
        run_id: &str,
        finish: &str,
    ) -> rusqlite::Result<()> {
        let mut facts = self.run_facts(lineage, run_id)?.unwrap_or_default();
        facts.final_finish = Some(finish.to_owned());
        self.put_run_facts(lineage, run_id, &facts)
    }

    /// Count a reply of run `run_id` that a stop dropped: its usage, its stopped-step
    /// record, its step event and its place in the run's totals, as storing it would have.
    pub(in crate::runner) fn count_dropped_reply(
        &self,
        step: &crate::runner::step_events::RecordedStep<'_>,
    ) -> rusqlite::Result<()> {
        let Some(facts) = self.count_dropped_step(step)? else {
            return Ok(());
        };
        let mut summary = self
            .run_facts(step.lineage, step.run_id)?
            .unwrap_or_default();
        summary.fold_dropped(&facts);
        self.put_run_facts(step.lineage, step.run_id, &summary)
    }

    pub(super) fn put_run_facts(
        &self,
        lineage: &str,
        run_id: &str,
        facts: &RunFacts,
    ) -> rusqlite::Result<()> {
        super::records::encoded(super::records::Kind::Run);
        #[cfg(any(test, feature = "test-seams"))]
        visit(|v| v.projection_writes += 1);
        // `state` is a column of the original schema that nothing reads: a run's state
        // lives in its run record.
        self.tx.prepare_cached("INSERT INTO harness_runner_run_summary(session_ref,lineage,run_id,state,start_ordinal,
                last_entry_ordinal,final_assistant_ordinal,final_finish,completed_steps,usage,projection_through)
             VALUES (?1,?2,?3,'',?4,?5,?6,?7,?8,?9,?10)
             ON CONFLICT(session_ref,lineage,run_id) DO UPDATE SET start_ordinal=excluded.start_ordinal,
                last_entry_ordinal=excluded.last_entry_ordinal,
                final_assistant_ordinal=excluded.final_assistant_ordinal,
                final_finish=excluded.final_finish, completed_steps=excluded.completed_steps,
                usage=excluded.usage, projection_through=excluded.projection_through")?
                    .execute(params![
                self.session_ref,
                lineage,
                run_id,
                optional_sql_i64(facts.start)?,
                optional_sql_i64(facts.last_entry)?,
                optional_sql_i64(facts.final_assistant)?,
                facts.final_finish,
                sql_i64(facts.completed_steps)?,
                super::encode(&ProjectedUsage {
                    totals: &facts.usage,
                    last_main_prompt: facts.last_main_prompt,
                })?,
                optional_sql_i64(facts.through)?
            ],
        )?;
        super::records::written(super::records::Kind::Run);
        Ok(())
    }

    /// Fold entries just appended at `start..` into their runs' summaries. Only the new
    /// entries' decoded facts are used.
    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn project_appended(
        &self,
        lineage: &str,
        start: u64,
        inputs: &[EntryInput<'_>],
    ) -> rusqlite::Result<()> {
        let values = inputs
            .iter()
            .map(|input| parse(input.raw))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let codec =
            super::entry_codec::for_profile(crate::compaction::OPENCODE2_SERIALIZER_PROFILE)?;
        let decoded: Vec<_> = values.iter().map(|value| codec.decode(value)).collect();
        self.project_decoded_appended(lineage, start, inputs, &decoded.iter().collect::<Vec<_>>())
    }

    pub(super) fn project_decoded_appended(
        &self,
        lineage: &str,
        start: u64,
        inputs: &[EntryInput<'_>],
        decoded: &[&super::entry_codec::DecodedEntry<'_>],
    ) -> rusqlite::Result<()> {
        let mut runs: BTreeMap<&str, RunFacts> = BTreeMap::new();
        for (offset, input) in inputs.iter().enumerate() {
            let Some(run_id) = input.run_id else {
                continue;
            };
            if !runs.contains_key(run_id) {
                let stored = self.run_facts(lineage, run_id)?.unwrap_or_default();
                runs.insert(run_id, stored);
            }
            let facts = decoded[offset].run_facts.clone();
            let facts = if facts.step && !facts.completed_step {
                self.with_stopped_facts(input.mid, facts)?
            } else {
                facts
            };
            runs.get_mut(run_id)
                .expect("inserted above")
                .fold(start + offset as u64, facts);
        }
        for (run_id, facts) in &runs {
            self.put_run_facts(lineage, run_id, facts)?;
        }
        Ok(())
    }

    /// Rebuild the summaries of `run_ids` from their own entries, after an older entry
    /// moved between runs. Reads only those runs' entries, by the run index.
    pub fn reproject_runs<'r>(
        &self,
        lineage: &str,
        run_ids: impl IntoIterator<Item = &'r str>,
    ) -> rusqlite::Result<()> {
        for run_id in run_ids {
            // The run may have gained or lost an entry that a remembered fold covers.
            if let Some(content) = self.content {
                content.folds.forget(self.session_ref);
            }
            let mut statement = self.tx.prepare(&format!(
                "SELECT {COLUMNS} FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 ORDER BY ordinal"
            ))?;
            let entries = statement
                .query_map(params![self.session_ref, lineage, run_id], extract)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let entries = self.hydrate(entries)?;
            let mut facts_of_run = RunFacts::default();
            for entry in &entries {
                facts_of_run.fold(
                    entry.ordinal,
                    self.facts_from_body(&entry.mid, &parse(&entry.raw)?)?,
                );
            }
            if !entries.is_empty() {
                for facts in self.dropped_steps(lineage, run_id, u64::MAX)? {
                    facts_of_run.fold_dropped(&facts);
                }
            }
            self.replace_run_facts(
                lineage,
                run_id,
                (!entries.is_empty()).then_some(&facts_of_run),
            )?;
        }
        Ok(())
    }

    /// Replace `run_id`'s summary with `facts`, or remove it when the run has no entry.
    pub(super) fn replace_run_facts(
        &self,
        lineage: &str,
        run_id: &str,
        facts: Option<&RunFacts>,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_run_summary WHERE session_ref=?1 AND lineage=?2 AND run_id=?3",
            params![self.session_ref, lineage, run_id],
        )?;
        match facts {
            Some(facts) => self.put_run_facts(lineage, run_id, facts),
            None => Ok(()),
        }
    }

    /// Rebuild every run summary of `lineage` from its first `count` entries. This is the
    /// explicit full pass for entries stored before summaries existed, or whose catalog
    /// was reset; ordinary appends never take it.
    pub(super) fn rebuild_projections(&self, lineage: &str, count: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_run_summary WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage],
        )?;
        let mut runs: BTreeMap<String, RunFacts> = BTreeMap::new();
        if count > 0 {
            let mut statement = self.tx.prepare(&format!(
                "SELECT {COLUMNS} FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 ORDER BY ordinal"
            ))?;
            let entries = statement
                .query_map(params![self.session_ref, lineage, sql_i64(count)?], extract)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for entry in self.hydrate(entries)? {
                #[cfg(any(test, feature = "test-seams"))]
                visit(|v| v.rebuild_rows += 1);
                if let Some(run_id) = &entry.run_id {
                    runs.entry(run_id.clone()).or_default().fold(
                        entry.ordinal,
                        self.facts_from_body(&entry.mid, &parse(&entry.raw)?)?,
                    );
                }
            }
        }
        for (run_id, facts) in &mut runs {
            for dropped in self.dropped_steps(lineage, run_id, count)? {
                facts.fold_dropped(&dropped);
            }
            self.put_run_facts(lineage, run_id, facts)?;
        }
        self.tx.execute(
            "UPDATE harness_runner_lineage SET projection_through=?3 WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage, sql_i64(count)?],
        )?;
        Ok(())
    }

    /// The run of the lineage's newest entry, read from its index row only:
    /// `Some(None)` when that entry belongs to no run.
    pub(crate) fn newest_entry_run(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<Option<Option<String>>> {
        self.tx
            .prepare_cached(
                "SELECT run_id FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                 ORDER BY ordinal DESC LIMIT 1",
            )?
            .query_row(params![self.session_ref, lineage], |r| r.get(0))
            .optional()
    }

    /// One entry, body included.
    pub(crate) fn entry_at(&self, lineage: &str, ordinal: u64) -> rusqlite::Result<Option<Entry>> {
        self.entry_index_at(lineage, ordinal)
            .and_then(|e| self.hydrate_one(e))
    }

    /// [`Self::entry_at`]'s index row, its body there only when the runner holds it: the
    /// caller reads the rest back from the harness after its transaction
    /// ([`Tx::body_read`]).
    pub(crate) fn entry_index_at(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<Entry>> {
        self.tx
            .query_row(
                &format!("SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3"),
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                extract,
            )
            .optional()
    }

    /// The entry at each of `ordinals` that the store holds, as index rows, their bodies
    /// there only where the runner holds them: the caller reads the rest back from the
    /// harness after its transaction ([`Tx::body_read`]).
    pub(crate) fn entry_indexes_at(
        &self,
        lineage: &str,
        ordinals: &[u64],
    ) -> rusqlite::Result<Vec<Entry>> {
        let mut query = self.tx.prepare(&format!(
            "SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3"
        ))?;
        let mut found = Vec::with_capacity(ordinals.len());
        for ordinal in ordinals {
            if let Some(entry) = query
                .query_row(
                    params![self.session_ref, lineage, sql_i64(*ordinal)?],
                    extract,
                )
                .optional()?
            {
                found.push(entry);
            }
        }
        Ok(found)
    }

    /// The id of the lineage's newest entry the host stored, passing over entries the
    /// runner wrote itself.
    pub fn newest_host_mid(&self, lineage: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                AND origin='host' ORDER BY ordinal DESC LIMIT 1",
                params![self.session_ref, lineage],
                |row| row.get(0),
            )
            .optional()
    }

    /// The lineage's newest host assistant entry, found through the role index, as its
    /// index row. Runner-only final answers have no native row for request rendering or
    /// provisional-reply repair, so those readers must skip them.
    pub(crate) fn newest_assistant_index(&self, lineage: &str) -> rusqlite::Result<Option<Entry>> {
        self.tx
            .query_row(
                &format!(
                    "SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                    AND role='assistant' AND origin='host' ORDER BY ordinal DESC LIMIT 1"
                ),
                params![self.session_ref, lineage],
                extract,
            )
            .optional()
    }

    /// The id of the newest assistant entry before `ordinal`, found through the role
    /// index without reading any body.
    pub(crate) fn assistant_before(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT mid FROM harness_runner_entry INDEXED BY harness_runner_entry_role
                 WHERE session_ref=?1 AND lineage=?2
                 AND role='assistant' AND ordinal<?3 ORDER BY ordinal DESC LIMIT 1",
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                |row| row.get(0),
            )
            .optional()
    }

    /// The newest entry before `ordinal` that is not a host entry of role `role`, as
    /// `(ordinal, mid, role, origin)`, found through the line's ordinal key without reading
    /// any body. A run of a host's result entries is walked back to what precedes it.
    pub(crate) fn newest_entry_outside(
        &self,
        lineage: &str,
        ordinal: u64,
        role: &str,
    ) -> rusqlite::Result<Option<(u64, String, String, String)>> {
        self.tx
            .query_row(
                "SELECT ordinal,mid,role,origin FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3
                   AND NOT (role=?4 AND origin='host')
                 ORDER BY ordinal DESC LIMIT 1",
                params![self.session_ref, lineage, sql_i64(ordinal)?, role],
                |row| Ok((read_u64(row, 0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
    }

    /// The nearest host entry at an ordinal in `low..=high`, from the low end when
    /// `first`, else from the high end.
    pub(crate) fn host_entry_in(
        &self,
        lineage: &str,
        low: u64,
        high: u64,
        first: bool,
    ) -> rusqlite::Result<Option<String>> {
        if low > high {
            return Ok(None);
        }
        let order = if first { "ASC" } else { "DESC" };
        self.tx
            .query_row(
                &format!(
                    "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                     AND origin='host' AND ordinal>=?3 AND ordinal<=?4 ORDER BY ordinal {order} LIMIT 1"
                ),
                params![self.session_ref, lineage, sql_i64(low)?, sql_i64(high.min(i64::MAX as u64))?],
                |r| r.get(0),
            )
            .optional()
    }
}

#[cfg(test)]
mod tests {
    /// The entry queries name these indexes, so they must exist on a fresh store.
    #[test]
    fn a_fresh_store_has_the_entry_indexes() {
        const INDEXES: [&str; 3] = [
            "harness_runner_entry_origin_order",
            "harness_runner_unowned_mid",
            "harness_runner_unowned_parent",
        ];
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = crate::tests::open(&dir.path().join("store.db"));
        let present = |db: &cortexkit_store::SqliteStore| -> Vec<String> {
            db.with_read(|conn| {
                let mut statement = conn.prepare(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name IN (?1,?2,?3) ORDER BY name",
                )?;
                let rows = statement
                    .query_map(rusqlite::params![INDEXES[0], INDEXES[1], INDEXES[2]], |row| row.get(0))?;
                rows.collect()
            })
            .unwrap()
        };
        assert_eq!(present(&db), INDEXES);
        db.with_read(|conn| conn.prepare(&super::unowned_answer_sql()).map(drop))
            .unwrap();
    }

    /// The newest message of a run, and its newest one that a person wrote, are found through
    /// the run index. An observation pass and each page of a read ask this for every run they
    /// meet, so a walk over the history line makes them grow with the session's length.
    #[test]
    fn the_newest_messages_of_a_run_are_found_through_the_run_index() {
        use super::super::transcript::{LAST_RUN_ORDINAL, LAST_VISIBLE_RUN_ORDINAL};
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&dir.path().join("store.db"));
        for (sql, mids) in [
            (super::LATEST_NATIVE_USER, None),
            (LAST_RUN_ORDINAL, None),
            (LAST_VISIBLE_RUN_ORDINAL, Some("[]")),
        ] {
            let plan: Vec<String> = store
                .with_read(|conn| {
                    let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let given = ["s", "l", "r"].into_iter().chain(mids);
                    let rows = statement.query_map(rusqlite::params_from_iter(given), |row| {
                        row.get::<_, String>(3)
                    })?;
                    rows.collect()
                })
                .unwrap();
            let plan = plan.join(" | ");
            assert!(
                plan.contains(
                    "harness_runner_entry_run (session_ref=? AND lineage=? AND run_id=?)"
                ),
                "{sql}: {plan}"
            );
        }
    }

    /// The per-turn reads of a run's entries and of a receipt's unattributed entries go
    /// through indexes that hold only those entries. Without statistics, SQLite prefers
    /// walking the history line in ordinal order, which reads every entry of a long
    /// session: a plan that searches the primary key by session and line alone does
    /// exactly that.
    #[test]
    fn per_turn_entry_reads_use_their_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&dir.path().join("store.db"));
        for (name, sql, expected) in [
            (
                "a run's newest assistant entry",
                super::super::window::last_assistant_of_run_sql(),
                vec!["USING INDEX harness_runner_entry_run (session_ref=? AND lineage=? AND run_id=?)"],
            ),
            (
                "the deliveries that wrote a message",
                super::super::records::DELIVERED_MESSAGE.to_owned(),
                vec![
                    "SEARCH d USING INDEX harness_delivery_message (<expr>=?)",
                    "SEARCH s USING INDEX harness_runner_send_delivery (session_ref=? AND <expr>=?)",
                ],
            ),
            (
                "the send behind a message",
                super::super::records::MESSAGE_SEND_FACTS.to_owned(),
                vec![
                    "SEARCH d USING INDEX harness_delivery_message (<expr>=?)",
                    "SEARCH s USING INDEX harness_runner_send_delivery (session_ref=? AND <expr>=?)",
                ],
            ),
            (
                "the sends still in flight at host exit",
                super::super::records::IN_FLIGHT_SENDS.to_owned(),
                vec![
                    "harness_delivery_in_flight",
                    "harness_runner_send_delivery (session_ref=? AND <expr>=?)",
                ],
            ),
            (
                "whether a handed delivery awaits its message",
                super::super::records::DELIVERY_AWAITING_BINDING.to_owned(),
                vec![
                    "harness_delivery_handed",
                    "harness_runner_send_delivery (session_ref=? AND <expr>=?)",
                ],
            ),
            (
                "a receipt's unattributed entries",
                super::unowned_answer_sql(),
                vec![
                    "USING INDEX harness_runner_entry_mid (session_ref=? AND lineage=? AND mid=?)",
                    "USING INDEX harness_runner_unowned_parent (session_ref=? AND lineage=? AND parent_mid=?)",
                ],
            ),
        ] {
            let plan: Vec<String> = store
                .with_read(|conn| {
                    let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let values = ["s", "l", "r"];
                    let count = statement.parameter_count();
                    let rows = statement.query_map(
                        rusqlite::params_from_iter(&values[..count]),
                        |row| row.get::<_, String>(3),
                    )?;
                    rows.collect()
                })
                .unwrap();
            let plan = plan.join(" | ");
            for index in expected {
                assert!(plan.contains(index), "{name}: {plan}");
            }
            assert!(!plan.contains("PRIMARY KEY"), "{name} walks the history line: {plan}");
        }
    }
}
