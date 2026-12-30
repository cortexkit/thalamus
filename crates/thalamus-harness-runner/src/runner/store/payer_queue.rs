//! The payer records' queue in the runner store (the `runner_payer_queue` group), and the
//! runner's side of the payer store ([`crate::payer`]).
//!
//! - `harness_runner_payer_report`: OpenCode 2 and Pi `primary` reports waiting for the
//!   transcript row their reply became ([`crate::payer::matching`]), per session in
//!   arrival order, each with its request group.
//! - `harness_runner_payer_awaiting`: Pi rows stored before their report arrived, by
//!   provider response id, and recent unmatched OpenCode errors with counts, by step
//!   key under a reserved prefix. Both are pruned on the same waiting window.
//! - `harness_runner_payer_pending_run`: the run of a pending reply when it is known.
//!   The link is deleted with the pending reply.
//! - `harness_runner_payer_outbox`: payer rows decided and not yet written to the payer
//!   store, in the order they were decided. Keyed by attempt, not by session: a row
//!   decided as its session retires is still written.
//!
//! Committed queue and outbox rows survive a restart. Not every report is queued:
//! billing intake can lack a payer store or usable session identity, and the queue
//! ignores a duplicate attempt ID that is still waiting. Older builds can open the
//! store without knowing these tables.
use super::*;
use crate::payer::{
    matching::{self, Decision, End, Queued, RowCounts},
    report::{kinds, names, Class, Read, Report, Row},
    Payer,
};
use crate::runner::Runner;
use cortexkit_role_llm_runner::cache::{Chain, Report as CacheReport};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// The pauses between the tries to store what a request of the module's own cost.
const STORE_AGAIN: [std::time::Duration; 5] = [
    std::time::Duration::from_secs(1),
    std::time::Duration::from_secs(10),
    std::time::Duration::from_secs(60),
    std::time::Duration::from_secs(5 * 60),
    std::time::Duration::from_secs(30 * 60),
];
/// The feed name the Pi host's rows carry.
const PI: &str = "pi";
/// The feed name the OpenCode 2 host's rows carry.
const OPENCODE: &str = "opencode";
/// The feed name the Claude Code host's rows carry.
const CLAUDE_CODE: &str = "claude-code";

// OpenCode sessions never store Pi response keys. A prefix range on the existing
// (session_ref, response_id) key keeps these lookups off the transcript and Pi rows.
const OPENCODE_AWAITING_PREFIX: &str = "opencode-refusal-v1:";
const OPENCODE_AWAITING_END: &str = "opencode-refusal-v1;";
const OPENCODE_AWAITING_LIMIT: i64 = 8;

/// Matching facts only; the step key is in the awaiting row's prefixed key.
#[derive(Serialize, Deserialize)]
struct AwaitingOpenCode {
    counts: RowCounts,
    response_id: Option<String>,
}

/// What the payer match knew about a stored step's cache facts.
///
/// Matching covers OpenCode 2 and Pi in the runner store even while the payer store is
/// down. The `payer.declare` setting only declares sessions to Astrocyte.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StepCache {
    /// There is no session identity or the harness doesn't match reports to steps.
    Uncovered,
    /// No billing report was matched to the row.
    NoReport,
    /// A report was matched, with the cache facts it carried, if any.
    Matched {
        facts: Option<CacheReport>,
        chain: Option<Chain>,
    },
}

impl StepCache {
    fn matched(report: &Report) -> Self {
        Self::Matched {
            facts: report.cache.clone(),
            chain: report.cache_chain.clone(),
        }
    }

    pub(super) fn for_hint(
        &self,
        include_chain: bool,
    ) -> (Option<CacheReport>, Option<crate::payer::MissingCache>) {
        use crate::payer::MissingCache;
        match self {
            Self::Matched { facts, chain } => {
                let mut facts = facts.clone();
                let chain = if include_chain { chain.clone() } else { None };
                if let Some(facts) = &mut facts {
                    facts.chain = chain;
                } else if let Some(chain) = chain {
                    facts = Some(CacheReport::default().with_chain(chain));
                }
                let missing = facts.is_none().then_some(MissingCache::ReportWithoutCache);
                (facts, missing)
            }
            Self::NoReport => (None, Some(MissingCache::NoReportYet)),
            Self::Uncovered => (None, None),
        }
    }
}

impl Tx<'_> {
    fn payer_fork(&self) -> rusqlite::Result<Option<crate::runner::fork::ForkRecord>> {
        match self.fork_of_child(self.session_ref)? {
            Some(id) => self.fork(&id),
            None => Ok(None),
        }
    }

    /// The session's payer identity: the feed name of its host, and the host's own session
    /// id (the one it had before, while a relaunching host has no handle). A stored fork
    /// child uses its own OpenCode id even though only its parent has a runner record.
    /// `None` for an unknown session or a host the payer store doesn't cover.
    fn payer_host(&self) -> rusqlite::Result<Option<(&'static str, String)>> {
        let row: Option<(Option<String>, Option<String>)> = self
            .tx
            .query_row(
                "SELECT json_extract(record,'$.harness'), json_extract(record,'$.host.native_id')
                 FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((Some(harness), native)) = row else {
            return Ok(self.payer_fork()?.map(|fork| (OPENCODE, fork.child)));
        };
        let Some(feed) = crate::payer::feed_name(&harness) else {
            return Ok(None);
        };
        let session = native
            .filter(|id| !id.is_empty())
            .or_else(|| {
                let observed = self.payer_observed.borrow();
                observed.as_ref()?.session().map(str::to_owned)
            })
            .or_else(|| {
                self.payer
                    .and_then(|payer| payer.known(self.session_ref))
                    .map(|known| known.session)
            });
        Ok(session.map(|session| (feed, session)))
    }

    /// Queue `rows` for the payer store.
    fn payer_out(&self, rows: &[Row]) -> rusqlite::Result<()> {
        for row in rows {
            self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_payer_outbox(attempt_id,row) VALUES (?1,?2)",
                params![row.attempt_id, super::encode(row)?],
            )?;
        }
        if let Some(payer) = self.payer.filter(|_| !rows.is_empty()) {
            payer.mark_dirty();
        }
        Ok(())
    }

    /// Keep a stored reply's run beside its pending match, even if the run has no hold
    /// or the transcript is cut before the report arrives. Deleting the match also
    /// deletes its run link, including when a rollback build handles the match.
    fn remember_payer_run(&self, key: &str, run_id: Option<&str>) -> rusqlite::Result<()> {
        if let Some(run_id) = run_id {
            self.tx.execute(
                "INSERT OR REPLACE INTO harness_runner_payer_pending_run
                 (session_ref,response_id,run_id) VALUES (?1,?2,?3)",
                params![self.session_ref, key, run_id],
            )?;
        }
        Ok(())
    }

    /// Validate against all retained runs of this session, not today's active hold.
    /// The report can arrive after the run ends or routing replaces its hold. Runs are
    /// read newest first (`harness_runner_run_order`), so the lookup stops at the run that
    /// placed the token, usually the session's newest, instead of reading every run a
    /// long session kept.
    fn claude_step_placement(
        &self,
        token: &str,
        credential: &str,
    ) -> rusqlite::Result<Option<(String, String)>> {
        self.tx.prepare_cached(
            "SELECT run.run_id, placement.value->>'admission_id'
             FROM harness_runner_run AS run, json_each(run.summary, '$.spend_checks.claude_placements') AS placement
             WHERE run.session_ref=?1 AND placement.key=?2 AND placement.value->>'credential_id'=?3
             ORDER BY run.seq DESC
             LIMIT 1",
        )?.query_row(params![self.session_ref, token, credential], |row| Ok((row.get(0)?, row.get(1)?))).optional()
    }

    /// Take a billing report of this session, received at `now`: a row-less kind goes out
    /// at once; a Claude Code request goes out tied to its own `request-id`; an OpenCode 2
    /// or Pi `primary` waits for its row.
    pub fn take_billing(
        &self,
        report: &Report,
        now: u64,
        gateway_run: Option<&str>,
    ) -> rusqlite::Result<()> {
        let Some((harness, session)) = self.payer_host()? else {
            tracing::debug!(target: "payer", session = %self.session_ref,
                "a billing report names no session the payer store covers");
            return Err(rusqlite::Error::QueryReturnedNoRows);
        };
        let Some(class) = report.class() else {
            tracing::warn!(target: "payer", session = %self.session_ref, kind = %report.request_kind,
                "a billing report names a request kind no payer row may carry; dropped");
            return Ok(());
        };
        match class {
            Class::RowLess(kind) => {
                let mut row = Row::row_less(report, harness, &session, kind);
                if let Some(run_id) = gateway_run.filter(|_| harness == CLAUDE_CODE) {
                    row.attribute_run(self.session_ref, run_id);
                }
                self.payer_out(&[row])
            }
            // Claude Code does not always write an interrupted reply to its journal.
            // Wait to see whether it does before inserting the append-only payer row.
            Class::Primary if harness == CLAUDE_CODE && report.outcome == names::CUT => {
                let mut report = report.clone();
                report.gateway_run = gateway_run.map(str::to_owned);
                if self.claude_cut_match(&report, &session)? {
                    return Ok(());
                }
                if self.payer_session_done()? {
                    let mut row =
                        Row::row_less(&report, harness, &session, kinds::FAILED_BEFORE_ROW);
                    if let Some(run_id) = gateway_run {
                        row.attribute_run(self.session_ref, run_id);
                    }
                    return self.payer_out(&[row]);
                }
                self.queue_report(&report, harness, &session, now)
            }
            // A completed reply is available under the response's `request-id`, so
            // its payer row can go out immediately. Failed requests have no entry.
            //
            // An upstream that is not Anthropic itself (a company's LLM gateway) may not
            // pass `request-id` through. The stored reply then carries no request id
            // either, so the row names it by the reply's message id, which both sides
            // still hold and which Astrocyte keys such an entry by. `provider_request_id`
            // stays empty: it only ever holds the header.
            Class::Primary if harness == CLAUDE_CODE => {
                let stored = report.completed();
                let placement = match report.step_token.as_deref() {
                    Some(token) => self.claude_step_placement(token, &report.credential_id)?,
                    None => None,
                };
                let mut row = if stored {
                    let step_ref = report
                        .provider_request_id
                        .clone()
                        .or_else(|| report.provider_response_id.clone());
                    let mut row = Row::main(report, harness, &session, step_ref);
                    if row.step_ref.is_some() {
                        row.admission_id =
                            placement.as_ref().map(|(_, admission)| admission.clone());
                    }
                    row
                } else {
                    Row::row_less(report, harness, &session, kinds::FAILED_BEFORE_ROW)
                };
                if let Some(run_id) =
                    gateway_run.or_else(|| placement.as_ref().map(|(run, _)| run.as_str()))
                {
                    row.attribute_run(self.session_ref, run_id);
                }
                self.payer_out(&[row])
            }
            Class::Primary
                if harness == OPENCODE
                    && self.payer_fork()?.is_some()
                    && report
                        .provider_response_id
                        .as_deref()
                        .is_some_and(|id| !id.is_empty())
                    && self.billed_fork_cut(
                        report.provider_response_id.as_deref().unwrap_or_default(),
                    )? =>
            {
                Ok(())
            }
            Class::Primary
                if harness == OPENCODE
                    && report.is_refused_fallback()
                    && self.opencode2_match_late_refusal(report, &session, now)? =>
            {
                Ok(())
            }
            // A finished session stores no more rows, so its report goes out as a leftover
            // now rather than wait for one.
            Class::Primary if self.payer_session_done()? => {
                let item = Queued {
                    arrival: 0,
                    group: 0,
                    received_at_ms: now,
                    harness: harness.to_owned(),
                    session,
                    report: report.clone(),
                };
                self.payer_out(&matching::group_rows(&[item], 0, End::Leftover))
            }
            Class::Primary => self.queue_report(report, harness, &session, now),
        }
    }

    /// Put a `primary` report in the session's queue. Refusal attempts with a host request
    /// ID join by that ID; without one, attempt 1 starts a group and a retry joins the
    /// newest. A Pi report whose row is already stored is matched to it at once.
    fn queue_report(
        &self,
        report: &Report,
        harness: &str,
        session: &str,
        now: u64,
    ) -> rusqlite::Result<()> {
        let (arrival, newest): (i64, Option<i64>) = self.tx.query_row(
            "SELECT COALESCE(MAX(arrival),0)+1, MAX(request_group)
             FROM harness_runner_payer_report WHERE session_ref=?1",
            [self.session_ref],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let next_group = newest.unwrap_or(0) + 1;
        let group = if let Some(host_request_id) = report.fallback_host_request_id() {
            self.tx
                .query_row(
                    "SELECT request_group FROM harness_runner_payer_report
                     WHERE session_ref=?1 AND json_extract(report, '$.provider')=?2
                       AND json_extract(report, '$.fallback.host_request_id')=?3
                     LIMIT 1",
                    params![self.session_ref, report.provider, host_request_id],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(next_group)
        } else if report.attempt > 1 {
            newest.unwrap_or(next_group)
        } else {
            next_group
        };
        let added = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_payer_report
             (session_ref,attempt_id,arrival,request_group,harness,session,report,received_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                self.session_ref,
                report.attempt_id,
                arrival,
                group,
                harness,
                session,
                super::encode(report)?,
                now as i64
            ],
        )?;
        if added == 0 {
            // The queue is keyed by attempt id, so this report changed nothing. A plugin
            // that sends a second request under the first one's attempt id loses the
            // second one's row here.
            tracing::warn!(target: "payer", session = %self.session_ref, attempt_id = %report.attempt_id,
                outcome = %report.outcome,
                "a billing report repeats an attempt id still waiting for its row; ignored");
            return Ok(());
        }
        if harness != PI {
            return Ok(());
        }
        let Some(response) = &report.provider_response_id else {
            return Ok(());
        };
        let pending: Option<(String, Option<String>)> = self
            .tx
            .query_row(
                "SELECT step_ref,run_id FROM harness_runner_payer_awaiting
                 LEFT JOIN harness_runner_payer_pending_run USING(session_ref,response_id)
                 WHERE session_ref=?1 AND response_id=?2",
                params![self.session_ref, response],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((step_ref, run_id)) = pending {
            self.tx.execute(
                "DELETE FROM harness_runner_payer_awaiting WHERE session_ref=?1 AND response_id=?2",
                params![self.session_ref, response],
            )?;
            // The row was stored first, so its hint is already built. Matching now records
            // the payer row and does not republish the hint, so this cache is not attached.
            let _matched = self.pi_match(response, &step_ref, None, run_id.as_deref())?;
        }
        Ok(())
    }

    /// The session's queued reports.
    pub fn payer_queued(&self) -> rusqlite::Result<Vec<Queued>> {
        let mut query = self.tx.prepare(
            "SELECT arrival, request_group, received_at_ms, harness, session, report
             FROM harness_runner_payer_report WHERE session_ref=?1",
        )?;
        let rows = query
            .query_map([self.session_ref], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(arrival, group, received, harness, session, report)| {
                Ok(Queued {
                    arrival,
                    group,
                    received_at_ms: received.max(0) as u64,
                    harness,
                    session,
                    report: super::decode(&report)?,
                })
            })
            .collect()
    }

    /// Send `group`'s rows to the outbox, its report at `selected` ending as `end`, and take
    /// the group out of the queue.
    fn payer_resolve(
        &self,
        group: &[Queued],
        selected: usize,
        end: End<'_>,
        admission_id: Option<String>,
        run_id: Option<&str>,
        step_mid: Option<&str>,
    ) -> rusqlite::Result<()> {
        let Some(first) = group.first() else {
            return Ok(());
        };
        let mut rows = matching::group_rows(group, selected, end);
        rows[selected].admission_id = admission_id;
        if let End::Matched(step_ref) = end {
            self.apply_stopped_payer_usage(&mut rows[selected], step_ref)?;
        }
        if let Some(run_id) = run_id.or(group[selected].report.gateway_run.as_deref()) {
            for row in &mut rows {
                row.attribute_run(self.session_ref, run_id);
            }
            if matches!(rows[selected].harness.as_str(), OPENCODE | PI) {
                let run: Option<crate::runner::read::RunMeta> = self.run_summary(run_id)?;
                if let Some(tier) = run
                    .map(|run| -> rusqlite::Result<_> {
                        let Some(mid) = step_mid.filter(|_| !run.model_boundaries.is_empty())
                        else {
                            if run.model_boundaries.is_empty() {
                                return Ok(run.last_answering_tier());
                            }
                            let report = &group[selected].report;
                            return Ok(super::super::model_change::Boundary::tier_for_model(
                                &run.model_boundaries,
                                &report.provider,
                                &report.model,
                            ));
                        };
                        Ok(self.entry_ordinal(&run.lineage, mid)?.and_then(|ordinal| {
                            super::super::model_change::Boundary::selection_at(
                                &run.model_boundaries,
                                ordinal,
                            )
                            .and_then(|selection| selection.service_tier)
                        }))
                    })
                    .transpose()?
                    .flatten()
                    .and_then(crate::runner::service_tier::applied)
                {
                    rows[selected].record_applied_tier(tier)?;
                }
            }
        }
        self.payer_out(&rows)?;
        self.tx.execute(
            "DELETE FROM harness_runner_payer_report WHERE session_ref=?1 AND request_group=?2",
            params![self.session_ref, first.group],
        )?;
        Ok(())
    }

    fn apply_stopped_payer_usage(&self, row: &mut Row, step_ref: &str) -> rusqlite::Result<()> {
        if let Some(usage) = self.stopped_usage_by_ref(step_ref)? {
            row.usage_json = Some(usage.payer_json());
        }
        Ok(())
    }

    fn claude_cut_match(&self, report: &Report, session: &str) -> rusqlite::Result<bool> {
        let Some((run, step_ref, usage)) = self.claude_stopped_for_report(report)? else {
            return Ok(false);
        };
        let mut row = Row::main(report, CLAUDE_CODE, session, Some(step_ref));
        row.usage_json = Some(usage.payer_json());
        if let Some(token) = &report.step_token {
            row.admission_id = self
                .claude_step_placement(token, &report.credential_id)?
                .map(|(_, admission)| admission);
        }
        row.attribute_run(
            self.session_ref,
            report.gateway_run.as_deref().unwrap_or(&run),
        );
        self.payer_out(&[row])?;
        self.tx.execute(
            "DELETE FROM harness_runner_payer_report WHERE session_ref=?1 AND attempt_id=?2",
            params![self.session_ref, report.attempt_id],
        )?;
        Ok(true)
    }

    /// Select the report for a stopped entry before finalizing its usage. Use the same
    /// selection as the payer match, so an unrelated attempt can't supply counts.
    pub(super) fn stopped_step_report(
        &self,
        harness: &str,
        step: &crate::runner::step_events::RecordedStep<'_>,
    ) -> rusqlite::Result<Option<Report>> {
        let row = step.row;
        let queued = self.payer_queued()?;
        Ok(match crate::payer::feed_name(harness) {
            Some(OPENCODE) => {
                let groups = matching::groups(queued);
                let (decision, _, _, _) = Self::opencode2_decision(&groups, row);
                Self::matched_group(&groups, &decision)
                    .map(|(members, report)| members[report].report.clone())
            }
            Some(PI) => row["message"]["responseId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .and_then(|response| {
                    queued
                        .into_iter()
                        .find(|item| item.report.provider_response_id.as_deref() == Some(response))
                        .map(|item| item.report)
                }),
            Some(CLAUDE_CODE) => Self::claude_report(queued, step.facts).map(|item| item.report),
            _ => None,
        })
    }

    fn matched_group<'a>(
        groups: &'a [Vec<Queued>],
        decision: &Decision,
    ) -> Option<(&'a [Queued], usize)> {
        let Decision::Matched { group, report, .. } = decision else {
            return None;
        };
        groups
            .iter()
            .find(|members| members[0].group == *group)
            .map(|members| (members.as_slice(), *report))
    }

    fn claude_report(
        queued: Vec<Queued>,
        facts: &crate::runner::usage::EntryFacts,
    ) -> Option<Queued> {
        let same = |id: Option<&str>, other: Option<&str>| id.is_some() && id == other;
        queued
            .into_iter()
            .filter(|item| item.report.outcome == names::CUT)
            .filter_map(|item| {
                let report = &item.report;
                let request = same(
                    facts.host_request_id.as_deref(),
                    report.provider_request_id.as_deref(),
                );
                let message = same(
                    facts.host_message_id.as_deref(),
                    report.provider_response_id.as_deref(),
                );
                (request || message).then_some((!request, item.arrival, item))
            })
            .min_by_key(|(by_message, arrival, _)| (*by_message, *arrival))
            .map(|(_, _, item)| item)
    }

    /// Match the queued Pi report carrying `response` to the row recorded as `step_ref`:
    /// that report is its request's final attempt, and the other reports of its group
    /// earlier ones. The matched report's cache facts, or `None` when no such report was
    /// queued.
    fn pi_match(
        &self,
        response: &str,
        step_ref: &str,
        mid: Option<&str>,
        run_id: Option<&str>,
    ) -> rusqlite::Result<Option<StepCache>> {
        let queued = self.payer_queued()?;
        let Some(group) = queued
            .iter()
            .find(|item| item.report.provider_response_id.as_deref() == Some(response))
            .map(|item| item.group)
        else {
            return Ok(None);
        };
        let groups = matching::groups(queued);
        let Some(members) = groups.iter().find(|members| members[0].group == group) else {
            return Ok(None);
        };
        let last = members
            .iter()
            .position(|item| item.report.provider_response_id.as_deref() == Some(response))
            .unwrap_or(members.len() - 1);
        let cache = StepCache::matched(&members[last].report);
        let held = match mid {
            Some(mid) => self.held_step_placement(mid)?,
            None => self.held_step_placement_by_ref(step_ref)?,
        };
        let (held_run, admission_id) = held.unzip();
        self.payer_resolve(
            members,
            last,
            End::Matched(step_ref),
            admission_id,
            run_id.or(held_run.as_deref()),
            mid,
        )?;
        Ok(Some(cache))
    }

    /// A finished step of this session was stored for the first time: give its payer row
    /// its `step_ref`, and return the cache facts of the report matched to it. Only
    /// OpenCode 2 and Pi steps are matched here; the gateway names Claude Code's itself.
    /// Matching uses the runner store, including while the payer store is unavailable.
    /// It is not limited to hosts in `payer.declare`.
    pub fn payer_on_step(
        &self,
        mid: &str,
        row: &Value,
        run_id: Option<&str>,
    ) -> rusqlite::Result<StepCache> {
        let Some((harness, _)) = self.payer_host()? else {
            return Ok(StepCache::Uncovered);
        };
        match harness {
            OPENCODE => self.opencode2_step(mid, row, run_id),
            PI => self.pi_step(mid, row, run_id),
            _ => Ok(StepCache::Uncovered),
        }
    }

    pub(super) fn payer_on_recorded_step(
        &self,
        step: &crate::runner::step_events::RecordedStep<'_>,
    ) -> rusqlite::Result<StepCache> {
        if step.facts.stopped.is_some() {
            if let Some((CLAUDE_CODE, session)) = self.payer_host()? {
                if let Some(item) = Self::claude_report(self.payer_queued()?, step.facts) {
                    self.claude_cut_match(&item.report, &session)?;
                }
                return Ok(StepCache::Uncovered);
            }
        }
        self.payer_on_step(step.mid, step.row, Some(step.run_id))
    }

    /// Fork answers live on the shared server, not in runner steps. The fork reader
    /// supplies the same assistant rows and usage counts the normal step path matches.
    pub fn payer_on_fork_rows(
        &self,
        rows: &[Value],
        flight: Option<&crate::runner::fork::Flight>,
    ) -> rusqlite::Result<()> {
        if self.payer_fork()?.is_none() {
            return Ok(());
        }
        let hold = match flight {
            Some(flight) => self
                .fork_ask::<crate::runner::fork::AskRecord>(&flight.fork_id, &flight.ask_id)?
                .and_then(|ask| ask.flight)
                .filter(|record| record.run_id == flight.run_id)
                .and_then(|record| record.budget_hold)
                .map(|hold| (&flight.run_id, hold)),
            None => None,
        };
        for (index, row) in rows
            .iter()
            .filter(|row| row["type"] == "assistant")
            .enumerate()
        {
            if let Some(mid) = row["id"].as_str().filter(|mid| !mid.is_empty()) {
                if let Some((run_id, hold)) = &hold {
                    self.record_fork_held_step(mid, run_id, index + 1, row, &hold.admission_id)?;
                }
                self.payer_on_step(mid, row, None)?;
            }
        }
        self.payer_flush(None)
    }

    /// The native fork reader supplies replies only after interrupting the child. Keep
    /// the provider match, estimated usage and grant accounting in a single transaction.
    pub(crate) fn payer_on_stopped_fork_rows(
        &self,
        fork: &crate::runner::fork::ForkRecord,
        flight: &crate::runner::fork::Flight,
        record: &mut crate::runner::fork::FlightRecord,
        previous: &[Value],
        rows: &[Value],
    ) -> rusqlite::Result<bool> {
        use crate::runner::{fork::tools::StepReport, usage::stopped};
        let mut child = Tx::detached(self.tx, &fork.child);
        child.payer = self.payer;
        let admission = record.budget_hold.as_ref().map(|hold| &hold.admission_id);
        let mut step = 0;
        let mut changed = false;
        for (index, row) in rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row["type"] == "assistant")
        {
            step += 1;
            if step > record.steps {
                break;
            }
            let Some(mid) = row["id"].as_str().filter(|id| !id.is_empty()) else {
                continue;
            };
            let provider = row["model"]["providerID"].as_str().unwrap_or_default();
            let model = row["model"]["id"].as_str().unwrap_or_default();
            let completed = row["time"]["completed"].is_number() && row["error"].is_null();
            let usage = if completed {
                if let Some(admission_id) = admission {
                    child.record_fork_held_step(
                        mid,
                        &flight.run_id,
                        step as usize,
                        row,
                        admission_id,
                    )?;
                }
                child.payer_on_step(mid, row, None)?;
                let usage = crate::runner::usage::step(row);
                if admission.is_some() && usage.is_reported() {
                    record.settled_steps.insert(step);
                }
                usage
            } else {
                if record.reports.contains_key(&step) {
                    continue;
                }
                let groups = matching::groups(child.payer_queued()?);
                let (decision, _, response, _) = Self::opencode2_decision(&groups, row);
                let matched = response
                    .and_then(|id| {
                        groups.iter().find_map(|members| {
                            let at = members.iter().rposition(|item| {
                                item.report.provider_response_id.as_deref() == Some(id)
                            })?;
                            Some((members.as_slice(), at))
                        })
                    })
                    .or_else(|| Self::matched_group(&groups, &decision));
                let report = matched.map(|(members, at)| &members[at].report);
                let mut facts = crate::runner::usage::EntryFacts::none();
                facts.assistant = true;
                facts.usage = crate::runner::usage::step(row);
                facts.model = report
                    .map_or(model, |report| report.model.as_str())
                    .to_owned();
                facts.reply_marker = response.is_some()
                    || report.is_some_and(|report| {
                        report
                            .provider_response_id
                            .as_deref()
                            .is_some_and(|id| !id.is_empty())
                    });
                let harness = crate::runner::host::OPENCODE2;
                let usage = stopped::finalize(
                    harness,
                    row,
                    &facts,
                    report.and_then(Report::total).as_ref(),
                    || {
                        self.stopped_fork_request(
                            fork,
                            previous.iter().chain(&rows[..index]),
                            &facts.model,
                            harness,
                        )
                    },
                )?;
                if let Some((members, at)) = matched {
                    let mut bills = matching::group_rows(members, at, End::Matched(mid));
                    let bill = &mut bills[at];
                    if bill.provider_response_id.is_none() {
                        bill.provider_response_id = response.map(str::to_owned);
                    }
                    Self::apply_fork_cut(bill, admission, &usage);
                    child.remember_fork_cut(mid, &flight.run_id, bill, usage.clone())?;
                    child.payer_out(&bills)?;
                    child.tx.execute(
                        "DELETE FROM harness_runner_payer_report WHERE session_ref=?1 AND request_group=?2",
                        params![child.session_ref, members[0].group],
                    )?;
                } else if usage.reply_began {
                    if let Some(mut bill) = child
                        .fork_cut_without_report(fork, flight, mid, step, provider, model, response)
                    {
                        Self::apply_fork_cut(&mut bill, admission, &usage);
                        child.remember_fork_cut(mid, &flight.run_id, &bill, usage.clone())?;
                        child.payer_out(&[bill])?;
                    }
                }
                let counts = usage.counts();
                if !usage.reply_began && !counts.has_counts() {
                    continue;
                }
                let mut usage = stopped::step_counts(&counts);
                if counts.reasoning_included_in_output == Some(false) {
                    usage.output_tokens = usage
                        .output_tokens
                        .map(|count| count.saturating_add(counts.reasoning.unwrap_or(0)));
                }
                usage
            };
            record.reports.entry(step).or_insert_with(|| StepReport {
                provider: provider.to_owned(),
                model: model.to_owned(),
                usage: usage.into(),
                payer: None,
            });
            changed = true;
        }
        child.payer_flush(None)?;
        Ok(changed)
    }

    fn apply_fork_cut(
        row: &mut Row,
        admission: Option<&String>,
        usage: &crate::runner::usage::stopped::Usage,
    ) {
        row.admission_id = admission.cloned();
        row.outcome = Some(names::CUT.to_owned());
        row.usage_json = Some(usage.payer_json());
    }

    #[allow(clippy::too_many_arguments)]
    fn fork_cut_without_report(
        &self,
        fork: &crate::runner::fork::ForkRecord,
        flight: &crate::runner::fork::Flight,
        mid: &str,
        step: u64,
        provider: &str,
        model: &str,
        response: Option<&str>,
    ) -> Option<Row> {
        let payer = self.payer?;
        let identity = flight
            .admitted()
            .map(|admitted| (admitted.account.credential_id, admitted.account.account_id))
            .or_else(|| {
                fork.account
                    .as_ref()
                    .map(|account| (account.credential_id.clone(), account.account_id.clone()))
            });
        let account = identity.as_ref().map(|(_, account)| account.as_str());
        let billed = payer.head_billing(OPENCODE, &fork.head, account);
        let charge_basis = billed
            .as_ref()
            .and_then(|billed| billed.charge_basis.clone());
        let (auth_selection, account_ref) = match identity {
            Some((credential, account)) => (credential, Some(account)),
            None => {
                let billed = billed?;
                (billed.auth_selection, billed.account_ref)
            }
        };
        Some(Row {
            attempt_id: format!("{}/{step}", flight.run_id),
            harness: OPENCODE.into(),
            session: fork.child.clone(),
            request_kind: kinds::MAIN.into(),
            step_ref: Some(mid.to_owned()),
            provider: provider.to_owned(),
            model: model.to_owned(),
            charge_basis,
            paid_credits: false,
            auth_selection,
            sign_in: None,
            account_ref,
            admission_id: None,
            run_id: None,
            turn_id: None,
            outcome: None,
            provider_request_id: None,
            provider_response_id: response.map(str::to_owned),
            usage_json: None,
        })
    }

    fn stopped_fork_request<'a>(
        &self,
        fork: &crate::runner::fork::ForkRecord,
        preceding: impl DoubleEndedIterator<Item = &'a Value>,
        model: &str,
        harness: &str,
    ) -> rusqlite::Result<Option<crate::runner::usage::stopped::Request>> {
        use crate::runner::usage::{
            self,
            stopped::{Content, Request, Tokenizer},
        };
        let tokenizer = Tokenizer::new(model);
        let mut appended = 0u64;
        for row in preceding.rev() {
            appended = appended.saturating_add(
                Content::new(harness, row, false)
                    .count(&tokenizer, false)
                    .unwrap_or(0),
            );
            if row["type"] == "assistant"
                && row["time"]["completed"].is_number()
                && row["error"].is_null()
            {
                let usage = usage::step(row);
                let read = usage.cached_input_tokens.unwrap_or(0);
                return Ok(Some(Request {
                    previous: usage
                        .input_tokens
                        .unwrap_or(0)
                        .saturating_add(read)
                        .saturating_add(usage.cache_write_tokens.unwrap_or(0)),
                    cache_read: read != 0,
                    appended,
                }));
            }
        }
        let Some(session) = self.session::<crate::runner::SessionRecord>()? else {
            return Ok(None);
        };
        let Some(ordinal) = self.entry_ordinal(&session.lineage, &fork.at)? else {
            return Ok(None);
        };
        let Some(mut request) =
            self.stopped_request(harness, &session.lineage, ordinal.saturating_add(1), model)?
        else {
            return Ok(None);
        };
        request.appended = request.appended.saturating_add(appended);
        Ok(Some(request))
    }

    /// Queue the payer row of a fork's model request that no transcript or billing report
    /// covers: its host billed it from the answer itself (`runner::fork`).
    pub(crate) fn payer_fork_answer(&self, row: &Row) -> rusqlite::Result<()> {
        self.payer_out(std::slice::from_ref(row))
    }

    fn opencode2_remember_error(
        &self,
        mid: &str,
        counts: RowCounts,
        response_id: Option<&str>,
        now: u64,
        run_id: Option<&str>,
    ) -> rusqlite::Result<()> {
        let key = format!("{OPENCODE_AWAITING_PREFIX}{mid}");
        let data = AwaitingOpenCode {
            counts,
            response_id: response_id.map(str::to_owned),
        };
        let added = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_payer_awaiting(session_ref,response_id,step_ref,stored_at_ms)
             VALUES (?1,?2,?3,?4)",
            params![self.session_ref, key, super::encode(&data)?, now as i64],
        )?;
        if added != 0 {
            self.remember_payer_run(&key, run_id)?;
        }
        self.tx.execute(
            "DELETE FROM harness_runner_payer_awaiting WHERE session_ref=?1 AND response_id IN (
                SELECT response_id FROM harness_runner_payer_awaiting
                WHERE session_ref=?1 AND response_id>=?2 AND response_id<?3
                ORDER BY stored_at_ms DESC,response_id DESC LIMIT -1 OFFSET ?4)",
            params![
                self.session_ref,
                OPENCODE_AWAITING_PREFIX,
                OPENCODE_AWAITING_END,
                OPENCODE_AWAITING_LIMIT
            ],
        )?;
        Ok(())
    }

    fn opencode2_match_late_refusal(
        &self,
        report: &Report,
        session: &str,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let cutoff = now.saturating_sub(crate::payer::WAIT_MS);
        let mut query = self.tx.prepare(
            "SELECT response_id,step_ref,run_id FROM harness_runner_payer_awaiting
             LEFT JOIN harness_runner_payer_pending_run USING(session_ref,response_id)
             WHERE session_ref=?1 AND response_id>=?2 AND response_id<?3 AND stored_at_ms>?4
             ORDER BY stored_at_ms,response_id LIMIT ?5",
        )?;
        let rows = query.query_map(
            params![
                self.session_ref,
                OPENCODE_AWAITING_PREFIX,
                OPENCODE_AWAITING_END,
                cutoff as i64,
                OPENCODE_AWAITING_LIMIT
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?;
        let mut agreed = None;
        for row in rows {
            let (key, data, run_id) = row?;
            let data: AwaitingOpenCode = super::decode(&data)?;
            if !matching::agrees(report, &data.counts) {
                continue;
            }
            match report
                .provider_response_id
                .as_deref()
                .zip(data.response_id.as_deref())
            {
                Some((reported, stored)) if reported == stored => {
                    agreed = Some((key, run_id));
                    break;
                }
                Some(_) => continue,
                None if agreed.is_none() => agreed = Some((key, run_id)),
                None => {}
            }
        }
        let Some((key, run_id)) = agreed else {
            return Ok(false);
        };
        let mid = &key[OPENCODE_AWAITING_PREFIX.len()..];
        // The step's hint is already built. Tie only this send to the existing reply;
        // other reports for the request can still be waiting for their own fate.
        let mut row = Row::main(report, OPENCODE, session, Some(mid.to_owned()));
        self.apply_stopped_payer_usage(&mut row, mid)?;
        let (held_run, admission_id) = self.held_step_placement(mid)?.unzip();
        row.admission_id = admission_id;
        if let Some(run_id) = run_id.or(held_run) {
            if self.payer_fork()?.is_none() {
                row.attribute_run(self.session_ref, &run_id);
            }
        }
        self.payer_out(&[row])?;
        self.tx.execute(
            "DELETE FROM harness_runner_payer_awaiting WHERE session_ref=?1 AND response_id=?2",
            params![self.session_ref, key],
        )?;
        Ok(true)
    }

    fn opencode2_step(
        &self,
        mid: &str,
        row: &Value,
        run_id: Option<&str>,
    ) -> rusqlite::Result<StepCache> {
        let groups = matching::groups(self.payer_queued()?);
        let (decision, row, response_id, reply_errored) = Self::opencode2_decision(&groups, row);
        if reply_errored && !row.is_zero() && !matches!(decision, Decision::Matched { .. }) {
            self.opencode2_remember_error(mid, row, response_id, self.payer_now(), run_id)?;
        }
        self.settle_opencode2_step(mid, run_id, groups, decision, row, response_id)
    }

    fn opencode2_decision<'a>(
        groups: &[Vec<Queued>],
        row: &'a Value,
    ) -> (Decision, RowCounts, Option<&'a str>, bool) {
        let response_id = row["provider_response_id"]
            .as_str()
            .filter(|id| !id.is_empty());
        let reply_errored = !row["error"].is_null()
            || matches!(row["finish"].as_str(), Some("error" | "content-filter"));
        let row = RowCounts::opencode2(row);
        (
            matching::on_row(groups, &row, response_id, reply_errored),
            row,
            response_id,
            reply_errored,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn settle_opencode2_step(
        &self,
        mid: &str,
        run_id: Option<&str>,
        groups: Vec<Vec<Queued>>,
        decision: Decision,
        row: RowCounts,
        response_id: Option<&str>,
    ) -> rusqlite::Result<StepCache> {
        match decision {
            Decision::Nothing => Ok(StepCache::NoReport),
            Decision::Matched {
                group,
                report,
                agreeing,
                leftovers,
            } => {
                let mut cache = StepCache::NoReport;
                for members in &groups {
                    let id = members[0].group;
                    if leftovers.contains(&id) {
                        self.payer_resolve(
                            members,
                            members.len() - 1,
                            End::Leftover,
                            None,
                            None,
                            None,
                        )?;
                    } else if id == group {
                        let selected = &members[report].report;
                        if agreeing > 1 {
                            tracing::warn!(target: "payer", session = %self.session_ref, message_id = %mid,
                                attempt_id = %selected.attempt_id, agreeing,
                                matched_response_id = response_id.is_some_and(|id| selected.provider_response_id.as_deref() == Some(id)),
                                "multiple billing reports agree with the stored row; selected one send");
                        }
                        cache = StepCache::matched(selected);
                        let (held_run, admission_id) = self.held_step_placement(mid)?.unzip();
                        let run_id = if held_run.is_some() && self.payer_fork()?.is_some() {
                            None
                        } else {
                            run_id.or(held_run.as_deref())
                        };
                        self.payer_resolve(
                            members,
                            report,
                            End::Matched(mid),
                            admission_id,
                            run_id,
                            Some(mid),
                        )?;
                    }
                }
                Ok(cache)
            }
            Decision::Mismatch { group } => {
                let Some(members) = groups.iter().find(|members| members[0].group == group) else {
                    return Ok(StepCache::NoReport);
                };
                let last = members.len() - 1;
                if let Some(payer) = self.payer {
                    payer.count_mismatch();
                }
                tracing::warn!(target: "payer", session = %self.session_ref, message_id = %mid,
                    attempt_id = %members[last].report.attempt_id,
                    report = ?members[last].report.total(), row = ?row,
                    "no queued billing report agrees with the stored row; the oldest goes out unmatched");
                self.payer_resolve(members, last, End::Unmatched, None, None, None)?;
                Ok(StepCache::NoReport)
            }
        }
    }

    fn pi_step(&self, mid: &str, row: &Value, run_id: Option<&str>) -> rusqlite::Result<StepCache> {
        let Some(response) = row["message"]["responseId"]
            .as_str()
            .filter(|id| !id.is_empty())
        else {
            return Ok(StepCache::NoReport);
        };
        let Ok(step_ref) =
            crate::runner::step_events::harness_step_ref(crate::runner::host::PI, row, mid)
        else {
            return Ok(StepCache::NoReport);
        };
        if let Some(matched) = self.pi_match(response, &step_ref, Some(mid), run_id)? {
            return Ok(matched);
        }
        // The report hasn't come yet: the row waits for it, for as long as a report waits
        // for its row. The hint built for this write leaves `cache` out; it is not held
        // for the report, and not republished when the report arrives.
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_payer_awaiting(session_ref,response_id,step_ref,stored_at_ms)
             VALUES (?1,?2,?3,?4)",
            params![self.session_ref, response, step_ref, self.payer_now() as i64],
        )?;
        self.remember_payer_run(response, run_id)?;
        Ok(StepCache::NoReport)
    }

    fn payer_now(&self) -> u64 {
        self.payer
            .map_or_else(thalamus_high_water::now_ms, Payer::now)
    }

    /// Send the session's queued requests out as leftovers ([`crate::payer::matching`]):
    /// every one when `cutoff` is `None` (the session is done or retiring), otherwise
    /// those whose newest report arrived at or before `cutoff`. Rows still waiting for
    /// their report are forgotten the same way.
    ///
    /// A request is not given up for its age while the run that made it is under way,
    /// because its row may still come: OpenCode 2 stores a reply as finished only when
    /// the reply's tool calls have ended, and a tool call can run far longer than the
    /// wait. Given up early, such a request went out unmatched and its call was billed
    /// with no payer. Astrocyte's own wait for a payer row counts from the reply's
    /// finish, so a row matched then is in time. A request older than every run under
    /// way belongs to a run that has ended, and age decides for it as before.
    pub fn payer_flush(&self, cutoff: Option<u64>) -> rusqlite::Result<()> {
        let under_way_since = match cutoff {
            Some(_) => self.payer_run_under_way_since()?,
            None => None,
        };
        for members in matching::groups(self.payer_queued()?) {
            let newest = members
                .iter()
                .map(|item| item.received_at_ms)
                .max()
                .unwrap_or(0);
            let row_may_come = under_way_since.is_some_and(|since| newest >= since);
            if cutoff.is_none_or(|cutoff| newest <= cutoff && !row_may_come) {
                self.payer_resolve(&members, members.len() - 1, End::Leftover, None, None, None)?;
            }
        }
        self.tx.execute(
            "DELETE FROM harness_runner_payer_awaiting WHERE session_ref=?1 AND (?2 IS NULL OR stored_at_ms<=?2)",
            params![self.session_ref, cutoff.map(|cutoff| cutoff as i64)],
        )?;
        Ok(())
    }

    /// As the session's lifetime is retired, before its tables are erased: its queued
    /// requests go out as leftovers, so retiring it loses none. A store older than these
    /// tables (an older copy of the store, onto which `crate::removals` replays this
    /// retirement) has nothing queued.
    pub(in crate::runner) fn payer_retire(&self) -> rusqlite::Result<()> {
        let exists: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_payer_report')",
            [],
            |r| r.get(0),
        )?;
        if exists {
            self.payer_flush(None)?;
        }
        Ok(())
    }

    /// Up to `limit` outbox rows, oldest first, with their outbox positions.
    pub fn payer_outbox(&self, limit: usize) -> rusqlite::Result<Vec<(i64, Row)>> {
        let mut query = self
            .tx
            .prepare("SELECT seq, row FROM harness_runner_payer_outbox ORDER BY seq LIMIT ?1")?;
        let rows = query
            .query_map([limit as i64], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(seq, row)| Ok((seq, super::decode(&row)?)))
            .collect()
    }

    /// When the oldest run of this session that hasn't ended began, if one is under way.
    fn payer_run_under_way_since(&self) -> rusqlite::Result<Option<u64>> {
        let since: Option<i64> = self.tx.query_row(
            "SELECT MIN(json_extract(summary,'$.started_at'))
             FROM harness_runner_run INDEXED BY harness_runner_live_run
             WHERE session_ref=?1 AND json_extract(summary,'$.state') IN ('active','pending')",
            [self.session_ref],
            |r| r.get(0),
        )?;
        Ok(since.map(|since| since as u64))
    }

    /// The sessions with queued reports or waiting rows that may be due to go out:
    /// those with a report or a waiting row older than `cutoff`, and those that are done
    /// or no longer recorded. A report whose run is still under way is not due for its
    /// age ([`Tx::payer_flush`]), so a session waiting only on such reports costs no
    /// write at each round. Every report wakes a round, and an old chat has thousands of runs,
    /// so only the runs that go on are looked at.
    pub fn payer_due(&self, cutoff: u64) -> rusqlite::Result<Vec<String>> {
        let mut query = self.tx.prepare_cached(
            "SELECT DISTINCT q.session_ref FROM (
                SELECT p.session_ref, p.received_at_ms AS at, EXISTS(
                    SELECT 1 FROM harness_runner_run r INDEXED BY harness_runner_live_run
                    WHERE r.session_ref=p.session_ref
                      AND json_extract(r.summary,'$.state') IN ('active','pending')
                      AND json_extract(r.summary,'$.started_at')<=p.received_at_ms) AS row_may_come
                FROM harness_runner_payer_report p
                UNION ALL SELECT session_ref, stored_at_ms, 0 FROM harness_runner_payer_awaiting) q
             LEFT JOIN harness_runner_session s ON s.session_ref=q.session_ref
             WHERE (q.at<=?1 AND NOT q.row_may_come) OR s.session_ref IS NULL
                OR json_extract(s.record,'$.expired_at') IS NOT NULL
                OR json_extract(s.record,'$.ended_reason') IS NOT NULL",
        )?;
        let rows = query
            .query_map([cutoff as i64], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(rows)
    }

    /// Whether this session is done: ended for good, or no longer recorded.
    fn payer_session_done(&self) -> rusqlite::Result<bool> {
        if let Some(fork) = self.payer_fork()? {
            return Ok(fork.finished_at_ms.is_some() || fork.child_deleted);
        }
        Ok(self
            .tx
            .query_row(
                "SELECT json_extract(record,'$.expired_at') IS NOT NULL
                     OR json_extract(record,'$.ended_reason') IS NOT NULL
                 FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(true))
    }

    /// Every session record, in the form [`Payer::observe`] reads: its harness, host
    /// session, owner and whether it ended.
    pub fn payer_records(&self) -> rusqlite::Result<Vec<(String, Value)>> {
        let mut query = self.tx.prepare(
            "SELECT session_ref, json_extract(record,'$.harness'), json_extract(record,'$.host.native_id'),
                    json_extract(record,'$.owner'),
                    json_extract(record,'$.expired_at') IS NOT NULL OR json_extract(record,'$.ended_reason') IS NOT NULL
             FROM harness_runner_session",
        )?;
        let rows = query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, bool>(4)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows
            .into_iter()
            .map(|(session_ref, harness, native, owner, done)| {
                let owner = owner
                    .and_then(|owner| serde_json::from_str::<Value>(&owner).ok())
                    .unwrap_or(Value::Null);
                let record = json!({
                    "harness": harness,
                    "host": {"native_id": native},
                    "owner": owner,
                    "ended_reason": if done { json!("done") } else { Value::Null },
                });
                (session_ref, record)
            })
            .collect())
    }
}

impl Runner {
    /// Retry the payer database independently of the report queue in the runner store.
    pub fn start_payer(
        self: &Arc<Self>,
        root: &std::path::Path,
        astrocyte: Option<Arc<dyn crate::compaction::client::Transport>>,
        declare: std::collections::BTreeSet<&'static str>,
    ) {
        use tokio::time::{Duration, Instant};
        let root = root.to_owned();
        let start = move |runner: &Arc<Self>| match Payer::open_declaring(
            &root,
            astrocyte.clone(),
            declare.clone(),
        )
        .and_then(|payer| runner.enable_payer(payer))
        {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(target: "payer", %error, "the payer store is unavailable; queued reports wait for it");
                false
            }
        };
        if start(self) {
            return;
        }
        let runner = Arc::downgrade(self);
        let mut next = Instant::now() + Duration::from_secs(15);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep_until(next).await;
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                if start(&runner) {
                    return;
                }
                next = Instant::now() + Duration::from_secs(60);
            }
        });
    }

    /// A private Pi can report a new id before the runner records its replacement
    /// handle. Keep payer attribution current for the same owner before answering open.
    #[cfg(any(unix, windows))]
    pub fn rebind_pi_payer(
        &self,
        reference: &str,
        key: &str,
        native: &str,
    ) -> Result<(), crate::runner::Refusal> {
        let Some(payer) = self
            .store
            .payer
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return Ok(());
        };
        let Some(record) = self.session(reference)?.filter(|record| {
            record.key == key
                && record.launch.private_host_paths.is_some()
                && record.expired_at.is_none()
                && record.ended_reason.is_none()
        }) else {
            return Ok(());
        };
        // No runner record changes here; the wake transaction sets its new handle.
        payer.observe(
            reference,
            &json!({"harness": record.harness, "owner": record.owner,
            "host":{"native_id":native}}),
        );
        Ok(())
    }

    /// Open the runner's side of the payer store: every session already recorded is
    /// declared before any of its requests goes out, and [`crate::payer::run`] starts
    /// writing the runner's decided rows.
    pub fn enable_payer(self: &Arc<Self>, payer: Arc<Payer>) -> Result<(), Error> {
        for (session_ref, record) in self.store.read("", |tx| tx.payer_records())? {
            payer.try_observe(&session_ref, &record)?;
        }
        for fork in self
            .store
            .read("", |tx| tx.all_forks::<crate::runner::fork::ForkRecord>())?
        {
            payer.try_observe_fork(&fork)?;
        }
        *self.store.payer.write().unwrap_or_else(|p| p.into_inner()) = Some(payer.clone());
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(crate::payer::run(Arc::downgrade(self), payer));
            }
            Err(_) => {
                tracing::warn!(target: "payer", "no runtime to write payer rows on; they wait in the runner store");
            }
        }
        Ok(())
    }

    /// The payer store, when it is open.
    pub fn payer(&self) -> Option<Arc<Payer>> {
        self.store
            .payer
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Queue the payer row of a request that the module itself sent and read the answer of. It
    /// waits in the runner store until the payer store has it.
    pub fn queue_payer_row(self: &Arc<Self>, row: Row) {
        self.until_stored(move |runner| {
            let queued = runner
                .store
                .write("", |tx| tx.payer_out(std::slice::from_ref(&row)));
            if let Err(error) = &queued {
                tracing::warn!(target: "payer", session = %row.session, attempt_id = %row.attempt_id, %error,
                    "a payer row could not be queued");
            }
            queued.is_ok()
        });
    }

    /// Take the billing report of a request that the module's own gateway sent for `run_id`.
    pub fn take_gateway_report(
        self: &Arc<Self>,
        session_ref: &str,
        report: Value,
        run_id: Option<&str>,
    ) {
        self.take_warm_report(session_ref, report, run_id, None);
    }

    /// [`Self::take_gateway_report`] for a request that kept the chat's cache alive, on the
    /// budget hold that was placed under `admission_id`.
    pub fn take_warm_report(
        self: &Arc<Self>,
        session_ref: &str,
        report: Value,
        run_id: Option<&str>,
        admission_id: Option<&str>,
    ) {
        let session_ref = session_ref.to_owned();
        // Only the in-process gateway supplies the credential selection with
        // this report. A plugin's raw JSON cannot assert a different sign-in.
        let sign_in = report.get("sign_in").and_then(|value| {
            serde_json::from_value::<cortexkit_role_routing::sign_in::AttemptSignIn>(value.clone())
                .ok()
        });
        let (run_id, admission_id) = (run_id.map(str::to_owned), admission_id.map(str::to_owned));
        self.until_stored(move |runner| {
            runner
                .store_billing_report(
                    &session_ref,
                    &report,
                    run_id.as_deref(),
                    admission_id.as_deref(),
                    sign_in.as_ref(),
                )
                .is_ok()
        });
    }

    /// Do `store` now, and again after each pause of [`STORE_AGAIN`] while it says that it
    /// couldn't store. A plugin sends its report again until it is taken. What the module's own
    /// requests cost is known nowhere else, and a full disk or a busy database can last a while.
    fn until_stored(self: &Arc<Self>, store: impl Fn(&Self) -> bool + Send + 'static) {
        if store(self) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let runner = Arc::downgrade(self);
        runtime.spawn(async move {
            for pause in STORE_AGAIN {
                tokio::time::sleep(pause).await;
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                if store(&runner) {
                    return;
                }
            }
        });
    }

    /// Take a routing report of `session_ref` that is a billing report, and say whether it
    /// was one. A billing report is never handed on to routing, whatever becomes of it.
    pub fn take_billing_report(&self, session_ref: &str, report: &Value) -> bool {
        self.take_billing_report_for_run(session_ref, report, None)
            .unwrap_or(false)
    }

    /// Only the in-process Claude Code gateway can pass a run here. The routing wire
    /// reports no run id: a plugin cannot choose a run to bill.
    pub fn take_billing_report_for_run(
        &self,
        session_ref: &str,
        report: &Value,
        gateway_run: Option<&str>,
    ) -> Result<bool, &'static str> {
        self.store_billing_report(session_ref, report, gateway_run, None, None)
    }

    fn store_billing_report(
        &self,
        session_ref: &str,
        report: &Value,
        gateway_run: Option<&str>,
        admission_id: Option<&str>,
        sign_in: Option<&cortexkit_role_routing::sign_in::AttemptSignIn>,
    ) -> Result<bool, &'static str> {
        if self.mode == crate::runner::RunnerMode::Personal {
            return Ok(!matches!(Report::read(report), Read::NotBilling));
        }
        // Every billing report taken is logged with its attempt id, also the ones that
        // write no row: when a request ends up without a payer row, these lines say
        // whether its report never arrived or arrived and was set aside.
        let report = match Report::read(report) {
            Read::NotBilling => return Ok(false),
            Read::Early => {
                tracing::info!(target: "payer", session = %session_ref,
                    attempt_id = report[names::ATTEMPT_ID].as_str().unwrap_or_default(),
                    "a billing report without an outcome was taken as its request's early part; the part sent when the request ends writes the row");
                return Ok(true);
            }
            Read::Malformed(member) => {
                tracing::warn!(target: "payer", session = %session_ref, member,
                    attempt_id = report[names::ATTEMPT_ID].as_str().unwrap_or_default(),
                    "a billing report lacks a member its payer row needs, or has it in the wrong type; dropped");
                return Ok(true);
            }
            Read::Billing(mut report) => {
                report.admission_id = admission_id.map(str::to_owned);
                report.sign_in = sign_in.cloned();
                report
            }
        };
        // A request of a chat that is moving, or has moved since, was still made here.
        if let Err(error) = self.store.write_past_gate(session_ref, |tx| {
            tx.take_billing(&report, tx.payer_now(), gateway_run)
        }) {
            tracing::warn!(target: "payer", session = %session_ref, %error,
                "a billing report could not be queued");
            return Err("shim_unavailable");
        }
        tracing::info!(target: "payer", session = %session_ref, attempt_id = %report.attempt_id,
            attempt = report.attempt, kind = %report.request_kind, outcome = %report.outcome,
            "a billing report was stored in the queue");
        Ok(true)
    }

    /// One round of the payer writer: send out the requests past [`crate::payer::WAIT_MS`]
    /// and those of finished sessions, then write the outbox to the payer store
    /// ([`Store::payer_drain`]). Returns how many rows were written.
    pub(crate) fn payer_round(&self, payer: &Payer) -> Result<usize, Error> {
        for fork in self
            .store
            .read("", |tx| tx.all_forks::<crate::runner::fork::ForkRecord>())?
        {
            payer.observe_fork(&fork);
        }
        let cutoff = payer.now().saturating_sub(crate::payer::WAIT_MS);
        self.store.payer_settle_due(cutoff)?;
        self.store.payer_drain(payer)
    }
}

impl Store {
    /// Decide the requests of every session that wait for a step no longer to be expected
    /// ([`Tx::payer_due`]). This computer made them, so it bills them although the session has
    /// moved away since. A session that can't be written doesn't hold up the others.
    pub fn payer_settle_due(&self, cutoff: u64) -> Result<(), Error> {
        for session_ref in self.read("", |tx| tx.payer_due(cutoff))? {
            let settled = self.write_past_gate(&session_ref, |tx| {
                let cutoff = (!tx.payer_session_done()?).then_some(cutoff);
                tx.payer_flush(cutoff)
            });
            if let Err(error) = settled {
                tracing::warn!(target: "payer", session = %session_ref, %error,
                    "a session's waiting requests can't be billed yet");
            }
        }
        Ok(())
    }

    /// Write the outbox to the payer store in batches, oldest first, deleting each batch
    /// once the payer store has it. Returns how many rows were new there.
    pub fn payer_drain(&self, payer: &Payer) -> Result<usize, Error> {
        let mut written = 0;
        loop {
            let batch = self.read("", |tx| tx.payer_outbox(crate::payer::BATCH))?;
            let Some(&(through, _)) = batch.last() else {
                break;
            };
            let rows: Vec<Row> = batch.iter().map(|(_, row)| row.clone()).collect();
            written += payer.insert(&rows)?;
            self.write("", |tx| {
                tx.tx.execute(
                    "DELETE FROM harness_runner_payer_outbox WHERE seq<=?1",
                    [through],
                )?;
                Ok(())
            })?;
            if batch.len() < crate::payer::BATCH {
                break;
            }
        }
        Ok(written)
    }
}
