//! An undo applied in place: a person removed a session's newest messages on the host,
//! and the runner drops the same entries from the end of the session's current history
//! line, with everything stored only about them, in one write. The line keeps its id;
//! the session's history version rises in place.
//! The same cut serves a host replacing messages after a kept prefix (`PrefixPlan`),
//! with the replacement entries stored before that transaction commits.
//!
//! The catalog row of a line is both the line's read bound and the next ordinal to hand
//! out, a full read of the line expects its rows to run contiguously up to that end, and
//! the store's open check compares the catalog with the rows it counts. So the removed
//! rows are deleted, never kept behind a lowered end, and the catalog is moved back to
//! describe the rows that remain. Readers see an ordinary shorter line with contiguous
//! rows up to its catalog end.
//! No stored shape changes: a build from before in-place prefix rewrites reads the cut
//! and appended line as an ordinary line and needs no conversion or repair on rollback.
//!
//! Lifetime message assignments from `keep_end` on are all forgotten, including any
//! assignment with no entry on the line. Assignments before the cut are not inspected:
//! unlike `Tx::forget_numbers_off_line` after a copy, a cut does not sweep an off-line
//! assignment inside the kept prefix.
//!
//! A retained window is clean when every lifetime assignment at or above its first
//! ordinal names a message with an entry on the current line. Ordinary intake inserts
//! each entry with its assignment in one transaction; deleting suffix entries and all
//! suffix assignments preserves this invariant. A legacy assignment for an absent
//! message before `keep_end` is left untouched by a cut: a resent message still looks
//! numbered to intake's fresh-turn classification. A copy's off-line-number sweep
//! removes that assignment; this suffix-only operation does not repair a dirty prefix.
//! Historical shown part numbers (`runner_part_number`) are a separate table and stay.
//!
//! The work is proportional to what is removed: each statement reads or deletes rows by
//! a key that starts at the removed entries (their ordinals, or their message ids), never
//! by walking the rows that remain. A few things scale with something else, all small:
//! - the session's pending landing intents;
//! - the media index rows of the line, only when a removed entry has no descriptor record:
//!   that table has no index by message id, and the record names the rows to delete;
//! - the surviving entries of a run that the cut goes through the middle of, which are
//!   read again to recount that run's summary, unless the caller did so before its write
//!   ([`run_folds`]);
//! - only when none of the entries just before the cut belongs to a run, the line's run
//!   summaries, to find the run of the newest entry that does.
//!
//! What stays, and why:
//! - send records, run records and a run's recorded tool calls: they say what a caller
//!   asked for and what a run did, and callers hold their ids. A send delivered as a
//!   removed message stays delivered: the person removed it on purpose, and delivering it
//!   again would undo that.
//! - session usage, and the per-message marks that keep a step from being counted twice:
//!   usage is spend, which never decreases on a revert (llm-runner §4.3).
//! - run owners recorded from receipts and entries (`harness_runner_mid_owner`): intake
//!   consults them for user ids and parent ids when messages return, and for the own id of a
//!   message that a change of harness brought along. It does not look up any other
//!   unparented reply's own id there, so prefix rewrites also carry each removed
//!   entry's run in their plan for replies stored again.
//! - person-only command invocations: their own retention ends them.
//! - the compaction service's own state (its views, window base, part numbers and reply
//!   views, kept by `crate::neutral`): a compaction step finds a base or view edit that
//!   names a removed message by itself and reads the whole transcript instead, and part
//!   numbers keep every part they were given by design, since a revert can give a removed
//!   part's number to a new part.
use super::*;
use crate::runner::descriptor::{Payload, Reference};
use crate::runner::SessionRecord;
use crate::sqlite_integer::{optional_sql_i64, read_u64, sql_i64};

/// A planned removal of a history line's newest entries, used by undo, prefix
/// replacement and host-journal intake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineCut {
    pub lineage: String,
    /// The line's end when the cut was planned: the ordinal its next entry would take.
    pub end: u64,
    /// The line's end after the cut: entries from this ordinal on are removed.
    pub keep_end: u64,
}

/// One stored entry, as the cut reads it from the line's index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LineEntry {
    pub ordinal: u64,
    pub mid: String,
    /// Whether the host stores this message too; the runner writes some entries itself.
    pub host: bool,
    pub run_id: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CutOutcome {
    /// The entries are gone; their message ids, oldest first.
    Cut(Vec<String>),
    /// The line changed after the cut was planned (another write appended to it, or the
    /// session moved to another line): plan again from a fresh read.
    Moved,
    /// The line can't be cut in place, for the reason named: the caller keeps the
    /// survivors by copying them to a new line instead.
    Unfit(&'static str),
}

/// Work the cut did, for the tests that check it stays proportional to what it removes:
/// rows its queries returned, rows its statements changed, and SQLite virtual-machine
/// steps, which grow with every row a statement visits, matched or not.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CutCost {
    pub rows_read: u64,
    pub rows_written: u64,
    pub vm_steps: u64,
}

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    static CUT_COST: std::cell::Cell<CutCost> = const { std::cell::Cell::new(CutCost {
        rows_read: 0, rows_written: 0, vm_steps: 0,
    }) };
}

/// The work counted since the last call, on this thread.
#[cfg(any(test, feature = "test-seams"))]
pub fn take_cut_cost() -> CutCost {
    CUT_COST.replace(CutCost::default())
}

#[cfg(any(test, feature = "test-seams"))]
fn count(read: usize, written: usize, statement: &rusqlite::Statement<'_>) {
    let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
    CUT_COST.with(|cell| {
        let mut cost = cell.get();
        cost.rows_read += read as u64;
        cost.rows_written += written as u64;
        cost.vm_steps += u64::try_from(steps).unwrap_or(0);
        cell.set(cost);
    });
}

impl Tx<'_> {
    /// [`Self::truncate_line`], and on `Cut` also record in the same transaction that
    /// the raised history version changed nothing before `cut.keep_end`, so a history
    /// cursor anchored before it stays valid. `Moved` (the line no longer matches the
    /// plan) and `Unfit` (the suffix cannot be cut in place) write nothing. The caller may store
    /// replacement entries after the cut before committing.
    pub fn cut_current_line(&mut self, cut: &LineCut, now: u64) -> rusqlite::Result<CutOutcome> {
        self.cut_current_line_folded(cut, now, None)
    }

    /// [`Self::cut_current_line`], with the summaries of the runs that lose entries when
    /// they were folded before this write ([`run_folds`]). The caller checked that they
    /// still apply ([`Self::folds_still_apply`]).
    pub(crate) fn cut_current_line_folded(
        &mut self,
        cut: &LineCut,
        now: u64,
        folded: Option<&run_folds::FoldedRuns>,
    ) -> rusqlite::Result<CutOutcome> {
        let outcome = self.truncate_line_folded(cut, now, folded)?;
        if matches!(outcome, CutOutcome::Cut(_)) {
            self.note_history_rewrite(Some(cut.keep_end))?;
        }
        Ok(outcome)
    }

    /// Run one statement of the cut, counting its work for the tests.
    fn cut_execute(&self, sql: &str, params: impl rusqlite::Params) -> rusqlite::Result<usize> {
        let mut statement = self.tx.prepare(sql)?;
        let changed = statement.execute(params)?;
        #[cfg(any(test, feature = "test-seams"))]
        count(0, changed, &statement);
        Ok(changed)
    }

    /// Run one query of the cut, counting its work for the tests.
    fn cut_query<T>(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        row: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Vec<T>> {
        let mut statement = self.tx.prepare(sql)?;
        let rows = statement
            .query_map(params, row)?
            .collect::<rusqlite::Result<Vec<T>>>()?;
        #[cfg(any(test, feature = "test-seams"))]
        count(rows.len(), 0, &statement);
        Ok(rows)
    }

    /// The ordinal of message `mid` on `lineage`, if the line holds it.
    pub(crate) fn line_ordinal(&self, lineage: &str, mid: &str) -> rusqlite::Result<Option<u64>> {
        Ok(self
            .cut_query(
                "SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
                params![self.session_ref, lineage, mid],
                |r| read_u64(r, 0),
            )?
            .pop())
    }

    /// The ordinal of message `mid` on `lineage` and the digest it is stored under, if
    /// the line holds it.
    pub(crate) fn line_digest(
        &self,
        lineage: &str,
        mid: &str,
    ) -> rusqlite::Result<Option<(u64, String)>> {
        Ok(self
            .cut_query(
                "SELECT ordinal, entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
                params![self.session_ref, lineage, mid],
                |r| Ok((read_u64(r, 0)?, r.get(1)?)),
            )?
            .pop())
    }

    /// The first host entry at or after `ordinal`, if the line holds one there.
    pub(crate) fn first_host_ordinal_at_or_after(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<u64>> {
        Ok(self
            .cut_query(
                "SELECT ordinal FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 AND origin='host'
                 ORDER BY ordinal LIMIT 1",
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                |r| read_u64(r, 0),
            )?
            .pop())
    }

    /// The entries of `lineage` from ordinal `from` on, oldest first, from the index
    /// alone.
    pub(crate) fn line_entries_from(
        &self,
        lineage: &str,
        from: u64,
    ) -> rusqlite::Result<Vec<LineEntry>> {
        self.cut_query(
            "SELECT ordinal, mid, origin, run_id FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 ORDER BY ordinal",
            params![self.session_ref, lineage, sql_i64(from)?],
            |r| {
                Ok(LineEntry {
                    ordinal: read_u64(r, 0)?,
                    mid: r.get(1)?,
                    host: r.get::<_, String>(2)? == "host",
                    run_id: r.get(3)?,
                })
            },
        )
    }

    /// The host messages of `lineage` numbered from `from` up to, not including,
    /// `before`, newest first and at most `limit` of them.
    pub(crate) fn host_entries_between(
        &self,
        lineage: &str,
        from: u64,
        before: u64,
        limit: usize,
    ) -> rusqlite::Result<Vec<LineEntry>> {
        self.cut_query(
            "SELECT ordinal, mid, run_id FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 AND ordinal<?4 AND origin='host'
             ORDER BY ordinal DESC LIMIT ?5",
            params![
                self.session_ref,
                lineage,
                sql_i64(from)?,
                sql_i64(before)?,
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            |r| {
                Ok(LineEntry {
                    ordinal: read_u64(r, 0)?,
                    mid: r.get(1)?,
                    host: true,
                    run_id: r.get(2)?,
                })
            },
        )
    }

    /// Why `lineage` cannot keep only entries before `keep_end` by suffix deletion:
    /// - `cut_below_window`: the new end would precede the first retained ordinal;
    ///   deleting a suffix cannot move the window's start or rebuild its missing prefix.
    /// - `compaction_cut_removed`: the recorded compaction boundary's first entry would
    ///   be removed, leaving that boundary without the entry it requires.
    /// - `compaction_head_removed`: the recorded head's through-ordinal would be removed.
    ///
    /// The copy fallback rebuilds the line and its boundary; this operation does not.
    pub(crate) fn line_cut_unfit(
        &self,
        lineage: &str,
        keep_end: u64,
    ) -> rusqlite::Result<Option<&'static str>> {
        if keep_end < self.window_first(lineage)? {
            return Ok(Some("cut_below_window"));
        }
        if let Some(cut) = self.window_cut(lineage)? {
            if keep_end <= cut.first_ordinal {
                return Ok(Some("compaction_cut_removed"));
            }
            if cut
                .head
                .as_ref()
                .is_some_and(|head| head.through_ordinal >= keep_end)
            {
                return Ok(Some("compaction_head_removed"));
            }
        }
        // Keep entries before keep_end exactly as shown to the model, including ones
        // the runner wrote (origin='runner'); the suffix is deleted regardless of origin.
        // The host-listing copy fallback loses runner-written entries the host doesn't
        // hold. That is a fallback limitation, not the intended prefix-preservation rule.
        Ok(None)
    }

    /// Cut the session's current line back to `cut.keep_end`, if the line is still as
    /// `cut` planned it. See the module notes for what goes with the removed entries and
    /// what stays.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn truncate_line(&mut self, cut: &LineCut, now: u64) -> rusqlite::Result<CutOutcome> {
        self.truncate_line_folded(cut, now, None)
    }

    fn truncate_line_folded(
        &mut self,
        cut: &LineCut,
        now: u64,
        folded: Option<&run_folds::FoldedRuns>,
    ) -> rusqlite::Result<CutOutcome> {
        let Some(mut session) = self.session::<SessionRecord>()? else {
            return Ok(CutOutcome::Moved);
        };
        if session.expired_at.is_some() || session.lineage != cut.lineage {
            return Ok(CutOutcome::Moved);
        }
        let lineage = cut.lineage.as_str();
        let catalog = self.entry_catalog(lineage)?;
        if catalog.end != cut.end {
            return Ok(CutOutcome::Moved);
        }
        if cut.keep_end >= cut.end {
            return Ok(CutOutcome::Unfit("nothing_to_cut"));
        }
        if let Some(reason) = self.line_cut_unfit(lineage, cut.keep_end)? {
            return Ok(CutOutcome::Unfit(reason));
        }
        let removed = self.line_entries_from(lineage, cut.keep_end)?;
        // The catalog end is one past the newest row, and rows are contiguous up to it.
        if removed.len() as u64 != cut.end - cut.keep_end {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let keep_end = cut.keep_end;
        let base = params![self.session_ref, lineage, sql_i64(keep_end)?];
        self.cut_media_rows(lineage, &removed)?;
        // The rows numbered from the cut on, by their ordinal keys.
        for table in [
            "harness_runner_entry",
            "harness_runner_entry_media",
            "harness_runner_entry_fact",
        ] {
            self.cut_execute(
                &format!("DELETE FROM {table} WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3"),
                base,
            )?;
        }
        // No lifetime message number from the cut on can name an entry left on the line.
        // Delete that whole indexed range, including numbers a different line left behind.
        // Assigning a number with its entry, then removing the suffix's numbers together,
        // keeps a clean retained window free of assignments for messages it doesn't hold.
        self.cut_execute(
            "DELETE FROM harness_runner_message_index WHERE session_ref=?1 AND ordinal>=?2",
            params![self.session_ref, sql_i64(keep_end)?],
        )?;
        // The part numbers of the messages from the cut on go with their index rows: the
        // messages stored after the cut count on from the last row it keeps.
        self.cut_execute(
            "DELETE FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal>=?2",
            params![self.session_ref, sql_i64(keep_end)?],
        )?;
        // What is keyed by the removed messages' ids.
        // Keep block order signatures: a host can bring a message back under the
        // same id on a later page. Signatures are erased with the session.
        let call_keys = crate::runner::call_identity::CallKeys::of(&session);
        for entry in &removed {
            let mid = entry.mid.as_str();
            let at_mid = params![self.session_ref, lineage, mid];
            self.cut_execute("DELETE FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND mid=?3", at_mid)?;
            self.cut_execute("DELETE FROM harness_runner_window_tag WHERE session_ref=?1 AND lineage=?2 AND mid=?3", at_mid)?;
            let of_mid = params![self.session_ref, mid];
            for sql in [
                "DELETE FROM harness_runner_crash_edit WHERE session_ref=?1 AND native_mid=?2",
                "DELETE FROM harness_runner_live_call WHERE session_ref=?1 AND native_mid=?2",
                "DELETE FROM harness_runner_native_pending WHERE session_ref=?1 AND mid=?2",
                "DELETE FROM harness_runner_model_digest WHERE session_ref=?1 AND mid=?2",
                "DELETE FROM harness_runner_output_ref_set WHERE session_ref=?1 AND mid=?2",
                "DELETE FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid=?2",
                // A call's dispatched definition, under its key `<message id>/<call id>`:
                // the keys from `<mid>/` up to, not including, `<mid>0` ('0' follows '/').
                "DELETE FROM harness_runner_call_dispatch WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                "DELETE FROM harness_runner_tool_result WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                "DELETE FROM harness_runner_pre_tool WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                // A removed result's counts go, so a result stored later under the same
                // id never shows them. A call still waiting for a late reply keeps the
                // format that reply needs.
                // Both name their index: by the session alone SQLite reads the counts of
                // every call the session ever made.
                "DELETE FROM harness_runner_tool_result INDEXED BY harness_runner_tool_result_by_part
                   WHERE session_ref=?1 AND result_mid=?2 AND result_format IS NULL",
                "UPDATE harness_runner_tool_result INDEXED BY harness_runner_tool_result_by_part
                   SET lines_omitted=NULL,bytes_omitted=NULL,result_mid=NULL,result_part=NULL
                   WHERE session_ref=?1 AND result_mid=?2",
            ] {
                self.cut_execute(sql, of_mid)?;
            }
            if let Some(stem) = call_keys.step_stem(mid) {
                for sql in [
                    "DELETE FROM harness_runner_call_dispatch WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                    "DELETE FROM harness_runner_tool_result WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                    "DELETE FROM harness_runner_pre_tool WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                ] {
                    self.cut_execute(sql, params![self.session_ref,stem])?;
                }
            }
            // The counts and checks of calls keyed under the session's own name (Pi's
            // `<session>/<mid>/<call id>`), by the same exact key range.
            for stem in call_keys.named_stems(mid) {
                for sql in [
                    "DELETE FROM harness_runner_tool_result WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                    "DELETE FROM harness_runner_pre_tool WHERE session_ref=?1 AND call_key>=?2||'/' AND call_key<?2||'0'",
                ] {
                    self.cut_execute(sql, params![self.session_ref, stem])?;
                }
            }
        }
        let mids: Vec<&str> = removed.iter().map(|entry| entry.mid.as_str()).collect();
        self.cut_moved_messages(&mids)?;
        self.cut_sends_of(&session, &mids)?;
        self.cut_kept_calls(&mids)?;
        let listed = serde_json::to_string(&mids)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        // A tool-result landing recorded but not yet applied, on a removed carrier: the
        // send is still waiting, and its retry lands it on a message that remains.
        self.cut_execute(
            "DELETE FROM harness_runner_landing_intent WHERE session_ref=?1
             AND json_extract(record,'$.landing.mid') IN (SELECT value FROM json_each(?2))",
            params![self.session_ref, listed],
        )?;
        // The reference template captured for the next reply, as a copy to a new line
        // drops it.
        self.finish_output_ref_request("")?;
        // The view the line's plugin was served may name removed messages; the next one
        // is rendered afresh. The frozen system prefix is frozen again at the next
        // request, as it is when a session moves to a new line.
        self.cut_execute(
            "DELETE FROM harness_runner_window_view WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage],
        )?;
        self.drop_system_prefix()?;
        self.cut_dropped_steps(lineage, keep_end)?;
        // Each run that lost entries is summarised again from those it keeps.
        let runs: std::collections::BTreeSet<&str> = removed
            .iter()
            .filter_map(|entry| entry.run_id.as_deref())
            .collect();
        self.cut_reminders(&removed, &runs)?;
        match folded {
            Some(folded) => self.put_folded_runs(lineage, runs.iter().copied(), folded)?,
            None => self.reproject_runs(lineage, runs.iter().copied())?,
        }
        self.move_catalog_back(&catalog, keep_end, &removed, !runs.is_empty())?;
        // A tool result's carrier that is gone carries nothing more: new results can
        // carry the sends still waiting.
        if session
            .tool_result_step
            .as_deref()
            .is_some_and(|mid| mids.contains(&mid))
        {
            session.tool_result_step = None;
            self.put_session(&session, now)?;
        }
        // A signed floor whose entry is gone moves to the newest entry left before it.
        crate::runner::signed_floor::settle(self, lineage)?;
        self.raise_history_version(now)?;
        // The line's boundary in the event log: a subscription `from: "start"` begins
        // here, so no event of a removed message replays to it, and a cursor from before
        // the undo is no longer held (as when a session moves to a new line).
        self.event(serde_json::json!({"event":"lineage_changed","lineage_id":lineage}));
        Ok(CutOutcome::Cut(
            mids.into_iter().map(str::to_owned).collect(),
        ))
    }

    fn cut_reminders(
        &self,
        removed: &[LineEntry],
        runs: &std::collections::BTreeSet<&str>,
    ) -> rusqlite::Result<()> {
        use crate::runner::RunRecord;
        for id in runs {
            let Some(mut run) = self.run_state::<RunRecord>(id)? else {
                continue;
            };
            let mut answer_removed = false;
            if let Some(answered) = run.answered.as_mut() {
                for entry in removed
                    .iter()
                    .filter(|entry| entry.run_id.as_deref() == Some(id))
                {
                    answer_removed |= answered.replies.remove(&entry.mid);
                }
            }
            let Some(reminder) = &run.reminded else {
                if answer_removed {
                    self.put_run_state(id, &run)?;
                }
                continue;
            };
            let mut gone = false;
            for entry in removed
                .iter()
                .filter(|entry| entry.host && entry.run_id.as_deref() == Some(id))
            {
                if self
                    .message_send_deliveries(&entry.mid)?
                    .iter()
                    .any(|facts| facts.reminder)
                {
                    gone = true;
                    break;
                }
            }
            if gone {
                self.cut_execute(
                    "DELETE FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2",
                    params![self.session_ref, reminder.send_id],
                )?;
                self.leave_run(id, &reminder.send_id)?;
                run.steers.retain(|send| *send != reminder.send_id);
                run.reminded = None;
            }
            if gone || answer_removed {
                self.put_run_state(id, &run)?;
            }
        }
        Ok(())
    }

    /// Delete the media index rows of `removed`, before their descriptor records go. The
    /// index is keyed by payload digest, and an entry's record names the digest of every
    /// payload indexed for it: both are written together from the same description. An
    /// entry without a readable record is looked for among the line's media rows.
    fn cut_media_rows(&self, lineage: &str, removed: &[LineEntry]) -> rusqlite::Result<()> {
        let mut unrecorded = Vec::new();
        for entry in removed {
            let recorded = self
                .cut_query(
                    "SELECT payloads FROM harness_runner_entry_media
                     WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                    params![self.session_ref, lineage, sql_i64(entry.ordinal)?],
                    |row| row.get::<_, String>(0),
                )?
                .pop()
                .and_then(|raw| serde_json::from_str::<Vec<Payload>>(&raw).ok());
            let Some(payloads) = recorded else {
                unrecorded.push(entry.mid.as_str());
                continue;
            };
            let digests: std::collections::BTreeSet<&str> = payloads
                .iter()
                .filter_map(|payload| match &payload.reference {
                    Reference::MediaRef { sha256, .. } => Some(sha256.as_str()),
                    _ => None,
                })
                .collect();
            for sha256 in digests {
                self.cut_execute(
                    "DELETE FROM harness_runner_media
                     WHERE session_ref=?1 AND lineage=?2 AND sha256=?3 AND mid=?4",
                    params![self.session_ref, lineage, sha256, entry.mid],
                )?;
            }
        }
        if !unrecorded.is_empty() {
            self.cut_execute(
                "DELETE FROM harness_runner_media WHERE session_ref=?1 AND lineage=?2
                 AND mid IN (SELECT value FROM json_each(?3))",
                params![self.session_ref, lineage, encode(&unrecorded)?],
            )?;
        }
        Ok(())
    }

    /// Point `catalog`'s line at its entries before `keep_end`, after `removed` (the
    /// entries from `keep_end` on) were deleted. Each column is recomputed only when a
    /// removed entry could have set it, by a lookup that starts at the cut.
    fn move_catalog_back(
        &self,
        catalog: &entries::Catalog,
        keep_end: u64,
        removed: &[LineEntry],
        runs_changed: bool,
    ) -> rusqlite::Result<()> {
        let lineage = catalog.lineage.as_str();
        let host_removed = removed.iter().filter(|entry| entry.host).count() as u64;
        let last_mid: Option<String> = match keep_end.checked_sub(1) {
            Some(last) if last >= catalog.first_ordinal => self
                .cut_query(
                    "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                    params![self.session_ref, lineage, sql_i64(last)?],
                    |r| r.get(0),
                )?
                .pop(),
            _ => None,
        };
        let last_assistant = match catalog.last_assistant_ordinal {
            Some(ordinal) if ordinal >= keep_end => self
                .cut_query(
                    "SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                     AND role='assistant' AND ordinal<?3 ORDER BY ordinal DESC LIMIT 1",
                    params![self.session_ref, lineage, sql_i64(keep_end)?],
                    |r| read_u64(r, 0),
                )?
                .pop(),
            kept => kept,
        };
        // The summaries described exactly the line's entries before the cut, so after
        // the runs that lost entries were summarised again they describe the entries that
        // remain. Summaries that were already behind stay marked as such, and the next
        // append rebuilds them, as it would have.
        let summaries_current = catalog.projection_through == Some(catalog.end);
        let latest_run = if !runs_changed {
            catalog.latest_attributed_run.clone()
        } else {
            self.latest_run_before(lineage, keep_end, summaries_current)?
        };
        let projection_through = summaries_current.then_some(keep_end);
        // Nothing records a source checkpoint for an earlier position, so the cut line has
        // none; the next append records its own.
        self.cut_execute(
            "UPDATE harness_runner_lineage SET entry_count=?3, host_count=?4, last_mid=?5,
                last_assistant_ordinal=?6, latest_attributed_run=?7, source_epoch=NULL,
                source_revision=NULL, source_cursor=NULL,
                tagged_through=CASE WHEN tagged_through>?3 THEN ?3 ELSE tagged_through END,
                projection_through=?8
             WHERE session_ref=?1 AND lineage=?2",
            params![
                self.session_ref,
                lineage,
                sql_i64(keep_end)?,
                sql_i64(catalog.host_count.saturating_sub(host_removed))?,
                last_mid,
                optional_sql_i64(last_assistant)?,
                latest_run,
                optional_sql_i64(projection_through)?
            ],
        )?;
        self.cut_execute(
            "UPDATE harness_runner_window SET row_count=row_count-?3 WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage, sql_i64(removed.len())?],
        )?;
        Ok(())
    }

    /// The run of `lineage`'s newest attributed entry before `keep_end`. The entries just
    /// before the cut are looked at first, a bounded number of them; only when none of
    /// those belongs to a run is a wider lookup made: through the run summaries, one row
    /// per run, when they describe the line (`summaries_current`), else through the
    /// entries.
    fn latest_run_before(
        &self,
        lineage: &str,
        keep_end: u64,
        summaries_current: bool,
    ) -> rusqlite::Result<Option<String>> {
        const NEAR: u64 = 256;
        let near = self
            .cut_query(
                "SELECT run_id FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                 AND ordinal>=?3 AND ordinal<?4 AND run_id IS NOT NULL ORDER BY ordinal DESC LIMIT 1",
                params![self.session_ref, lineage, sql_i64(keep_end.saturating_sub(NEAR))?, sql_i64(keep_end)?],
                |r| r.get(0),
            )?
            .pop();
        if near.is_some() || keep_end <= NEAR {
            return Ok(near);
        }
        let sql = if summaries_current {
            "SELECT run_id FROM harness_runner_run_summary WHERE session_ref=?1 AND lineage=?2
             AND last_entry_ordinal IS NOT NULL AND last_entry_ordinal<?3
             ORDER BY last_entry_ordinal DESC LIMIT 1"
        } else {
            "SELECT run_id FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
             AND ordinal<?3 AND run_id IS NOT NULL ORDER BY ordinal DESC LIMIT 1"
        };
        Ok(self
            .cut_query(
                sql,
                params![self.session_ref, lineage, sql_i64(keep_end)?],
                |r| r.get(0),
            )?
            .pop())
    }
}
