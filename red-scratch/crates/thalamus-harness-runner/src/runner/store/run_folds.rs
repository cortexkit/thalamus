//! A cut run's summary, folded ahead of the write that makes the cut.
//!
//! Dropping a run's newest entries leaves a summary to fold again from the entries it
//! keeps ([`Tx::reproject_runs`]), whose bodies and facts are read back from the host. A
//! host that rewrites its newest messages after every tool call would do that for the
//! whole running turn each time, with every other session's write waiting behind it. So a
//! prefix rewrite reads and folds here first, on a read snapshot and under the session's
//! own lock, and its write only checks that the result still applies and stores it.
//!
//! The fold through one message of the run is also remembered in memory ([`FoldMemos`]),
//! so the next rewrite reads only the messages after that one. A remembered fold is used
//! only for the history it was taken from: the same run on the same line, at the same
//! history version, with the same message still at its place. Losing one, at a restart for
//! example, costs one full read outside the writer and changes no value.
use super::entries::{BodyRead, Entry};
use super::projections::{FactSource, RunFacts};
use super::stopped_steps::StoppedRecords;
use super::truncate::LineCut;
use super::*;
use crate::sqlite_integer::{read_optional_u64, sql_i64};

/// How far below the cut a remembered fold ends. The next rewrite often reaches a little
/// further back than the last one, and a host can still finish the facts of its newest
/// messages, so those are always read again.
pub(crate) const MEMO_MARGIN: u64 = 32;

/// Sessions with a remembered fold. The map is emptied when it is full: a session that
/// still rewrites its history reads its run once more.
const MEMO_SESSIONS: usize = 256;

/// The fold of run `run_id` through its entry at `through`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FoldMemo {
    run_id: String,
    lineage: String,
    pub(crate) through: u64,
    mid: String,
    digest: String,
    facts: RunFacts,
}

/// One remembered fold per session, each with the history version it holds for.
#[derive(Default)]
pub(crate) struct FoldMemos(std::sync::Mutex<HashMap<String, (u64, FoldMemo)>>);

impl FoldMemos {
    fn map(&self) -> std::sync::MutexGuard<'_, HashMap<String, (u64, FoldMemo)>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn get(&self, session_ref: &str) -> Option<(u64, FoldMemo)> {
        self.map().get(session_ref).cloned()
    }

    fn put(&self, session_ref: &str, version: u64, memo: FoldMemo) {
        let mut memos = self.map();
        if memos.len() >= MEMO_SESSIONS && !memos.contains_key(session_ref) {
            memos.clear();
        }
        memos.insert(session_ref.to_owned(), (version, memo));
    }

    pub(super) fn forget(&self, session_ref: &str) {
        self.map().remove(session_ref);
    }

    /// Forget the session's fold when it is of run `run_id`.
    pub(super) fn forget_run(&self, session_ref: &str, run_id: &str) {
        let mut memos = self.map();
        if memos
            .get(session_ref)
            .is_some_and(|(_, memo)| memo.run_id == run_id)
        {
            memos.remove(session_ref);
        }
    }
}

#[cfg(all(test, feature = "test-support"))]
impl Store {
    pub(crate) fn fold_memo_for_test(&self, session_ref: &str) -> Option<(u64, FoldMemo)> {
        self.content.folds.get(session_ref)
    }

    pub(crate) fn put_fold_memo_for_test(&self, session_ref: &str, memo: Option<(u64, FoldMemo)>) {
        match memo {
            Some((version, memo)) => self.content.folds.put(session_ref, version, memo),
            None => self.content.folds.forget(session_ref),
        }
    }
}

/// One run a cut takes entries from, as the read before the write saw it.
struct KeptRun {
    run_id: String,
    /// The summary stored for the run.
    stored: Option<RunFacts>,
    /// The fold its remaining entries continue from: empty, or a remembered one.
    from: RunFacts,
    /// Its entries before the cut that `from` doesn't cover, oldest first.
    entries: Vec<Entry>,
    /// Its replies that a stop dropped and that the cut leaves in its totals.
    dropped: Vec<crate::runner::usage::EntryFacts>,
}

/// Everything [`KeptRuns::fold`] needs from the store, read in one snapshot.
pub(crate) struct KeptRuns {
    lineage: String,
    keep_end: u64,
    runs: Vec<KeptRun>,
    /// The remembered fold this read started from.
    memo: Option<FoldMemo>,
    /// The session's history version the read saw.
    version: Option<u64>,
    bodies: Option<BodyRead>,
    source: FactSource,
    stopped: StoppedRecords,
}

/// The summaries of the runs a cut takes entries from, folded from the entries it keeps.
#[derive(Debug, PartialEq)]
pub(crate) struct FoldedRuns {
    /// Per run, the summary that was stored when its entries were read, and the summary
    /// after the cut (`None` when no entry of the run is left).
    runs: std::collections::BTreeMap<String, (Option<RunFacts>, Option<RunFacts>)>,
    /// What to remember once the cut is committed, and the history version before it.
    memo: Option<Box<FoldMemo>>,
    version: Option<u64>,
}

impl Tx<'_> {
    /// Read what folding `runs` again takes after `cut` removes entries from each of
    /// them. Bodies the host holds are left for [`KeptRuns::fold`] to read, with no store
    /// connection held.
    pub(crate) fn read_kept_runs<'r>(
        &self,
        cut: &LineCut,
        runs: impl IntoIterator<Item = &'r str>,
    ) -> rusqlite::Result<KeptRuns> {
        let version = self.stored_history_version()?;
        let memo = self.usable_memo(cut, version)?;
        let mut read = KeptRuns {
            lineage: cut.lineage.clone(),
            keep_end: cut.keep_end,
            runs: Vec::new(),
            memo: None,
            version,
            bodies: None,
            source: self.fact_source()?,
            stopped: StoppedRecords::default(),
        };
        // The run's own index reads only its entries. Left to itself SQLite may walk the
        // history line instead.
        let mut query = self.tx.prepare(&format!(
            "SELECT {} FROM harness_runner_entry INDEXED BY harness_runner_entry_run
             WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 AND ordinal>?4 AND ordinal<?5
             ORDER BY ordinal",
            entries::COLUMNS
        ))?;
        for run_id in runs {
            let memo = memo.as_ref().filter(|memo| memo.run_id == run_id);
            let after = match memo {
                Some(memo) => sql_i64(memo.through)?,
                None => -1,
            };
            let mut entries = query
                .query_map(
                    params![
                        self.session_ref,
                        cut.lineage,
                        run_id,
                        after,
                        sql_i64(cut.keep_end)?
                    ],
                    entries::extract,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if let Some(needed) = self.body_read(&mut entries)? {
                read.bodies = Some(needed);
            }
            self.stopped_records(
                entries.iter().map(|entry| entry.mid.as_str()),
                &mut read.stopped,
            )?;
            read.runs.push(KeptRun {
                run_id: run_id.to_owned(),
                stored: self.run_facts(&cut.lineage, run_id)?,
                from: memo.map(|memo| memo.facts.clone()).unwrap_or_default(),
                entries,
                dropped: self.dropped_steps(&cut.lineage, run_id, cut.keep_end)?,
            });
            if let Some(memo) = memo {
                read.memo = Some(memo.clone());
            }
        }
        Ok(read)
    }

    /// The session's remembered fold, when it is of the history `cut` was planned on and
    /// ends before the cut.
    fn usable_memo(
        &self,
        cut: &LineCut,
        version: Option<u64>,
    ) -> rusqlite::Result<Option<FoldMemo>> {
        let Some((held_for, memo)) = self
            .content
            .and_then(|content| content.folds.get(self.session_ref))
        else {
            return Ok(None);
        };
        if memo.lineage != cut.lineage || memo.through >= cut.keep_end || version != Some(held_for)
        {
            return Ok(None);
        }
        let same_entry = self
            .entry_index_at(&memo.lineage, memo.through)?
            .is_some_and(|entry| {
                entry.mid == memo.mid
                    && entry.entry_digest == memo.digest
                    && entry.run_id.as_ref() == Some(&memo.run_id)
            });
        Ok(same_entry.then_some(memo))
    }

    fn stored_history_version(&self) -> rusqlite::Result<Option<u64>> {
        Ok(self
            .tx
            .query_row(
                "SELECT json_extract(record,'$.history_version') FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |row| read_optional_u64(row, 0),
            )
            .optional()?
            .flatten())
    }

    /// Whether every run `folded` covers still has the summary its read saw.
    pub(crate) fn folds_still_apply(
        &self,
        lineage: &str,
        folded: &FoldedRuns,
    ) -> rusqlite::Result<bool> {
        for (run_id, (stored, _)) in &folded.runs {
            if self.run_facts(lineage, run_id)? != *stored {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Store the summaries `folded` gives `run_ids`, as [`Tx::reproject_runs`] would after
    /// the cut. A run it doesn't cover is folded here.
    pub(super) fn put_folded_runs<'r>(
        &self,
        lineage: &str,
        run_ids: impl IntoIterator<Item = &'r str>,
        folded: &FoldedRuns,
    ) -> rusqlite::Result<()> {
        for run_id in run_ids {
            match folded.runs.get(run_id) {
                Some((_, after)) => self.replace_run_facts(lineage, run_id, after.as_ref())?,
                None => self.reproject_runs(lineage, [run_id])?,
            }
        }
        Ok(())
    }

    /// Remember the fold `folded` left, after the cut it was made for committed. A run
    /// that has ended is not remembered: its history is seldom rewritten again. The cut
    /// raised the history version by one; any other raise since leaves nothing to keep.
    pub(crate) fn remember_folds(&self, folded: &FoldedRuns) -> rusqlite::Result<()> {
        let (Some(content), Some(memo)) = (self.content, &folded.memo) else {
            return Ok(());
        };
        let running = self
            .run_state::<crate::runner::RunRecord>(&memo.run_id)?
            .is_some_and(|run| !run.terminal());
        let version = folded.version.and_then(|version| version.checked_add(1));
        match version.filter(|_| running) {
            Some(version) if self.stored_history_version()? == Some(version) => {
                content
                    .folds
                    .put(self.session_ref, version, FoldMemo::clone(memo))
            }
            _ => content.folds.forget(self.session_ref),
        }
        Ok(())
    }
}

impl KeptRuns {
    /// Read the bodies and facts still held by the host and fold them, exactly as
    /// [`Tx::reproject_runs`] does.
    pub(crate) async fn fold(self) -> rusqlite::Result<FoldedRuns> {
        let Self {
            lineage,
            keep_end,
            runs,
            mut memo,
            version,
            bodies,
            source,
            stopped,
        } = self;
        let mut folded = std::collections::BTreeMap::new();
        for run in runs {
            let KeptRun {
                run_id,
                stored,
                from,
                entries,
                dropped,
            } = run;
            let mut facts = from;
            let entries = entries::fill_bodies_later(entries, bodies.clone()).await?;
            let mids: Vec<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
            let reported = source.reported(&mids)?;
            // Taken through the run's newest entry far enough below the cut.
            let mut remembered: Option<(&Entry, RunFacts)> = None;
            for (at, entry) in entries.iter().enumerate() {
                facts.fold(
                    entry.ordinal,
                    match source.facts(&entry.mid, &entry.raw, &reported)? {
                        Some(read) => stopped.apply(&entry.mid, read),
                        None => crate::runner::usage::EntryFacts::none(),
                    },
                );
                let low = |entry: &Entry| entry.ordinal.saturating_add(MEMO_MARGIN) < keep_end;
                if low(entry) && !entries.get(at + 1).is_some_and(low) {
                    remembered = Some((entry, facts.clone()));
                }
            }
            if let Some((entry, facts)) = remembered.filter(|(entry, _)| {
                memo.as_ref()
                    .is_none_or(|memo| memo.through < entry.ordinal)
            }) {
                memo = Some(FoldMemo {
                    run_id: run_id.clone(),
                    lineage: lineage.clone(),
                    through: entry.ordinal,
                    mid: entry.mid.clone(),
                    digest: entry.entry_digest.clone(),
                    facts,
                });
            }
            for dropped in &dropped {
                facts.fold_dropped(dropped);
            }
            let left = facts.last_entry.is_some().then_some(facts);
            folded.insert(run_id, (stored, left));
        }
        Ok(FoldedRuns {
            runs: folded,
            memo: memo.map(Box::new),
            version,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The memory held is bounded however many sessions rewrite their history.
    #[test]
    fn remembered_folds_are_dropped_when_full() {
        let memos = FoldMemos::default();
        let memo = FoldMemo {
            run_id: "run".into(),
            lineage: "line".into(),
            through: 1,
            mid: "message".into(),
            digest: "digest".into(),
            facts: RunFacts::default(),
        };
        for n in 0..MEMO_SESSIONS {
            memos.put(&format!("session-{n}"), 1, memo.clone());
        }
        memos.put("session-0", 2, memo.clone());
        assert_eq!(memos.map().len(), MEMO_SESSIONS);
        memos.put("one-more", 1, memo);
        assert_eq!(memos.map().len(), 1);
    }
}
