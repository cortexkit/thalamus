//! A session's history lines and their ids. When a host removes or replaces its newest
//! messages, the runner keeps the entries before them by cutting the current line in
//! place, or by copying those entries to a new line when the cut cannot be made.
use super::*;
use crate::bridge::shim_v4::{Batch, BatchAck};

use super::window::unreadable;

/// A session's history line id for its `generation`th line. A line is the runner's own
/// key for the stored entries of one history version; ids never repeat for a session.
pub fn lineage_id(session_ref: &str, generation: u64) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{session_ref}:lineage:{generation}"));
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("lin_g{generation}_{hex}")
}

/// Whether the line that `session` is on is `lineage`, or one that `session_ref` had before it. A
/// store never uses a generation twice, so all of a session's lines have an order, also over its
/// lifetimes. `session` tells the generation of its line. For `lineage` only the name does, and
/// the name of a lifetime's first line has none: no other line is known to come before that one.
pub(super) fn is_or_precedes(session_ref: &str, session: &SessionRecord, lineage: &str) -> bool {
    let generation = |id: &str| {
        let n = id.strip_prefix("lin_g")?.split('_').next()?.parse().ok()?;
        (lineage_id(session_ref, n) == id).then_some(n)
    };
    session.lineage == lineage
        || generation(lineage).is_some_and(|removed: u64| session.lineage_generation < removed)
}

/// Why a session moves to a new history line ([`Runner::move_lineage`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LineMove {
    /// After a restore of an older store: the move also marks the session's compaction
    /// Setup unanswered.
    Restore,
    /// Any other move, which leaves the session's compaction state as it is. Only tests
    /// move a line this way today.
    #[cfg(any(test, feature = "test-seams"))]
    Plain,
}

/// What the host's server says about an undo's candidate cut: the driver answers from the
/// server's API, a test from its fixture. See [`Runner::undo_in_place`].
#[async_trait::async_trait]
pub trait UndoWitness: Send + Sync {
    /// Whether the server still holds message `mid`.
    async fn holds(&self, mid: &str) -> Result<bool, String>;
    /// The ids the server lists right after the survivor in its newest-first order, that
    /// is, the messages just older than it: about one page of them. The flag is `true`
    /// when they run to the session's first message.
    async fn listed_older(&self) -> Result<(Vec<String>, bool), String>;
}

/// How [`Runner::undo_in_place`] dealt with an undo.
#[derive(Debug, PartialEq, Eq)]
pub enum Undo {
    /// The removed entries were cut from the end of the session's history line.
    Cut,
    /// The line changed while the cut was being checked: a later pass tries again.
    Retry,
    /// The cut isn't a clean cut of the line's newest entries, or can't be made in place,
    /// for the reason named: the survivors are kept by copying them to a new line
    /// ([`Runner::keep_surviving_history`]).
    Copy(&'static str),
}

impl Runner {
    /// The host removed the session's newest messages (a person undid turns), and
    /// `survivor` is the first message the runner stored that a walk of the host's
    /// messages, newest first, met (`None` when the walk met none). When the runner's
    /// entries after the kept ones are exactly the ones removed, they are cut from the end
    /// of the session's current history line, with everything stored only about them, and
    /// the history version rises in place (`store::truncate`). The work is proportional to
    /// what was removed.
    ///
    /// The runner can store messages in another order than the host lists them (a prompt
    /// delivered while its reply was being written), so the survivor alone doesn't say
    /// where the removal starts. The cut keeps every entry up to the highest-numbered
    /// stored message among the survivor and the host's messages just older than it (about
    /// a page of them, from `witness`), and is then checked against the host: every host
    /// message the runner numbered after the cut must be gone from the host and the
    /// survivor still there, and every host message the runner numbered from the lowest
    /// of those stored messages up to the cut (from the first, when the host's page runs
    /// to the session's start) must be among them. Anything else is [`Undo::Copy`].
    pub async fn undo_in_place(
        &self,
        session_ref: &str,
        survivor: Option<&str>,
        witness: &dyn UndoWitness,
    ) -> Result<Undo, &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let lineage = session.lineage;
        let unchecked = |_| "undo_check_unreadable";
        let plan = match survivor {
            Some(survivor) => {
                let (listed, complete) = witness.listed_older().await.map_err(unchecked)?;
                self.store
                    .snapshot(session_ref, |tx| {
                        plan_cut(tx, &lineage, survivor, &listed, complete)
                    })
                    .map_err(unreadable!())?
            }
            // The walk read the host's whole list and met no message the runner stored:
            // every entry is gone, which the walk already checked one by one.
            None => self
                .store
                .snapshot(session_ref, |tx| {
                    let catalog = tx.entry_catalog(&lineage)?;
                    let keep_end = catalog.first_ordinal;
                    if keep_end >= catalog.end {
                        return Ok(Err("nothing_removed"));
                    }
                    if let Some(reason) = tx.line_cut_unfit(&lineage, keep_end)? {
                        return Ok(Err(reason));
                    }
                    let cut = store::truncate::LineCut {
                        lineage: lineage.clone(),
                        end: catalog.end,
                        keep_end,
                    };
                    Ok(Ok((cut, Vec::new())))
                })
                .map_err(unreadable!())?,
        };
        let (cut, above) = match plan {
            Ok(plan) => plan,
            Err(reason) => return Ok(Undo::Copy(reason)),
        };
        if let Some(survivor) = survivor {
            for entry in above.iter().filter(|entry| entry.host) {
                if witness.holds(&entry.mid).await.map_err(unchecked)? {
                    return Ok(Undo::Copy("kept_message_after_cut"));
                }
            }
            // The host has changed again since the walk: the next pass looks again.
            if !witness.holds(survivor).await.map_err(unchecked)? {
                return Ok(Undo::Retry);
            }
        }
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        let now = self.now();
        let outcome = self
            .store
            .write(session_ref, |tx| tx.cut_current_line(&cut, now))
            .map_err(unreadable!())?;
        match outcome {
            store::truncate::CutOutcome::Cut(_) => {}
            store::truncate::CutOutcome::Moved => return Ok(Undo::Retry),
            store::truncate::CutOutcome::Unfit(reason) => return Ok(Undo::Copy(reason)),
        }
        self.observe_locked(session_ref, &mut guard).await;
        self.store.window_changed(session_ref);
        Ok(Undo::Cut)
    }
}

/// The cut [`Runner::undo_in_place`] makes of `lineage` for `survivor`, and the entries
/// it removes, or why it can't make one. `listed` are the ids the host lists just older
/// than the survivor, and `complete` says whether they run to the session's start.
fn plan_cut(
    tx: &store::Tx<'_>,
    lineage: &str,
    survivor: &str,
    listed: &[String],
    complete: bool,
) -> rusqlite::Result<
    Result<(store::truncate::LineCut, Vec<store::truncate::LineEntry>), &'static str>,
> {
    let catalog = tx.entry_catalog(lineage)?;
    let Some(at) = tx.line_ordinal(lineage, survivor)? else {
        return Ok(Err("survivor_not_on_line"));
    };
    let (mut top, mut lowest, mut stored) = (at, at, 1usize);
    for mid in listed {
        if let Some(ordinal) = tx.line_ordinal(lineage, mid)? {
            top = top.max(ordinal);
            lowest = lowest.min(ordinal);
            stored += 1;
        }
    }
    let keep_end = top + 1;
    if keep_end >= catalog.end {
        return Ok(Err("nothing_removed"));
    }
    if let Some(reason) = tx.line_cut_unfit(lineage, keep_end)? {
        return Ok(Err(reason));
    }
    // Messages the runner and the host order differently sit close together, so the page
    // just older than the survivor holds every one the cut could split off. A page that
    // holds no stored message says nothing about them.
    let from = match (complete, stored) {
        (true, _) => catalog.first_ordinal,
        (false, 1) => return Ok(Err("no_stored_message_listed_before_survivor")),
        (false, _) => lowest,
    };
    let kept: std::collections::BTreeSet<&str> = listed
        .iter()
        .map(String::as_str)
        .chain([survivor])
        .collect();
    // A host entry numbered in that range but not listed was removed, though the cut
    // keeps it. More of them than were listed means at least one wasn't.
    let numbered = tx.host_entries_between(lineage, from, keep_end, kept.len() + 1)?;
    if numbered.len() > kept.len()
        || numbered
            .iter()
            .any(|entry| !kept.contains(entry.mid.as_str()))
    {
        return Ok(Err("stored_message_missing_before_cut"));
    }
    let above = tx.line_entries_from(lineage, keep_end)?;
    let cut = store::truncate::LineCut {
        lineage: lineage.to_owned(),
        end: catalog.end,
        keep_end,
    };
    Ok(Ok((cut, above)))
}

/// The messages that survived a host's rewrite of a session's history: the rows the host
/// still holds, or the session's first so many entries as the runner holds them.
enum Survivors {
    Rows(Vec<Value>),
    Prefix(usize),
}

/// A host's rewrite of a session's history after its first `count` entries, taken in
/// with the messages that follow ([`Runner::replace_after_prefix`]).
pub struct PrefixRewrite {
    pub count: usize,
    /// The id each message was stored under before the host's ids changed, by its id now.
    pub earlier_ids: std::collections::BTreeMap<String, String>,
}

/// How a host's rewrite keeps the current line's first `count` entries. Those kept
/// entries are the survivors; the messages after them are removed or replaced.
///
/// A cut is unfit when the retained window or its compaction boundary prevents it
/// ([`store::Tx::line_cut_unfit`]). A copy is also used when the kept prefix reaches the
/// stored line's end, or after the defensive unfit-cut retry. No current caller keeps
/// the whole stored line through this API; its existing copy behavior is retained and
/// warned about so a first occurrence is visible.
pub(super) enum PrefixPlan {
    /// Cut the current line in place without reading any kept body from the host.
    Cut {
        /// The line and end that must still match, and where its new end will be.
        cut: store::truncate::LineCut,
        /// Run, write time and delivery facts of the removed entries, by message id.
        removed: std::collections::BTreeMap<String, RemovedEntry>,
        /// The run of the newest entry before the cut, if that entry has a run.
        newest_kept_run: Option<String>,
        /// The summaries of the runs that lose entries, folded before the write. `None`
        /// when they couldn't be: the write then folds them itself.
        folded: Option<store::run_folds::FoldedRuns>,
        /// Whether the write folds the runs itself when `folded` is out of date, instead
        /// of asking for a new plan.
        fold_in_write: bool,
    },
    /// Copy the kept entries to a new line with their planned bodies ([`SurvivorMove`]).
    Copy(Box<SurvivorMove>),
}

/// A control signal carried by the database error that aborts [`PrefixPlan::write`]:
/// the session is missing or expired, or its current line or end no longer matches the
/// plan. The store's write closure can fail only with a `rusqlite::Error`, so the signal
/// travels as its parameter-name string. Intake recognises it by substring and refuses `SESSION_BUSY`,
/// asking the host to read and submit the messages again.
///
/// The bridge lock excludes normal line writers, but not retirement: `Runner::sweep`
/// and send's expiry path release the session lock before expiring under the send gate.
/// They can invalidate the session between this plan and its write.
pub(super) const PREFIX_MOVED: &str = "prefix_line_moved";
/// A control signal carried the same way as [`PREFIX_MOVED`]: the planned cut is now
/// unfit. Intake rolls back the write and retries once with a copy of the kept entries;
/// this signal is consumed by that retry and is not handed to the host as a refusal.
/// Writers of a live line's window boundaries take the session lock held from cut
/// planning to write. Retirement invalidates the session as [`PREFIX_MOVED`] instead,
/// so this signal is defensive against a future window writer outside that lock.
pub(super) const PREFIX_UNFIT: &str = "prefix_cut_unfit";
/// A control signal carried the same way as [`PREFIX_MOVED`]: a run's stored summary
/// changed after the plan folded what the cut leaves of it. Intake rolls back the write
/// and plans once more; a second change makes the write fold the run itself. Runs of a
/// live line change only under the session lock held from planning to write, so this too
/// is defensive.
pub(super) const PREFIX_FOLD_STALE: &str = "prefix_fold_stale";

/// What earlier attempts at storing the same batch settled.
#[derive(Clone, Copy, Debug, Default)]
pub struct Retry {
    /// The batch's messages already went through the steps that must run only once.
    pub prepared: bool,
    /// A cut no longer fit: copy the kept entries to a new line.
    pub force_copy: bool,
    /// The summaries folded before the write were out of date: the next write folds them
    /// itself if they are again.
    pub fold_in_write: bool,
}

impl PrefixPlan {
    pub(super) fn into_removed(self) -> std::collections::BTreeMap<String, RemovedEntry> {
        match self {
            Self::Cut { removed, .. } => removed,
            Self::Copy(moving) => moving.removed,
        }
    }

    /// The facts a removed entry gives to the same message when it is stored again.
    pub(super) fn removed(&self, mid: &str) -> Option<&RemovedEntry> {
        match self {
            Self::Cut { removed, .. } => removed.get(mid),
            Self::Copy(moving) => moving.removed(mid),
        }
    }

    /// The run of the newest kept entry, as intake will read it after the cut or copy.
    pub(super) fn newest_kept_run(&self) -> Option<String> {
        match self {
            Self::Cut {
                newest_kept_run, ..
            } => newest_kept_run.clone(),
            Self::Copy(moving) => moving.newest_kept_run(),
        }
    }

    /// Remember what the committed cut folded, so the session's next rewrite reads only
    /// the messages after it.
    pub(super) fn remember_folds(&self, store: &store::Store, session_ref: &str) {
        let Self::Cut {
            folded: Some(folded),
            ..
        } = self
        else {
            return;
        };
        if let Err(error) = store.snapshot(session_ref, |tx| tx.remember_folds(folded)) {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "a rewritten run's fold was not kept; the next rewrite reads the run again");
        }
    }

    /// Whether this write forgets `mid`'s lifetime number, resetting its numbering and
    /// fresh-turn classification, not the removed-entry facts that intake may restore.
    /// A cut forgets every number from its new end on. A copy also sweeps numbers for
    /// absent messages before that end, within its retained window ([`SurvivorMove::forgets`]).
    pub(super) fn forgets(&self, mid: &str, ordinal: u64) -> bool {
        match self {
            Self::Cut { cut, .. } => ordinal >= cut.keep_end,
            Self::Copy(moving) => moving.forgets(mid, ordinal),
        }
    }

    /// Keep the prefix in this transaction, before intake appends its replacement.
    /// An invalidated cut plan aborts the transaction with [`PREFIX_MOVED`],
    /// [`PREFIX_UNFIT`] or [`PREFIX_FOLD_STALE`]; intake maps those signals to a fresh host
    /// read, a copy retry or a new plan.
    pub(super) fn write(&self, tx: &mut store::Tx<'_>, now: u64) -> rusqlite::Result<()> {
        match self {
            Self::Copy(moving) => moving.write(tx),
            Self::Cut {
                cut,
                folded,
                fold_in_write,
                ..
            } => {
                let refuse =
                    |signal: &str| Err(rusqlite::Error::InvalidParameterName(signal.into()));
                let mut current = folded.as_ref();
                if let Some(folded) = folded {
                    if !tx.folds_still_apply(&cut.lineage, folded)? {
                        if !fold_in_write {
                            return refuse(PREFIX_FOLD_STALE);
                        }
                        current = None;
                    }
                }
                if current.is_none() {
                    tracing::warn!(target: "runner", session = %tx.session_ref, keep_end = cut.keep_end,
                        "a history rewrite reads its runs' kept messages inside the write");
                }
                match tx.cut_current_line_folded(cut, now, current)? {
                    store::truncate::CutOutcome::Cut(_) => Ok(()),
                    store::truncate::CutOutcome::Moved => refuse(PREFIX_MOVED),
                    store::truncate::CutOutcome::Unfit(_) => refuse(PREFIX_UNFIT),
                }
            }
        }
    }
}

/// The steps of [`Runner::replace_after_prefix`]'s one write, after each of which a test
/// can interrupt it ([`rewrite_step`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RewriteStep {
    /// The prefix is kept, by a cut in place or a move to a new line.
    Moved,
    /// Steps counted under their earlier ids were marked counted under their ids now.
    Rekeyed,
    /// The messages after the survivors were stored.
    Stored,
    /// Everything else the intake records was written; the commit comes next.
    Finished,
}

/// For tests: rewrites to interrupt, by session and step. An interrupted write fails
/// there, as a module stopped mid-write does, and its transaction commits nothing.
#[cfg(any(test, feature = "test-seams"))]
pub static INTERRUPT_REWRITE: std::sync::Mutex<std::collections::BTreeSet<(String, RewriteStep)>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// For tests: how many times each session's rewrite reached each step.
#[cfg(any(test, feature = "test-seams"))]
pub static REWRITE_STEPS: std::sync::Mutex<std::collections::BTreeMap<(String, RewriteStep), u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// A rewrite's write reached `step`: a test may stop it there.
pub(super) fn rewrite_step(session_ref: &str, step: RewriteStep) -> rusqlite::Result<()> {
    let _ = (session_ref, step);
    #[cfg(any(test, feature = "test-seams"))]
    {
        let key = (session_ref.to_owned(), step);
        *REWRITE_STEPS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(key.clone())
            .or_default() += 1;
        if INTERRUPT_REWRITE
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&key)
        {
            return Err(rusqlite::Error::InvalidParameterName(format!(
                "{INTERRUPTED} {step:?}"
            )));
        }
    }
    Ok(())
}

/// How [`rewrite_step`] names the interruption it makes.
const INTERRUPTED: &str = "rewrite interrupted after";

/// Whether a failed write's `detail` is a test's interruption of a rewrite
/// ([`rewrite_step`]): the module counts as stopped there, as by a crash, so nothing
/// records the failure. Never in a build that isn't a test.
pub(super) fn rewrite_interrupted(detail: &str) -> bool {
    #[cfg(any(test, feature = "test-seams"))]
    return crate::test_seams::on() && detail.contains(INTERRUPTED);
    #[cfg(not(any(test, feature = "test-seams")))]
    {
        let _ = (detail, INTERRUPTED);
        false
    }
}

/// A session's move to a new history line holding only the messages that survived a
/// host's rewrite, read and planned with no write made: [`SurvivorMove::write`] makes it,
/// in whatever transaction the caller runs it.
pub(super) struct SurvivorMove {
    /// The session as the move leaves it: on its new line, one generation on.
    pub(super) session: SessionRecord,
    /// The line the session leaves, its entries as they were, and the survivors' bodies.
    snapshot: store::transcript::FullSnapshot,
    /// The run each survivor belongs to, position for position.
    attribution: Vec<Option<String>>,
    /// The survivors' ids.
    kept: std::collections::BTreeSet<String>,
    /// The entries the move removes from the line, by id.
    removed: std::collections::BTreeMap<String, RemovedEntry>,
    /// The new line's first retained number: the old line's compaction cut's, else its
    /// first survivor's.
    window_first: u64,
    /// The run of the newest survivor, if it belongs to one.
    newest_kept_run: Option<String>,
    now: u64,
}

/// Facts of an entry removed by a cut or a [`SurvivorMove`] that the same message keeps
/// when it is stored again after the kept prefix.
#[derive(Clone)]
pub(super) struct RemovedEntry {
    /// Whether to clean echoed tags, as recorded when the entry was first stored.
    pub(super) tag_rendered: bool,
    /// The run it belonged to, if any.
    pub(super) run_id: Option<String>,
    /// When the runner first stored it.
    pub(super) written_at: u64,
    /// How it was delivered, as its entry recorded when the runner first stored it.
    pub(super) delivered_as: Option<String>,
}

impl SurvivorMove {
    /// Move the session to its new line: the survivors are copied there under their
    /// numbers, absent messages' numbers within the retained window are forgotten, and
    /// the session record names the new line, raising its history version once.
    pub(super) fn write(&self, tx: &mut store::Tx<'_>) -> rusqlite::Result<()> {
        let (session, old) = (&self.session, &self.snapshot.lineage);
        let mut runs = Vec::<RunRecord>::new();
        for id in self
            .attribution
            .iter()
            .flatten()
            .collect::<std::collections::BTreeSet<_>>()
        {
            if let Some(run) = tx.run_state(id)? {
                runs.push(run);
            }
        }
        tx.retarget_lineage(old, &session.lineage)?;
        tx.finish_output_ref_request("")?;
        for entry in &self.snapshot.entries {
            if !self.kept.contains(&entry.mid) {
                tx.remove_output_refs(&entry.mid)?;
            }
        }
        tx.put_transcript(session, &self.snapshot, &self.attribution, &runs, None)?;
        tx.move_dropped_steps(old, &session.lineage)?;
        // The removed entries' numbers are unknown from here on, as after a cut in
        // place: a host that sends one of them again gets it stored as a new entry.
        tx.forget_numbers_off_line(&session.lineage)?;
        tx.put_session(session, self.now)?;
        // The new line's first stream event: a subscription `from: "start"`
        // begins here, so no event of a removed message replays to it.
        tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
        Ok(())
    }

    /// The entry `mid` the move removes from the line, or `None` when it removes none.
    pub(super) fn removed(&self, mid: &str) -> Option<&RemovedEntry> {
        self.removed.get(mid)
    }

    /// The run of the newest entry the new line holds, as
    /// [`store::Tx::newest_entry_run`] reads it once the move is written.
    pub(super) fn newest_kept_run(&self) -> Option<String> {
        self.newest_kept_run.clone()
    }

    /// Whether the move forgets the number `ordinal` the lifetime index holds for `mid`
    /// ([`store::Tx::forget_numbers_off_line`]): `mid` isn't a survivor, and the number
    /// is at or above the new line's retained window. Its number and fresh-turn status
    /// start over; intake in the same rewrite can still restore its removed entry's facts.
    pub(super) fn forgets(&self, mid: &str, ordinal: u64) -> bool {
        !self.kept.contains(mid) && ordinal >= self.window_first
    }
}

impl Runner {
    /// Plan how intake keeps `session`'s first `count` entries, without writing them.
    /// A cut uses only the entry index and leaves `session` and `guard` unchanged.
    /// `retry.force_copy` skips the cut even if it would fit; intake uses it for the
    /// defensive retry described by [`PREFIX_UNFIT`].
    ///
    /// The runs a cut takes entries from are read back and folded again here, before the
    /// write ([`store::run_folds`]): that can mean every message of a long running turn.
    ///
    /// A copy reads the kept bodies, releasing `guard` only for bodies the host must
    /// serve and taking it again before checking whether the session changed. On success
    /// it replaces `*session` with the record as the move to the new line will leave it.
    /// `Err` is a refusal for the whole batch, including `SESSION_BUSY` when the unlocked
    /// read went stale; no plan is written and `session` is unchanged on that error.
    pub(super) async fn plan_prefix_rewrite(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        count: usize,
        retry: Retry,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<PrefixPlan, &'static str> {
        let plan = self
            .store
            .snapshot(session_ref, |tx| {
                let catalog = tx.entry_catalog(&session.lineage)?;
                let keep_end = catalog
                    .first_ordinal
                    .saturating_add(count as u64)
                    .min(catalog.end);
                let reason = if keep_end == catalog.end {
                    // No caller currently keeps the entire stored line through this
                    // API. Keep its existing copy behavior rather than silently treating
                    // this input as an append; the warning exposes a first occurrence.
                    Some("nothing_to_cut")
                } else {
                    tx.line_cut_unfit(&session.lineage, keep_end)?
                }
                .or(retry.force_copy.then_some("cut_became_unfit"));
                if let Some(reason) = reason {
                    return Ok(Err(reason));
                }
                let mut removed = std::collections::BTreeMap::new();
                for ordinal in keep_end..catalog.end {
                    let entry = tx
                        .entry_index_at(&session.lineage, ordinal)?
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    removed.insert(
                        entry.mid,
                        RemovedEntry {
                            tag_rendered: entry.tag_rendered,
                            run_id: entry.run_id,
                            written_at: entry.written_at,
                            delivered_as: entry.delivered_as,
                        },
                    );
                }
                let newest_kept_run = if keep_end > catalog.first_ordinal {
                    tx.entry_index_at(&session.lineage, keep_end - 1)?
                        .and_then(|entry| entry.run_id)
                } else {
                    None
                };
                let cut = store::truncate::LineCut {
                    lineage: session.lineage.clone(),
                    end: catalog.end,
                    keep_end,
                };
                let runs: std::collections::BTreeSet<&str> = removed
                    .values()
                    .filter_map(|entry| entry.run_id.as_deref())
                    .collect();
                // A read that fails leaves the runs to the write, which reports why.
                let kept = tx.read_kept_runs(&cut, runs);
                Ok(Ok((cut, removed, newest_kept_run, kept)))
            })
            .map_err(unreadable!())?;
        match plan {
            Ok((cut, removed, newest_kept_run, kept)) => {
                let folded = match kept {
                    Ok(kept) => kept.fold().await,
                    Err(error) => Err(error),
                };
                Ok(PrefixPlan::Cut {
                    cut,
                    removed,
                    newest_kept_run,
                    folded: folded
                        .inspect_err(|error| {
                            tracing::warn!(target: "runner", session = %session_ref, %error,
                                "the kept messages of a rewritten run could not be read before the write");
                        })
                        .ok(),
                    fold_in_write: retry.fold_in_write,
                })
            }
            Err(reason) => {
                let moving = self
                    .plan_surviving_prefix(session_ref, session.clone(), count, guard)
                    .await?;
                tracing::warn!(target: "runner", session = %session_ref, reason,
                    entries_copied = moving.kept.len(), "prefix rewrite is using a survivor copy");
                *session = moving.session.clone();
                Ok(PrefixPlan::Copy(Box::new(moving)))
            }
        }
    }

    /// The host removed messages the runner held (a person undid turns), and `rows` are
    /// the session's messages that survived, oldest first: each one a message the runner
    /// already stored, ending with the newest survivor. The session moves to a new history
    /// line holding only those, under their numbers, which raises its history version, so
    /// a reader's pages and cursors from before the removal expire and a removed message's
    /// number is unknown until a new message takes it. Messages newer than the survivors
    /// are stored afterwards by the usual intake.
    pub async fn keep_surviving_history(
        &self,
        session_ref: &str,
        rows: Vec<Value>,
    ) -> Result<(), &'static str> {
        self.keep_survivors(session_ref, Survivors::Rows(rows))
            .await
    }

    /// Copy the current line's first `count` entries to a new line and discard the rest
    /// from the session's current history. Tests use this unconditional copy as a
    /// reference for a cut in place; unlike [`Self::replace_after_prefix`], it stores no
    /// replacement messages. Bodies are read back with their indexed ids, so entries
    /// whose bodies name no id keep the ids the runner stored them under.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn keep_surviving_prefix(
        &self,
        session_ref: &str,
        count: usize,
    ) -> Result<(), &'static str> {
        self.keep_survivors(session_ref, Survivors::Prefix(count))
            .await
    }

    /// Keep the session's first `count` entries and store `batch` after them in one write
    /// ([`Self::batch_locked_after_prefix`]). A cut keeps the current line in place; a
    /// copy to a new line is used when the cut cannot be made ([`PrefixPlan`]). A reader
    /// sees either the history as it was or the whole replacement, never the kept prefix
    /// alone, and an interrupted write changes nothing.
    ///
    /// `earlier_ids` maps each current batch id to the id its entry was stored under:
    /// Claude Code supplies provider message id -> earlier content-hash id for an answer
    /// indexed under its hash. A message stored
    /// again keeps the run its removed entry had, and a model step counted under its
    /// earlier id isn't counted again. `read_at` is where the hand-outs of calls stood when
    /// the host began reading the rows ([`Self::batch_read_at`]).
    pub async fn replace_after_prefix(
        &self,
        session_ref: &str,
        count: usize,
        batch: Batch,
        earlier_ids: std::collections::BTreeMap<String, String>,
        read_at: super::DispatchMark,
    ) -> Result<BatchAck, &'static str> {
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        self.batch_locked_after_prefix(
            session_ref,
            PrefixRewrite { count, earlier_ids },
            batch,
            &mut guard,
            read_at,
        )
        .await
    }

    async fn keep_survivors(
        &self,
        session_ref: &str,
        survivors: Survivors,
    ) -> Result<(), &'static str> {
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let moving = self
            .plan_survivors(session_ref, session, survivors, &mut guard)
            .await?;
        self.store
            .write(session_ref, |tx| moving.write(tx))
            .map_err(unreadable!())?;
        self.observe_locked(session_ref, &mut guard).await;
        self.store.window_changed(session_ref);
        Ok(())
    }

    /// Plan the move of `session` to a new history line holding only its first `count`
    /// entries, for a write that also stores the messages after them
    /// ([`Self::batch_locked_after_prefix`]). The caller holds the session's bridge lock in
    /// `guard`, which the read of the survivors releases ([`Self::plan_survivors`]).
    pub(super) async fn plan_surviving_prefix(
        &self,
        session_ref: &str,
        session: SessionRecord,
        count: usize,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<SurvivorMove, &'static str> {
        self.plan_survivors(session_ref, session, Survivors::Prefix(count), guard)
            .await
    }

    /// Read what moving `session` to a new line holding only `survivors` needs, with no
    /// write made yet: [`SurvivorMove::write`] makes the move. The caller holds the
    /// session's lock in `guard`. Survivors read back from the harness are read with it
    /// released ([`Runner::fill_bodies_unlocked`]), and the move is applied in one write
    /// with everything read here, so a session that changed meanwhile can't be moved by
    /// this plan: the request is refused [`crate::bridge::shim_v4::SESSION_BUSY`], with
    /// nothing written, and the host hands the messages over again on its next pass.
    async fn plan_survivors(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        survivors: Survivors,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<SurvivorMove, &'static str> {
        let old = session.lineage.clone();
        let (entries, cut) = self
            .store
            .snapshot(session_ref, |tx| {
                Ok((tx.full_entry_index(&old)?.entries, tx.window_cut(&old)?))
            })
            .map_err(unreadable!())?;
        let now = self.now();
        let (raws, mids, written_at): (Vec<String>, Vec<String>, Vec<u64>) = match survivors {
            Survivors::Rows(rows) => {
                let codec = store::entry_codec::for_session(&session).map_err(unreadable!())?;
                (
                    rows.iter().map(Value::to_string).collect(),
                    Vec::new(),
                    rows.iter()
                        .map(|row| codec.decode(row).written_at(now))
                        .collect(),
                )
            }
            Survivors::Prefix(count) => {
                // Read from the harness with no store connection held; each body is
                // checked against the digest its index row took at intake.
                let (kept, read) = self
                    .store
                    .snapshot(session_ref, |tx| {
                        let mut kept: Vec<_> = tx
                            .full_entry_index(&old)?
                            .entries
                            .into_iter()
                            .take(count)
                            .collect();
                        let read = tx.body_read(&mut kept)?;
                        Ok((kept, read))
                    })
                    .map_err(unreadable!())?;
                let kept = self
                    .fill_bodies_unlocked(session_ref, guard, kept, read)
                    .await
                    .map_err(|error| {
                        if !super::io_phase::stale(&error) {
                            return (unreadable!())(error);
                        }
                        tracing::info!(target: "runner", session = %session_ref,
                            "the session changed while its surviving messages were read; the host hands them over again");
                        crate::bridge::shim_v4::SESSION_BUSY
                    })?
                    .map_err(unreadable!())?;
                (
                    kept.iter().map(|entry| entry.raw.clone()).collect(),
                    kept.iter().map(|entry| entry.mid.clone()).collect(),
                    kept.iter().map(|entry| entry.written_at).collect(),
                )
            }
        };
        let parsed = if mids.is_empty() {
            super::read::parse_rows(
                raws.iter()
                    .map(|raw| {
                        serde_json::value::RawValue::from_string(raw.clone()).expect("batch JSON")
                    })
                    .collect(),
            )
        } else {
            super::read::parse_indexed(
                mids.iter()
                    .zip(&raws)
                    .map(|(mid, raw)| {
                        (
                            mid.clone(),
                            serde_json::value::RawValue::from_string(raw.clone())
                                .expect("stored JSON"),
                        )
                    })
                    .collect(),
            )
        };
        // A surviving message keeps the run it belonged to.
        let owners: std::collections::BTreeMap<_, _> = entries
            .iter()
            .filter_map(|entry| Some((entry.mid.clone(), entry.run_id.clone()?)))
            .collect();
        let attribution = super::read::attribute(&parsed, &owners);
        // For Survivors::Rows this set comes from the host's own listing, which omits
        // runner-written entries. That copy fallback loses those entries even before
        // the undo point; the intended outcome is the in-place cut's unchanged prefix.
        // Remove this fallback limitation when the host-row copy is reworked to carry
        // runner-written entries too. Survivors::Prefix reads the stored entries instead.
        let kept: std::collections::BTreeSet<String> =
            parsed.iter().map(|row| row.id.clone()).collect();
        let survivors = entries.iter().filter(|entry| kept.contains(&entry.mid));
        let window_first = match &cut {
            Some(cut) => cut.first_ordinal,
            None => survivors
                .clone()
                .map(|entry| entry.ordinal)
                .min()
                // Nothing survived: the new line starts where the old one did.
                .or_else(|| entries.first().map(|entry| entry.ordinal))
                .unwrap_or(1),
        };
        let newest_kept_run = survivors
            .max_by_key(|entry| entry.ordinal)
            .and_then(|entry| entry.run_id.clone());
        let removed = entries
            .iter()
            .filter(|entry| !kept.contains(&entry.mid))
            .map(|entry| {
                (
                    entry.mid.clone(),
                    RemovedEntry {
                        tag_rendered: entry.tag_rendered,
                        run_id: entry.run_id.clone(),
                        written_at: entry.written_at,
                        delivered_as: entry.delivered_as.clone(),
                    },
                )
            })
            .collect();
        session.lineage_generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        session.lineage = lineage_id(session_ref, session.lineage_generation);
        Ok(SurvivorMove {
            session,
            snapshot: store::transcript::FullSnapshot {
                cut,
                written_at,
                history: raws,
                mids,
                entries,
                lineage: old,
            },
            attribution,
            kept,
            removed,
            window_first,
            newest_kept_run,
            now,
        })
    }

    /// A restore of an older store: the session moves to a new history line, which
    /// raises its history version, so a reader's pages from before the restore reload.
    pub(crate) fn continue_after_restore(
        &self,
        lost: &crate::high_water::runner_state::LostSession,
    ) -> Result<(), Error> {
        let Some(mut session) = self.session(&lost.session).map_err(|e| e.message)? else {
            return Ok(());
        };
        // An expired session's content is erased and its line retired, and its next
        // send starts a fresh line anyway. There is nothing to continue, and a write to
        // the retired line would be refused, stopping the module at every start.
        if session.expired_at.is_some() {
            return Ok(());
        }
        let generation = session
            .lineage_generation
            .max(self.store.lineage_floor())
            .saturating_add(1);
        session.lineage_generation = generation;
        session.restore_recovery = true;
        self.move_lineage(
            &lost.session,
            &mut session,
            lineage_id(&lost.session, generation),
            LineMove::Restore,
        )
    }

    /// Move the session to a new history line id, keeping its stored entries. The
    /// store raises the session's history version with the move.
    ///
    /// A move after a store restore also marks the session's compaction Setup unanswered,
    /// in the same write: the restored store's statements to the provider may carry
    /// stamps below ones it already holds, and only a Setup may lower the provider's
    /// stamp, so the session's next statement must be its Setup. Doing it in the same
    /// write leaves no moment where the session is on its new line and still counts as
    /// set up.
    pub(super) fn move_lineage(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        lineage: String,
        kind: LineMove,
    ) -> Result<(), Error> {
        let old = std::mem::replace(&mut session.lineage, lineage);
        let now = self.now();
        let new = session.lineage.clone();
        self.store.write(session_ref, |tx| {
            tx.copy_lineage(&old, &new)?;
            // Every send and run of the old line, and every tool-result landing still
            // waiting on it, moves with it in SQL: no record is decoded, however many the
            // session gathered over its life.
            tx.retarget_lineage(&old, &new)?;
            tx.put_session(&*session, now)?;
            if kind == LineMove::Restore {
                tx.forget_compaction_setup()?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Erase the session's window bookkeeping and compaction state with its content. The
    /// session's history-version floor is raised past every version it served, so a
    /// session that comes back under the same id never reuses one.
    pub(super) fn erase_compaction(&self, session_ref: &str, served: u64) -> bool {
        self.forget_step_waits(session_ref);
        self.forget_requests(session_ref);
        self.store.step_causes.forget(session_ref);
        if let Some(compaction) = self.compaction() {
            if let Err(error) = compaction.sessions.erase(session_ref, served) {
                tracing::warn!(target: "runner", reason = "erase_failed", error = %error, "compaction records were not erased");
                return false;
            }
        }
        true
    }

    /// The first history version a newly created record of `session_ref` takes: past
    /// every version an earlier record under that id served.
    pub(super) fn history_floor(&self, session_ref: &str) -> u64 {
        self.compaction()
            .and_then(|compaction| compaction.sessions.history_floor(session_ref).ok())
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::*;
    use crate::runner::tests::{fixture, owner};

    /// The host's answers to an undo's checks: it lists the message ids it holds, oldest
    /// first with the survivor last, and holds nothing else.
    struct Listed(Vec<String>);

    #[async_trait::async_trait]
    impl UndoWitness for Listed {
        async fn holds(&self, mid: &str) -> Result<bool, String> {
            Ok(self.0.iter().any(|id| id == mid))
        }
        async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
            Ok((self.0.iter().rev().skip(1).cloned().collect(), true))
        }
    }

    /// An undo cut in place raises the history version but changes nothing before the
    /// cut, so a history cursor anchored there still pages on.
    #[tokio::test]
    async fn an_undo_cut_in_place_keeps_a_cursor_anchored_before_the_cut() {
        let f = fixture();
        let key = owner().session_ref().unwrap();
        for id in ["first", "second", "third"] {
            f.call(
                &owner(),
                "session.send",
                json!({"prompt": id, "send_id": id,
                    "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
            )
            .await
            .unwrap();
            f.host.answer(&f.host.only(), &format!("{id} answer"));
            f.observe(&key).await;
        }
        let first = f
            .call(
                &owner(),
                "session.history",
                json!({"from_ordinal": 1, "limit": 2}),
            )
            .await
            .unwrap();
        let newer = first["newer"].clone();
        let all = f
            .call(&owner(), "session.history", json!({"limit": 50}))
            .await
            .unwrap();
        let mids: Vec<String> = all["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["mid"].as_str().unwrap().to_owned())
            .collect();
        assert!(mids.len() >= 6, "{all}");
        let kept = mids[..mids.len() - 2].to_vec();
        let survivor = kept.last().unwrap().clone();
        assert_eq!(
            f.runner
                .undo_in_place(&key, Some(&survivor), &Listed(kept))
                .await
                .unwrap(),
            Undo::Cut
        );
        let page = f
            .call(
                &owner(),
                "session.history",
                json!({"cursor": newer, "limit": 2}),
            )
            .await
            .unwrap();
        let ordinals: Vec<u64> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["ordinal"].as_u64().unwrap())
            .collect();
        assert_eq!(ordinals, [3, 4], "{page}");
    }
}

#[cfg(test)]
mod move_tests {
    use super::*;
    use crate::runner::tests::{fixture, owner};

    /// Moving a session to a new history line (as a restored store's sessions are)
    /// moves every send and run with it in SQL, without decoding the record of each
    /// send and run the session ever had.
    #[tokio::test]
    async fn a_move_to_a_new_line_decodes_no_send_or_run() {
        let f = fixture();
        let key = owner().session_ref().unwrap();
        for id in ["first", "second", "third"] {
            f.call(
                &owner(),
                "session.send",
                json!({"prompt": id, "send_id": id,
                    "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
            )
            .await
            .unwrap();
            f.host.answer(&f.host.only(), &format!("{id} answer"));
            f.observe(&key).await;
        }
        let mut session = f.runner.session(&key).unwrap().unwrap();
        let line = format!("{}-moved", session.lineage);
        crate::runner::store::records::take_cost();
        f.runner
            .move_lineage(&key, &mut session, line.clone(), LineMove::Plain)
            .unwrap();
        let cost = crate::runner::store::records::take_cost();
        assert_eq!(
            cost.decoded,
            [0, 0, 0],
            "send, run and call records decoded"
        );
        let (sends, runs): (Vec<SendRecord>, Vec<RunRecord>) = f
            .runner
            .store
            .snapshot(&key, |tx| Ok((tx.sends()?, tx.runs()?)))
            .unwrap();
        assert_eq!(sends.len(), 3);
        assert!(!runs.is_empty());
        assert!(sends.iter().all(|send| send.lineage == line), "{sends:?}");
        assert!(runs.iter().all(|run| run.lineage == line));
    }
}
