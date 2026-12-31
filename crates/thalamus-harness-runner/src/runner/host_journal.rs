//! What a host that reads its harness's own journal asks about a session's history line,
//! and the cut it makes when the journal no longer agrees with the line's newest entries.
//!
//! Such a host (Pi's) finds what is new by reading the journal after the newest entry the
//! line holds. When the journal changed an entry the line already holds (Pi's
//! `context_edit`), or its active path left the line's newest entries (a branch move), the
//! line is cut back in place to the last entry both still agree on, and the journal's
//! entries after it are stored as new ones. The work follows what changed, never the
//! session's history.
use super::window::unreadable;
use super::*;
use std::collections::BTreeSet;
use store::truncate::{CutOutcome, LineCut};

/// Removed-entry facts retained while Pi streams the rest of a replacement. These
/// are deliberately not stored. After a module restart, any rows not yet written are
/// appended to the new line without recovering the old write time, run or delivery facts.
#[derive(Default)]
pub struct PiReplay {
    pub(super) lineage: String,
    pub(super) removed: BTreeMap<String, super::lineage::RemovedEntry>,
}

impl PiReplay {
    pub fn had(&self, lineage: &str, mid: &str) -> bool {
        self.lineage == lineage && self.removed.contains_key(mid)
    }
}

/// Entries in one intake page that belong to the turn started by this Pi promotion.
pub struct PiPromotionEntries {
    pub run_id: String,
    pub resume: super::promote::PiResume,
    pub mids: BTreeSet<String>,
}

#[derive(Clone, Copy)]
pub struct PiHostFacts<'a> {
    pub publish: &'a (dyn Fn() + Send + Sync),
    pub replay: &'a Mutex<PiReplay>,
    pub promotion: Option<&'a PiPromotionEntries>,
    /// Ids removed by the preceding journal cut, even if they had no block orders.
    pub cut_mids: &'a BTreeSet<String>,
    /// Whether the runner looks at the session's runs after the batch. Not before a reply
    /// that Pi wrote as stopped: its run ends only once the runner has its usage.
    pub observes: bool,
}

/// Where a journal entry stands on a session's current history line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// The line doesn't hold it.
    Absent,
    /// The line holds it, at this ordinal, as the journal serves it now.
    Same(u64),
    /// The line holds it, at this ordinal, but the journal now serves it otherwise.
    Changed(u64),
}

/// What [`Runner::cut_line_from`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum LineCutDone {
    /// The line already ended before the cut.
    Nothing,
    /// The entries from the cut on are gone; their ids, oldest first.
    Cut(Vec<String>),
    /// The line can't be cut there in place, for the reason named (the cut would remove
    /// part of a compaction cut, say). `kept` is how many of the line's entries the cut
    /// would have kept: the caller keeps them by copying them to a new line
    /// ([`Runner::replace_after_prefix`]).
    Unfit { reason: &'static str, kept: usize },
}

impl Runner {
    /// A translated prompt appears in the destination journal before its first
    /// read, but cannot be the receipt of a new send with the same words.
    pub fn journal_delivery_key(
        &self,
        reference: &str,
        candidates: &mut Vec<Value>,
    ) -> Result<Option<String>, crate::Error> {
        self.store.snapshot(reference, |tx| {
            let ids: Vec<_> = candidates
                .iter()
                .filter_map(|row| row["id"].as_str())
                .collect();
            let moved = tx.moved_times(&ids)?;
            if !moved.is_empty() {
                candidates
                    .retain(|row| !row["id"].as_str().is_some_and(|id| moved.contains_key(id)));
            }
            Ok(tx.session::<SessionRecord>()?.map(|record| record.key))
        })
    }

    /// Re-seal the messages OpenCode rewrote under their existing ids, and report the
    /// earliest changed entry. The history version moves with the seals so cached
    /// session reads cannot continue to serve the old bodies.
    pub async fn refresh_opencode2_edits(
        &self,
        session_ref: &str,
        rows: &[(String, Option<Value>)],
        retry_free_seals: bool,
    ) -> Result<bool, &'static str> {
        if rows.is_empty() {
            return Ok(false);
        }
        let from = {
            let _guard = self.bridge_lock(session_ref).await?;
            let session = self
                .session(session_ref)
                .map_err(unreadable!())?
                .ok_or("session_missing")?;
            self.store
                .write(session_ref, |tx| {
                    let mut from = None;
                    for (mid, body) in rows {
                        if let Some(body) = body {
                            if let Some(at) = tx.reseal_opencode2_edit(
                                &session.lineage,
                                mid,
                                body,
                                session.replies(),
                                retry_free_seals,
                            )? {
                                from = Some(from.map_or(at, |from: u64| from.min(at)));
                            }
                        }
                    }
                    if from.is_some() {
                        tx.raise_history_version(self.now())?;
                        tx.note_history_rewrite(from)?;
                    }
                    Ok(from)
                })
                .map_err(unreadable!())?
        };
        if let Some(from) = from {
            self.store.window_changed(session_ref);
            self.record_transcript_change(session_ref, from).await;
        }
        Ok(from.is_some())
    }

    /// Where each of `rows` stands on `session_ref`'s current line: an entry's id, and
    /// the body the host's journal serves for it now.
    pub fn line_standing(
        &self,
        session_ref: &str,
        rows: &[(String, Value)],
    ) -> Result<Vec<Standing>, &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        let profile =
            crate::compaction::serializer_profile(&session.harness).ok_or("session_missing")?;
        let replies = session.replies();
        let stored = self
            .store
            .snapshot(session_ref, |tx| {
                rows.iter()
                    .map(|(mid, _)| tx.line_digest(&session.lineage, mid))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(unreadable!())?;
        rows.iter()
            .zip(stored)
            .map(|((_, row), stored)| {
                let Some((ordinal, digest)) = stored else {
                    return Ok(Standing::Absent);
                };
                let cleaning = replies.at(ordinal);
                let same =
                    store::harness_content::served_if_unchanged(profile, cleaning, row, &digest)
                        .map_err(unreadable!())?
                        .is_some();
                Ok(if same {
                    Standing::Same(ordinal)
                } else {
                    Standing::Changed(ordinal)
                })
            })
            .collect()
    }

    /// The id of the host entry `back` host entries before the newest (the oldest host
    /// entry if there are fewer), or `None` when the line holds no host entries.
    pub fn line_entry_back(
        &self,
        session_ref: &str,
        back: u64,
    ) -> Result<Option<String>, &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        self.store
            .snapshot(session_ref, |tx| {
                let catalog = tx.entry_catalog(&session.lineage)?;
                let limit = usize::try_from(back.saturating_add(1)).unwrap_or(usize::MAX);
                Ok(tx
                    .host_entries_between(
                        &session.lineage,
                        catalog.first_ordinal,
                        catalog.end,
                        limit,
                    )?
                    .pop()
                    .map(|entry| entry.mid))
            })
            .map_err(unreadable!())
    }

    /// The id of the last host entry before ordinal `end`, or `None` when there is none.
    pub fn line_mid_before(
        &self,
        session_ref: &str,
        end: u64,
    ) -> Result<Option<String>, &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        self.store
            .snapshot(session_ref, |tx| {
                Ok(tx
                    .host_entries_between(&session.lineage, 0, end, 1)?
                    .pop()
                    .map(|entry| entry.mid))
            })
            .map_err(unreadable!())
    }

    /// The first of `mids` the session's current line holds, with its ordinal.
    pub fn first_on_line(
        &self,
        session_ref: &str,
        mids: &[String],
    ) -> Result<Option<(String, u64)>, &'static str> {
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        self.store
            .snapshot(session_ref, |tx| {
                for mid in mids {
                    if let Some(ordinal) = tx.line_ordinal(&session.lineage, mid)? {
                        return Ok(Some((mid.clone(), ordinal)));
                    }
                }
                Ok(None)
            })
            .map_err(unreadable!())
    }

    /// Cut `session_ref`'s current line at the first host entry at or after `keep_end`.
    /// A runner-only suffix does not disagree with the journal. When a host entry is cut,
    /// the entries from there on are removed and the history version rises.
    pub async fn cut_line_from(
        &self,
        session_ref: &str,
        keep_end: u64,
    ) -> Result<LineCutDone, &'static str> {
        // Planning and cutting share one write, so a concurrent append cannot invalidate
        // this plan. The bounded Moved retry is defensive: the generic cut validator can
        // reject an expired session, or planning may be split from the write in a future
        // refactor. It is not a retry for an append between these reads.
        for _ in 0..3 {
            let mut guard = Some(self.bridge_lock(session_ref).await?);
            let now = self.now();
            let outcome = self
                .store
                .write(session_ref, |tx| {
                    let Some(session) = tx.session::<SessionRecord>()? else {
                        return Ok(None);
                    };
                    let catalog = tx.entry_catalog(&session.lineage)?;
                    let Some(keep_end) = tx.first_host_ordinal_at_or_after(
                        &session.lineage,
                        keep_end.max(catalog.first_ordinal),
                    )?
                    else {
                        return Ok(None);
                    };
                    let cut = LineCut {
                        lineage: session.lineage,
                        end: catalog.end,
                        keep_end,
                    };
                    let outcome = tx.cut_current_line(&cut, now)?;
                    Ok(Some((
                        outcome,
                        usize::try_from(keep_end - catalog.first_ordinal).unwrap_or(usize::MAX),
                    )))
                })
                .map_err(unreadable!())?;
            match outcome {
                None => return Ok(LineCutDone::Nothing),
                Some((CutOutcome::Cut(removed), _)) => {
                    self.observe_locked(session_ref, &mut guard).await;
                    self.store.window_changed(session_ref);
                    return Ok(LineCutDone::Cut(removed));
                }
                Some((CutOutcome::Moved, _)) => continue,
                Some((CutOutcome::Unfit(reason), kept)) => {
                    return Ok(LineCutDone::Unfit { reason, kept })
                }
            }
        }
        Err(crate::bridge::shim_v4::SESSION_BUSY)
    }
}
