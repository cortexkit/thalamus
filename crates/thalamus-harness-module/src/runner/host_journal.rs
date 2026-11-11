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
use store::truncate::{CutOutcome, LineCut};

/// Where a journal entry stands on a session's current history line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Standing {
    /// The line doesn't hold it.
    Absent,
    /// The line holds it, at this ordinal, as the journal serves it now.
    Same(u64),
    /// The line holds it, at this ordinal, but the journal now serves it otherwise.
    Changed(u64),
}

/// What [`Runner::cut_line_from`] did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LineCutDone {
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
    /// Where each of `rows` stands on `session_ref`'s current line: an entry's id, and
    /// the body the host's journal serves for it now.
    pub(crate) fn line_standing(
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
        let cleans = session.cleans_replies();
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
                let same =
                    store::harness_content::served_if_unchanged(profile, cleans, row, &digest)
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

    /// The id of the line's entry `back` entries before its newest (its oldest entry when
    /// the line is shorter), or `None` for an empty line.
    pub(crate) fn line_entry_back(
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
                if catalog.end <= catalog.first_ordinal {
                    return Ok(None);
                }
                let at = (catalog.end - 1)
                    .saturating_sub(back)
                    .max(catalog.first_ordinal);
                tx.line_mid_at(&session.lineage, at)
            })
            .map_err(unreadable!())
    }

    /// The id of the line's entry just before ordinal `end`, or `None` when the line
    /// holds none there.
    pub(crate) fn line_mid_before(
        &self,
        session_ref: &str,
        end: u64,
    ) -> Result<Option<String>, &'static str> {
        let Some(at) = end.checked_sub(1) else {
            return Ok(None);
        };
        let session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        self.store
            .snapshot(session_ref, |tx| tx.line_mid_at(&session.lineage, at))
            .map_err(unreadable!())
    }

    /// The first of `mids` the session's current line holds, with its ordinal.
    pub(crate) fn first_on_line(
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

    /// Cut `session_ref`'s current line in place so that it ends before ordinal
    /// `keep_end`: the entries from there on are removed with everything stored only
    /// about them, and the session's history version rises (`store::truncate`). The host
    /// stores what its journal holds from there on afterwards, as new entries.
    pub(crate) async fn cut_line_from(
        &self,
        session_ref: &str,
        keep_end: u64,
    ) -> Result<LineCutDone, &'static str> {
        // The line can move between the read that plans the cut and the write that makes
        // it (another write appended to it): plan again, a few times at most.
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
                    let keep_end = keep_end.max(catalog.first_ordinal);
                    if keep_end >= catalog.end {
                        return Ok(None);
                    }
                    let cut = LineCut {
                        lineage: session.lineage,
                        end: catalog.end,
                        keep_end,
                    };
                    let outcome = tx.truncate_line(&cut, now)?;
                    if matches!(outcome, CutOutcome::Cut(_)) {
                        // Nothing before `keep_end` changed: a history cursor anchored
                        // before it still holds.
                        tx.note_history_rewrite(Some(keep_end))?;
                    }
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
