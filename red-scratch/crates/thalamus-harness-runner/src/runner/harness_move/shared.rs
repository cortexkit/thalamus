//! Read the native rows still active at a local history handoff. This is not a
//! shorter `translate` export: the recipient must already have the history root.
//! An intake hold is necessary but not sufficient to transfer the writer.

use super::{
    state, unavailable, waiting::Waiting, Head, Refusal, Runner, SOURCE_PAGE, SOURCE_PAGE_BYTES,
};
use crate::neutral::views::{cut_through, Views, WindowBase};
use crate::runner::store::entries::Entry;
use cortexkit_role_compaction::view::View;
use std::sync::Arc;

#[cfg(test)]
mod tests;

/// A point in a particular native history, independent of the shared writer epoch.
/// A cursor never takes a caller-supplied offset. Resuming a partially exported
/// page after a different freeze would otherwise silently splice two histories.
#[derive(Debug, PartialEq)]
struct Snapshot {
    hold: String,
    incarnation: String,
    lineage: String,
    history_version: u64,
    plan: Option<String>,
    first_active: u64,
    end: u64,
    newest: Option<String>,
    view: Option<View>,
    cut: Option<WindowBase>,
}

pub struct ActiveTail {
    reference: String,
    snapshot: Snapshot,
    next: u64,
}

fn confirmed_cut(views: &Views) -> Result<Option<&WindowBase>, Refusal> {
    if views.pending.is_some() || views.waiting_moved_view.is_some() || views.fallback().is_some() {
        return Err(unavailable("the source view has not settled"));
    }
    if views.applied.as_ref().is_some_and(|view| !view.verify()) {
        return Err(unavailable("the source view checksum changed"));
    }
    match (
        views.applied.as_ref().and_then(cut_through),
        views.base.as_ref(),
    ) {
        (Some(mid), Some(base)) if *mid == base.through && base.ordinal > 0 => Ok(Some(base)),
        (None, None)
            if views.moved.is_none() && views.marker.is_none() && views.anchor.is_none() =>
        {
            Ok(None)
        }
        _ => Err(unavailable(
            "the applied cut and the source window disagree",
        )),
    }
}

impl Runner {
    /// Begin only after the owner has stopped new deliveries and drained the source.
    /// The caller checks the returned view against the shared frozen receipt.
    pub fn active_tail(&self, reference: &str) -> Result<ActiveTail, Refusal> {
        let snapshot = self.tail_snapshot(reference)?;
        Ok(ActiveTail {
            reference: reference.to_owned(),
            next: snapshot.first_active,
            snapshot,
        })
    }

    fn tail_snapshot(&self, reference: &str) -> Result<Snapshot, Refusal> {
        let views: Arc<Views> = self
            .compaction()
            .map(|c| c.sessions.views(reference))
            .transpose()
            .map_err(unavailable)?
            .unwrap_or_default();
        let cut = confirmed_cut(&views)?;
        self.store.snapshot(reference, |tx| {
            let Some(hold) = state::hold_at_source(tx.tx, reference)? else {
                return Ok(Err(unavailable("the source is not frozen")));
            };
            if let Some(blocker) =
                self.freeze_blocker(tx.tx, reference, Some(&hold), Waiting::Holds)?
            {
                return Ok(Err(Refusal::new(
                    "session_busy",
                    "the frozen source is still draining",
                    Some(blocker),
                )));
            }
            let head = match Head::read_source(tx, None)? {
                Ok(head) => head,
                Err(reason) => return Ok(Err(reason)),
            };
            let session = head.session;
            if session.compaction.is_some() && views.applied.is_none() {
                return Ok(Err(unavailable(
                    "the compaction provider has not confirmed a view",
                )));
            }
            // Restart leftovers and runner-only messages make the compaction
            // ordinal differ from the index position. Locate the cut by ID only.
            let first_active = if let Some(base) = cut {
                match tx.entry_ordinal(&session.lineage, &base.through)? {
                    Some(at) if at >= head.first && at < head.end => at + 1,
                    _ => return Ok(Err(unavailable("the cut is missing from the source index"))),
                }
            } else {
                head.first
            };
            Ok(Ok(Snapshot {
                hold,
                incarnation: session.incarnation(),
                lineage: session.lineage,
                history_version: session.history_version,
                plan: session.plan_identity,
                first_active,
                end: head.end,
                newest: head.newest,
                view: views.applied.clone(),
                cut: cut.cloned(),
            }))
        })?
    }
}

impl ActiveTail {
    pub fn view(&self) -> Option<&View> {
        self.snapshot.view.as_ref()
    }

    pub fn cut(&self) -> Option<&WindowBase> {
        self.snapshot.cut.as_ref()
    }

    /// This ID belongs to the source. It is not necessarily the shared logical tip.
    pub fn newest(&self) -> Option<&str> {
        self.snapshot.newest.as_deref()
    }

    /// No transaction spans host I/O. Use the same verified message bodies as
    /// `session.read`, rejecting gaps instead of assuming the tail is complete.
    pub async fn next_page(&mut self, runner: &Runner) -> Result<Option<Vec<Entry>>, Refusal> {
        let snap = &self.snapshot;
        if self.next == snap.end {
            self.verify_complete(runner)?;
            return Ok(None);
        }
        let remaining = snap.end - self.next;
        let page = runner
            .store
            .entry_page_later(
                &self.reference,
                &snap.lineage,
                self.next,
                remaining.min(SOURCE_PAGE as u64) as usize,
                SOURCE_PAGE_BYTES,
            )
            .await?;
        if page.catalog.end != snap.end
            || page.catalog.last_mid != snap.newest
            || page.entries.is_empty()
            || page
                .entries
                .iter()
                .enumerate()
                .any(|(i, e)| e.ordinal != self.next + i as u64)
        {
            return Err(unavailable("the frozen source index changed during export"));
        }
        self.next += page.entries.len() as u64;
        Ok(Some(page.entries))
    }

    /// Check once more before accepting the staged output. This does not grant
    /// write authority; only a committed receipt and the current binding can.
    pub fn verify_complete(&self, runner: &Runner) -> Result<(), Refusal> {
        if self.next != self.snapshot.end || runner.tail_snapshot(&self.reference)? != self.snapshot
        {
            return Err(unavailable(
                "the source or its applied view changed during export",
            ));
        }
        Ok(())
    }
}
