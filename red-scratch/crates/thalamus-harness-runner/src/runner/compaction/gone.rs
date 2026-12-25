//! A view that no longer fits the session's history as a read finds it: its cut is gone
//! from the host (an undo reached behind it), or an edit of it names a message outside
//! the window the runner reads. The runner never reads the session from its start to
//! settle either. It drops the view, tells the provider why in its next notice
//! (`view_refused`), and reads go on from just before the newest message its index holds
//! from before the change ([`crate::neutral::views::Views::anchor`]), so the notice and
//! the provider's reads page through the index as they do below any window.

use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::view::{EditOp, View, ViewRefusal};

use super::{unavailable, Refusal, Runner, SessionRecord};
use crate::neutral::session::Dropped;
use crate::neutral::views::{self, Views, WindowBase};

impl Runner {
    /// Record a host's same-id rewrite at the corresponding compaction ordinal. A
    /// runner-only entry can be on the physical line but never counts for the provider.
    pub async fn record_transcript_change(&self, session_ref: &str, from: u64) {
        if let Err(error) = self.owe_transcript_change(session_ref, from).await {
            tracing::warn!(target: "compaction", session = %session_ref, %error.message,
                "the compaction notice could not record the host's transcript edit");
        }
    }

    async fn owe_transcript_change(&self, session_ref: &str, from: u64) -> Result<(), Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        if session.compaction.is_none() {
            return Ok(());
        }
        let line = self
            .index_line(session_ref, &session, from)
            .await
            .map_err(unavailable)?;
        if let Some(from) = line.mapped(from) {
            compaction
                .sessions
                .owe_transcript_change(session_ref, from)
                .await
                .map_err(unavailable)?;
        }
        Ok(())
    }

    /// The session's whole line in the runner's index ([`super::before::Line`]): what
    /// [`Self::indexed_ordinal`] places messages on. Built once for the messages a step
    /// places, since counting in the messages a restart left behind asks the host for
    /// them.
    pub(in crate::runner) async fn whole_line(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<super::before::Line, Refusal> {
        self.index_line(session_ref, session, u64::MAX)
            .await
            .map_err(|why| unavailable(format!("the runner's line can't be read: {why}")))
    }

    /// The contract ordinal of message `mid` as the runner's index places it on the
    /// session's `line`: its index ordinal less the entries the runner wrote itself before
    /// it, plus the messages a restart left behind before it ([`super::before`]), or a
    /// left-behind message's own. The message at the session's border has its number in the
    /// chat, though the index starts after it. `None` when the index doesn't hold it, or holds
    /// it only as an entry the runner wrote.
    pub(super) fn indexed_ordinal(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        line: &super::before::Line,
        mid: &str,
    ) -> Result<Option<u64>, Refusal> {
        let indexed = self
            .store
            .read(session_ref, |tx| line.ordinal_of(tx, &session.lineage, mid))
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        Ok(match indexed {
            Some(ordinal) => Some(ordinal),
            None => self
                .border_window(session_ref, mid)?
                .map(|base| base.ordinal),
        })
    }

    /// The window after the session's border when `through` is the border's message: a cut
    /// there names a message neither the index nor the host holds, and leaves out nothing
    /// they do hold.
    pub(super) fn border_window(
        &self,
        session_ref: &str,
        through: &str,
    ) -> Result<Option<WindowBase>, Refusal> {
        match self.compaction() {
            Some(compaction) => Ok(compaction
                .sessions
                .views(session_ref)
                .map_err(unavailable)?
                .window_at_border(through)),
            None => Ok(None),
        }
    }

    /// Message `gone`, a cut the session's views or reads start at, is no longer on the
    /// session's path in its host. Drop the views it belongs to, telling the provider
    /// (`view_refused`, `unknown_message` naming it), and report the history as changed
    /// (`transcript_changed`) from the newest host message the index holds before the
    /// change on. Reads then start just before that message. The change is where the
    /// session's newest history rewrite (an undo) says it starts, and never later than
    /// the window that started at `gone`. The provider's notice is sent at once.
    pub(super) async fn drop_gone(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        gone: &str,
        views: &Views,
    ) -> Result<(), Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        let refusal = || ViewRefusal::UnknownMessage {
            mid: gone.to_owned(),
        };
        let cut_of = |view: Option<&View>| {
            view.and_then(|view| views::cut_through(view).map(|cut| (view.version, cut.clone())))
        };
        let window = views.base.as_ref().filter(|base| base.through == gone);
        let applied = cut_of(views.applied.as_ref())
            .filter(|(_, cut)| *cut == gone || window.is_some())
            .map(|(version, _)| (version, refusal()));
        let pending = cut_of(views.pending.as_ref())
            .filter(|(_, cut)| *cut == gone)
            .map(|(version, _)| (version, refusal()));
        // The undo's own record says where the history changed, in index ordinals; the
        // window gives an upper bound, its cut's contract ordinal less the messages a
        // restart left behind before it, which is never above the cut's index ordinal.
        let lineage = session.lineage.clone();
        let changed = self
            .store
            .read(session_ref, |tx| tx.newest_history_change())
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        // An undo that left nothing after the border can't be settled by reading less: the
        // message it left as the chat's newest is sealed.
        if let Some(refusal) = self.undone_past_border(session_ref, views.border.as_ref())? {
            return Err(refusal);
        }
        let line = self.whole_line(session_ref, session).await?;
        let window_cut = window.map(|base| line.without_left_behind(base.ordinal));
        let bound = match (changed, window_cut) {
            (Some(changed), Some(cut)) => Some(changed.min(cut)),
            (changed, cut) => changed.or(cut),
        };
        let Some(bound) = bound else {
            return Err(unavailable(
                "a view's cut left the session's history, and no record says where the history changed",
            ));
        };
        // Reads start one message before the newest the change kept, so the window holds
        // that message: the provider's notice names it as the session's newest entry, as
        // the change left it, rather than reporting an empty session.
        let (kept, anchor) = self
            .store
            .read(session_ref, |tx| {
                let mut newest = tx
                    .host_entries_between(&lineage, 0, bound, 2)?
                    .into_iter()
                    .map(|entry| entry.mid);
                Ok((newest.next(), newest.next()))
            })
            .map_err(|error| unavailable(format!("the runner store is unreadable: {error}")))?;
        if kept.as_deref() == Some(gone) || anchor.as_deref() == Some(gone) {
            return Err(unavailable(
                "a cut left the session's history, but the runner's index still holds it",
            ));
        }
        let anchored = match &anchor {
            Some(mid) => self.indexed_ordinal(session_ref, session, &line, mid)?,
            None => Some(views.first_ordinal() - 1),
        };
        // A moved session numbers the messages after its move's cut from above its
        // provider's checkpoint, and the moved history before it by position: a window
        // starting before that cut would number both one way.
        if let Some(moved) = &views.moved {
            let moved_at = self.indexed_ordinal(session_ref, session, &line, &moved.through)?;
            if moved_at.is_none_or(|moved_at| anchored.is_none_or(|at| at < moved_at)) {
                return Err(unavailable(
                    "an undo reached behind a moved session's own cut, where its window can't start",
                ));
            }
        }
        let from = match &kept {
            Some(mid) => self.indexed_ordinal(session_ref, session, &line, mid)?,
            None => Some(views.first_ordinal()),
        };
        tracing::warn!(target: "compaction", session = session_ref, gone, anchor = anchor.as_deref(),
            kept = kept.as_deref(), from_ordinal = from, applied = applied.as_ref().map(|(version, _)| *version),
            pending = pending.as_ref().map(|(version, _)| *version),
            "a cut left the session's history; its views are dropped and reads start after the newest message before the change");
        compaction
            .sessions
            .drop_views(
                session_ref,
                Dropped {
                    applied,
                    pending,
                    unanchor: anchor.is_none(),
                    anchor,
                    changed_from: from,
                },
            )
            .await
            .map_err(unavailable)?;
        if let Some(runner) = self.self_ref.upgrade() {
            runner.compaction_wrote(session_ref);
        }
        Ok(())
    }

    /// Drop the session's views an edit of which names a message outside `entries`, the
    /// window after `window`'s cut, telling the provider why (`view_refused`). The runner
    /// never reads history before its window to check a view: an edit naming a message at
    /// or before the view's own cut is refused `edit_before_cut`, and one naming a message
    /// the index doesn't hold `unknown_message`. With the applied view goes its window, and
    /// reads start at that window's cut. `false` when no view reaches outside.
    pub(super) async fn drop_outside(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        views: &Views,
        entries: &[Entry],
        window: &WindowBase,
    ) -> Result<bool, Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(false);
        };
        let mut refused = Vec::with_capacity(2);
        for view in [views.applied.as_ref(), views.pending.as_ref()] {
            let outside = view.and_then(|view| {
                views::first_outside(view, entries, Some(window))
                    .map(|(index, mid)| (view, index, mid))
            });
            let Some((view, index, mid)) = outside else {
                refused.push(None);
                continue;
            };
            let refusal = self
                .outside_refusal(
                    session_ref,
                    session,
                    view,
                    index,
                    &mid,
                    entries,
                    Some(window),
                )
                .await?;
            refused.push(Some((view.version, refusal)));
        }
        let pending = refused.pop().flatten();
        let applied = refused.pop().flatten();
        if applied.is_none() && pending.is_none() {
            return Ok(false);
        }
        let anchor = applied.as_ref().map(|_| window.through.clone());
        compaction
            .sessions
            .drop_views(
                session_ref,
                Dropped {
                    applied,
                    pending,
                    anchor,
                    unanchor: false,
                    changed_from: None,
                },
            )
            .await
            .map_err(unavailable)?;
        if let Some(runner) = self.self_ref.upgrade() {
            runner.compaction_wrote(session_ref);
        }
        Ok(true)
    }

    /// Why the runner refuses `view`, whose edit at `index` names `mid`, a message outside
    /// the window `entries` are: `edit_before_cut` when the view has an edit naming a
    /// message at or before its own cut, else `unknown_message` naming `mid`. Messages
    /// are placed by the window, else by the runner's index, never by a read of the host.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn outside_refusal(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        view: &View,
        index: usize,
        mid: &str,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<ViewRefusal, Refusal> {
        let is_cut = matches!(&view.edits[index].op, EditOp::Cut { .. });
        if !is_cut {
            if let Some((index, mid)) = self
                .edit_before_cut(session_ref, session, view, entries, window)
                .await?
            {
                return Ok(views::edit_before_cut_refusal(index, &mid));
            }
        }
        Ok(ViewRefusal::UnknownMessage {
            mid: mid.to_owned(),
        })
    }

    /// The first edit of `view` naming a message at or before its own cut
    /// ([`views::edit_before_cut`]), each message placed by `entries`, the window after
    /// `window`'s cut, or else by the runner's index. The index's line is read only when
    /// the view names a message the window doesn't place.
    pub(super) async fn edit_before_cut(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        view: &View,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<Option<(usize, String)>, Refusal> {
        let in_window = |mid: &str| {
            if let Some(entry) = entries.iter().find(|entry| entry.mid == mid) {
                return Some(entry.ordinal);
            }
            window
                .filter(|base| base.through == mid)
                .map(|base| base.ordinal)
        };
        let mut outside = false;
        let found = views::edit_before_cut(view, |mid| {
            let at = in_window(mid);
            outside |= at.is_none();
            at
        });
        if !outside {
            return Ok(found);
        }
        let line = self.whole_line(session_ref, session).await?;
        let mut failed = None;
        let found = views::edit_before_cut(view, |mid| {
            if let Some(at) = in_window(mid) {
                return Some(at);
            }
            match self.indexed_ordinal(session_ref, session, &line, mid) {
                Ok(at) => at,
                Err(refusal) => {
                    failed = Some(refusal);
                    None
                }
            }
        });
        match failed {
            Some(refusal) => Err(refusal),
            None => Ok(found),
        }
    }
}
