//! The border between a chat's closed messages, which stay in sealed files when the chat
//! changes its harness, and the messages in use, which move.
//!
//! At the source it says which message the translation starts after, and is checked before
//! anything is written. At the destination it is where the session's own index starts: every
//! message up to the border exists in the chat, but not in the index, so a read that asks for
//! one must never answer as if the chat didn't have it.

use super::{Head, Refusal, Runner, CLAUDE_CODE};
use crate::neutral::{antigravity::StepNames, views::cut_through};
use crate::runner::{compaction::before::Line, SessionRecord};
use serde::{Deserialize, Serialize};
use serde_json::json;
use thalamus_harness_archive::SealedPart;
pub use thalamus_harness_archive::SealedThrough as Border;

/// Stands for the border of a chat of which nothing is closed yet, so that it moves like every
/// other chat with sealed history: its messages in use start after number 0. It exists only
/// while the chat moves. The new session has no border, and no list or answer shows it.
pub(super) fn start() -> Border {
    Border::new(0, "", 0)
}

pub(super) fn is_start(border: &Border) -> bool {
    border.ordinal == 0
}

/// How the steps of the new Antigravity conversation `id` are named when the chat's messages in
/// use begin after message `closed`. Only a chat with closed messages can have others with the
/// same step numbers.
pub(super) fn step_names_after(closed: u64, id: uuid::Uuid) -> StepNames {
    if closed == 0 {
        StepNames::plain()
    } else {
        StepNames::after_border(id)
    }
}

/// Where the messages in use begin after `parts`, which can be none.
pub(super) fn after_parts(parts: &[SealedPart]) -> Border {
    parts.last().map_or_else(start, |last| last.through.clone())
}

/// What a destination whose messages start after a border keeps of its move. It is a chat
/// like any other whose harness has written a compaction marker: the move's
/// recorded cut is the message that marker stands after, or the border's when it wrote none.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct AfterBorder {
    /// The last closed message.
    pub border: Border,
    /// The id of the marker the translation wrote into the harness's own history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker: Option<String>,
    /// The number the parts of the chat's next messages start above.
    pub resumes_above: u64,
}

/// What a read asks for, as far as it can lie at or below a border.
#[derive(Clone, Copy, Debug)]
pub(in crate::runner) enum Wanted<'a> {
    /// Messages from this number on.
    Ordinal(u64),
    /// A message the session's index doesn't hold. An id has no order, so on a session with
    /// a border it may be a closed message's, and "unknown" would be a wrong answer.
    Message(&'a str),
}

/// Refuse a read that only the runner's own messages answer when it needs a closed one. The
/// reads that also know sealed messages ([`crate::runner::closed::read`]) look there first and
/// get here only with what neither holds.
pub(in crate::runner) fn closed(
    border: Option<&Border>,
    wanted: Wanted<'_>,
) -> Result<(), Refusal> {
    let Some(border) = border else { return Ok(()) };
    let named = match wanted {
        Wanted::Ordinal(ordinal) if ordinal <= border.ordinal => format!("message {ordinal}"),
        Wanted::Message(mid) => format!("message {mid}"),
        Wanted::Ordinal(_) => return Ok(()),
    };
    Err(unreadable(border, &named))
}

/// The refusal of a read that needs a message at or below the border at `through`.
pub(in crate::runner) fn unreadable(through: &Border, named: &str) -> Refusal {
    Refusal::new(
        "sealed_part_unreadable",
        &format!(
            "the chat's messages up to {} are in sealed history, which this runner can't open yet: {named} isn't readable",
            through.ordinal
        ),
        Some(json!({"through": through, "reason": "unsupported"})),
    )
}

/// The refusal once an undo has removed every message after the border: what it left as the
/// chat's newest message is sealed, and sealed messages can't come back into use after a move.
pub(in crate::runner) fn undo_past(border: &Border) -> Refusal {
    Refusal::new(
        "undo_past_sealed",
        &format!(
            "an undo reached message {} or earlier, which is in the chat's sealed history and can't be undone after a move",
            border.ordinal
        ),
        Some(json!({"through": border})),
    )
}

/// The refusal of a move whose border doesn't fit the source. `reason` tells the cases apart.
fn misplaced(reason: &str, message: &str) -> Refusal {
    Refusal::new(
        "harness_move_package_invalid",
        message,
        Some(json!({"reason": reason})),
    )
}

pub(super) fn mismatch() -> Refusal {
    misplaced(
        "sealed_mismatch",
        "the border doesn't name the source's message at its number",
    )
}

/// The refusal of a move that names no border for a source that has one: it would number the
/// destination's messages from 1 and lose the chat's sealed messages.
pub(super) fn required() -> Refusal {
    Refusal::new(
        "sealed_history_required",
        "this chat has sealed messages, so it can only move with them",
        None,
    )
}

impl Runner {
    /// The border of a session whose line starts at `first`, read only when it starts after
    /// message 1: every other session has none, and its reads pay nothing for the question.
    pub(in crate::runner) fn border_of(
        &self,
        session_ref: &str,
        first: u64,
    ) -> Result<Option<Border>, crate::runner::Error> {
        if first <= 1 {
            return Ok(None);
        }
        self.store.read(session_ref, |tx| tx.border())
    }

    /// How the steps of Antigravity conversation `conversation`, which `session_ref` runs in,
    /// are named in the chat. A host asks once, as it opens the conversation.
    pub fn step_names(
        &self,
        session_ref: &str,
        conversation: uuid::Uuid,
    ) -> Result<StepNames, crate::runner::Error> {
        let border = self.store.read(session_ref, |tx| {
            if tx.session::<SessionRecord>()?.is_some() {
                return tx.border();
            }
            // The first start of a moved chat launches the agent before the chat has a record
            // of its own. Until then the move that staged the chat knows its border: one from
            // another harness, or one from another computer.
            if let Some(staged) = super::state::at_destination(tx.tx, session_ref)? {
                return Ok(staged.intent.border);
            }
            crate::runner_snapshot::pending_border(tx.tx, session_ref)
        })?;
        let closed = border.map_or(0, |border| border.ordinal);
        Ok(step_names_after(closed, conversation))
    }

    /// The number just before the session's first own message: 0, or its border's. A host
    /// that knows its messages only by their position in its own file adds this to the
    /// position to get the message's number in the chat.
    pub fn messages_before(&self, session_ref: &str) -> Result<u64, Refusal> {
        match self.compaction() {
            Some(compaction) => Ok(compaction
                .sessions
                .views(session_ref)
                .map_err(|error| Refusal::transient(&error))?
                .first_ordinal()
                - 1),
            None => Ok(0),
        }
    }

    /// Whether a harness switch brought the session's messages here in use: those after its
    /// border, or all of them when no older messages had been sealed yet
    /// ([`crate::neutral::views::Views::moved_in_use`]).
    pub fn moved_in_use(&self, session_ref: &str) -> Result<bool, Refusal> {
        match self.compaction() {
            Some(compaction) => Ok(compaction
                .sessions
                .views(session_ref)
                .map_err(|error| Refusal::transient(&error))?
                .moved_in_use()),
            None => Ok(false),
        }
    }

    /// The `undo_past_sealed` refusal when the session's newest undo removed every message
    /// after its border, `None` otherwise.
    pub(in crate::runner) fn undone_past_border(
        &self,
        session_ref: &str,
        border: Option<&Border>,
    ) -> Result<Option<Refusal>, crate::runner::Error> {
        let Some(border) = border else {
            return Ok(None);
        };
        let changed = self
            .store
            .read(session_ref, |tx| tx.newest_history_change())?;
        Ok(changed
            .is_some_and(|from| from <= border.ordinal + 1)
            .then(|| undo_past(border)))
    }

    /// The index ordinal of the source's first entry after `border`, whose number and id must
    /// be the source's own. `line` maps the index's ordinals to the chat's message numbers,
    /// which differ where the index holds an entry the runner wrote itself or misses one a
    /// restart left behind.
    pub(super) fn after_border(
        &self,
        reference: &str,
        head: &Head,
        line: &Line,
        border: &Border,
    ) -> Result<u64, Refusal> {
        let own = self.border_of(reference, head.first)?;
        if is_start(border) {
            // The index has to hold the chat from its first message.
            return if own.is_none() && head.first == 1 {
                Ok(head.first)
            } else {
                Err(mismatch())
            };
        }
        // Nothing was sealed since the chat moved here: the border's message isn't in this
        // index, but the session remembers it.
        if let Some(own) = own {
            if own.ordinal == border.ordinal {
                return if own == *border {
                    Ok(head.first)
                } else {
                    Err(mismatch())
                };
            }
        }
        let found = self.store.read(reference, |tx| {
            line.next_after(tx, &head.session.lineage, border.ordinal)
        })?;
        match found {
            Some((mid, next)) if mid == border.mid && next > head.first => Ok(next),
            _ => Err(mismatch()),
        }
    }

    /// The cut of the source's applied view: its message's ordinal in the index, and its
    /// number in the chat. A view that cuts at the border the source itself has names a
    /// message its index doesn't hold. `None` for a source with nothing cut.
    pub(super) fn view_cut(
        &self,
        reference: &str,
        head: &Head,
        line: &Line,
    ) -> Result<Option<(Option<u64>, u64)>, Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let views = compaction
            .sessions
            .views(reference)
            .map_err(super::unavailable)?;
        // Before its first own view, a moved chat's cut is its move's.
        let Some(cut) = views
            .applied
            .as_ref()
            .and_then(cut_through)
            .or(views.moved.as_ref().map(|moved| &moved.through))
            .or(views
                .border
                .as_ref()
                .and(views.translated_seed.as_ref())
                .map(|seed| &seed.cut))
        else {
            return Ok(None);
        };
        if let Some(base) = views.window_at_border(cut) {
            return Ok(Some((None, base.ordinal)));
        }
        let at = self
            .store
            .read(reference, |tx| tx.entry_ordinal(&head.session.lineage, cut))?
            .ok_or_else(|| super::unavailable("the source's index doesn't hold its cut"))?;
        let number = line
            .mapped(at)
            .ok_or_else(|| super::unavailable("the source's cut has no number in the chat"))?;
        Ok(Some((Some(at), number)))
    }

    /// Whether the chat's sealed files hold message `mid`. Files that can't be read say
    /// nothing, and since the caller asks for a message this session doesn't have, the
    /// answer is then that it lies before the border.
    pub(in crate::runner) async fn holds_closed(
        &self,
        reference: &str,
        border: &Border,
        mid: &str,
    ) -> Result<bool, Refusal> {
        use crate::runner::closed::read::Named;
        Ok(mid == border.mid
            || match self.closed_named(reference, border, Named::Mid(mid)).await {
                Ok(found) => found.is_some(),
                Err(_) => true,
            })
    }

    /// Whether message `mid` is the session's border's: the last one it serves from sealed
    /// files, which its harness never had.
    pub fn is_border(&self, reference: &str, mid: &str) -> Result<bool, Refusal> {
        match self.compaction() {
            Some(compaction) => Ok(compaction
                .sessions
                .views(reference)
                .map_err(super::unavailable)?
                .window_at_border(mid)
                .is_some()),
            None => Ok(false),
        }
    }

    /// Refuse a border the source can't be moved after, before the move writes anything. It
    /// must name a message of the source, lie before the tool group that holds the applied
    /// view's cut, and split no tool group. The cut's message has to travel: the
    /// destination's marker, its view and every read find the cut in the index.
    pub(super) async fn check_border(
        &self,
        reference: &str,
        head: &Head,
        border: &Border,
    ) -> Result<(), Refusal> {
        let line = self.whole_line(reference, &head.session).await?;
        let next = self.after_border(reference, head, &line, border)?;
        let past_cut = || {
            misplaced(
                "border_past_cut",
                "the border must lie before the tool group that holds the applied view's cut",
            )
        };
        let cut = self.view_cut(reference, head, &line)?;
        if is_start(border) {
            // A cut means that something is closed, and then a border has to say what. Nothing
            // comes before the first message, so no tool group is split.
            return cut.map_or(Ok(()), |_| Err(past_cut()));
        }
        let (cut_at, cut) = cut.ok_or_else(past_cut)?;
        // Nothing of the source's own is cut yet when its view still cuts at the border it
        // moved here with, and that border may be used again.
        let uncut = cut == border.ordinal
            && (cut_at.is_none() || self.closed_history(reference).await?.lost_through(cut));
        if cut <= border.ordinal && !uncut {
            return Err(past_cut());
        }
        let lineage = &head.session.lineage;
        let first = self.store.read(reference, |tx| {
            let mut from = next;
            let first = loop {
                match tx.entry_index_at(lineage, from)? {
                    Some(entry) if entry.origin != "host" => from += 1,
                    found => break found,
                }
            };
            Ok(first)
        })?;
        // Only a harness that stores a call's results in a later message can have a border
        // inside a tool group: the first message after the border then answers calls before it.
        // A chat that moves in a package was checked for that when the package was written: a
        // result whose call isn't in the package refuses it.
        let Some(first) = first.filter(|_| head.session.harness == CLAUDE_CODE) else {
            return Ok(());
        };
        let wanted = vec![first.mid.clone()];
        let rows = if head.session.host.is_none() || head.session.content.is_some() {
            super::ParkedJournal::open(reference, &head.session, &self.store.content)?
                .rows(wanted)
                .await?
        } else {
            self.host_messages(reference, &head.session, &wanted)
                .await
                .map_err(super::unavailable)?
        };
        let row = rows.get(&first.mid).ok_or_else(|| {
            super::unavailable(format!("{CLAUDE_CODE} did not return {}", first.mid))
        })?;
        let answers = row["message"]["content"]
            .as_array()
            .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_result"));
        match answers {
            true if Some(first.ordinal) == cut_at => Err(past_cut()),
            true => Err(misplaced(
                "border_splits_tools",
                "the border must not separate tool calls from their results",
            )),
            false => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_at_or_below_the_border_is_refused_by_name() {
        let border = Border::new(900, "m900", 1_200);
        let refused = [
            Wanted::Ordinal(0),
            Wanted::Ordinal(900),
            Wanted::Message("gone"),
        ];
        for wanted in refused {
            let refusal = closed(Some(&border), wanted).unwrap_err();
            assert_eq!(refusal.code, "sealed_part_unreadable", "{wanted:?}");
            assert_eq!(
                refusal.detail,
                Some(json!({"through": border, "reason": "unsupported"}))
            );
            assert!(
                !crate::runner::errors::is_retryable(&refusal.code),
                "{wanted:?}"
            );
            assert!(closed(None, wanted).is_ok(), "{wanted:?}");
        }
        assert!(closed(Some(&border), Wanted::Ordinal(901)).is_ok());
    }
}
