//! `session.read` with `ordinals`: exactly the messages that a reader names, such as those that
//! an outline showed it.

use super::{Border, Refusal, Runner, SessionRecord};
use crate::runner::closed::read::{not_requested, ClosedRows, Form, Members, Span};
use crate::runner::history::unknown_ordinal;
use crate::runner::read::sealed_first::{say_in, Asked};
use serde_json::{json, Value};

/// The member of a page that says the first of the named messages that it left out.
pub(super) const NEXT: &str = "next_ordinal";

impl Runner {
    /// Refuse `ordinals` unless the chat shows every one of them. `first` is the number of the
    /// first message that the runner lists, and `left_behind` the last one that only sealed files
    /// have. What those files leave out comes to light when they are read.
    pub(super) fn check_named(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        ordinals: &[u64],
        first: u64,
        left_behind: Option<&Border>,
        asked: Asked,
    ) -> Result<(), Refusal> {
        let (behind, listed) = ordinals.split_at(ordinals.partition_point(|one| *one < first));
        if let (Some(lowest), Some(highest)) = (behind.first(), behind.last()) {
            let border = left_behind
                .filter(|border| *highest <= border.ordinal)
                .ok_or_else(unknown_ordinal)?;
            if !asked.include {
                return Err(not_requested(border));
            }
            let parts = self.closed_parts(session_ref, border)?;
            if parts.first().is_none_or(|part| *lowest < part.first) {
                return Err(unknown_ordinal());
            }
        }
        let shown = self.store.snapshot(session_ref, |tx| {
            tx.shown_ordinals(&session.lineage, listed, &session.excluded_message_ids)
        })?;
        if shown != listed.len() {
            return Err(unknown_ordinal());
        }
        Ok(())
    }

    /// The page of those of `ordinals` that lie behind `border`, when the first one does. The
    /// others have another form of row, so they come on the next page.
    pub(super) async fn closed_named_page(
        &self,
        (session_ref, session): (&str, &SessionRecord),
        ordinals: &[u64],
        cap: usize,
        asked: Asked,
        border: &Border,
        members: Members,
    ) -> Result<Option<String>, Refusal> {
        let sealed = &ordinals[..ordinals.partition_point(|one| *one <= border.ordinal)];
        if sealed.is_empty() {
            return Ok(None);
        }
        let finish = |page: &ClosedRows, answer: &mut Value| {
            if let Some(next) = ordinals.iter().find(|one| **one >= page.next) {
                answer[NEXT] = json!(next);
            }
            if let Some(head) = self.store.last_cursor(session_ref)? {
                answer["head"] = Value::Object(head.to_head());
            }
            say_in(answer, asked.through(Some(border)));
            Ok(())
        };
        self.closed_page_of(
            session_ref,
            session,
            border,
            Span::Only(sealed),
            (sealed.len(), cap),
            Form::Rows(members),
            finish,
        )
        .await
        .map(Some)
    }
}
