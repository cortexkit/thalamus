//! Reads whose caller wants the sealed form of every message that has one.
//!
//! A chat's messages are sealed behind its newest summary, while its harness still has them, too.
//! An ordinary read answers those from the harness, and only what a change of harness left behind
//! from the sealed files. A caller that asks with `sealed_first` gets everything that is sealed
//! from the files. So old messages don't depend on the harness, and all harnesses give them in one
//! form.

use super::{Border, Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::errors;
use serde_json::{json, Value};

/// What a read asks for of the sealed messages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::runner) struct Asked {
    /// The caller knows the form of closed rows.
    pub include: bool,
    /// Serve every sealed message as a closed row.
    pub first: bool,
}

impl Asked {
    /// The member of a page that says up to which number it answers from sealed files.
    pub fn through(self, border: Option<&Border>) -> Option<u64> {
        self.first
            .then(|| border.map_or(0, |border| border.ordinal))
    }
}

/// The bytes that `sealed_through` can take in a page.
pub(in crate::runner) const MEMBER: usize = r#","sealed_through":18446744073709551615"#.len();

impl Runner {
    /// `params` without `include_sealed` and `sealed_first`, and what they ask for. A runner
    /// without sealed files refuses them, as any member it doesn't know.
    pub(in crate::runner) fn sealed_asked(
        &self,
        params: &Value,
    ) -> Result<(Value, Asked), Refusal> {
        let mut params = params.clone();
        let mut take = |name: &str| -> Result<bool, Refusal> {
            let asked = params
                .as_object_mut()
                .filter(|_| self.closed_files().is_some())
                .and_then(|object| object.remove(name));
            match asked {
                None => Ok(false),
                Some(Value::Bool(asked)) => Ok(asked),
                Some(_) => Err(Refusal::invalid(name)),
            }
        };
        let (include, first) = (take("include_sealed")?, take("sealed_first")?);
        let include = include || first;
        Ok((params, Asked { include, first }))
    }

    /// The last messages up to which a read can answer from sealed files, the preferred one
    /// first: what the chat sealed so far, for a read that asks for it, and the border of its last
    /// change of harness. Nothing but the files has the messages up to that border, while
    /// the harness has those after it, should the files fail.
    ///
    /// `first` is the number of the first message that the harness has.
    pub(in crate::runner) fn sealed_ends(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        first: u64,
        asked: Asked,
    ) -> Result<Vec<Option<Border>>, Refusal> {
        let left_behind = self.border_of(session_ref, first)?;
        let mut ends = Vec::with_capacity(2);
        if asked.first {
            let after = left_behind.as_ref().map_or(0, |border| border.ordinal);
            let sealed = self.sealed_here(session_ref, session)?;
            ends.extend(sealed.filter(|end| end.ordinal > after).map(Some));
        }
        ends.push(left_behind);
        Ok(ends)
    }

    /// Up to which number a read with `sealed_first` answers from sealed files, for the head of a
    /// chat. `None` where such a read is refused, or when the chat can't be looked at now.
    pub(in crate::runner) fn sealed_through(&self, session_ref: &str) -> Option<u64> {
        self.closed_files()?;
        let asked = Asked {
            include: true,
            first: true,
        };
        let session = self.session(session_ref).ok()??;
        let first = self
            .store
            .snapshot(session_ref, |tx| tx.window_first(&session.lineage))
            .ok()?;
        let ends = self.sealed_ends(session_ref, &session, first, asked).ok()?;
        asked.through(ends.first()?.as_ref())
    }

    /// The last message that is sealed in this session's own part, and still in the chat: an undo
    /// can take it back before the part is written again.
    fn sealed_here(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<Option<Border>, Refusal> {
        Ok(self.store.snapshot(session_ref, |tx| {
            let part = tx.closed_session()?.map(|closed| closed.part);
            let end = part
                .filter(|part| part.damaged.is_none())
                .and_then(|part| part.reference)
                .map(|part| part.through);
            let Some(end) = end else {
                return Ok(None);
            };
            let here = tx.entry_identity(&session.lineage, end.ordinal)?;
            Ok(here.is_some_and(|(mid, _)| mid == end.mid).then_some(end))
        })?)
    }
}

/// Whether the harness has to answer instead of the sealed files that `page` was read from: they
/// can't be read, and it has the same messages.
pub(in crate::runner) fn harness_stands_in<T>(
    session_ref: &str,
    page: &Result<T, Refusal>,
) -> bool {
    let refusal = match page {
        Err(refusal) if files_failed(refusal) => refusal,
        _ => return false,
    };
    tracing::warn!(target: "closed", session = %session_ref, code = %refusal.code,
        detail = ?refusal.detail, "a page that the sealed files can't answer comes from the harness");
    true
}

/// Whether the sealed files can't answer, so that the harness's own messages have to.
pub(in crate::runner) fn files_failed(refusal: &Refusal) -> bool {
    refusal.code == errors::SEALED_PART_UNREADABLE
}

/// Say in `page`, a JSON object, up to which number it answers from sealed files.
pub(in crate::runner) fn say(page: &mut String, through: Option<u64>) {
    if let Some(through) = through {
        page.pop();
        page.push_str(&format!(",\"sealed_through\":{through}}}"));
    }
}

/// [`say`] in an answer that isn't written yet.
pub(in crate::runner) fn say_in(answer: &mut Value, through: Option<u64>) {
    if let Some(through) = through {
        answer["sealed_through"] = json!(through);
    }
}
