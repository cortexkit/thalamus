//! Answers about a chat's closed messages, from the sealed files that hold them.
//!
//! A chat that changed its harness has its messages up to a border only in sealed parts
//! ([`super::super::harness_move::border`]): the parts that other modules or earlier sessions
//! wrote, and this module's own. Here a read finds the part that holds a message and serves it
//! as a *closed row*: the same members beside the message as before it was sealed, and the
//! message itself in Model Runner's schema and with Model Runner's names for its parts, whichever
//! harness wrote it. A display page has the rows that every runner's display page has.
//!
//! The compaction provider and the runner itself get a message's parts under their stored ids
//! ([`Runner::closed_entries`], [`Runner::closed_named`], [`Runner::closed_tag`]).

use std::sync::Arc;

use cortexkit_role_compaction::read::Entry;
use cortexkit_role_llm_runner::display::{DisplayEntry, Limits};
use cortexkit_role_llm_runner::history::HistoryEntry;
use cortexkit_role_llm_runner::read::{
    descriptors::DESCRIPTOR_MESSAGE_MAX, MediaMode, ReadMessage,
};
use cortexkit_role_llm_runner::{
    errors::{self, sealed_part_reasons as reasons},
    sealed::check_parts,
};
use serde_json::{json, Value};
use thalamus_harness_archive::{
    display_row, read_row, ArchiveError, ClosedRow, Numbered, Reader, SealedPart, SealedThrough,
};

#[cfg(test)]
mod tests;

use super::files::blocking;
use crate::runner::{Refusal, Runner};

/// The members that a row has on every read. The others are answered when the caller asks
/// for them, as on the runner's own rows.
const ALWAYS: [&str; 6] = [
    "written_at",
    "delivered_as",
    "tool_calls",
    "run",
    "completed_at",
    "changed_by",
];

/// Which optional members a read asks for, and how it wants media and large payloads: the same
/// members of the request, with the same defaults, as for the runner's own rows.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::runner) struct Members {
    pub display_facts: bool,
    pub rich_ui: bool,
    pub reply_method: bool,
    pub turn_end_word: bool,
    pub media: MediaMode,
    /// `tool_media: "refs"`: a tool result with media keeps its parts.
    pub tool_media: bool,
}

/// The form of a page's rows.
#[derive(Clone, Copy, Debug)]
pub(in crate::runner) enum Form<'a> {
    /// Rows with the message in Model Runner's schema.
    Rows(Members),
    /// `session.history`'s display rows, which have one form for every runner.
    Display(Option<&'a Limits>),
}

/// Which closed messages a page covers.
#[derive(Clone, Copy, Debug)]
pub(in crate::runner) enum Span<'a> {
    /// Message `from` and the ones after it.
    From(u64),
    /// The messages directly before `end`.
    Before(u64),
    /// Exactly these messages, which ascend. One that no page shows refuses the page.
    Only(&'a [u64]),
}

/// Closed rows in order. They cover the numbers from `first` up to, but not including, `next`.
#[derive(Debug)]
pub(in crate::runner) struct ClosedRows {
    pub rows: Vec<Value>,
    pub first: u64,
    pub next: u64,
}

/// Where a read starts, as `session.read` says it.
#[derive(Clone, Copy, Debug)]
pub(in crate::runner) enum Start<'a> {
    Ordinal(u64),
    After(&'a str),
    /// The newest messages.
    Tail,
}

/// What names a closed message.
#[derive(Clone, Copy, Debug)]
pub(in crate::runner) enum Named<'a> {
    Mid(&'a str),
    /// The key of a call that this module's runner made.
    Call(&'a str),
}

/// How long after a chat was activated on this computer a part whose files aren't here counts as
/// on its way. Each module puts its own parts in place, and a reader can't see how far another
/// one is.
const ARRIVES_WITHIN_MS: u64 = 10 * 60 * 1000;

/// How many messages one look into a part takes at most.
const ROWS_AT_ONCE: u64 = 32;

impl Runner {
    /// The parts that hold the chat's messages up to `border`, oldest first, without a gap. The
    /// last one can go on after it: this session's own closed messages follow the border.
    pub(in crate::runner) fn closed_parts(
        &self,
        session_ref: &str,
        border: &SealedThrough,
    ) -> Result<Vec<SealedPart>, Refusal> {
        let missing = |why: &str| refused(border, "missing", why);
        let closed = self
            .store
            .read(session_ref, |tx| tx.closed_session())?
            .ok_or_else(|| missing("the chat's list of sealed parts is missing"))?;
        if let Some(why) = &closed.part.damaged {
            return Err(refused(border, "damaged", why));
        }
        let mut parts = closed.earlier;
        let reached = parts.last().map_or(0, |part| part.through.ordinal);
        if reached < border.ordinal {
            let own = closed
                .part
                .reference
                .ok_or_else(|| missing("this runner's own sealed part is empty"))?;
            parts.push(own);
        }
        check_parts(&parts).map_err(|error| missing(&error.to_string()))?;
        let end = parts.last().map(|part| &part.through);
        if end.is_none_or(|end| end.ordinal < border.ordinal) {
            return Err(missing("the chat's sealed parts don't reach its border"));
        }
        Ok(parts)
    }

    /// The closed messages that a page covers when it starts at or before `border`. `end` is
    /// the number after the session's newest message.
    pub(in crate::runner) async fn closed_start(
        &self,
        session_ref: &str,
        lineage: &str,
        border: &SealedThrough,
        end: u64,
        start: Start<'_>,
    ) -> Result<Option<Span<'static>>, Refusal> {
        Ok(match start {
            Start::Ordinal(from) => (from <= border.ordinal).then_some(Span::From(from)),
            // With nothing after the border yet, the newest messages are closed ones.
            Start::Tail => (end == border.ordinal + 1).then_some(Span::Before(end)),
            Start::After(mid) => {
                let known = if mid == border.mid {
                    Some(border.ordinal)
                } else {
                    self.store
                        .read(session_ref, |tx| tx.entry_ordinal(lineage, mid))?
                };
                let after = match known {
                    Some(ordinal) => Some(ordinal),
                    None => self
                        .closed_named(session_ref, border, Named::Mid(mid))
                        .await?
                        .map(|row| row.closed.entry.ordinal),
                };
                after
                    .filter(|ordinal| *ordinal < border.ordinal)
                    .map(|ordinal| Span::From(ordinal + 1))
            }
        })
    }

    /// The reader of the part that holds message `ordinal`, and the part's bounds. The part that
    /// holds the border ends there.
    async fn closed_reader(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        ordinal: u64,
    ) -> Result<(Arc<Reader>, u64, SealedThrough), Refusal> {
        let part = self
            .closed_parts(session_ref, border)?
            .into_iter()
            .find(|part| (part.first..=part.through.ordinal).contains(&ordinal))
            .ok_or_else(|| Refusal::invalid("from_ordinal"))?;
        Ok((
            self.closed_part_reader(Some(session_ref), &part, border)
                .await?,
            part.first,
            end_of(&part, border).clone(),
        ))
    }

    /// The number of the first message of `part`, and the number and the id of the last one it
    /// names, as its files have them.
    pub(in crate::runner) async fn closed_part_ends(
        &self,
        part: &SealedPart,
    ) -> Result<Option<(u64, (u64, String))>, Refusal> {
        let reader = self.closed_part_reader(None, part, &part.through).await?;
        let (first, end) = (part.first, part.through.ordinal);
        let (first, last) = blocking(move || async move {
            Ok((reader.rows(first, 1).await?, reader.rows(end, 1).await?))
        })
        .await
        .map_err(|error| unreadable(&part.through, &error))?;
        Ok(first
            .first()
            .zip(last.into_iter().next())
            .map(|(first, last)| {
                let last = last.closed.entry;
                (first.closed.entry.ordinal, (last.ordinal, last.mid))
            }))
    }

    /// Open `part`, which the chat of `session_ref` needs. `None` for a part that a change of
    /// harness only looks at.
    async fn closed_part_reader(
        &self,
        session_ref: Option<&str>,
        part: &SealedPart,
        border: &SealedThrough,
    ) -> Result<Arc<Reader>, Refusal> {
        let through = end_of(part, border);
        let files = self.closed_files().ok_or_else(|| {
            refused(
                through,
                "unsupported",
                "this runner isn't set up to open sealed history",
            )
        })?;
        let failed = |error: ArchiveError| unreadable(through, &error);
        let reader = match files.reader(part).await {
            Err(error) if error.reason() == reasons::MISSING && self.may_arrive(session_ref)? => {
                return Err(refused(
                    through,
                    reasons::IO,
                    "their files are on their way from another computer",
                ));
            }
            reader => reader.map_err(failed)?,
        };
        // The reference vouches for its own end, not for a border before it.
        if part.through.ordinal >= border.ordinal {
            let (reader, border) = (reader.clone(), border.clone());
            let reaches = blocking(move || async move { reader.reaches(&border).await });
            if !reaches.await.map_err(failed)? {
                return Err(refused(
                    through,
                    "mismatch",
                    "the sealed part has another message at the chat's border",
                ));
            }
        }
        Ok(reader)
    }

    /// Whether the chat of `session_ref` came to this computer so short a time ago that files of
    /// its parts can still come. The time is kept with the move, so a restart doesn't end it.
    fn may_arrive(&self, session_ref: Option<&str>) -> Result<bool, Refusal> {
        let Some(session_ref) = session_ref else {
            return Ok(false);
        };
        let since = self.store.read(session_ref, |tx| {
            crate::agent_data::receive::activated_at(tx.tx, session_ref)
        })?;
        Ok(since.is_some_and(|at| self.now() < at.saturating_add(ARRIVES_WITHIN_MS)))
    }

    /// Up to `limit` closed messages of `span` that `keep` measures at no more than `cap` bytes
    /// together, or the one nearest the span's bound when it alone is larger. `keep` answers
    /// `None` for a message to leave out.
    async fn closed_span<T>(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        span: Span<'_>,
        (limit, cap): (usize, usize),
        mut keep: impl FnMut(ClosedRow) -> Result<Option<(usize, T)>, Refusal>,
    ) -> Result<(Vec<T>, u64, u64), Refusal> {
        let (forward, mut first, mut next) = match span {
            Span::From(from) => (true, from.max(1), from.max(1)),
            Span::Before(end) => {
                let end = end.clamp(1, border.ordinal + 1);
                (false, end, end)
            }
            Span::Only(ordinals) => {
                let first = ordinals.first().copied().unwrap_or(1);
                (true, first, first)
            }
        };
        let (mut kept, mut used) = (Vec::new(), 0);
        'pages: while kept.len() < limit {
            let at = if forward { next } else { first - 1 };
            if at == 0 || at > border.ordinal {
                break;
            }
            let (reader, part_first, through) = self.closed_reader(session_ref, border, at).await?;
            let count = ((limit - kept.len()) as u64).min(ROWS_AT_ONCE);
            let from = if forward {
                at
            } else {
                part_first.max((at + 1).saturating_sub(count))
            };
            let count = if forward {
                count.min(through.ordinal + 1 - at)
            } else {
                at + 1 - from
            };
            let mut rows = blocking(move || async move { reader.rows(from, count as usize).await })
                .await
                .map_err(|error| unreadable(&through, &error))?;
            if !forward {
                rows.reverse();
            }
            for mut row in rows {
                let ordinal = row.closed.entry.ordinal;
                if row.open_run().is_some() {
                    let next = self.run_after(session_ref, border, ordinal).await?;
                    row.set_next_run(next.as_deref());
                }
                let row = match keep(row) {
                    // The page ends before a message that no page can hold. Only a read that starts
                    // at that message is refused.
                    Err(refusal) if refusal.code == errors::REPLY_TOO_LARGE && !kept.is_empty() => {
                        break 'pages
                    }
                    row => row?,
                };
                if let Some((size, row)) = row {
                    if !kept.is_empty() && used + size > cap {
                        break 'pages;
                    }
                    // The comma between two rows.
                    used += size + 1;
                    kept.push(row);
                }
                if forward {
                    next = ordinal + 1;
                } else {
                    first = ordinal;
                }
            }
        }
        if !forward {
            kept.reverse();
        }
        Ok((kept, first, next))
    }

    /// The run of the message after closed message `ordinal`: from the next part, or after the
    /// border from what the change of harness brought along. A message that the chat got
    /// after the change belongs to a later run in any case.
    async fn run_after(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        ordinal: u64,
    ) -> Result<Option<String>, Refusal> {
        let next = ordinal + 1;
        if next <= border.ordinal {
            let (reader, _, through) = self.closed_reader(session_ref, border, next).await?;
            let rows = blocking(move || async move { reader.rows(next, 1).await })
                .await
                .map_err(|error| unreadable(&through, &error))?;
            let run = rows.first().and_then(|row| row.closed.facts.get("run"));
            return Ok(run
                .and_then(|run| run["run_id"].as_str())
                .map(str::to_owned));
        }
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        let (moved, own) = self.store.read(session_ref, |tx| {
            let moved = tx.moved_messages_at(&session.lineage, &[next])?;
            Ok((moved, tx.entry_run(&session.lineage, next)?))
        })?;
        let beside = moved.into_values().next().and_then(|moved| moved.beside);
        Ok(beside
            .and_then(|beside| Some(beside.facts.run?.run_id))
            .or(own))
    }

    /// A page of closed rows. Messages that were never listed are left out, so it can
    /// hold fewer rows than numbers.
    pub(in crate::runner) async fn closed_rows(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        span: Span<'_>,
        (limit, cap): (usize, usize),
        form: Form<'_>,
    ) -> Result<ClosedRows, Refusal> {
        if let Span::Only(ordinals) = span {
            return self
                .closed_rows_named(session_ref, border, ordinals, cap, form)
                .await;
        }
        // A chat can leave a message out after it was sealed.
        let left_out = self
            .session(session_ref)?
            .map(|session| session.excluded_message_ids)
            .unwrap_or_default();
        let failed = |error: ArchiveError| unreadable(border, &error);
        let (rows, first, next) = self
            .closed_span(session_ref, border, span, (limit, cap), |row| {
                if !row.closed.listed || left_out.contains(&row.closed.entry.mid) {
                    return Ok(None);
                }
                let row = match form {
                    Form::Rows(members) => {
                        let ordinal = row.closed.entry.ordinal;
                        match served(&row, members).map_err(failed)? {
                            Some(row) => row,
                            None => return Err(self.indescribable(session_ref, ordinal)?),
                        }
                    }
                    Form::Display(limits) => displayed(row, limits).map_err(failed)?,
                };
                Ok(Some((row.to_string().len(), row)))
            })
            .await?;
        Ok(ClosedRows { rows, first, next })
    }

    /// The closed messages `ordinals` as rows, until they would take more than `cap` bytes. The
    /// first one always comes, and the page's `next` is the first one that didn't.
    async fn closed_rows_named(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        ordinals: &[u64],
        cap: usize,
        form: Form<'_>,
    ) -> Result<ClosedRows, Refusal> {
        let first = ordinals.first().copied().unwrap_or_default();
        let (mut rows, mut used) = (Vec::new(), 0);
        for together in neighbours(ordinals) {
            let span = Span::From(together.start);
            let count = (together.end - together.start) as usize;
            let room = cap.saturating_sub(used);
            let page =
                Box::pin(self.closed_rows(session_ref, border, span, (count, room), form)).await;
            let page = match page {
                Err(refusal) if refusal.code == errors::REPLY_TOO_LARGE && !rows.is_empty() => {
                    let next = together.start;
                    return Ok(ClosedRows { rows, first, next });
                }
                page => page?,
            };
            let mut found = page.rows.into_iter().peekable();
            for ordinal in together {
                if ordinal >= page.next {
                    let next = ordinal;
                    return Ok(ClosedRows { rows, first, next });
                }
                let row = found
                    .next_if(|row| row["ordinal"] == ordinal)
                    .ok_or_else(crate::runner::history::unknown_ordinal)?;
                let size = row.to_string().len() + 1;
                if !rows.is_empty() && used + size > cap {
                    let next = ordinal;
                    return Ok(ClosedRows { rows, first, next });
                }
                used += size;
                rows.push(row);
            }
        }
        let next = ordinals.last().map_or(0, |last| last + 1);
        Ok(ClosedRows { rows, first, next })
    }

    /// The closed messages `ordinals` that a page shows, oldest first: each with its display row,
    /// and its raw row without the message itself.
    pub(in crate::runner) async fn closed_range(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        ordinals: std::ops::Range<u64>,
    ) -> Result<Vec<(DisplayEntry, ReadMessage)>, Refusal> {
        let left_out = self
            .session(session_ref)?
            .map(|session| session.excluded_message_ids)
            .unwrap_or_default();
        let mut found = Vec::with_capacity((ordinals.end - ordinals.start) as usize);
        let mut at = ordinals.start;
        while at < ordinals.end {
            let (reader, _, through) = self.closed_reader(session_ref, border, at).await?;
            let count = (ordinals.end.min(through.ordinal + 1) - at) as usize;
            let mut rows = blocking(move || async move { reader.rows(at, count).await })
                .await
                .map_err(|error| unreadable(&through, &error))?;
            let Some(last) = rows.last().map(|row| row.closed.entry.ordinal) else {
                break;
            };
            at = last + 1;
            rows.retain(|row| row.closed.listed && !left_out.contains(&row.closed.entry.mid));
            for row in &mut rows {
                if row.open_run().is_some() {
                    let ordinal = row.closed.entry.ordinal;
                    let next = self.run_after(session_ref, border, ordinal).await?;
                    row.set_next_run(next.as_deref());
                }
            }
            // A row costs as much to lay out as to read, so that isn't done on the runtime either.
            let laid_out =
                blocking(move || async move { rows.into_iter().map(laid_out).collect() });
            let laid_out: Vec<_> = laid_out
                .await
                .map_err(|error| unreadable(&through, &error))?;
            for row in laid_out {
                found.push(row.map_err(|ordinal| {
                    match ordinal {
                        Some(ordinal) => self
                            .indescribable(session_ref, ordinal)
                            .unwrap_or_else(|refusal| refusal),
                        None => Refusal::transient("a sealed message can't be served"),
                    }
                })?);
            }
        }
        Ok(found)
    }

    /// The refusal of closed message `ordinal`, which is over the limit of descriptors.
    fn indescribable(&self, session_ref: &str, ordinal: u64) -> Result<Refusal, Refusal> {
        let session = self.session(session_ref)?.map(|session| session.session);
        Ok(Refusal::new(
            errors::REPLY_TOO_LARGE,
            "the message's structure does not fit the descriptor budget",
            Some(json!({
                "limit": DESCRIPTOR_MESSAGE_MAX,
                "subject": {"kind": "message", "session": session, "ordinal": ordinal},
            })),
        ))
    }

    /// The compaction provider's entries of the closed messages from `from` on, until `full`
    /// says that they fill its page or the border is reached.
    pub(in crate::runner) async fn closed_entries(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        from: u64,
        full: impl Fn(&[Entry]) -> bool,
    ) -> Result<Vec<Entry>, Refusal> {
        let mut entries = Vec::new();
        let mut from = from.max(1);
        while from <= border.ordinal && !full(&entries) {
            let limit = ROWS_AT_ONCE as usize;
            let (read, _, next) = self
                .closed_span(
                    session_ref,
                    border,
                    Span::From(from),
                    (limit, usize::MAX),
                    |row| Ok(Some((0, row.provider_entry()))),
                )
                .await?;
            entries.extend(read);
            from = next;
        }
        Ok(entries)
    }

    /// The closed message that `named` names. `None` when no part holds it.
    pub(in crate::runner) async fn closed_named(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        named: Named<'_>,
    ) -> Result<Option<ClosedRow>, Refusal> {
        for part in self.closed_parts(session_ref, border)?.into_iter().rev() {
            let reader = self
                .closed_part_reader(Some(session_ref), &part, border)
                .await?;
            let found = match named {
                Named::Mid(mid) => {
                    let mid = mid.to_owned();
                    blocking(move || async move { reader.row_by_id(&mid).await }).await
                }
                Named::Call(key) => {
                    let key = key.to_owned();
                    blocking(move || async move {
                        reader
                            .row_by_call_key(thalamus_harness_support::MODULE_ID, &key)
                            .await
                    })
                    .await
                }
            }
            .map_err(|error| unreadable(end_of(&part, border), &error))?
            .filter(|row| row.closed.entry.ordinal <= border.ordinal);
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// The first of `mids` that already names a message in one of `parts`.
    pub(in crate::runner) async fn closed_id(
        &self,
        parts: &[SealedPart],
        mids: Vec<String>,
    ) -> Result<Option<String>, Refusal> {
        let mids = Arc::new(mids);
        for part in parts {
            let reader = self.closed_part_reader(None, part, &part.through).await?;
            let (mids, through) = (mids.clone(), part.through.ordinal);
            let found = blocking(move || async move {
                for mid in mids.iter() {
                    let row = reader.row_by_id(mid).await?;
                    if row.is_some_and(|row| row.closed.entry.ordinal <= through) {
                        return Ok(Some(mid.clone()));
                    }
                }
                Ok(None)
            });
            if let Some(mid) = found
                .await
                .map_err(|error| unreadable(&part.through, &error))?
            {
                return Ok(Some(mid));
            }
        }
        Ok(None)
    }

    /// What the chat's closed messages say about the `§N§` number `tag`.
    pub(in crate::runner) async fn closed_tag(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        tag: u64,
    ) -> Result<Numbered, Refusal> {
        for part in self.closed_parts(session_ref, border)? {
            if tag <= part.tag_before || tag > part.through.tag_checkpoint {
                continue;
            }
            let reader = self
                .closed_part_reader(Some(session_ref), &part, border)
                .await?;
            let found = blocking(move || async move { reader.row_by_tag(tag).await })
                .await
                .map_err(|error| unreadable(end_of(&part, border), &error))?;
            return Ok(match found {
                Numbered::Row(row) if row.closed.entry.ordinal > border.ordinal => {
                    Numbered::Nothing
                }
                found => found,
            });
        }
        Ok(Numbered::Nothing)
    }

    /// The type and bytes of a picture or file that a closed message shows.
    pub(in crate::runner) async fn closed_medium(
        &self,
        session_ref: &str,
        border: &SealedThrough,
        sha256: &str,
    ) -> Result<Option<(String, Vec<u8>)>, Refusal> {
        for part in self.closed_parts(session_ref, border)?.into_iter().rev() {
            let reader = self
                .closed_part_reader(Some(session_ref), &part, border)
                .await?;
            let sha256 = sha256.to_owned();
            let found = blocking(move || async move { reader.medium(&sha256).await })
                .await
                .map_err(|error| unreadable(end_of(&part, border), &error))?
                .filter(|medium| medium.ordinal <= border.ordinal);
            if let Some(medium) = found {
                return Ok(Some((medium.mime, medium.bytes)));
            }
        }
        Ok(None)
    }
}

/// `ordinals`, which ascend, as runs of neighbours.
fn neighbours(ordinals: &[u64]) -> Vec<std::ops::Range<u64>> {
    let mut runs: Vec<std::ops::Range<u64>> = Vec::new();
    for &ordinal in ordinals {
        match runs.last_mut() {
            Some(run) if run.end == ordinal => run.end += 1,
            _ => runs.push(ordinal..ordinal + 1),
        }
    }
    runs
}

/// The refusal of closed rows to a caller that didn't ask for their form.
pub(in crate::runner) fn not_requested(border: &SealedThrough) -> Refusal {
    Refusal::new(
        "sealed_history_not_requested",
        "these messages are in the chat's sealed history; ask with include_sealed",
        Some(json!({ "through": border })),
    )
}

/// The last message of `part` that the chat's border leaves to it.
fn end_of<'a>(part: &'a SealedPart, border: &'a SealedThrough) -> &'a SealedThrough {
    if border.ordinal < part.through.ordinal {
        border
    } else {
        &part.through
    }
}

/// The row of `row` in a page with `row_shape: "broca"`. `None` when the message is too large for
/// descriptors, whatever they leave out.
pub(in crate::runner) fn served(
    row: &ClosedRow,
    members: Members,
) -> Result<Option<Value>, ArchiveError> {
    let asked = |name: &str| match name {
        name if ALWAYS.contains(&name) => true,
        "rich_ui" => members.rich_ui,
        "reply_method" => members.reply_method,
        "turn_end_word" => members.turn_end_word,
        _ => members.display_facts,
    };
    read_row(row, asked, members.media, members.tool_media)
}

/// The entry of `row` on a page of `session.history` in display form.
fn displayed(row: ClosedRow, limits: Option<&Limits>) -> Result<Value, ArchiveError> {
    Ok(json!(shown(row, limits)?))
}

/// `row` as both reads serve it, the raw one without its message. The refused row is named by its
/// number when it is too large for descriptors.
type LaidOut = Result<(DisplayEntry, ReadMessage), Option<u64>>;

fn laid_out(row: ClosedRow) -> Result<LaidOut, ArchiveError> {
    let members = Members {
        display_facts: true,
        media: MediaMode::MediaRefs,
        ..Members::default()
    };
    let ordinal = row.closed.entry.ordinal;
    let Some(mut raw) = served(&row, members)? else {
        return Ok(Err(Some(ordinal)));
    };
    raw["message"] = Value::Null;
    let Ok(raw) = serde_json::from_value(raw) else {
        return Ok(Err(None));
    };
    Ok(Ok((shown(row, None)?, raw)))
}

fn shown(row: ClosedRow, limits: Option<&Limits>) -> Result<DisplayEntry, ArchiveError> {
    let shown = display_row(&row, limits)?;
    let entry = row.closed.entry;
    let history = HistoryEntry::new(entry.ordinal, entry.mid, entry.written_at, row.message);
    Ok(DisplayEntry::from_history(&history, shown))
}

pub(in crate::runner) fn unreadable(through: &SealedThrough, error: &ArchiveError) -> Refusal {
    let reason = error.reason();
    tracing::warn!(target: "closed", through = through.ordinal, reason, %error, "a chat's sealed messages can't be read");
    refused(through, reason, &error.to_string())
}

/// `sealed_part_unreadable` for the part that ends at message `through`.
fn refused(through: &SealedThrough, reason: &str, why: &str) -> Refusal {
    Refusal::new(
        "sealed_part_unreadable",
        &format!(
            "the chat's messages up to {} are in sealed history that can't be read: {why}",
            through.ordinal
        ),
        Some(json!({
            "through": through,
            "reason": reason,
            "retryable": matches!(reason, "key_unavailable" | "io"),
        })),
    )
}
