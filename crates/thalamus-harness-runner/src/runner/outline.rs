//! `session.outline`: what a chat holds, as facts about each message and without its words
//! (`cortexkit-role-llm-runner`'s contract, §4.10).
//!
//! Every fact is taken from the rows that `session.history` serves, the sealed ones from their
//! files and the others from the harness, and the contract's library turns them into the answer. So
//! a reader learns the same here as from the rows themselves.

use std::collections::HashMap;
use std::ops::Range;

use cortexkit_role_llm_runner::display::{DisplayEntry, DisplayPart};
use cortexkit_role_llm_runner::outline::{self, CallEnd, Covered, Fact, Message, OutlineRequest};
use cortexkit_role_llm_runner::read::ReadMessage;

use super::harness_move::border::Border;
use super::history::{history_changing, unknown_ordinal, Steady};
use super::read::sealed_first::{self, Asked};
use super::session_lock::SessionGuard;
use super::*;

mod kept;
#[cfg(test)]
mod tests;

pub(super) use kept::Kept;

/// How many messages are read from the chat for one answer. A reader that needs more goes on from
/// what the answer covers.
const READ_AT_MOST: usize = 800;
/// How many of them the harness can be asked for, which answers one question after the other.
const ASKED_AT_MOST: usize = 400;
/// How many messages one answer looks through when their facts are kept.
const LOOK_THROUGH: usize = 20_000;
/// How many messages are read together. In tests a block ends in the middle of a turn now and then.
const TOGETHER: u64 = if cfg!(test) { 7 } else { 100 };
/// How many of these blocks are read side by side, once the first one didn't hold enough. Only
/// sealed ones are: what takes the time there is decoding rows, which every processor can do.
const SIDE_BY_SIDE: usize = 8;
/// An outline that takes this long is logged: a reader waits for it before it can show a page.
const SLOW: std::time::Duration = std::time::Duration::from_millis(50);
/// How many messages after a reply are looked at for the results of its calls.
const RESULTS_WITHIN: u64 = 200;

/// A chat as one answer sees it.
struct Chat<'a> {
    reference: &'a str,
    session: &'a SessionRecord,
    /// The last message that sealed files answer for.
    border: Option<Border>,
    /// The number of the chat's first message, and the one after its newest.
    first: u64,
    end: u64,
}

impl Chat<'_> {
    /// Whether sealed files answer for all of `ordinals`.
    fn is_sealed(&self, ordinals: &Range<u64>) -> bool {
        let border = self.border.as_ref().map_or(0, |border| border.ordinal);
        ordinals.end <= border + 1
    }

    /// The part of `range` at its lower end that comes from one side of the border.
    fn lower(&self, range: Range<u64>) -> Range<u64> {
        let sealed = self.border.as_ref().map_or(0, |border| border.ordinal);
        if range.start <= sealed {
            range.start..range.end.min(sealed + 1)
        } else {
            range
        }
    }

    /// The part of `range` at its upper end that comes from one side of the border.
    fn upper(&self, range: Range<u64>) -> Range<u64> {
        let sealed = self.border.as_ref().map_or(0, |border| border.ordinal);
        if range.end > sealed + 1 {
            range.start.max(sealed + 1)..range.end
        } else {
            range
        }
    }
}

/// A message as a reader gets it: its display row, and the raw entry without its body.
struct Row {
    shown: DisplayEntry,
    raw: ReadMessage,
}

impl Runner {
    pub async fn outline(&self, binding: &Binding, params: &Value) -> Result<String, Refusal> {
        let request: OutlineRequest = decode_strict(
            params,
            &[
                "from_ordinal",
                "before_ordinal",
                "select",
                "stretches",
                "limit",
            ],
        )?;
        request.check().map_err(Refusal::invalid)?;
        let reference = binding.session_ref()?;
        let mut steady = Steady::default();
        while let Some(mut guard) = self.steady(&reference, &mut steady).await? {
            let page = self.outline_attempt(&reference, &request, &mut guard).await;
            drop(guard);
            if self.was_steady(&reference, &steady)? {
                return page;
            }
        }
        Err(history_changing())
    }

    async fn outline_attempt(
        &self,
        reference: &str,
        request: &OutlineRequest,
        guard: &mut Option<SessionGuard>,
    ) -> Result<String, Refusal> {
        let asked_for = request.from_ordinal.or(request.before_ordinal);
        let Some((session, (first, end))) = self.history_line(reference, guard).await? else {
            if asked_for.is_some() {
                return Err(unknown_ordinal());
            }
            let (version, incarnation) = self.unwritten_identity(reference);
            return answer(Vec::new(), request, None, (version, incarnation));
        };
        let asked = Asked {
            include: true,
            first: self.closed_files().is_some(),
        };
        let mut ends = self
            .sealed_ends(reference, &session, first, asked)?
            .into_iter()
            .peekable();
        while let Some(border) = ends.next() {
            let page = self
                .outline_within(reference, &session, (first, end), border, request)
                .await;
            if !(ends.peek().is_some() && sealed_first::harness_stands_in(reference, &page)) {
                return page;
            }
        }
        Err(Refusal::transient("the outline can't be read now"))
    }

    async fn outline_within(
        &self,
        reference: &str,
        session: &SessionRecord,
        (first, end): (u64, u64),
        border: Option<Border>,
        request: &OutlineRequest,
    ) -> Result<String, Refusal> {
        let first = match &border {
            Some(border) => self
                .closed_parts(reference, border)?
                .first()
                .map_or(first, |part| part.first),
            None => first,
        };
        let chat = Chat {
            reference,
            session,
            border,
            first,
            end,
        };
        self.outline_of(&chat, request).await
    }

    async fn outline_of(
        &self,
        chat: &Chat<'_>,
        request: &OutlineRequest,
    ) -> Result<String, Refusal> {
        let held = |ordinal: u64| (chat.first..chat.end).contains(&ordinal);
        let backward = request.from_ordinal.is_none();
        let mut left = match (request.from_ordinal, request.before_ordinal) {
            (Some(ordinal), _) | (_, Some(ordinal)) if !held(ordinal) => {
                return Err(unknown_ordinal());
            }
            (Some(from), _) => from..chat.end,
            (None, before) => chat.first..before.unwrap_or(chat.end),
        };
        let fits = |message: &Message| request.select.as_ref().is_none_or(|one| one.fits(message));
        let limit = request.limit.unwrap_or(outline::DEFAULT_LIMIT) as usize;
        let settled = self.settled_before(chat)?;
        let started = std::time::Instant::now();
        let (mut facts, mut listed, mut read, mut asked) = (Vec::new(), 0, 0, 0);
        while !left.is_empty() && listed < limit && facts.len() < LOOK_THROUGH {
            let next = if backward {
                let side = chat.upper(left.clone());
                // Blocks have the same bounds whoever asks, so that what is kept of one serves all.
                let start = (side.end - 1) / TOGETHER * TOGETHER;
                start.max(side.start)..side.end
            } else {
                let side = chat.lower(left.clone());
                side.start..side.end.min((side.start / TOGETHER + 1) * TOGETHER)
            };
            if backward {
                left.end = next.start;
            } else {
                left.start = next.end;
            }
            let mut found = match self
                .outlines
                .get(chat.reference, chat.session, next.clone())
            {
                Some(kept) => kept,
                None if read >= READ_AT_MOST || asked >= ASKED_AT_MOST => break,
                None => {
                    if !chat.is_sealed(&next) {
                        asked += (next.end - next.start) as usize;
                    }
                    let most = if read == 0 { 1 } else { SIDE_BY_SIDE };
                    let blocks = self.blocks_from(chat, next, &left, backward, most);
                    let found = blocks.into_iter().map(|one| self.outline_facts(chat, one));
                    let found = futures_util::future::try_join_all(found).await?;
                    for facts in &found {
                        read += facts.len();
                        self.outlines
                            .keep(chat.reference, chat.session, settled, facts);
                    }
                    found.into_iter().next().unwrap_or_default()
                }
            };
            if backward {
                found.reverse();
            }
            listed += found
                .iter()
                .filter(|fact| matches!(fact, Fact::Message(message) if fits(message)))
                .count();
            facts.extend(found);
        }
        let took = started.elapsed();
        if took >= SLOW {
            tracing::info!(target: "runner", session = %chat.reference, messages = facts.len(),
                listed, read, from_harness = asked, elapsed_ms = took.as_millis() as u64,
                "the outline of a chat was slow to build");
        }
        let bounds = (chat.first < chat.end).then(|| Covered::new(chat.first, chat.end - 1));
        let version = (chat.session.history_version, chat.session.incarnation());
        answer(facts, request, bounds, version)
    }

    /// The blocks to read now: `next`, and when it is sealed also the ones that follow it on the way
    /// through `left`, as long as they are sealed and their facts aren't at hand. At most `most`.
    fn blocks_from(
        &self,
        chat: &Chat<'_>,
        next: Range<u64>,
        left: &Range<u64>,
        backward: bool,
        most: usize,
    ) -> Vec<Range<u64>> {
        let after = |last: &Range<u64>| {
            if backward {
                let start = last.start.saturating_sub(1) / TOGETHER * TOGETHER;
                start.max(left.start)..last.start
            } else {
                last.end..left.end.min((last.end / TOGETHER + 1) * TOGETHER)
            }
        };
        let missing = |block: &Range<u64>| {
            let kept = self
                .outlines
                .get(chat.reference, chat.session, block.clone());
            !block.is_empty() && chat.is_sealed(block) && kept.is_none()
        };
        let most = if chat.is_sealed(&next) { most } else { 1 };
        let blocks = std::iter::successors(Some(next), |last| Some(after(last)).filter(missing));
        blocks.take(most).collect()
    }

    /// The number from which on facts can still change: a run that goes on has its last message
    /// yet to come, and calls without an end. What is sealed doesn't change, and a long turn can
    /// have sealed messages.
    fn settled_before(&self, chat: &Chat<'_>) -> Result<u64, Refusal> {
        let started = self.store.read(chat.reference, |tx| {
            let mut first: Option<u64> = None;
            for run in tx.live_runs::<RunRecord>()? {
                let started = tx.first_of_run(&chat.session.lineage, &run.run_id)?;
                first = [first, started].into_iter().flatten().min();
            }
            Ok(first)
        })?;
        let open = chat.border.as_ref().map_or(0, |border| border.ordinal + 1);
        Ok(started.unwrap_or(chat.end).max(open))
    }

    /// The facts of the messages `ordinals`, one for each number, oldest first.
    async fn outline_facts(
        &self,
        chat: &Chat<'_>,
        ordinals: Range<u64>,
    ) -> Result<Vec<Fact>, Refusal> {
        let rows = self.outline_rows(chat, ordinals.clone()).await?;
        // A harness stores the results of a reply's calls after it and before its next reply, so
        // those of the last reply can lie behind these messages.
        let mut ends = HashMap::new();
        let open = rows
            .iter()
            .rev()
            .find(|row| row.shown.row.role == "assistant")
            .is_some_and(|reply| {
                let mut parts = reply.shown.row.parts.iter();
                parts.any(|part| matches!(part, DisplayPart::ToolCall(_)))
            });
        let mut next = ordinals.end;
        let behind = chat.end.min(ordinals.end + RESULTS_WITHIN);
        'replied: while open && next < behind {
            let some = chat.lower(next..behind.min(next + 16));
            next = some.end;
            for row in self.outline_rows(chat, some).await? {
                if row.shown.row.role == "assistant" {
                    break 'replied;
                }
                results(&row, &mut ends);
            }
        }
        let mut facts = Vec::with_capacity(rows.len());
        let mut rows = rows.into_iter().rev().peekable();
        for ordinal in ordinals.rev() {
            let Some(row) = rows.next_if(|row| row.raw.ordinal == ordinal) else {
                facts.push(Fact::Unlisted(ordinal));
                continue;
            };
            let message = outline::message(&row.shown, (&row.raw).into(), |call| {
                ends.get(&call.tool_call_id).copied()
            });
            if row.shown.row.role == "assistant" {
                ends.clear();
            } else {
                results(&row, &mut ends);
            }
            facts.push(Fact::Message(message));
        }
        facts.reverse();
        Ok(facts)
    }

    /// The rows of the messages `ordinals`, which lie on one side of the border, oldest first.
    async fn outline_rows(
        &self,
        chat: &Chat<'_>,
        ordinals: Range<u64>,
    ) -> Result<Vec<Row>, Refusal> {
        let (reference, session) = (chat.reference, chat.session);
        let sealed = chat.border.as_ref();
        let rows = match sealed.filter(|border| ordinals.start <= border.ordinal) {
            Some(border) => self.closed_range(reference, border, ordinals).await?,
            None => self.display_range(reference, session, ordinals).await?,
        };
        Ok(rows
            .into_iter()
            .map(|(shown, raw)| Row { shown, raw })
            .collect())
    }
}

/// How the calls ended whose results `row` holds.
fn results(row: &Row, ends: &mut HashMap<String, CallEnd>) {
    for part in &row.shown.row.parts {
        if let DisplayPart::ToolResult(result) = part {
            let end = if result.is_error {
                CallEnd::Failed
            } else {
                CallEnd::Answered
            };
            ends.insert(result.tool_call_id.clone(), end);
        }
    }
}

fn answer(
    facts: Vec<Fact>,
    request: &OutlineRequest,
    bounds: Option<Covered>,
    (version, incarnation): (u64, String),
) -> Result<String, Refusal> {
    let page = outline::page(facts, request, bounds, usize::MAX, version, incarnation)
        .map_err(Refusal::invalid)?;
    serde_json::to_string(&page).map_err(|_| Refusal::transient("the outline can't be written"))
}
