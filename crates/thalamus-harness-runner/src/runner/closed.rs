//! Bounded pages of the history to preserve before the harness's copy is removed, and of the
//! messages in use that a change of harness carries.

pub mod files;
pub(in crate::runner) mod formats;
mod native;
pub(in crate::runner) mod read;
pub mod seal;
#[cfg(test)]
pub(in crate::runner) mod tests;

pub(in crate::runner) use native::Bodies;
use native::Purpose;

use super::{compaction::before, Refusal, Runner, SessionRecord};
use cortexkit_role_compaction::{read::Entry, setup::ModelRef};
use cortexkit_role_llm_runner::{content_digest::sha256_hex, tool_result_limit::ResultCut};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use thalamus_harness_archive::{
    ClosedMessage, Medium, NeutralMessage, ResultForm, ResultItem, ResultPlace,
};

/// A producer scan is tied to one indexed history. Keep it across pages so that
/// placing the messages OpenCode left behind does not ask the host on every page.
pub struct ClosedHistory {
    reference: String,
    version: u64,
    incarnation: String,
    lineage: String,
    line: before::Line,
    /// The chat's number of the session's first own message: 1, or the one after its border.
    first: u64,
    last: u64,
    indexed_last: u64,
    floor: u64,
    checkpoints: Vec<(u64, u64)>,
    move_cut: Option<u64>,
    /// The messages up to the move's cut whose part numbers don't count.
    unknown: Option<UnknownStretch>,
    model: Option<ModelRef>,
    #[cfg(test)]
    pub(in crate::runner) held: std::sync::Arc<Held>,
}

/// Messages of a chat that came from another runner, which were numbered here by position. The
/// numbers after the cut go on above the checkpoint that the original runner handed over.
#[derive(Clone, Copy, Debug)]
struct UnknownStretch {
    /// 1 when the count doesn't match the checkpoint of a full translation. Otherwise the first
    /// message with a number above the checkpoint: a later message has that number, too, and it
    /// is the one that the number means.
    from: u64,
    cut: u64,
    checkpoint: u64,
}

impl UnknownStretch {
    fn holds(&self, at: u64) -> bool {
        (self.from..=self.cut).contains(&at)
    }
}

/// A message in use, for a change of harness: what a closed message has, and what the
/// destination needs to go on with it.
pub(in crate::runner) struct InUse {
    pub message: ClosedMessage,
    /// The harness's own message. It holds what the neutral entry leaves out, such as the
    /// signatures of reasoning.
    pub native: std::sync::Arc<Value>,
    /// The results of this message's calls that the harness stores in later messages.
    pub later: Vec<LaterResult>,
    /// What the runner's cut left out of the calls' results, by the call's part.
    pub cuts: HashMap<String, ResultCut>,
    #[cfg(test)]
    _held: Holding,
}

/// Where the result of a call is stored when it isn't in the call's own message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runner) struct LaterResult {
    /// The call's part in its message, and its id.
    pub part: String,
    pub call_id: String,
    /// The message that stores the result.
    pub ordinal: u64,
    /// The result's position among that message's stored blocks, as in [`ResultPlace`].
    pub index: usize,
    /// The same position without the blocks that are neither a part nor a result, such as an
    /// empty text: the neutral message doesn't have them.
    pub slot: usize,
}

pub(in crate::runner) struct InUsePage {
    pub messages: Vec<InUse>,
    /// As [`ClosedPage::next`]: `None` when the page ends at the newest message.
    pub next: Option<ClosedBase>,
}

/// How many messages in use are held at once, now and at most.
#[cfg(test)]
#[derive(Default)]
pub(in crate::runner) struct Held {
    now: std::sync::atomic::AtomicUsize,
    pub most: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
struct Holding(std::sync::Arc<Held>);

#[cfg(test)]
impl Holding {
    fn new(held: &std::sync::Arc<Held>) -> Self {
        use std::sync::atomic::Ordering::SeqCst;
        let now = held.now.fetch_add(1, SeqCst) + 1;
        held.most.fetch_max(now, SeqCst);
        Self(held.clone())
    }
}

#[cfg(test)]
impl Drop for Holding {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A tag checkpoint verified through the preceding message. Ordinal zero names
/// the position before the first message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClosedBase {
    pub ordinal: u64,
    pub tag: u64,
}

#[derive(Debug)]
pub struct ClosedPage {
    pub messages: Vec<ClosedMessage>,
    pub left_out: Vec<LeftOut>,
    /// The next page starts at `ordinal + 1` and can use this checkpoint as its base.
    pub next: Option<ClosedBase>,
    pub work: ClosedWork,
}

/// Work that grows with the requested page, not with the host's total history.
/// Placement probes are per scan; the initial tag predecessor is separate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClosedWork {
    /// Primary message index rows read for native messages and runner-written side rows.
    pub index_rows: usize,
    pub native_points: usize,
    pub tool_context_points: usize,
    /// Whether this page needed a predecessor checkpoint lookup. Its cost can include
    /// a run of preceding unnumbered rows when the caller supplied no checkpoint.
    pub tag_predecessor: bool,
}

#[derive(Debug, Eq, PartialEq)]
pub struct LeftOut {
    pub mid: String,
    pub code: &'static str,
}

impl Runner {
    /// Open an internal archive scan. Neither scan setup nor page reads refresh the
    /// whole host transcript: they use the runner's already-observed index.
    pub async fn closed_history(&self, session_ref: &str) -> Result<ClosedHistory, Refusal> {
        let session = self
            .readable_snapshot(session_ref)?
            .ok_or_else(|| Refusal::new("unknown_session", "the session is not held here", None))?;
        let indexed_last = self
            .store
            .read(session_ref, |tx| tx.entry_bounds(&session.lineage))?
            .map_or(0, |(_, last)| last);
        let line = self
            .index_line(session_ref, &session, indexed_last.saturating_add(1))
            .await
            .map_err(|why| {
                let mut refusal = Refusal::transient(&format!(
                    "the closed history placement could not be read: {why}"
                ));
                refusal.detail = Some(json!({"session_ref": session_ref}));
                refusal
            })?;
        let views = self
            .compaction()
            .map(|compaction| compaction.sessions.views(session_ref))
            .transpose()
            .map_err(|why| Refusal::transient(&why))?;
        let mut checkpoints = Vec::new();
        let mut move_cut = None;
        let mut unknown = None;
        let mut moved_checkpoint = None;
        let mut floor = 0;
        let mut first = 1;
        if let Some(views) = views {
            first = views.first_ordinal();
            floor = views.import_tag_floor.unwrap_or(0);
            let mut add = |mid: &str, tag, moved| -> Result<(), Refusal> {
                let at = self
                    .store
                    .read(session_ref, |tx| line.ordinal_of(tx, &session.lineage, mid))?;
                if let Some(at) = at {
                    checkpoints.push((at, tag));
                    if moved {
                        move_cut = Some(at);
                    }
                } else if moved {
                    // Reverting a move can remove the boundary message. The provider's
                    // reserved part numbers still cannot be reused by its replacement.
                    floor = floor.max(tag);
                } else {
                    return Err(message_refusal(
                        0,
                        mid,
                        "the cut's tag checkpoint has no indexed position",
                    ));
                }
                Ok(())
            };
            if let Some(moved) = &views.moved {
                add(&moved.through, moved.checkpoint, true)?;
                moved_checkpoint = Some(moved.checkpoint);
            }
            if let Some(base) = views
                .base
                .as_ref()
                .filter(|base| views.window_at_border(&base.through).is_none())
            {
                add(&base.through, base.checkpoint, false)?;
            } else if let Some(marker) = views.marker.as_ref().filter(|marker| {
                marker.written && views.window_at_border(&marker.through).is_none()
            }) {
                add(&marker.through, marker.checkpoint, false)?;
            }
            if let Some(seed) = views.translated_seed.as_ref() {
                // Before sealed moves, the translated prefix was numbered by
                // position, but the retained reply kept its original tag. The
                // converted messages can have more or fewer parts. If the count
                // disagrees, the whole prefix loses its tags, not the retained reply.
                if let (Some(cut), Some(moved), None) = (move_cut, &views.moved, &views.border) {
                    if seed.cut == moved.through && seed.tail_ordinal == cut + 1 {
                        let checkpoint = match seed.numbers {
                            Some((low, _)) => low.checked_sub(1).ok_or_else(|| {
                                message_refusal(cut, &seed.cut, "the first retained tag is zero")
                            })?,
                            None => moved.checkpoint,
                        };
                        let counted = self.store.read(session_ref, |tx| {
                            let Some(at) = tx.entry_ordinal(&session.lineage, &seed.cut)? else {
                                return Ok(None);
                            };
                            tx.numbers_through(at, Some(&seed.cut))
                        })?;
                        if counted.is_some_and(|high| high != checkpoint) {
                            unknown = Some(UnknownStretch {
                                from: 1,
                                cut,
                                checkpoint,
                            });
                            for (at, high) in &mut checkpoints {
                                if *at == cut {
                                    *high = checkpoint;
                                }
                            }
                        }
                    }
                }
                if let Some(above) = views.resumes_above(&seed.tail_mid) {
                    // An undo can have removed the message; its number then binds nothing.
                    if let Some(at) = self.store.read(session_ref, |tx| {
                        line.ordinal_of(tx, &session.lineage, &seed.tail_mid)
                    })? {
                        checkpoints.push((at, above));
                    }
                }
            }
        }
        if let (None, Some(cut), Some(checkpoint)) = (unknown, move_cut, moved_checkpoint) {
            let from = self.store.read(session_ref, |tx| {
                let Some(at) = line.indexed(cut) else {
                    return Ok(None);
                };
                tx.numbered_above(at, checkpoint)
            })?;
            unknown = from
                .and_then(|at| line.mapped(at))
                .map(|from| UnknownStretch {
                    from,
                    cut,
                    checkpoint,
                });
        }
        let model = if session.compaction.is_some() {
            self.request_route(session_ref, &session)?.model
        } else {
            None
        };
        let history = ClosedHistory {
            reference: session_ref.to_owned(),
            version: session.history_version,
            incarnation: session.incarnation(),
            lineage: session.lineage,
            first,
            last: line.closed_end(indexed_last),
            indexed_last,
            line,
            floor,
            checkpoints,
            move_cut,
            unknown,
            model,
            #[cfg(test)]
            held: Default::default(),
        };
        history.current(self)?;
        Ok(history)
    }

    /// Return at most 512 whole messages. The byte limit covers encoded metadata
    /// and raw media bytes; if even one cannot fit, refuse naming that message.
    pub async fn closed_page(
        &self,
        history: &ClosedHistory,
        first: u64,
        limit: usize,
        max_bytes: usize,
        base: Option<ClosedBase>,
    ) -> Result<ClosedPage, Refusal> {
        let session = history.current(self)?;
        let page = history
            .page(
                self,
                &session,
                first,
                limit,
                max_bytes,
                base,
                Purpose::Sealed,
                &Bodies::new(),
            )
            .await;
        // Check even if the body read errored: a rewritten page has no stable message
        // to report a per-message refusal against.
        history.current(self)?;
        page.map(|(page, _)| page)
    }

    /// The same page for messages in use, up to the newest message of the chat. Each comes
    /// with the harness's own message and the places of its calls' later results. A step that
    /// Antigravity has emptied is read from its saved copy: it is still in use, and the index
    /// proves that the copy is the original.
    pub(in crate::runner) async fn in_use_page(
        &self,
        history: &ClosedHistory,
        first: u64,
        limit: usize,
        max_bytes: usize,
        base: Option<ClosedBase>,
    ) -> Result<InUsePage, Refusal> {
        let session = history.current(self)?;
        let page = history
            .page(
                self,
                &session,
                first,
                limit,
                max_bytes,
                base,
                Purpose::InUse,
                &Bodies::new(),
            )
            .await;
        history.current(self)?;
        let (page, beside) = page?;
        Ok(InUsePage {
            messages: page
                .messages
                .into_iter()
                .zip(beside)
                .map(|(message, beside)| InUse {
                    message,
                    native: beside.native,
                    later: beside.later,
                    cuts: beside.cuts,
                    #[cfg(test)]
                    _held: Holding::new(&history.held),
                })
                .collect(),
            next: page.next,
        })
    }

    /// The same page for a change of harness that needs only what stands beside the messages:
    /// each one with its facts, without the bytes of its photos and files. A file whose bytes
    /// are gone therefore refuses nothing here. `given` are messages that the caller has read
    /// already, so that the harness isn't asked for them again.
    pub(in crate::runner) async fn facts_page(
        &self,
        history: &ClosedHistory,
        first: u64,
        base: Option<ClosedBase>,
        given: &Bodies,
    ) -> Result<(Vec<ClosedMessage>, Option<ClosedBase>), Refusal> {
        let session = history.current(self)?;
        let page = history
            .page(
                self,
                &session,
                first,
                64,
                64 << 20,
                base,
                Purpose::Facts,
                given,
            )
            .await;
        history.current(self)?;
        page.map(|(page, _)| (page.messages, page.next))
    }
}

/// The position of each part among the blocks that a read of the message counts: what a fact
/// with a number names. OpenCode names the parts of a user message by kind (`text`, `file:0`)
/// and counts its skills, its text and its files in that order. Every other harness counts by
/// the names themselves; `None` for a call, which is named by its own id.
pub(in crate::runner) fn part_positions(entry: &Entry) -> Vec<Option<u64>> {
    let ids = || entry.parts.iter().map(|part| part.id.as_str());
    let skills = ids().filter(|id| id.starts_with("skill:")).count() as u64;
    let files = skills + u64::from(ids().any(|id| id == "text"));
    ids()
        .enumerate()
        .map(|(at, id)| match id.split_once(':') {
            Some(("skill", _)) => Some(at as u64),
            Some(("file", nth)) => Some(files + nth.parse::<u64>().ok()?),
            _ if id == "text" => Some(skills),
            _ => id.parse().ok(),
        })
        .collect()
}

/// Name the parts of an OpenCode user message by their positions, as its facts do. The sealed
/// form finds a fact's part by that name.
pub(in crate::runner) fn name_by_position(message: &mut NeutralMessage) {
    let by_kind = |id: &str| id == "text" || id.starts_with("file:") || id.starts_with("skill:");
    let marked = ["host_frame", "host_frames", "host_parts", "attribution"]
        .iter()
        .any(|name| message.facts.contains_key(*name));
    if !marked || !message.entry.parts.iter().any(|part| by_kind(&part.id)) {
        return;
    }
    let positions = part_positions(&message.entry);
    let mut names = HashMap::new();
    for (part, at) in message.entry.parts.iter_mut().zip(positions) {
        if let Some(at) = at.filter(|_| by_kind(&part.id)) {
            let own = std::mem::replace(&mut part.id, at.to_string());
            names.insert(own, part.id.clone());
        }
    }
    let rename = |name: &mut String| {
        if let Some(position) = names.get(name) {
            name.clone_from(position);
        }
    };
    let entry = &mut message.entry;
    entry
        .host_parts
        .iter_mut()
        .for_each(|mark| rename(&mut mark.part));
    let frames = entry.host_frame.iter_mut();
    let frames = frames.chain(entry.host_frames.iter_mut().flatten());
    frames.for_each(|frame| rename(&mut frame.part));
    message
        .media
        .iter_mut()
        .for_each(|medium| rename(&mut medium.part));
}

impl ClosedHistory {
    /// Only a whole, hidden stretch can be left behind without its old tags.
    pub(in crate::runner) fn lost_through(&self, cut: u64) -> bool {
        self.unknown.is_some_and(|unknown| unknown.cut == cut)
    }

    /// The by-id reads used to place messages left behind by an OpenCode restart.
    /// Subsequent pages reuse those positions until the history changes.
    pub fn placement_probes(&self) -> usize {
        self.line.placement_probes
    }

    /// The number of the newest message.
    pub(super) fn last(&self) -> u64 {
        self.last
    }

    /// The ids of messages `first` to `last`, in order. `None` when the history has no message
    /// at one of these numbers.
    pub(super) fn mids(
        &self,
        runner: &Runner,
        first: u64,
        last: u64,
    ) -> Result<Option<Vec<String>>, Refusal> {
        self.current(runner)?;
        if last > self.last {
            return Ok(None);
        }
        Ok(runner.store.read(&self.reference, |tx| {
            (first..=last)
                .map(|at| match self.line.left_at(at) {
                    Some(mid) => Ok(Some(mid.to_owned())),
                    None => match self.line.indexed(at) {
                        Some(indexed) => tx.entry_mid(&self.lineage, indexed),
                        None => Ok(None),
                    },
                })
                .collect()
        })?)
    }

    pub(super) fn current(&self, runner: &Runner) -> Result<SessionRecord, Refusal> {
        runner
            .session(&self.reference)?
            .filter(|session| {
                session.history_version == self.version
                    && session.incarnation() == self.incarnation
                    && session.lineage == self.lineage
            })
            .ok_or_else(|| changed("the session's history changed during sealing"))
    }

    /// The number and id of the chat's newest message, `None` when the index holds none.
    pub(super) fn newest(&self, runner: &Runner) -> Result<Option<(u64, String)>, Refusal> {
        if self.last == 0 {
            return Ok(None);
        }
        let mids = self.mids(runner, self.last, self.last)?;
        Ok(mids.and_then(|mut mids| Some((self.last, mids.pop()?))))
    }

    /// [`Self::current`], and no message has come after the newest one either. An added
    /// message leaves the history version as it is.
    pub(super) fn still_newest(&self, runner: &Runner) -> Result<(), Refusal> {
        self.current(runner)?;
        let last = runner
            .store
            .read(&self.reference, |tx| tx.entry_bounds(&self.lineage))?
            .map_or(0, |(_, last)| last);
        if last != self.indexed_last {
            return Err(changed("a message was added to the session meanwhile"));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn page(
        &self,
        runner: &Runner,
        session: &SessionRecord,
        first: u64,
        limit: usize,
        max_bytes: usize,
        base: Option<ClosedBase>,
        purpose: Purpose,
        given: &Bodies,
    ) -> Result<(ClosedPage, Vec<native::Beside>), Refusal> {
        if first == 0
            || limit == 0
            || max_bytes == 0
            || base.is_some_and(|b| b.ordinal != first - 1)
        {
            return Err(Refusal::invalid(
                "the closed page has invalid bounds or checkpoint",
            ));
        }
        let mut page = ClosedPage {
            messages: Vec::new(),
            left_out: Vec::new(),
            next: None,
            work: ClosedWork::default(),
        };
        let mut used = 0usize;
        let mut tag = if first > self.last {
            0
        } else if let Some(base) = base {
            base.tag
        } else {
            let (tag, read_predecessor) = self.tag_before(runner, first, purpose)?;
            page.work.tag_predecessor = read_predecessor;
            tag
        };
        let mut native = native::Rows::new(
            runner,
            self,
            session,
            self.last.min(first + limit.min(512) as u64 - 1),
            purpose,
            given,
        );
        let mut beside = Vec::new();
        for at in (first..=self.last).take(limit.min(512)) {
            tag = tag.max(self.floor_before(at));
            let (message, besides) = native.message(at, tag).await?;
            let bytes = message_size(&message)?;
            if bytes > max_bytes - used {
                if page.messages.is_empty() {
                    return Err(message_refusal(
                        at,
                        &message.entry.mid,
                        "the message exceeds the closed page byte limit",
                    ));
                }
                break;
            }
            used += bytes;
            // A message whose numbers are lost can have used any up to its base.
            let base = message.tag_base.unwrap_or(0);
            tag = tag.max(base).max(highest_tag(&message.entry));
            page.messages.push(message);
            beside.extend(besides);
        }
        let through = page
            .messages
            .last()
            .map_or(first - 1, |message| message.entry.ordinal);
        if through < self.last {
            page.next = Some(ClosedBase {
                ordinal: through,
                tag,
            });
        }
        let through_left_out = through.saturating_add(u64::from(through == self.last));
        page.left_out = runner.store.read(&self.reference, |tx| {
            self.line
                .written_positions()
                .filter(|&(at, indexed)| {
                    first <= at && at <= through_left_out && indexed <= self.indexed_last
                })
                .map(|(_, indexed)| {
                    tx.entry_mid(&session.lineage, indexed)?
                        .ok_or(rusqlite::Error::QueryReturnedNoRows)
                        .map(|mid| LeftOut {
                            mid,
                            code: "runner_written",
                        })
                })
                .collect()
        })?;
        page.work.index_rows = native.work.index_rows + page.left_out.len();
        page.work.native_points = native.work.native_points;
        page.work.tool_context_points = native.work.tool_context_points;
        Ok((page, beside))
    }

    fn floor_before(&self, at: u64) -> u64 {
        self.checkpoints
            .iter()
            .filter(|&&(through, _)| through < at)
            .fold(self.floor, |floor, &(_, tag)| floor.max(tag))
    }

    fn tag_before(
        &self,
        runner: &Runner,
        first: u64,
        purpose: Purpose,
    ) -> Result<(u64, bool), Refusal> {
        let unknown = self.unknown.filter(|_| purpose == Purpose::Sealed);
        if let Some(unknown) = unknown.filter(|unknown| first > unknown.from || unknown.from == 1) {
            if first <= unknown.cut + 1 {
                return Ok((unknown.checkpoint, false));
            }
        }
        if first <= self.first {
            return Ok((self.floor_before(first), false));
        }
        let prior = (self.first..first)
            .rev()
            .find_map(|at| self.line.indexed(at));
        let floor = self.floor_before(first);
        let Some(prior) = prior else {
            return Ok((floor, false));
        };
        let (checked, tag) = runner.store.read(&self.reference, |tx| {
            if !numbering_checked(tx, &self.lineage, prior)? {
                return Ok((false, None));
            }
            if let Some(unknown) = unknown {
                let after = self.line.indexed(unknown.cut).map_or(0, |cut| cut + 1);
                let counted = tx.lowest_numbered_from(after)?;
                if first > unknown.cut && counted.is_none_or(|(at, _)| at > prior) {
                    return Ok((true, Some(unknown.checkpoint)));
                }
            }
            let Some(recent) = numbers_through(tx, &self.lineage, prior)? else {
                return Ok((true, None));
            };
            // A move can restart numbers below their previous high-water mark.
            // A late start needs the high on both sides; a continuation already
            // carries that maximum in its checkpoint.
            let old = self
                .move_cut
                .filter(|_| unknown.is_none())
                .filter(|&cut| cut < first)
                .and_then(|cut| {
                    (self.first..=cut)
                        .rev()
                        .find_map(|at| self.line.indexed(at))
                })
                .filter(|&at| at != prior);
            if let Some(old) = old {
                if !numbering_checked(tx, &self.lineage, old)? {
                    return Ok((false, None));
                }
                let old = numbers_through(tx, &self.lineage, old)?;
                return Ok((true, old.map(|old| recent.max(old))));
            }
            Ok((true, Some(recent)))
        })?;
        if let Some(tag) = tag {
            return Ok((tag.max(floor), true));
        }
        if !checked {
            return Err(still_filling());
        }
        let mid = match self.line.indexed(first) {
            Some(at) => runner
                .store
                .read(&self.reference, |tx| tx.entry_mid(&self.lineage, at))?,
            None => self.line.left_at(first).map(str::to_owned),
        };
        Err(message_refusal(
            first,
            mid.as_deref().unwrap_or(""),
            "the preceding tag checkpoint is not indexed",
        ))
    }
}

fn numbering_checked(tx: &super::store::Tx<'_>, lineage: &str, at: u64) -> rusqlite::Result<bool> {
    Ok(tx.number_fill_state()?.is_none_or(|state| {
        state.lineage != lineage
            || state.checked
            || state.filled
            || state.start.is_none_or(|start| at >= start)
    }))
}

/// The highest number given through the message at index ordinal `at`. A stretch whose numbers are
/// lost has no rows, but the number that ends it is known.
fn numbers_through(
    tx: &super::store::Tx<'_>,
    lineage: &str,
    at: u64,
) -> rusqlite::Result<Option<u64>> {
    if let Some(high) = tx.numbers_through(at, None)? {
        return Ok(Some(high));
    }
    let stretches = tx.numbers_unknown(lineage)?;
    let Some(stretch) = stretches.iter().rev().find(|stretch| stretch.first <= at) else {
        return Ok(None);
    };
    // Messages without a numbered part can follow the stretch.
    for later in stretch.last + 1..=at {
        if !matches!(tx.message_number_row(later)?, Some((_, None))) {
            return Ok(None);
        }
    }
    Ok(Some(stretch.high))
}

/// The refusal while the part numbers of older messages are still being worked out.
fn still_filling() -> Refusal {
    Refusal::transient("the part numbers of this history are still being filled")
}

fn highest_tag(entry: &Entry) -> u64 {
    entry
        .parts
        .iter()
        .filter_map(|part| part.tag)
        .max()
        .unwrap_or(0)
}

fn changed(why: &str) -> Refusal {
    Refusal::new("history_changed", why, None)
}

pub(in crate::runner) fn message_refusal(ordinal: u64, mid: &str, reason: &str) -> Refusal {
    Refusal::new(
        "closed_message_unavailable",
        reason,
        Some(json!({"ordinal":ordinal, "mid":mid})),
    )
}

const LEFT_OUT_FACTS: [(&str, &str); 9] = [
    (
        "message",
        "the native body is represented by the neutral entry and its media",
    ),
    ("ordinal", "the neutral entry has the chat ordinal"),
    ("mid", "the neutral entry has the message id"),
    ("role", "the neutral entry has the role"),
    (
        "digest",
        "the body and neutral entry use different digest domains",
    ),
    (
        "part_digests",
        "the body and neutral parts use different digest domains",
    ),
    (
        "time",
        "the harness's own clock object, whose members differ from harness to harness; the facts \
         that every reader is promised are created_at, completed_at, written_at and tool_times",
    ),
    (
        "live_id",
        "the name of words that streamed long ago; readers that showed them have read the message",
    ),
    (
        "joined_sends",
        "the sealed files have no member for it yet, so the message reads as its first sender's",
    ),
];

fn read_facts(mut row: Map<String, Value>) -> Map<String, Value> {
    for (name, _) in LEFT_OUT_FACTS {
        row.remove(name);
    }
    row
}

fn message_size(message: &ClosedMessage) -> Result<usize, Refusal> {
    // The metadata encoding is also useful to readers recording a bounded page.
    // The media payload itself is binary, not a JSON array of byte values.
    let encode = |value: &Value| serde_json::to_vec(value).map(|bytes| bytes.len());
    let media: Vec<_> = message.media.iter().map(|m| {
        json!({"part":m.part, "attachment":m.attachment, "mime":m.mime, "size":m.bytes.size()})
    }).collect();
    let metadata = json!({
        "entry": &message.entry, "facts": &message.facts, "listed": message.listed,
        "tag_base": message.tag_base, "results_inline": message.results_inline,
        "results": result_places(&message.results), "media": media,
        "result_forms": result_forms(&message.result_forms),
    });
    let size = encode(&metadata).map_err(|_| {
        message_refusal(
            message.entry.ordinal,
            &message.entry.mid,
            "the message cannot be sized",
        )
    })?;
    Ok(message.media.iter().fold(size, |size, med| {
        size.saturating_add(med.bytes.size() as usize)
    }))
}

fn result_places(results: &[ResultPlace]) -> Vec<Value> {
    results
        .iter()
        .map(
            |ResultPlace {
                 call,
                 call_id,
                 index,
             }| { json!({"call":call, "call_id":call_id, "index":index}) },
        )
        .collect()
}

fn result_forms(forms: &[ResultForm]) -> Vec<Value> {
    let forms = forms.iter().map(|ResultForm { part, cut, order }| {
        let order: Vec<_> = order
            .iter()
            .map(|item| match item {
                ResultItem::Text(text) => json!({"text":text}),
                ResultItem::File(id) => json!({"file":id}),
            })
            .collect();
        json!({"part":part, "cut":cut, "order":order})
    });
    forms.collect()
}

/// A canonical JSON digest of the complete message, in its supplied part-id space.
/// A writer and a verifier must use the same part ids before calling this function.
/// Media are hashed by bytes rather than expanded into the canonical JSON record.
pub fn closed_message_digest(message: &ClosedMessage) -> Result<String, Refusal> {
    let NeutralMessage {
        entry,
        left_out,
        tag_base,
        facts,
        results,
        results_inline,
        result_forms: forms,
        media,
        // A closed message is stored without any.
        signatures: _,
        listed,
    } = message;
    let media: Vec<_> = media
        .iter()
        .map(
            |Medium {
                 part,
                 attachment,
                 mime,
                 bytes,
             }| {
                json!({"part":part, "attachment":attachment, "mime":mime, "sha256":bytes.sha256()})
            },
        )
        .collect();
    let results = result_places(results);
    let entry = serde_json::to_value(entry)
        .map_err(|_| Refusal::transient("a closed message entry cannot be encoded"))?;
    let mut record = json!({
        "entry": entry,
        "left_out": left_out,
        "tag_base": tag_base,
        "facts": facts,
        "results": results,
        "results_inline": results_inline,
        "media": media,
        "result_forms": result_forms(forms),
        "listed": listed,
    });
    // Sort every object and keep the JSON integers exact. A checkpoint or fact above
    // JavaScript's safe integer range must not hash like its rounded neighbour.
    record.sort_all_objects();
    let canonical = serde_json::to_vec(&record)
        .map_err(|_| Refusal::transient("a closed message cannot be canonicalized"))?;
    Ok(sha256_hex(&canonical))
}
