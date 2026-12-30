//! Opted-in display has its own queue: starts and held chunks must not change the
//! legacy queue's ordering or make a reader on it lag.

use super::{take_order, DisplayState, Error, Runner};
use crate::runner::{
    block_order::{self, Block, PendingDisplay, Stored, WindowBlocks},
    store,
};
use cortexkit_role_llm_runner::live::block_kinds;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeBounds,
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct PartKey(Option<u32>, pub String);

impl PartKey {
    pub fn new(part: &str) -> Self {
        Self(part.parse().ok(), part.to_owned())
    }
}

#[derive(Default)]
pub(super) struct Ordered {
    /// The session these replies belong to, named in the log line about held words.
    session: String,
    messages: BTreeMap<String, Message>,
    /// The last response to announce its first block. Keep it across a reset: a
    /// withdrawn draft still proves its host already started the next response.
    pub(super) latest_response: Option<String>,
    /// Replies already stored by intake; late deltas only belong on the ordered lane.
    pub pending: BTreeSet<String>,
    /// The block announcements of the stored step in flight, read when the display run
    /// that may reset the display was taken in. A reset made in that run re-announces
    /// these, the step as it stood then, not as it stands when a reader polls.
    pub reset_blocks: Vec<Value>,
    /// Live message ids already recorded as showing on the stream (`display_active`).
    pub recorded: std::collections::BTreeSet<String>,
}

#[derive(Default)]
struct Message {
    live: bool,
    ended: bool,
    blocks: BTreeMap<u32, Block>,
    sent: u32,
    closing_parts: BTreeMap<u32, Value>,
    held: Held,
}

/// How long words may be kept back before the reply's end logs it.
const LONG_HOLD: Duration = Duration::from_millis(500);

/// The pieces of one reply (text, reasoning and tool arguments) that ordered readers got
/// late, because a block before theirs had not started yet.
#[derive(Default)]
struct Held {
    /// When the oldest piece still kept back for each block position arrived.
    waiting: BTreeMap<u32, Instant>,
    /// Every piece that was kept back, for however long.
    pieces: u64,
    longest: Option<Hold>,
}

/// One hold that is over: how long it lasted, the block whose missing start caused it,
/// and what ended it.
struct Hold {
    lasted: Duration,
    block: u32,
    ended_by: HoldEnd,
}

#[derive(Clone, Copy, Debug)]
enum HoldEnd {
    /// The missing block started.
    BlockStart,
    /// The block never started; the words waited until the whole reply was stored.
    StoredReply,
    /// The block never started, and the reply was taken off the display.
    Withdrawn,
}

impl Held {
    fn keep(&mut self, position: u32) {
        self.pieces += 1;
        self.waiting.entry(position).or_insert_with(Instant::now);
    }

    /// The pieces kept back at `positions` wait no longer for `block`'s start.
    fn release(&mut self, positions: impl RangeBounds<u32>, block: u32, ended_by: HoldEnd) {
        self.waiting.retain(|position, since| {
            if !positions.contains(position) {
                return true;
            }
            let lasted = since.elapsed();
            if self
                .longest
                .as_ref()
                .is_none_or(|hold| hold.lasted < lasted)
            {
                self.longest = Some(Hold {
                    lasted,
                    block,
                    ended_by,
                });
            }
            false
        });
    }
}

impl Message {
    /// The position of the block whose deltas name `part`.
    fn position(&self, part: &str) -> Option<u32> {
        self.blocks
            .iter()
            .find_map(|(&at, block)| (block.delta_part.as_deref() == Some(part)).then_some(at))
            .or_else(|| canonical_position(part))
    }

    /// The part that the deltas of the block at `position` name.
    fn delta_part(&self, position: u32) -> Option<PartKey> {
        let part = self.blocks.get(&position)?.delta_part.as_deref()?;
        Some(PartKey::new(part))
    }

    /// The reply is over on this lane. If it kept words back for long, log that once, so a
    /// reply that reached its readers in one piece can be told from one the host sent
    /// that way.
    fn end(mut self, session: &str, mid: &str, ended_by: HoldEnd) {
        self.held.release(.., self.sent, ended_by);
        let Some(hold) = self.held.longest.filter(|hold| hold.lasted > LONG_HOLD) else {
            return;
        };
        tracing::info!(target: "thalamus-harness.display", session, mid,
            pieces = self.held.pieces, longest_ms = hold.lasted.as_millis() as u64,
            waited_for = %format_args!("the start of block {}", hold.block),
            ended_by = ?hold.ended_by,
            "a reply's live words were held back from ordered readers");
    }
}

pub(in crate::runner) struct Seal {
    mid: String,
    parts: Stored,
    orders: Vec<u32>,
    mismatch: bool,
    pending: bool,
    error: Option<String>,
}

/// What the rows of one window write are to the readers of the session's display.
#[derive(Clone, Copy)]
pub(in crate::runner) enum WindowRows {
    /// Rows of the running conversation, whose replies may still be streaming to readers.
    Live,
    /// Rows of the history a session came with, taken in for the first time. With `more`,
    /// the rows after them are stored next.
    History { more: bool },
}

type WindowSeals = Vec<(String, Option<String>, WindowBlocks)>;

impl Ordered {
    pub fn waiting_for_storage(&self, mid: &str) -> bool {
        self.messages.contains_key(mid) || self.pending.contains(mid)
    }

    pub fn tool_order(&self, mid: &str, call: &str) -> Option<u32> {
        let message = self.messages.get(mid)?;
        message
            .blocks
            .range(..message.sent)
            .find_map(|(&order, block)| (block.call.as_deref() == Some(call)).then_some(order))
    }

    pub fn forget(&mut self, mid: &str) {
        if !self.pending.contains(mid) {
            self.end(mid, HoldEnd::StoredReply);
        }
    }

    /// Drop the reply `mid` and answer how many of its blocks were announced.
    fn end(&mut self, mid: &str, ended_by: HoldEnd) -> u32 {
        self.messages.remove(mid).map_or(0, |message| {
            let sent = message.sent;
            message.end(&self.session, mid, ended_by);
            sent
        })
    }
}

impl Seal {
    fn write(&self, tx: &store::Tx<'_>) -> rusqlite::Result<()> {
        if self.pending {
            return Ok(());
        }
        tx.seal_block_orders(&self.mid, &self.orders, &self.parts)
    }
}

impl Runner {
    /// A journal-driven run end can beat its queued display. Allow the live lane to
    /// finish, but do not hold a reader's cursor forever if its barrier was lost.
    pub(in crate::runner) fn expire_ordered_display(
        &self,
        session: &str,
        now: u64,
    ) -> Result<Option<u64>, Error> {
        let (expired, next) = self.store.snapshot(session, |tx| {
            let mut expired = BTreeSet::new();
            let mut next = None;
            for (mid, evidence) in tx.pending_displays()? {
                let owner = tx.mid_owner(&mid)?.map(|(run, _)| run).or(evidence.run);
                let Some(run) = owner else { continue };
                let Some(ended) = tx
                    .run_state::<super::RunRecord>(&run)?
                    .and_then(|run| run.ended_at)
                else {
                    continue;
                };
                let due = ended.saturating_add(60_000);
                if now >= due {
                    expired.insert(mid);
                } else {
                    next = Some(next.map_or(due, |next: u64| next.min(due)));
                }
            }
            Ok((expired, next))
        })?;
        if !expired.is_empty() {
            let count = self.abandon_ordered_display(session, |mid, _| expired.contains(mid))?;
            self.store
                .block_order_display_end_timeouts
                .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(target: "thalamus-harness.display", session, count,
                "the run ended without a display-end confirmation");
        }
        Ok(next)
    }

    /// The caller holds the session lock, so the display lane cannot seal one of these
    /// entries between the decision to abandon it and recording it as unordered.
    pub(in crate::runner) fn abandon_ordered_display(
        &self,
        session: &str,
        select: impl Fn(&str, &PendingDisplay) -> bool,
    ) -> Result<u64, Error> {
        let any = self.store.snapshot(session, |tx| {
            Ok(tx
                .pending_displays()?
                .iter()
                .any(|(mid, evidence)| select(mid, evidence)))
        })?;
        if !any {
            return Ok(0);
        }
        // The display lock is taken before the commit, so no poll sees the abandonment
        // committed before readers are told, and released right after the commit
        // (`Store::write_then`), before anything can take the store again.
        let abandoned = self.store.write_then(
            session,
            |tx| {
                let mut pending = tx.pending_displays()?;
                let abandoned: Vec<_> = pending
                    .iter()
                    .filter(|(mid, evidence)| select(mid, evidence))
                    .map(|(mid, _)| mid.clone())
                    .collect();
                let mut unstored = BTreeSet::new();
                for mid in &abandoned {
                    if let Some(evidence) = pending.remove(mid) {
                        if !evidence.is_stored() {
                            unstored.insert(mid.clone());
                        }
                        evidence.abandon(tx, mid)?;
                    }
                }
                tx.put_pending_displays(pending)?;
                let display = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                Ok((abandoned, unstored, display))
            },
            |(abandoned, unstored, mut display)| {
                if let Some(state) = display.get_mut(session) {
                    state.withdraw_ordered(&abandoned);
                    for mid in &abandoned {
                        state.ordered.pending.remove(mid);
                        if unstored.contains(mid) {
                            state.note_withdrawn(mid);
                        }
                        state.finish_legacy(mid);
                    }
                }
                abandoned
            },
        )?;
        self.store.window_changed(session);
        Ok(abandoned.len() as u64)
    }

    /// Accept the host's barrier after the last block start. It can arrive before or
    /// after the journal write; the second of the two seals the message.
    pub(super) fn finish_ordered_display(
        &self,
        session: &str,
        harness: &str,
        lineage: &str,
        mid: &str,
    ) -> Result<(), &'static str> {
        use super::super::window::unreadable;
        let ((eligible, replies), rows) = self
            .store
            .entries_unlocked(session, |tx| {
                let stored = tx.message_assignment(mid)?.is_some();
                let pending = tx.pending_displays()?.contains_key(mid);
                let eligible = !tx.source_retired(mid)? && (!stored || pending);
                tracing::trace!(target: "thalamus-harness.display", session, mid, stored, pending, eligible,
                    "received the host display end");
                let rows = if eligible && stored {
                    tx.entry_indexes_by_mid(lineage, &[mid])?
                } else {
                    Vec::new()
                };
                Ok(((eligible, tx.replies()?), rows))
            })
            .map_err(unreadable!())?;
        if !eligible {
            return Ok(());
        }
        let codec = store::entry_codec::for_harness(harness).map_err(unreadable!())?;
        let projected = rows.first().filter(|row| row.role == "assistant").map(
            |row| -> Result<Stored, Error> {
                let raw = serde_json::from_str::<Value>(&row.raw)?;
                let cleaning = replies.at(row.ordinal);
                let served =
                    store::harness_content::served_message(codec.profile(), cleaning, &raw)?;
                Ok(block_order::stored(codec.profile(), &served)?)
            },
        );
        self.store
            .write_then(
                session,
                |tx| {
                    let mut pending = tx.pending_displays()?;
                    let evidence = pending.entry(mid.to_owned()).or_default();
                    evidence.ended = true;
                    let mut display = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                    let state = display.get_mut(session).expect("session display state");
                    state
                        .ordered
                        .messages
                        .entry(mid.to_owned())
                        .or_default()
                        .ended = true;
                    let mut publish = None;
                    if let Some(projected) = projected {
                        let (parts, error) = match projected {
                            Ok(parts) => (parts, None),
                            Err(error) => (Vec::new(), Some(error.to_string())),
                        };
                        let seal = state.plan_seal(mid, parts, evidence, error);
                        seal.write(tx)?;
                        pending.remove(mid);
                        publish = Some((display, seal));
                    }
                    tx.put_pending_displays(pending)?;
                    Ok(publish)
                },
                // Seal while the display lock taken before the commit is still held, and
                // release it before anything can take the store again.
                |publish| {
                    if let Some((mut display, seal)) = publish {
                        let state = display.get_mut(session).expect("session display state");
                        let at = state.next_order();
                        state.seal(self, session, harness, seal, at);
                        state.finish_legacy(mid);
                    }
                },
            )
            .map_err(unreadable!())?;
        Ok(())
    }

    /// Keep a poll from passing a committed finish before its announcements reach the
    /// display queue. Hold the display lock only from the last writes through publish,
    /// which happens right after the commit (`Store::write_then`), before anything can
    /// take the store again.
    ///
    /// A reply of a history the runner takes in for the first time ([`WindowRows::History`])
    /// that other rows follow was over before the runner looked, so no display of it can
    /// still end: one never shown here is recorded as having no orders at once, as it would
    /// be a minute after its run ended ([`Self::expire_ordered_display`]). Waiting for that
    /// end would keep an entry for each of thousands of replies in the session's transport
    /// state, which is read and written whole.
    #[track_caller]
    pub(in crate::runner) fn write_sealed_window<T>(
        &self,
        session: &str,
        harness: &str,
        at: Option<u64>,
        rows: WindowRows,
        write: impl FnOnce(&mut store::Tx<'_>) -> rusqlite::Result<(T, WindowSeals)>,
    ) -> Result<T, Error> {
        let Some(at) = at else {
            return self
                .store
                .write(session, |tx| write(tx).map(|(value, _)| value));
        };
        self.store.write_then(
            session,
            |tx| {
                let (written, messages) = write(tx)?;
                let mut publish = None;
                if !messages.is_empty() {
                    let mut display = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                    let state = display.entry(session.to_owned()).or_default();
                    let mut pending = tx.pending_displays()?;
                    let live_runs = tx.live_runs::<super::RunRecord>()?;
                    let active = live_runs.iter().rfind(|run| run.state == "active");
                    let mut able_to_stream = BTreeSet::new();
                    for run in &live_runs {
                        if run.state == "active" || tx.send_can_have_live_reply(&run.send_id)? {
                            able_to_stream.insert(run.run_id.as_str());
                        }
                    }
                    let mut seals = Vec::new();
                    let newest = messages.len() - 1;
                    for (nth, (mid, run, WindowBlocks { parts, error })) in
                        messages.into_iter().enumerate()
                    {
                        // A reply with no transcript owner can still belong to a turn whose
                        // prompt reached the host. Without such a turn or display evidence,
                        // the reply is unordered history and needs neither a seal nor a
                        // pending entry.
                        let live = match &run {
                            Some(id) => able_to_stream.contains(id.as_str()),
                            None => !able_to_stream.is_empty(),
                        };
                        let shown =
                            pending.contains_key(&mid) || state.ordered.messages.contains_key(&mid);
                        if !live && !shown {
                            continue;
                        }
                        let followed = match rows {
                            WindowRows::Live => false,
                            WindowRows::History { more } => more || nth < newest,
                        };
                        if followed && !shown {
                            tx.seal_block_orders(&mid, &[], &parts)?;
                            continue;
                        }
                        let evidence = pending.entry(mid.clone()).or_default();
                        evidence.note_stored(
                            &parts,
                            run.or_else(|| active.map(|run| run.run_id.clone())),
                        );
                        let seal =
                            state.plan_seal(&mid, parts, evidence, error.map(|e| e.to_string()));
                        seal.write(tx)?;
                        if !seal.pending {
                            pending.remove(&mid);
                        }
                        seals.push(seal);
                    }
                    if !seals.is_empty() {
                        tx.put_pending_displays(pending)?;
                        publish = Some((display, seals));
                    }
                }
                Ok((written, publish))
            },
            |(written, publish)| {
                if let Some((mut display, seals)) = publish {
                    let state = display.get_mut(session).expect("session display state");
                    for seal in seals {
                        state.seal(self, session, harness, seal, at);
                    }
                }
                written
            },
        )
    }
}

impl DisplayState {
    pub(super) fn plan_seal(
        &self,
        mid: &str,
        parts: Stored,
        evidence: &PendingDisplay,
        error: Option<String>,
    ) -> Seal {
        let display = self.ordered.messages.get(mid);
        let ended = evidence.ended && display.is_some_and(|display| display.ended);
        let announced = display.map(|message| &message.blocks);
        // A restart may keep the finish but lose the live display. Do not reconcile
        // against a partial replay or make up an identity when the starts are missing.
        let complete = !evidence.lost
            && announced.is_some_and(|blocks| {
                !blocks.is_empty()
                    && evidence.blocks.iter().all(|(order, (kind, call))| {
                        blocks
                            .get(order)
                            .is_some_and(|block| block.kind == kind && &block.call == call)
                    })
            });
        let (orders, mismatch) = if ended && complete && error.is_none() {
            self.reconcile_orders(mid, &parts)
        } else {
            (Vec::new(), false)
        };
        Seal {
            mid: mid.to_owned(),
            parts,
            orders,
            mismatch,
            pending: !ended,
            error,
        }
    }

    fn reconcile_orders(&self, id: &str, parts: &Stored) -> (Vec<u32>, bool) {
        self.ordered.messages.get(id).map_or_else(
            || (block_order::identity(parts.len()).collect(), false),
            |message| {
                block_order::reconcile(&message.blocks, parts, |order| {
                    self.part_at(id, order)?.get("delta")?.as_str()
                })
            },
        )
    }

    /// Note whether `session`'s replies are announced block by block.
    pub(super) fn set_block_order(&mut self, session: &str, on: bool) {
        self.block_order = on;
        if on && self.ordered.session.is_empty() {
            self.ordered.session = session.to_owned();
        }
    }

    pub(super) fn note_message(&mut self, mid: &str) {
        self.ordered.messages.entry(mid.to_owned()).or_default();
    }

    pub(super) fn ordered_start(&mut self, start: &Value) {
        let (Some((id, live)), Some(order)) = (message_id(start), part_order(start)) else {
            return;
        };
        let message = self.ordered.messages.entry(id.to_owned()).or_default();
        message.live = live;
        if message.blocks.contains_key(&order) {
            return;
        }
        message.blocks.insert(order, Block::from_start(start));
        let from = message.sent;
        while message.blocks.contains_key(&message.sent) {
            let Some(next) = message.sent.checked_add(1) else {
                break;
            };
            message.sent = next;
        }
        let through = message.sent;
        message
            .held
            .release(from..through, from, HoldEnd::BlockStart);
        if from == 0 && through != 0 {
            self.ordered.latest_response = Some(id.to_owned());
        }
        for position in from..through {
            let at = self.next_order();
            let block = &self.ordered.messages[id].blocks[&position];
            self.send_ordered(block.frame(id, live, position), Some(at));
            if let Some(whole) = self.whole_at(id, position) {
                self.send_ordered(delta_at(whole, position), Some(at));
            }
        }
    }

    fn part_at(&self, id: &str, position: u32) -> Option<&Value> {
        let message = self.ordered.messages.get(id);
        let part = message
            .and_then(|message| message.delta_part(position))
            .unwrap_or_else(|| PartKey::new(&position.to_string()));
        self.parts
            .get(&(id.to_owned(), part))
            .or_else(|| message?.closing_parts.get(&position))
    }

    fn whole_at(&self, id: &str, position: u32) -> Option<Value> {
        self.part_at(id, position)
            .filter(|part| has_delta(part))
            .cloned()
    }

    pub(super) fn hold_ordered_finish(&mut self, mid: &str) {
        if let Some(message) = self.ordered.messages.get_mut(mid) {
            for ((_, key), part) in self.parts.iter().filter(|((id, _), _)| id == mid) {
                if let Some(order) = message.position(&key.1).filter(|_| has_delta(part)) {
                    message.closing_parts.insert(order, part.clone());
                }
            }
        }
    }

    /// Keep a delta on the legacy lane whether or not its start has arrived. The
    /// ordered lane gets it now only if the dense prefix already includes it. If
    /// not, the coalesced part is replayed when the prefix reaches it.
    pub(super) fn send_delta(&mut self, mut chunk: Value) {
        if !self.block_order {
            let _ = self.sender.send(chunk);
            return;
        }
        let position = message_id(&chunk).and_then(|(id, _)| {
            let part = chunk["part"].as_str()?;
            match self.ordered.messages.get(id) {
                Some(message) => message.position(part),
                None => canonical_position(part),
            }
        });
        let (Some((id, live)), Some(position)) = (message_id(&chunk), position) else {
            let _ = self.sender.send(chunk);
            return;
        };
        if live || !self.ordered.pending.contains(id) {
            let _ = self.sender.send(chunk.clone());
        }
        let message = self.ordered.messages.entry(id.to_owned()).or_default();
        message.live = live;
        if position < message.sent {
            let at = take_order(&mut chunk);
            self.send_ordered(delta_at(chunk, position), at);
        } else {
            message.held.keep(position);
        }
    }

    pub(super) fn send_ordered(&self, mut frame: Value, at: Option<u64>) {
        if let Some(at) = at {
            frame["_order"] = json!(at);
        }
        let _ = self.ordered_sender.send(frame);
    }

    pub(super) fn send_both(&self, frame: Value) {
        let _ = self.sender.send(frame.clone());
        let _ = self.ordered_sender.send(frame);
    }

    pub(super) fn ordered_reset(&mut self, at: u64) {
        let mut announced = false;
        for (mid, message) in std::mem::take(&mut self.ordered.messages) {
            announced |= message.sent != 0;
            message.end(&self.ordered.session, &mid, HoldEnd::Withdrawn);
        }
        if announced {
            self.send_ordered(self.ordered_reset_frame(), Some(at));
        }
    }

    pub(super) fn ordered_replay(&self, live_ids: bool, omit: &BTreeSet<String>) -> Vec<Value> {
        let mut frames = Vec::new();
        for (mid, message) in &self.ordered.messages {
            if !omit.contains(mid) && (!message.live || live_ids) {
                frames.extend(
                    message
                        .blocks
                        .range(..message.sent)
                        .map(|(&position, block)| block.frame(mid, message.live, position)),
                );
            }
        }
        for (mid, message) in &self.ordered.messages {
            if !omit.contains(mid) && (!message.live || live_ids) {
                frames.extend((0..message.sent).filter_map(|position| {
                    self.whole_at(mid, position)
                        .map(|part| delta_at(part, position))
                }));
            }
        }
        frames
    }

    pub(super) fn ordered_rekey(&mut self, live: &str, mid: &str, at: u64) {
        let Some(mut message) = self.ordered.messages.remove(live) else {
            return;
        };
        message.live = false;
        for (&position, block) in message.blocks.range(..message.sent) {
            let mut start = block.frame(mid, false, position);
            start["_plain"] = json!(true);
            self.send_ordered(start, Some(at));
        }
        for position in 0..message.sent {
            if let Some(mut part) = self.whole_at(live, position) {
                part.as_object_mut()
                    .expect("display frame")
                    .remove("live_id");
                part["mid"] = json!(mid);
                part["_plain"] = json!(true);
                self.send_ordered(delta_at(part, position), Some(at));
            }
        }
        self.ordered.messages.insert(mid.to_owned(), message);
    }

    pub(in crate::runner) fn seal(
        &mut self,
        runner: &Runner,
        session: &str,
        harness: &str,
        seal: Seal,
        at: u64,
    ) {
        let Seal {
            mid,
            parts,
            orders,
            mismatch,
            pending,
            error,
        } = seal;
        tracing::trace!(target: "thalamus-harness.display", session, mid, pending, mismatch,
            blocks = parts.len(), ?orders, "resolved the reply's block order");
        if pending {
            self.ordered.pending.insert(mid);
            return;
        }
        self.ordered.pending.remove(&mid);
        if mismatch {
            runner.block_order_mismatch(session, &mid, harness);
        } else if let Some(error) = error {
            tracing::warn!(target: "thalamus-harness.display", session, mid, %error,
                "could not project the stored blocks; omitting part_orders");
        }
        let (sent, announced) = self
            .ordered
            .messages
            .get(&mid)
            .map_or((0, None), |message| (message.sent, Some(&message.blocks)));
        let mut frames = Vec::new();
        for ((_, block), position) in parts.iter().zip(orders) {
            if position >= sent {
                frames.push(block.frame(&mid, false, position));
                // Words held for a position go with the stored part only when the
                // position is the part's own: an announced block it matched, or the
                // identity a message with no unmatched part keeps. A fresh order's
                // number is not a host position.
                let own =
                    announced.is_some_and(|blocks| blocks.contains_key(&position)) || !mismatch;
                if let Some(whole) = self
                    .whole_at(&mid, position)
                    .filter(|whole| own && held_for(whole, block))
                {
                    frames.push(delta_at(whole, position));
                }
            }
        }
        for frame in frames {
            self.send_ordered(frame, Some(at));
        }
        self.ordered.end(&mid, HoldEnd::StoredReply);
        self.send_ordered(json!({"type":"_block_order_sealed", "mid":mid}), Some(at));
    }

    /// Withdraw ordered messages that will never be stored (their run ended): readers
    /// drop their announcements, and a held finish no longer waits for a seal.
    pub(super) fn withdraw_ordered(&mut self, mids: &[String]) {
        let mut announced = false;
        for mid in mids {
            announced |= self.ordered.end(mid, HoldEnd::Withdrawn) != 0;
        }
        if announced {
            let at = self.next_order();
            self.send_ordered(
                json!({"type":"display_reset", "_stored_frames":[]}),
                Some(at),
            );
            for mid in mids {
                self.send_ordered(json!({"type":"_block_order_sealed", "mid":mid}), Some(at));
            }
        }
    }
}

/// Whether held words fit the block: words of its kind and, for a call, its call id.
fn held_for(whole: &Value, block: &Block) -> bool {
    match whole["type"].as_str() {
        Some("text_delta") => block.kind == block_kinds::TEXT,
        Some("reasoning_delta") => block.kind == block_kinds::REASONING,
        Some("tool_input_delta") => {
            block.kind == block_kinds::TOOL_CALL
                && block
                    .call
                    .as_deref()
                    .is_none_or(|call| whole["tool_call_id"] == call)
        }
        _ => false,
    }
}

impl DisplayState {
    /// A reset of the ordered lane, carrying the stored step's announcements as they
    /// stood when the reset was made (`Ordered::reset_blocks`).
    pub(super) fn ordered_reset_frame(&self) -> Value {
        json!({"type":"display_reset", "_stored_frames": self.ordered.reset_blocks})
    }
}

fn has_delta(part: &Value) -> bool {
    part["delta"]
        .as_str()
        .is_some_and(|delta| !delta.is_empty())
}

fn message_id(frame: &Value) -> Option<(&str, bool)> {
    match (frame["mid"].as_str(), frame["live_id"].as_str()) {
        (Some(mid), None) => Some((mid, false)),
        (None, Some(live)) if cortexkit_role_llm_runner::live::validate_live_id(live).is_ok() => {
            Some((live, true))
        }
        _ => None,
    }
}

/// The position that a block start names.
fn part_order(frame: &Value) -> Option<u32> {
    canonical_position(frame["part"].as_str()?)
}

fn canonical_position(part: &str) -> Option<u32> {
    let order: u32 = part.parse().ok()?;
    (order.to_string() == part).then_some(order)
}

pub(super) fn descriptor(frame: &Value) -> Option<(&str, u32, String, Option<String>)> {
    let (id, _) = message_id(frame)?;
    let block = Block::from_start(frame);
    Some((id, part_order(frame)?, block.kind.to_owned(), block.call))
}

fn delta_at(mut part: Value, position: u32) -> Value {
    part["order"] = json!(position);
    part
}
