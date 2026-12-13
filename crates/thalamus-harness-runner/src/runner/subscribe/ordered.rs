//! Opted-in display has its own queue: starts and held chunks must not change the
//! legacy queue's ordering or make a reader on it lag.

use super::{take_order, DisplayState, Error, Runner};
use crate::runner::{
    block_order::{self, Block, Stored, WindowBlocks},
    store,
};
use cortexkit_role_llm_runner::live::block_kinds;
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct PartKey(Option<u32>, pub String);

impl PartKey {
    pub fn new(part: &str) -> Self {
        Self(part.parse().ok(), part.to_owned())
    }
}

#[derive(Default)]
pub(super) struct Ordered {
    messages: BTreeMap<String, Message>,
    /// Pi replies stored before `message_started` linked their live id, with the orders
    /// already written for them when the one live reply matched every stored part.
    pub pending: BTreeMap<String, (Stored, Option<Vec<u32>>)>,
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
    blocks: BTreeMap<u32, Block>,
    sent: u32,
    closing_parts: BTreeMap<u32, Value>,
}

pub(in crate::runner) struct Seal {
    mid: String,
    parts: Stored,
    orders: Vec<u32>,
    mismatch: bool,
    pending: bool,
    /// Whether `orders` go in the row now: false for a pending seal no live reply
    /// matched, and for a link whose orders were written at first storage.
    write: bool,
    error: Option<String>,
}

type WindowSeals = Vec<(String, WindowBlocks)>;

impl Ordered {
    pub fn waiting_for_storage(&self, mid: &str) -> bool {
        self.messages.contains_key(mid) || self.pending.contains_key(mid)
    }

    pub fn tool_order(&self, mid: &str, call: &str) -> Option<u32> {
        let message = self.messages.get(mid)?;
        message
            .blocks
            .range(..message.sent)
            .find_map(|(&order, block)| (block.call.as_deref() == Some(call)).then_some(order))
    }

    pub fn forget(&mut self, mid: &str) {
        self.messages.remove(mid);
    }

    /// Stored replies whose orders wait for their live id's link: no row is written for
    /// them yet, so nothing may serve or announce an order for them.
    pub fn unlinked(&self) -> impl Iterator<Item = &String> {
        self.pending
            .iter()
            .filter(|(_, (_, written))| written.is_none())
            .map(|(mid, _)| mid)
    }

    fn unnamed(&self) -> bool {
        self.messages.values().any(|message| message.live)
    }
}

impl Seal {
    pub(super) fn write(&mut self, tx: &store::Tx<'_>) {
        if !self.write {
            return;
        }
        if let Err(error) = tx.seal_block_orders(&self.mid, &self.orders, &self.parts) {
            self.orders = block_order::identity(self.parts.len()).collect();
            self.error.get_or_insert_with(|| error.to_string());
        }
    }
}

impl Runner {
    /// Keep a poll from passing a committed finish before its announcements reach the
    /// display queue. Hold the display lock only from the last writes through publish.
    #[track_caller]
    pub(in crate::runner) fn write_sealed_window<T>(
        &self,
        session: &str,
        harness: &str,
        at: Option<u64>,
        write: impl FnOnce(&mut store::Tx<'_>) -> rusqlite::Result<(T, WindowSeals)>,
    ) -> Result<T, Error> {
        let Some(at) = at else {
            return self
                .store
                .write(session, |tx| write(tx).map(|(value, _)| value));
        };
        let mut publish = None;
        let written = self.store.write(session, |tx| {
            let (written, messages) = write(tx)?;
            if !messages.is_empty() {
                let mut display = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                let state = display.entry(session.to_owned()).or_default();
                let mut seals = Vec::new();
                for (mid, WindowBlocks { parts, error }) in messages {
                    let mut seal = if let Some(error) = error {
                        Seal {
                            mid,
                            orders: block_order::identity(parts.len()).collect(),
                            parts,
                            pending: false,
                            mismatch: false,
                            write: true,
                            error: Some(error.to_string()),
                        }
                    } else {
                        state.plan_seal(&mid, parts)
                    };
                    seal.write(tx);
                    seals.push(seal);
                }
                publish = Some((display, seals));
            }
            Ok(written)
        })?;
        if let Some((mut display, seals)) = publish {
            let state = display.get_mut(session).expect("session display state");
            for seal in seals {
                state.seal(self, session, harness, seal, at);
            }
        }
        Ok(written)
    }
}

impl DisplayState {
    fn plan_seal(&self, mid: &str, parts: Stored) -> Seal {
        if self.ordered.messages.contains_key(mid) || !self.ordered.unnamed() {
            let (orders, mismatch) = self.reconcile_orders(mid, &parts);
            return Seal {
                mid: mid.to_owned(),
                parts,
                orders,
                mismatch,
                pending: false,
                write: true,
                error: None,
            };
        }
        // Stored before Pi linked its live id. Pi streams one reply at a time, so when
        // exactly one live reply accounts for every stored part, those orders are final
        // now. Otherwise nothing is written until the link names the reply.
        let mut live = self.ordered.messages.iter().filter(|(_, m)| m.live);
        let matched = match (live.next(), live.next()) {
            (Some((id, _)), None) => {
                let (orders, mismatch) = self.reconcile_orders(id, &parts);
                (!mismatch).then_some(orders)
            }
            _ => None,
        };
        Seal {
            mid: mid.to_owned(),
            parts,
            write: matched.is_some(),
            orders: matched.unwrap_or_default(),
            mismatch: false,
            pending: true,
            error: None,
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

    pub(super) fn release_unmatched_seals(
        &mut self,
        runner: &Runner,
        session: &str,
        harness: &str,
    ) {
        if self.ordered.unnamed() {
            return;
        }
        for (mid, (parts, written)) in std::mem::take(&mut self.ordered.pending) {
            let seal = match written {
                Some(orders) => Seal {
                    mid,
                    parts,
                    orders,
                    mismatch: false,
                    pending: false,
                    write: false,
                    error: None,
                },
                None => self.plan_seal(&mid, parts),
            };
            let at = self.next_order();
            self.seal(runner, session, harness, seal, at);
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
        self.parts
            .get(&(id.to_owned(), PartKey::new(&position.to_string())))
            .or_else(|| self.ordered.messages.get(id)?.closing_parts.get(&position))
    }

    fn whole_at(&self, id: &str, position: u32) -> Option<Value> {
        self.part_at(id, position)
            .filter(|part| has_delta(part))
            .cloned()
    }

    pub(super) fn hold_ordered_finish(&mut self, mid: &str) {
        if let Some(message) = self.ordered.messages.get_mut(mid) {
            for ((_, key), part) in self.parts.iter().filter(|((id, _), _)| id == mid) {
                if let Some(order) = key.0.filter(|_| has_delta(part)) {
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
        let _ = self.sender.send(chunk.clone());
        let (Some((id, live)), Some(position)) = (message_id(&chunk), part_order(&chunk)) else {
            return;
        };
        let message = self.ordered.messages.entry(id.to_owned()).or_default();
        message.live = live;
        if position < message.sent {
            let at = take_order(&mut chunk);
            self.send_ordered(delta_at(chunk, position), at);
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
        if std::mem::take(&mut self.ordered.messages)
            .values()
            .any(|message| message.sent != 0)
        {
            self.send_ordered(self.ordered_reset_frame(), Some(at));
        }
    }

    pub(super) fn ordered_replay(&self, live_ids: bool) -> Vec<Value> {
        let mut frames = Vec::new();
        for (mid, message) in &self.ordered.messages {
            if !message.live || live_ids {
                frames.extend(
                    message
                        .blocks
                        .range(..message.sent)
                        .map(|(&position, block)| block.frame(mid, message.live, position)),
                );
            }
        }
        for (mid, message) in &self.ordered.messages {
            if !message.live || live_ids {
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

    pub(super) fn plan_rekey_seal(&self, live: &str, mid: &str) -> Option<Seal> {
        let (parts, written) = self.ordered.pending.get(mid)?.clone();
        // Orders written at first storage are final; the link only announces them.
        let (orders, mismatch, write) = match written {
            Some(orders) => (orders, false, false),
            None => {
                let (orders, mismatch) = self.reconcile_orders(live, &parts);
                (orders, mismatch, true)
            }
        };
        Some(Seal {
            mid: mid.to_owned(),
            parts,
            orders,
            mismatch,
            pending: false,
            write,
            error: None,
        })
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
            write,
            error,
        } = seal;
        if pending {
            self.ordered
                .pending
                .insert(mid, (parts, write.then_some(orders)));
            return;
        }
        self.ordered.pending.remove(&mid);
        if mismatch {
            runner.block_order_mismatch(session, &mid, harness);
        } else if let Some(error) = error {
            tracing::warn!(target: "thalamus-harness.display", session, mid, %error,
                "could not record block order; serving stored order");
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
        self.ordered.messages.remove(&mid);
        self.send_ordered(json!({"type":"_block_order_sealed", "mid":mid}), Some(at));
    }

    /// Withdraw ordered messages that will never be stored (their run ended): readers
    /// drop their announcements, and a held finish no longer waits for a seal.
    pub(super) fn withdraw_ordered(&mut self, mids: &[String]) {
        let mut announced = false;
        for mid in mids {
            if let Some(message) = self.ordered.messages.remove(mid) {
                announced |= message.sent != 0;
            }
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

fn part_order(frame: &Value) -> Option<u32> {
    let part = frame["part"].as_str()?;
    let order: u32 = part.parse().ok()?;
    (order.to_string() == part).then_some(order)
}

fn delta_at(mut part: Value, position: u32) -> Value {
    part["order"] = json!(position);
    part
}
