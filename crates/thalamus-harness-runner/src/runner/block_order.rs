//! Reconcile live block positions with the top-level parts the transcript kept.

use super::{store, Runner, SessionRecord};
use crate::sqlite_integer::sql_i64;
use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine as _};
use cortexkit_role_llm_runner::{
    display::{self, DisplayPart},
    live::block_kinds,
    read::{PartOrder, ReadMessage},
};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::Ordering,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Block {
    pub kind: &'static str,
    pub call: Option<String>,
    pub name: Option<String>,
    /// The part that the block's live deltas name, where that isn't the block's position.
    pub delta_part: Option<String>,
    words: Option<String>,
}

/// Kind, call id and a digest of the exact display text, in stored part order.
/// The tuple keeps the row small and does not retain the message's words.
#[derive(Deserialize, Serialize, PartialEq, Eq)]
struct PartSignature(String, Option<String>, Option<String>);

impl PartSignature {
    fn of(block: &Block) -> Self {
        Self(
            block.kind.to_owned(),
            block.call.clone(),
            block
                .words
                .as_ref()
                .map(|text| STANDARD_NO_PAD.encode(Sha256::digest(text))),
        )
    }
}

impl Block {
    pub fn from_start(start: &Value) -> Self {
        let kind = match start["block"].as_str() {
            Some(block_kinds::TEXT) => block_kinds::TEXT,
            Some(block_kinds::REASONING) => block_kinds::REASONING,
            Some(block_kinds::TOOL_CALL) => block_kinds::TOOL_CALL,
            Some(block_kinds::TOOL_RESULT) => block_kinds::TOOL_RESULT,
            Some(block_kinds::FILE) => block_kinds::FILE,
            _ => block_kinds::OTHER,
        };
        let tool_field = |field: &str| {
            (kind == block_kinds::TOOL_CALL)
                .then(|| start[field].as_str().map(str::to_owned))
                .flatten()
        };
        Self {
            kind,
            call: tool_field("tool_call_id"),
            name: tool_field("name"),
            delta_part: start["delta_part"].as_str().map(str::to_owned),
            words: None,
        }
    }

    pub fn frame(&self, id: &str, live: bool, order: u32) -> Value {
        let mut frame = json!({"type":"block_started", "kind":self.kind, "order":order});
        frame[if live { "live_id" } else { "mid" }] = json!(id);
        if let Some(call) = self
            .call
            .as_ref()
            .filter(|_| self.kind == block_kinds::TOOL_CALL)
        {
            frame["tool_call_id"] = json!(call);
        }
        if let Some(name) = &self.name {
            frame["name"] = json!(name);
        }
        frame
    }

    fn matches(&self, stored: &Self) -> bool {
        self.kind == stored.kind
            && self
                .call
                .as_ref()
                .is_none_or(|id| stored.call.as_ref() == Some(id))
    }
}

pub(super) fn project(
    profile: &str,
    message: &Value,
    limits: Option<&display::Limits>,
) -> Result<display::DisplayRow, display::ProjectionError> {
    match profile {
        crate::compaction::PI_SERIALIZER_PROFILE => display::pi(message, limits),
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE => display::opencode_v2(message, limits),
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE => {
            display::anthropic_messages(message, limits)
        }
        crate::compaction::GEMINI_SERIALIZER_PROFILE => {
            store::entry_codec::gemini_display_row(message, limits)
        }
        _ => display::opencode_aisdk(message, limits),
    }
}

pub(super) type Stored = Vec<(String, Block)>;

#[cfg(test)]
thread_local! {
    pub(super) static PROJECTIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub(super) fn stored(profile: &str, message: &Value) -> Result<Stored, display::ProjectionError> {
    #[cfg(test)]
    PROJECTIONS.set(PROJECTIONS.get() + 1);
    let row = project(profile, message, Some(&display::Limits::new(0, 0, 0)))?;
    let mut parts = Vec::new();
    for part in row.parts {
        let key = part.part();
        // A projected call and its inline result share one stored part.
        if parts
            .last()
            .is_some_and(|(previous, _): &(String, Block)| previous == key)
        {
            continue;
        }
        let key = key.to_owned();
        let (kind, call, name, words) = match part {
            DisplayPart::Text(part) => (block_kinds::TEXT, None, None, Some(part.text)),
            DisplayPart::Reasoning(part) => (block_kinds::REASONING, None, None, Some(part.text)),
            DisplayPart::ToolCall(call) => (
                block_kinds::TOOL_CALL,
                Some(call.tool_call_id),
                Some(call.name),
                None,
            ),
            DisplayPart::ToolResult(result) => (
                block_kinds::TOOL_RESULT,
                Some(result.tool_call_id),
                None,
                None,
            ),
            DisplayPart::File(_) => (block_kinds::FILE, None, None, None),
            _ => (block_kinds::OTHER, None, None, None),
        };
        parts.push((
            key,
            Block {
                kind,
                call,
                name,
                delta_part: None,
                words,
            },
        ));
    }
    Ok(parts)
}

pub(super) struct WindowBlocks {
    pub parts: Stored,
    pub error: Option<display::ProjectionError>,
}

impl WindowBlocks {
    pub fn from_entry(entry: &store::entry_codec::DecodedEntry<'_>, served: &Value) -> Self {
        match stored(entry.codec.profile(), served) {
            Ok(parts) => Self { parts, error: None },
            Err(error) => Self {
                parts: entry
                    .native_parts
                    .iter()
                    .flatten()
                    .map(|part| {
                        (
                            part.id.clone(),
                            Block {
                                kind: block_kinds::OTHER,
                                call: None,
                                name: None,
                                delta_part: None,
                                words: None,
                            },
                        )
                    })
                    .collect(),
                error: Some(error),
            },
        }
    }
}

pub(super) struct ReadOrders {
    profile: &'static str,
    rows: BTreeMap<String, OrderRow>,
    pending: BTreeSet<String>,
}

pub(super) const PENDING_DISPLAY: &str = "block_order_pending";

/// What the host has announced but the runner has not sealed. Keep the descriptors
/// across restart so a finish alone cannot seal against a truncated display replay.
/// Streamed words stay in the display cache, not in the store.
#[derive(Default, Deserialize, Serialize)]
pub(super) struct PendingDisplay {
    pub blocks: BTreeMap<u32, (String, Option<String>)>,
    pub ended: bool,
    #[serde(default)]
    pub lost: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stored: Option<Vec<PartSignature>>,
}

pub(super) type PendingDisplays = BTreeMap<String, PendingDisplay>;

impl PendingDisplay {
    pub(super) fn is_stored(&self) -> bool {
        self.stored.is_some()
    }

    pub(super) fn for_run(run: Option<String>) -> Self {
        Self {
            run,
            ..Self::default()
        }
    }

    pub(super) fn note_stored(&mut self, parts: &Stored, run: Option<String>) {
        self.stored = Some(signature(parts));
        self.run = run.or_else(|| self.run.take());
    }

    pub(super) fn abandon(&self, tx: &store::Tx<'_>, mid: &str) -> rusqlite::Result<()> {
        if let Some(parts) = &self.stored {
            if tx.message_assignment(mid)?.is_some() {
                tx.put_block_orders(mid, &[], parts)?;
            }
        }
        Ok(())
    }
}

impl store::Tx<'_> {
    /// Like `session.head`, treat a pending run as live once its prompt may be
    /// at the host. A send still waiting in the delivery ledger cannot stream.
    pub(super) fn send_can_have_live_reply(&self, send_id: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_send s JOIN harness_delivery d
             ON d.id=json_extract(s.record,'$.delivery_id')
             WHERE s.session_ref=?1 AND s.send_id=?2
             AND d.state IN ('handed_to_host','landed','outcome_unknown'))",
            params![self.session_ref, send_id],
            |row| row.get(0),
        )
    }

    pub(super) fn pending_displays(&self) -> rusqlite::Result<PendingDisplays> {
        let (_, mut transport) = self.transport()?;
        let Some(pending) = transport
            .as_object_mut()
            .and_then(|state| state.remove(PENDING_DISPLAY))
        else {
            return Ok(BTreeMap::new());
        };
        serde_json::from_value(pending)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    }

    pub(super) fn put_pending_displays(&self, pending: PendingDisplays) -> rusqlite::Result<()> {
        let (_, mut transport) = self.transport()?;
        if pending.is_empty() {
            if let Some(state) = transport.as_object_mut() {
                state.remove(PENDING_DISPLAY);
            }
        } else {
            transport[PENDING_DISPLAY] = serde_json::to_value(pending)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        }
        self.put_transport(&transport)?;
        Ok(())
    }
}

pub(super) fn identity(len: usize) -> impl Iterator<Item = u32> {
    (0..len).map(|pos| u32::try_from(pos).expect("message part count fits in u32"))
}

/// When every stored part sits at its own position among the announced blocks (or no
/// block was announced there), the orders are the identity. Otherwise each stored part
/// that matches an announced block keeps that block's order ([`assign`]): a call by its
/// id, other parts by kind, preferring an exact match to the words already streamed and
/// otherwise the first remaining candidate by position.
pub(super) fn reconcile<'a>(
    live: &BTreeMap<u32, Block>,
    stored: &Stored,
    live_words: impl Fn(u32) -> Option<&'a str>,
) -> (Vec<u32>, bool) {
    let len = stored.len();
    if live.len() <= len
        && stored
            .iter()
            .zip(identity(len))
            .all(|((_, block), order)| live.get(&order).is_none_or(|live| live.matches(block)))
        && live
            .last_key_value()
            .is_none_or(|(last, _)| (*last as usize) < len)
    {
        return (identity(len).collect(), false);
    }
    let known: Vec<u32> = live.keys().copied().collect();
    assign(
        len,
        &known,
        |index| {
            let block = &stored[index].1;
            let call = block.call.as_ref()?;
            live.iter().find_map(|(&order, live)| {
                (live.kind == block.kind && live.call.as_ref() == Some(call)).then_some(order)
            })
        },
        |index, order| {
            let block = &stored[index].1;
            live[&order].matches(block).then(|| {
                block
                    .words
                    .as_deref()
                    .is_some_and(|words| live_words(order).unwrap_or("") == words)
            })
        },
    )
}

/// The one rule for giving stored parts orders against the orders already given to
/// blocks (`known`, ascending): the blocks announced live, or the parts of the body
/// sealed before a rewrite. `forced(index)` is the order a part's call id ties it to.
/// `fit(index, order)` is `Some(true)` for an exact match, `Some(false)` for a match by
/// kind alone and `None` for none.
///
/// Every forced match holds. Each other part takes, between the matches around it, its
/// first exact candidate or else its first candidate by position. A part with no match
/// after every match gets a fresh order above the highest known one. A part with no
/// match before a match, or forced matches out of ascending order, can't be given orders
/// that agree with what was announced: the message then has none (an empty list, with
/// the flag set). The flag says whether any part went unmatched.
fn assign(
    len: usize,
    known: &[u32],
    forced: impl Fn(usize) -> Option<u32>,
    fit: impl Fn(usize, u32) -> Option<bool>,
) -> (Vec<u32>, bool) {
    let forced: Vec<Option<u32>> = (0..len).map(forced).collect();
    let tied: Vec<u32> = forced.iter().flatten().copied().collect();
    if !tied.windows(2).all(|pair| pair[0] < pair[1]) {
        return (Vec::new(), true);
    }
    let mut floor: Option<u32> = None;
    let mut matched: Vec<Option<u32>> = Vec::with_capacity(len);
    for index in 0..len {
        let pick = forced[index].or_else(|| {
            let ceiling = forced[index + 1..].iter().flatten().next().copied();
            let mut first = None;
            for &order in known.iter().filter(|&&order| {
                floor.is_none_or(|floor| order > floor) && ceiling.is_none_or(|top| order < top)
            }) {
                match fit(index, order) {
                    Some(true) => return Some(order),
                    Some(false) => {
                        first.get_or_insert(order);
                    }
                    None => {}
                }
            }
            first
        });
        if pick.is_some() {
            floor = pick;
        }
        matched.push(pick);
    }
    let unmatched = matched.iter().any(Option::is_none);
    if matched
        .iter()
        .rposition(Option::is_some)
        .is_some_and(|last| matched[..last].iter().any(Option::is_none))
    {
        return (Vec::new(), true);
    }
    let mut fresh = known.last().map_or(0, |highest| highest.saturating_add(1));
    let orders = matched
        .into_iter()
        .map(|order| {
            order.unwrap_or_else(|| {
                let order = fresh;
                fresh = fresh.saturating_add(1);
                order
            })
        })
        .collect();
    (orders, unmatched)
}

/// A rewrite, or a row an older build left stale, matched against the previously sealed
/// body: same kind, same call id, and for text and reasoning the same text digest. A
/// call is tied to the old part with its id.
///
/// When the kinds and calls are the same one by one, only words changed (Antigravity
/// writes a reply's last line break after the reply is finished), and every part keeps
/// its order.
fn match_signature(prior: &[(PartSignature, u32)], next: &[PartSignature]) -> (Vec<u32>, bool) {
    if prior.len() == next.len()
        && prior
            .iter()
            .zip(next)
            .all(|((old, _), new)| old.0 == new.0 && old.1 == new.1)
    {
        return (prior.iter().map(|(_, order)| *order).collect(), false);
    }
    let known: Vec<u32> = prior.iter().map(|(_, order)| *order).collect();
    assign(
        next.len(),
        &known,
        |index| {
            let part = &next[index];
            part.1.as_ref()?;
            prior
                .iter()
                .find_map(|(old, order)| (old.0 == part.0 && old.1 == part.1).then_some(*order))
        },
        |index, order| {
            prior
                .iter()
                .find(|(_, known)| *known == order)
                .and_then(|(old, _)| (*old == next[index]).then_some(true))
        },
    )
}

/// A stored row as written: orders paired with the signature of the body they were
/// given for; a message with no orders (an empty order list); or a row no reader
/// can trust.
enum Row {
    Paired(Vec<(PartSignature, u32)>),
    Unordered(Vec<PartSignature>),
    Untrusted,
}

fn parse_row(orders: &str, signature: &str) -> Row {
    let (Ok(orders), Ok(parts)) = (
        serde_json::from_str::<Vec<u32>>(orders),
        serde_json::from_str::<Vec<PartSignature>>(signature),
    ) else {
        return Row::Untrusted;
    };
    if orders.is_empty() {
        return Row::Unordered(parts);
    }
    if orders.len() != parts.len() || !orders.windows(2).all(|pair| pair[0] < pair[1]) {
        return Row::Untrusted;
    }
    Row::Paired(parts.into_iter().zip(orders).collect())
}

/// A message's row as stored: its orders and the signature of the body they were for.
pub(super) type OrderRow = (String, String);

/// The orders a stored message's parts are served with, from its row, checked against
/// the body as stored now. Reads, the attach and reset snapshots and `tool_started` all
/// use this one resolver, so they never disagree. `None` serves no orders: the message
/// could not be given orders that agree with what was announced. The flag is set when
/// the row's parts aren't this body's.
pub(super) fn resolve(row: Option<&OrderRow>, parts: &Stored) -> (Option<Vec<u32>>, bool) {
    let Some((orders, recorded)) = row else {
        // A message without a seal has no announced orders to serve.
        return (None, false);
    };
    let current = signature(parts);
    match parse_row(orders, recorded) {
        Row::Paired(prior) => {
            if prior.len() == current.len()
                && prior.iter().zip(&current).all(|((old, _), new)| old == new)
            {
                return (
                    Some(prior.into_iter().map(|(_, order)| order).collect()),
                    false,
                );
            }
            // The body changed after the row was written. Changed words alone cost no part its
            // order, so they aren't worth a warning at every read.
            let (orders, mismatch) = match_signature(&prior, &current);
            (
                (current.is_empty() || !orders.is_empty()).then_some(orders),
                mismatch,
            )
        }
        Row::Unordered(prior) => (None, prior != current),
        Row::Untrusted => (Some(identity(parts.len()).collect()), true),
    }
}

impl store::Tx<'_> {
    fn block_orders_in_page(
        &self,
        lineage: &str,
        first: u64,
        last: u64,
    ) -> rusqlite::Result<BTreeMap<String, OrderRow>> {
        self.tx
            .prepare(
                "SELECT entry.mid, blocks.orders, blocks.signature FROM harness_runner_entry entry
             JOIN thalamus_block_order blocks USING(session_ref, mid)
             WHERE entry.session_ref=?1 AND entry.lineage=?2 AND entry.ordinal BETWEEN ?3 AND ?4",
            )?
            .query_map(
                params![self.session_ref, lineage, sql_i64(first)?, sql_i64(last)?],
                |row| Ok((row.get(0)?, (row.get(1)?, row.get(2)?))),
            )?
            .collect()
    }

    pub(super) fn block_order_row(&self, mid: &str) -> rusqlite::Result<Option<OrderRow>> {
        self.tx
            .prepare_cached(
                "SELECT orders, signature FROM thalamus_block_order WHERE session_ref=?1 AND mid=?2",
            )?
            .query_row(params![self.session_ref, mid], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()
    }

    #[cfg(test)]
    pub(super) fn block_orders(&self, mid: &str) -> rusqlite::Result<Option<Vec<u32>>> {
        self.tx
            .query_row(
                "SELECT orders FROM thalamus_block_order WHERE session_ref=?1 AND mid=?2",
                params![self.session_ref, mid],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|orders| serde_json::from_str(&orders).map_err(|_| rusqlite::Error::InvalidQuery))
            .transpose()
    }

    pub(super) fn seal_block_orders(
        &self,
        mid: &str,
        orders: &[u32],
        parts: &Stored,
    ) -> rusqlite::Result<()> {
        self.put_block_orders(mid, orders, &signature(parts))
    }

    fn put_block_orders(
        &self,
        mid: &str,
        orders: &[u32],
        parts: &[PartSignature],
    ) -> rusqlite::Result<()> {
        let orders = serde_json::to_string(orders).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let parts = serde_json::to_string(parts).map_err(|_| rusqlite::Error::InvalidQuery)?;
        self.tx.execute(
            "INSERT INTO thalamus_block_order(session_ref,mid,orders,signature)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(session_ref,mid) DO UPDATE SET orders=excluded.orders,signature=excluded.signature
             WHERE orders IS NOT excluded.orders OR signature IS NOT excluded.signature",
            params![self.session_ref, mid, orders, parts],
        )?;
        Ok(())
    }

    /// Reconcile against the previously sealed body, not the live display cache.
    /// A cut can leave the row without an entry until the host sends the same id again.
    pub(super) fn rewrite_block_orders(
        &self,
        mid: &str,
        profile: &'static str,
        body: &Value,
    ) -> rusqlite::Result<()> {
        let Some((orders, prior)) = self.block_order_row(mid)? else {
            return Ok(());
        };
        let parts = stored(profile, body);
        let next = parts.as_ref().map(signature).unwrap_or_default();
        let (orders, mismatch) = match (parts.is_ok(), parse_row(&orders, &prior)) {
            (true, Row::Paired(prior)) => match_signature(&prior, &next),
            // A message that had no orders keeps having none.
            (true, Row::Unordered(_)) => (Vec::new(), false),
            _ => (identity(next.len()).collect(), true),
        };
        if mismatch {
            self.note_block_order_mismatch(mid, profile);
        }
        self.put_block_orders(mid, &orders, &next)
    }

    pub(super) fn has_block_orders(&self, mid: &str) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM thalamus_block_order WHERE session_ref=?1 AND mid=?2)",
            )?
            .query_row(params![self.session_ref, mid], |row| row.get(0))
    }
}

fn signature(parts: &Stored) -> Vec<PartSignature> {
    parts
        .iter()
        .map(|(_, block)| PartSignature::of(block))
        .collect()
}

impl Runner {
    /// Turns block order on or off for this runner alone, as though every host that can
    /// declare it did or none did. Tests only.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_block_order_for_test(&self, on: bool) {
        *self
            .block_order_for_test
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(on);
    }

    pub fn block_order_on(&self, harness: &str) -> bool {
        // A person's own app shows its replies itself, so no stored reply waits for a display.
        if self.mode == super::RunnerMode::Personal {
            return false;
        }
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(enabled) = *self
            .block_order_for_test
            .lock()
            .unwrap_or_else(|p| p.into_inner())
        {
            return super::block_order_declared(harness, enabled);
        }
        super::declares_group(harness, super::groups::BLOCK_ORDER)
    }

    pub fn block_order_mismatches(&self) -> u64 {
        self.store.block_order_mismatches.load(Ordering::Relaxed)
    }

    pub fn block_order_display_end_timeouts(&self) -> u64 {
        self.store
            .block_order_display_end_timeouts
            .load(Ordering::Relaxed)
    }

    pub(super) fn block_order_mismatch(&self, session: &str, mid: &str, harness: &str) {
        self.store.block_order_mismatch(session, mid, harness);
    }

    pub(super) fn read_block_order_page(
        &self,
        reference: &str,
        session: &SessionRecord,
        ordinals: &[u64],
        display_facts: bool,
    ) -> Option<ReadOrders> {
        if !display_facts || !self.block_order_on(&session.harness) {
            return None;
        }
        let (&first, &last) = ordinals.iter().min().zip(ordinals.iter().max())?;
        let codec = match store::entry_codec::for_session(session) {
            Ok(codec) => codec,
            Err(error) => {
                tracing::warn!(target: "thalamus-harness.display", session = reference, %error,
                    "cannot project stored block orders without an entry codec");
                return None;
            }
        };
        let rows = self.store.snapshot(reference, |tx| {
            Ok((
                tx.block_orders_in_page(&session.lineage, first, last)?,
                tx.pending_displays()?.into_keys().collect(),
            ))
        });
        let (rows, pending) = rows
            .map_err(|error| {
                tracing::warn!(target: "thalamus-harness.display", session = reference, %error,
                "could not load block order rows; omitting part_orders");
            })
            .ok()?;
        Some(ReadOrders {
            profile: codec.profile(),
            rows,
            pending,
        })
    }

    pub(super) fn read_part_orders(
        &self,
        reference: &str,
        session: &SessionRecord,
        mid: &str,
        role: &str,
        message: &Value,
        page: Option<&ReadOrders>,
    ) -> Vec<PartOrder> {
        let Some(page) = page.filter(|_| role == "assistant") else {
            return Vec::new();
        };
        let Some(row) = page.rows.get(mid).filter(|_| !page.pending.contains(mid)) else {
            return Vec::new();
        };
        let parts = match stored(page.profile, message) {
            Ok(parts) => parts,
            Err(error) => {
                tracing::warn!(target: "thalamus-harness.display", session = reference, mid, %error,
                    "could not project the stored blocks; omitting part_orders");
                return Vec::new();
            }
        };
        let keys: Vec<_> = parts.iter().map(|(key, _)| key.as_str()).collect();
        let (orders, stale) = resolve(Some(row), &parts);
        if stale {
            // Reads do not repair the row; only a write that seals the body can do that.
            self.block_order_mismatch(reference, mid, &session.harness);
        }
        let Some(orders) = orders else {
            return Vec::new();
        };
        let entry = ReadMessage::new(0, mid, Value::Null).with_part_orders(
            keys.iter()
                .zip(orders)
                .map(|(&part, order)| PartOrder::new(part, order))
                .collect(),
        );
        if entry.check_part_orders(role, &keys).is_ok() {
            entry.part_orders
        } else {
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(key: &str, words: &str) -> (String, Block) {
        let block = Block {
            kind: block_kinds::TEXT,
            call: None,
            name: None,
            delta_part: None,
            words: Some(words.to_owned()),
        };
        (key.to_owned(), block)
    }

    /// Words that a program adds to a finished reply cost no part its order, and every read of
    /// the chat would warn about them again. A part that no order was recorded for is worth it.
    #[test]
    fn only_a_part_without_an_order_is_worth_a_warning() {
        let written = vec![text("a", "first"), text("b", "second")];
        let row = (
            "[2,5]".to_owned(),
            serde_json::to_string(&signature(&written)).unwrap(),
        );
        assert_eq!(resolve(Some(&row), &written), (Some(vec![2, 5]), false));
        let longer = vec![text("a", "first"), text("b", "second\n")];
        assert_eq!(resolve(Some(&row), &longer), (Some(vec![2, 5]), false));
        let more = vec![text("a", "first"), text("b", "second"), text("c", "third")];
        assert!(resolve(Some(&row), &more).1);
    }
}
