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
use std::{collections::BTreeMap, sync::atomic::Ordering};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Block {
    pub kind: &'static str,
    pub call: Option<String>,
    pub name: Option<String>,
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
    rows: BTreeMap<String, String>,
}

pub(super) fn identity(len: usize) -> impl Iterator<Item = u32> {
    (0..len).map(|pos| u32::try_from(pos).expect("message part count fits in u32"))
}

/// A compacted array preserves a hole only when both the earliest and latest possible
/// matches pick the same survivors. When kinds alone leave a tie, prefer an exact
/// match to the words already streamed. An unresolved tie still falls back to identity.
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
    if let Some((first, last)) = alignment_bounds(live, stored, |_, _| true) {
        if first == last {
            return (first, false);
        }
        let preferred: Vec<_> = stored
            .iter()
            .zip(first.into_iter().zip(last))
            .map(|((_, block), (first, last))| {
                let Some(words) = block.words.as_deref().filter(|_| first != last) else {
                    return Vec::new();
                };
                live.range(first..=last)
                    .filter_map(|(&order, live)| {
                        (live.matches(block) && live_words(order).unwrap_or("") == words)
                            .then_some(order)
                    })
                    .collect()
            })
            .collect();
        if preferred.iter().any(|orders| !orders.is_empty()) {
            if let Some((first, last)) = alignment_bounds(live, stored, |index, order| {
                preferred[index].is_empty() || preferred[index].binary_search(&order).is_ok()
            }) {
                if first == last {
                    return (first, false);
                }
            }
        }
    }
    (identity(len).collect(), true)
}

fn alignment_bounds(
    live: &BTreeMap<u32, Block>,
    stored: &Stored,
    eligible: impl Fn(usize, u32) -> bool,
) -> Option<(Vec<u32>, Vec<u32>)> {
    let keep = |index, block: &Block, &order: &u32, live: &Block| {
        (live.matches(block) && eligible(index, order)).then_some(order)
    };
    let mut left = live.iter();
    let first = stored
        .iter()
        .enumerate()
        .map(|(index, (_, block))| left.find_map(|(order, live)| keep(index, block, order, live)))
        .collect::<Option<Vec<_>>>()?;
    let mut right = live.iter().rev();
    let mut last = stored
        .iter()
        .enumerate()
        .rev()
        .map(|(index, (_, block))| right.find_map(|(order, live)| keep(index, block, order, live)))
        .collect::<Option<Vec<_>>>()?;
    last.reverse();
    Some((first, last))
}

impl store::Tx<'_> {
    fn block_orders_in_page(
        &self,
        lineage: &str,
        first: u64,
        last: u64,
    ) -> rusqlite::Result<BTreeMap<String, String>> {
        self.tx
            .prepare(
                "SELECT entry.mid, blocks.orders FROM harness_runner_entry entry
             JOIN thalamus_block_order blocks USING(session_ref, mid)
             WHERE entry.session_ref=?1 AND entry.lineage=?2 AND entry.ordinal BETWEEN ?3 AND ?4",
            )?
            .query_map(
                params![self.session_ref, lineage, sql_i64(first)?, sql_i64(last)?],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?
            .collect()
    }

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
        let Some((orders, prior)) = self.tx.prepare_cached(
            "SELECT orders, signature FROM thalamus_block_order WHERE session_ref=?1 AND mid=?2",
        )?.query_row(params![self.session_ref, mid], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        }).optional()? else {
            return Ok(());
        };
        let parts = stored(profile, body);
        let next = parts.as_ref().map(signature).unwrap_or_default();
        let kept = parts
            .is_ok()
            .then(|| {
                let orders: Vec<u32> = serde_json::from_str(&orders).ok()?;
                let prior: Vec<PartSignature> = serde_json::from_str(&prior).ok()?;
                if orders.len() != prior.len() || !orders.windows(2).all(|pair| pair[0] < pair[1]) {
                    return None;
                }
                // Match in order, picking the first identical part still available.
                // Anything skipped is a hole; a moved or changed part cannot match.
                let mut candidates = prior.iter().zip(orders);
                next.iter()
                    .map(|part| {
                        candidates.find_map(|(known, order)| (known == part).then_some(order))
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .flatten();
        let orders = kept.unwrap_or_else(|| {
            self.note_block_order_mismatch(mid, profile);
            identity(next.len()).collect()
        });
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
    pub(super) fn block_order_on(&self, harness: &str) -> bool {
        #[cfg(test)]
        if self.block_order_for_test.load(Ordering::Relaxed) {
            return super::block_order_declared(harness, true);
        }
        super::declares_group(harness, super::groups::BLOCK_ORDER)
    }

    pub fn block_order_mismatches(&self) -> u64 {
        self.store.block_order_mismatches.load(Ordering::Relaxed)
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
            tx.block_orders_in_page(&session.lineage, first, last)
        });
        let rows = rows.unwrap_or_else(|error| {
            tracing::warn!(target: "thalamus-harness.display", session = reference, %error,
                "could not load block order rows; serving stored order");
            BTreeMap::new()
        });
        Some(ReadOrders {
            profile: codec.profile(),
            rows,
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
        let parts = match stored(page.profile, message) {
            Ok(parts) => parts,
            Err(error) => {
                tracing::warn!(target: "thalamus-harness.display", session = reference, mid, %error,
                    "could not project the stored blocks; omitting part_orders");
                return Vec::new();
            }
        };
        let keys: Vec<_> = parts.iter().map(|(key, _)| key.as_str()).collect();
        let facts = |orders: Vec<u32>| {
            ReadMessage::new(0, mid, Value::Null).with_part_orders(
                keys.iter()
                    .zip(orders)
                    .map(|(&part, order)| PartOrder::new(part, order))
                    .collect(),
            )
        };
        if let Some(raw) = page.rows.get(mid) {
            if let Ok(orders) = serde_json::from_str::<Vec<u32>>(raw) {
                if orders.len() == keys.len() {
                    let entry = facts(orders);
                    if entry.check_part_orders(role, &keys).is_ok() {
                        return entry.part_orders;
                    }
                }
            }
            // A stale or invalid row must never describe this body. Reads do not
            // repair the row; only a write that seals the body can do that.
            self.block_order_mismatch(reference, mid, &session.harness);
        }
        let entry = facts(identity(keys.len()).collect());
        if entry.check_part_orders(role, &keys).is_ok() {
            entry.part_orders
        } else {
            Vec::new()
        }
    }
}
