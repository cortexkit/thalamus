//! Reconcile live block positions with the top-level parts the transcript kept.

use super::{store, Error, Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::{
    display::{self, DisplayPart},
    live::block_kinds,
    read::{PartOrder, ReadMessage},
};
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::atomic::Ordering};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Block {
    pub kind: &'static str,
    pub call: Option<String>,
    pub name: Option<String>,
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
        }
    }

    pub fn frame(&self, id: &str, live: bool, order: u32) -> Value {
        let mut frame = json!({"type":"block_started", "kind":self.kind, "order":order});
        frame[if live { "live_id" } else { "mid" }] = json!(id);
        if let Some(call) = &self.call {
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

pub(super) fn stored(profile: &str, message: &Value) -> Result<Stored, display::ProjectionError> {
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
        let (kind, call, name) = match &part {
            DisplayPart::Text(_) => (block_kinds::TEXT, None, None),
            DisplayPart::Reasoning(_) => (block_kinds::REASONING, None, None),
            DisplayPart::ToolCall(call) => (
                block_kinds::TOOL_CALL,
                Some(call.tool_call_id.clone()),
                Some(call.name.clone()),
            ),
            DisplayPart::ToolResult(_) => (block_kinds::TOOL_RESULT, None, None),
            DisplayPart::File(_) => (block_kinds::FILE, None, None),
            _ => (block_kinds::OTHER, None, None),
        };
        parts.push((key.to_owned(), Block { kind, call, name }));
    }
    Ok(parts)
}

pub(super) fn identity(len: usize) -> impl Iterator<Item = u32> {
    (0..len).map(|pos| u32::try_from(pos).expect("message part count fits in u32"))
}

/// A compacted array preserves a hole only when both the earliest and latest possible
/// matches pick the same survivors. Ambiguous same-kind deletions fall back to identity:
/// a canonical block start carries no stable block identity beyond a tool's call id.
pub(super) fn reconcile(live: &BTreeMap<u32, Block>, stored: &Stored) -> (Vec<u32>, bool) {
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
    let mut left = live.iter();
    let first: Option<Vec<_>> = stored
        .iter()
        .map(|(_, block)| left.find_map(|(&order, live)| live.matches(block).then_some(order)))
        .collect();
    if let Some(first) = first {
        let mut right = live.iter().rev();
        if stored
            .iter()
            .rev()
            .zip(first.iter().rev())
            .all(|((_, block), &first)| {
                right.find_map(|(&order, live)| live.matches(block).then_some(order)) == Some(first)
            })
        {
            return (first, false);
        }
    }
    (identity(len).collect(), true)
}

impl store::Tx<'_> {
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

    pub(super) fn put_block_orders(&self, mid: &str, orders: &[u32]) -> rusqlite::Result<()> {
        if orders.iter().copied().eq(identity(orders.len())) {
            self.tx.execute(
                "DELETE FROM thalamus_block_order WHERE session_ref=?1 AND mid=?2",
                params![self.session_ref, mid],
            )?;
        } else {
            let orders =
                serde_json::to_string(orders).map_err(|_| rusqlite::Error::InvalidQuery)?;
            self.tx.execute("INSERT OR REPLACE INTO thalamus_block_order(session_ref,mid,orders) VALUES (?1,?2,?3)", params![self.session_ref, mid, orders])?;
        }
        Ok(())
    }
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
        self.block_order_mismatches.load(Ordering::Relaxed)
    }

    pub(super) fn block_order_mismatch(&self, session: &str, mid: &str, harness: &str) {
        self.block_order_mismatches.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(target: "thalamus-harness.display", session, mid, harness,
            "live block order does not match stored parts; serving stored order");
    }

    pub(super) fn read_part_orders(
        &self,
        reference: &str,
        session: &SessionRecord,
        mid: &str,
        role: &str,
        message: &Value,
        display_facts: bool,
    ) -> Result<Vec<PartOrder>, Refusal> {
        if !display_facts || role != "assistant" || !self.block_order_on(&session.harness) {
            return Ok(Vec::new());
        }
        let profile = store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("stored block order profile unavailable"))?
            .profile();
        let parts = stored(profile, message)
            .map_err(|_| Refusal::transient("stored block order projection unavailable"))?;
        let keys: Vec<_> = parts.iter().map(|(key, _)| key.as_str()).collect();
        self.part_orders(reference, mid, &keys)
            .map_err(|_| Refusal::transient("stored block order unavailable"))
    }

    fn part_orders(
        &self,
        session: &str,
        mid: &str,
        keys: &[&str],
    ) -> Result<Vec<PartOrder>, Error> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let orders = self
            .store
            .snapshot(session, |tx| tx.block_orders(mid))?
            .unwrap_or_else(|| identity(keys.len()).collect());
        if orders.len() != keys.len() {
            return Err("stored block order count differs from the stored part count".into());
        }
        let entry = ReadMessage::new(0, mid, Value::Null).with_part_orders(
            keys.iter()
                .zip(orders)
                .map(|(&part, order)| PartOrder::new(part, order))
                .collect(),
        );
        entry.check_part_orders("assistant", keys)?;
        Ok(entry.part_orders)
    }
}
