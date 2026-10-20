//! Durable source/delivery gauges and boot-local diagnostic counts.
use crate::async_compaction::contract::notice::Event;
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
};
use thalamus_core::{transform::CompletionUncleanReason, MidStore};

#[derive(Default, Clone, Serialize)]
struct CompletionCounts {
    completions_observed: u64,
    unclean_completions_by_reason: BTreeMap<String, u64>,
}
#[derive(Default)]
pub struct StepStats {
    completions: Mutex<BTreeMap<String, CompletionCounts>>,
    view_refused: Mutex<BTreeMap<String, u64>>,
    missing_tool_turns: AtomicU64,
    missing_tools: AtomicU64,
    native_cuts: AtomicU64,
    native_declines: AtomicU64,
    last_setup_refusal: Mutex<Option<crate::async_compaction::SetupRefusal>>,
}
impl StepStats {
    pub(super) fn native_cut(&self, applied: bool) {
        if applied {
            self.native_cuts.fetch_add(1, Ordering::Relaxed);
        } else {
            self.native_declines.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub(super) fn record(&self, lineage: &str, outcome: Result<(), CompletionUncleanReason>) {
        let mut map = self.completions.lock().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(lineage) && map.len() >= 4096 {
            if let Some(old) = map.keys().next().cloned() {
                map.remove(&old);
            }
        }
        let counts = map.entry(lineage.into()).or_default();
        counts.completions_observed = counts.completions_observed.saturating_add(1);
        if let Err(reason) = outcome {
            let n = counts
                .unclean_completions_by_reason
                .entry(reason.as_str().into())
                .or_default();
            *n = n.saturating_add(1);
        }
    }
    pub(super) fn view_events(&self, events: &[Event]) {
        for event in events {
            if let Event::ViewRefused {
                view_version,
                reason,
            } = event
            {
                let mut counts = self.view_refused.lock().unwrap_or_else(|e| e.into_inner());
                *counts.entry(reason.clone()).or_default() += 1;
                tracing::warn!(
                    view_version,
                    reason,
                    "compaction view refused; retaining previous view"
                );
            }
        }
    }
    /// The typed refusal from the most recent turn's Setup attempt, cleared by a
    /// turn whose Setup was not refused, so status names why the last turn
    /// could not set up without parsing the provider's reason text.
    pub(super) fn setup_refusal(&self, refusal: Option<crate::async_compaction::SetupRefusal>) {
        *self
            .last_setup_refusal
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = refusal;
    }
    pub(super) fn missing_tools(&self, count: usize) {
        if count > 0 {
            self.missing_tool_turns.fetch_add(1, Ordering::Relaxed);
            self.missing_tools
                .fetch_add(count as u64, Ordering::Relaxed);
        }
    }
}
pub(crate) fn snapshot(mids: &MidStore, stats: &StepStats) -> Result<Value, String> {
    let lineages=mids.shared_store().with_read(|conn| {
        let mut query=conn.prepare("SELECT l.lineage_id,(SELECT COUNT(*) FROM cc_step_source s WHERE s.lineage_id=l.lineage_id),v.served_through_ordinal FROM cc_step_lineage l LEFT JOIN cc_step_service v ON v.lineage_id=l.lineage_id ORDER BY l.lineage_id")?;
        let rows=query.query_map([],|r|Ok(json!({"lineage_id":r.get::<_,String>(0)?,"source_messages":r.get::<_,u64>(1)?,"served_through_ordinal":r.get::<_,Option<u64>>(2)?})))?;
        rows.collect::<Result<Vec<_>,_>>()
    }).map_err(|e|e.to_string())?;
    Ok(
        json!({"contract":"async_compaction/v1","lineages":lineages,"diagnostic_scope":"current_boot","completions":stats.completions.lock().unwrap_or_else(|e|e.into_inner()).clone(),"view_refused_by_reason":stats.view_refused.lock().unwrap_or_else(|e|e.into_inner()).clone(),"native_cuts_applied":stats.native_cuts.load(Ordering::Relaxed),"native_cuts_declined":stats.native_declines.load(Ordering::Relaxed),"catalog_tool_missing_turns":stats.missing_tool_turns.load(Ordering::Relaxed),"catalog_tool_missing_total":stats.missing_tools.load(Ordering::Relaxed),"last_setup_refusal":*stats.last_setup_refusal.lock().unwrap_or_else(|e|e.into_inner())}),
    )
}
