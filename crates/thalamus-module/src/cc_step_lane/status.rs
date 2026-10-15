//! Durable lineage gauges and bounded, boot-local completion diagnostics.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use serde::Serialize;
use serde_json::{json, Value};
use thalamus_core::{transform::CompletionUncleanReason, MidStore, LINEAGE_COHORT_IDLE_TTL_MS};

const MAX_COMPLETION_LINEAGES: usize = 4096;

#[derive(Default, Clone, Serialize)]
struct CompletionCounts {
    completions_observed: u64,
    unclean_completions_by_reason: BTreeMap<String, u64>,
    #[serde(skip)]
    last_touch_ms: i64,
}

/// Completion reasons describe this process's observations, not prunable SQLite rows.
/// The denominator and retention scope keep a restart or eviction from looking clean.
#[derive(Default)]
pub struct StepStats {
    completions: Mutex<BTreeMap<String, CompletionCounts>>,
    verified_served: Arc<Mutex<super::VerifiedServedCache>>,
}

impl StepStats {
    pub(super) fn with_served_cache(
        verified_served: Arc<Mutex<super::VerifiedServedCache>>,
    ) -> Self {
        Self {
            completions: Mutex::default(),
            verified_served,
        }
    }

    pub(super) fn record(&self, lineage: &str, outcome: Result<(), CompletionUncleanReason>) {
        self.record_at(lineage, outcome, super::now_ms() as i64);
    }

    fn record_at(&self, lineage: &str, outcome: Result<(), CompletionUncleanReason>, now_ms: i64) {
        let mut map = self
            .completions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::retain(&mut map, now_ms);
        if !map.contains_key(lineage) && map.len() == MAX_COMPLETION_LINEAGES {
            if let Some(oldest) = map
                .iter()
                .min_by_key(|(_, counts)| counts.last_touch_ms)
                .map(|(key, _)| key.clone())
            {
                map.remove(&oldest);
            }
        }
        let counts = map.entry(lineage.to_string()).or_default();
        counts.last_touch_ms = now_ms;
        counts.completions_observed = counts.completions_observed.saturating_add(1);
        if let Err(reason) = outcome {
            let count = counts
                .unclean_completions_by_reason
                .entry(reason.as_str().to_string())
                .or_default();
            *count = count.saturating_add(1);
        }
    }

    fn retain(map: &mut BTreeMap<String, CompletionCounts>, now_ms: i64) {
        map.retain(|_, counts| {
            now_ms.saturating_sub(counts.last_touch_ms) < LINEAGE_COHORT_IDLE_TTL_MS
        });
    }

    fn snapshot(&self) -> BTreeMap<String, CompletionCounts> {
        let mut map = self
            .completions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::retain(&mut map, super::now_ms() as i64);
        map.clone()
    }
}

pub(crate) fn snapshot(mids: &MidStore, stats: &StepStats) -> Result<Value, String> {
    let served_verification_cache = {
        let cache = stats
            .verified_served
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        json!({
            "entries": cache.entries.len(),
            "retained_bytes": cache.bytes,
            "budget_bytes": cache.max_bytes,
        })
    };
    // Aggregate inside SQLite so status polls never copy or deserialize served messages
    // or applied views. The read-only snapshot must not reconcile an in-flight request.
    let (lineages, services, records) = mids
        .shared_store()
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let lineages = tx
                .prepare("SELECT lineage_id,
                    COALESCE(json_array_length(json_extract(state_json, '$.lane.unserved_subjects')), 0)
                    FROM cc_step_lineage")?
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let services = tx
                .prepare("SELECT lineage_id, served_through_ordinal FROM cc_step_service")?
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Option<u64>>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let records = tx
                .prepare("SELECT lineage_id,
                    json_extract(record_json, '$.answer.outcome.Unavailable.reason') AS reason,
                    COUNT(*) AS unavailable
                    FROM cc_step_record
                    WHERE json_extract(record_json, '$.answer.outcome.Unavailable.reason') IS NOT NULL
                    GROUP BY lineage_id, reason")?
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, u64>(2)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            tx.commit()?;
            Ok((lineages, services, records))
        })
        .map_err(|error| error.to_string())?;
    let mut result = BTreeMap::new();
    for (lineage, unserved_subjects) in lineages {
        result.insert(
            lineage,
            json!({
                "served_through_ordinal": null,
                "unserved_subjects": unserved_subjects,
                "unavailable_messages": 0,
                "applicator_refusals_by_reason": {},
                "completions_observed": 0,
                "unclean_completions_by_reason": {},
            }),
        );
    }
    for (lineage, watermark) in services {
        if let Some(entry) = result.get_mut(&lineage) {
            entry["served_through_ordinal"] = json!(watermark);
        }
    }
    for (lineage, reason, unavailable) in records {
        if let Some(entry) = result.get_mut(&lineage) {
            entry["unavailable_messages"] =
                json!(entry["unavailable_messages"].as_u64().unwrap() + unavailable);
            if reason.starts_with("applicator_refused:") {
                let count = entry["applicator_refusals_by_reason"][&reason]
                    .as_u64()
                    .unwrap_or(0);
                entry["applicator_refusals_by_reason"][&reason] = json!(count + unavailable);
            }
        }
    }
    for (lineage, counts) in stats.snapshot() {
        if let Some(entry) = result.get_mut(&lineage) {
            entry["completions_observed"] = json!(counts.completions_observed);
            entry["unclean_completions_by_reason"] = json!(counts.unclean_completions_by_reason);
        }
    }
    Ok(json!({
        "lineages": result,
        "served_verification_cache": served_verification_cache,
        "completion_counts_scope": "current_boot_retained",
        "completion_idle_ttl_ms": LINEAGE_COHORT_IDLE_TTL_MS,
        "completion_lineage_limit": MAX_COMPLETION_LINEAGES,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_counts_expire_and_are_bounded() {
        let stats = StepStats::default();
        stats.record_at("old", Err(CompletionUncleanReason::EmptyBody), 0);
        stats.record_at("new", Ok(()), LINEAGE_COHORT_IDLE_TTL_MS);
        assert!(!stats.completions.lock().unwrap().contains_key("old"));
        for i in 0..MAX_COMPLETION_LINEAGES {
            stats.record_at(
                &format!("lineage-{i}"),
                Ok(()),
                LINEAGE_COHORT_IDLE_TTL_MS + i as i64 + 1,
            );
        }
        let map = stats.completions.lock().unwrap();
        assert_eq!(map.len(), MAX_COMPLETION_LINEAGES);
        assert!(!map.contains_key("new"));
        assert_eq!(map["lineage-0"].completions_observed, 1);
    }
}
