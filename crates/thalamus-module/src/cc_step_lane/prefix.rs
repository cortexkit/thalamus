//! Track outgoing cache facts and report prefix rebuild opportunities to Magic Context.

use cortexkit_role_compaction_provider::status::PrefixRebuild;
use serde_json::Value;
use thalamus_core::{
    lineage_cohort::{OutgoingCache, OutgoingCacheRecorder},
    transform::{DispatchHandle, DispatchObserver},
    LineageRequest,
};

pub(in crate::cc_step_lane) fn rebuilding(
    request: Option<&LineageRequest>,
    lineage: &str,
    model: &str,
    now_ms: i64,
) -> Option<PrefixRebuild> {
    let request = request?;
    let previous = request.previous_outgoing()?;
    if previous.lineage_id != lineage {
        return None;
    }
    // compaction.step lists reasons but gives no precedence. Prefer model_switch,
    // then manifest_change, then expired_cache. No exact tools/system change signal
    // exists here, so omit manifest_change. There is no operator flush to report.
    let reason = if previous.model != model {
        "model_switch"
    } else {
        // Anthropic refreshes caches while serving a request. Measuring from its clean
        // completion, not its start, can only delay expiry. The cohort withholds this
        // timestamp after an error or when the current request began during an overlap.
        let completed = request.ticket().prev_clean_completed_at_ms?;
        let ttl = previous.ttl_ms?;
        let gap = u64::try_from(now_ms.checked_sub(completed)?).ok()?;
        if gap <= ttl {
            return None;
        }
        "expired_cache"
    };
    Some(PrefixRebuild {
        reason: reason.into(),
    })
}

/// Wrap the existing dispatch observer without changing who records completion:
/// the response path still decides whether this request completed cleanly.
pub(in crate::cc_step_lane) fn observe(
    inner: Option<DispatchHandle>,
    recorder: OutgoingCacheRecorder,
    lineage: String,
) -> DispatchHandle {
    DispatchHandle(Box::new(CacheDispatch {
        inner,
        recorder,
        lineage,
    }))
}

struct CacheDispatch {
    inner: Option<DispatchHandle>,
    recorder: OutgoingCacheRecorder,
    lineage: String,
}

impl DispatchObserver for CacheDispatch {
    fn before_dispatch(&self, final_body: &[u8]) -> Result<(), String> {
        if let Some(inner) = &self.inner {
            inner.0.before_dispatch(final_body)?;
        }
        if let Ok(body) = serde_json::from_slice::<Value>(final_body) {
            if let Some(model) = body["model"].as_str() {
                self.recorder.record(OutgoingCache {
                    lineage_id: self.lineage.clone(),
                    model: model.into(),
                    ttl_ms: marker_ttl_ms(&body),
                });
            }
        }
        Ok(())
    }

    fn after_headers(&self, status: u16) {
        if let Some(inner) = &self.inner {
            inner.0.after_headers(status);
        }
    }

    fn take_completion(&mut self) -> Option<thalamus_core::transform::CompletionHandle> {
        self.inner
            .as_mut()
            .and_then(|inner| inner.0.take_completion())
    }
}

fn marker_ttl_ms(body: &Value) -> Option<u64> {
    let blocks = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(body["system"].as_array().into_iter().flatten())
        .chain(
            body["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|message| message["content"].as_array().into_iter().flatten()),
        );
    let mut longest = None;
    for block in blocks {
        let Some(marker) = block.get("cache_control") else {
            continue;
        };
        if marker["type"] != "ephemeral" {
            return None;
        }
        let ttl = match marker.get("ttl") {
            None => 5 * 60 * 1000,
            Some(Value::String(ttl)) if ttl == "5m" => 5 * 60 * 1000,
            Some(Value::String(ttl)) if ttl == "1h" => 60 * 60 * 1000,
            _ => return None,
        };
        // Mixed lifetimes can leave some prefix warm. Wait for the longest marker
        // instead of inviting a rewrite while any of the previous prefix can survive.
        longest = Some(longest.unwrap_or(0).max(ttl));
    }
    longest
}
