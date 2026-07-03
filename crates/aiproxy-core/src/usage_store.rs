//! Per-session latest-usage tracking — the token-pressure signal for the transform.
//!
//! The compaction transform folds based on context fill
//! (`current_total_input_tokens / context_limit_tokens`), so each request must
//! carry the freshest usage observed for its session. The provider reports usage
//! in the RESPONSE (`message_start.usage`), so this records turn N's usage from
//! its response and turn N+1's request reads it. Turn 1 has no prior usage
//! (`latest` = `None`) → the transform reads 0% fill and does not fold, which is
//! correct for the first turn.
//!
//! In-memory and per-session: usage is a transient pressure signal, not durable
//! state (a restart re-observes it on the next response), so this is a cheap map,
//! not a sqlite domain.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use crate::{
    cache_probe::{usage_from_capture, Usage},
    transform::TransformUsage,
};

/// A cloneable handle to the per-session usage map.
#[derive(Clone, Default)]
pub struct UsageStore {
    inner: Arc<Mutex<HashMap<String, TransformUsage>>>,
}

impl UsageStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// The freshest usage observed for a session, if any.
    pub fn latest(&self, session_id: &str) -> Option<TransformUsage> {
        self.inner
            .lock()
            .ok()
            .and_then(|m| m.get(session_id).copied())
    }

    /// Record the usage observed on a session's response.
    pub fn record(&self, session_id: &str, usage: TransformUsage) {
        if let Ok(mut m) = self.inner.lock() {
            m.insert(session_id.to_string(), usage);
        }
    }

    /// Parse a captured response body's `message_start` usage and record it for the
    /// session, using `context_limit` as the fill denominator. A body with no
    /// parseable usage (an error turn, a non-streaming sub-request) is ignored.
    /// `content_encoding` decodes the body (gzip for CC).
    pub fn record_from_response(
        &self,
        session_id: &str,
        body: &[u8],
        content_encoding: Option<&str>,
        context_limit_tokens: u64,
    ) {
        if let Ok(Some(usage)) = usage_from_capture(body, content_encoding) {
            self.record(session_id, to_transform_usage(usage, context_limit_tokens));
        }
    }
}

/// Map a parsed provider [`Usage`] to the transform's pressure signal: the fill
/// numerator is all input tokens the provider processed this turn (non-cached +
/// cache-read + cache-write).
fn to_transform_usage(usage: Usage, context_limit_tokens: u64) -> TransformUsage {
    TransformUsage {
        current_total_input_tokens: usage.total_input(),
        context_limit_tokens,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latest_is_none_before_any_record() {
        let s = UsageStore::new();
        assert_eq!(s.latest("s1"), None);
    }

    #[test]
    fn record_then_latest() {
        let s = UsageStore::new();
        s.record(
            "s1",
            TransformUsage {
                current_total_input_tokens: 100,
                context_limit_tokens: 200_000,
            },
        );
        assert_eq!(s.latest("s1").unwrap().current_total_input_tokens, 100);
        assert_eq!(s.latest("s2"), None);
    }

    #[test]
    fn record_from_gzipped_response_parses_and_sums_input() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;
        let sse = "event: message_start\n\
            data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":35000,\"cache_creation_input_tokens\":120}}}\n\n";
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(sse.as_bytes()).unwrap();
        let gz = enc.finish().unwrap();

        let s = UsageStore::new();
        s.record_from_response("s1", &gz, Some("gzip"), 200_000);
        let u = s.latest("s1").unwrap();
        // total_input = 10 + 35000 + 120
        assert_eq!(u.current_total_input_tokens, 35_130);
        assert_eq!(u.context_limit_tokens, 200_000);
    }

    #[test]
    fn response_without_usage_is_ignored() {
        let s = UsageStore::new();
        s.record_from_response("s1", b"event: ping\ndata: {}\n\n", None, 200_000);
        assert_eq!(s.latest("s1"), None);
    }
}
