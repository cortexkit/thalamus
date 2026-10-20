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
    io::Read,
    sync::{Arc, Mutex},
};

use crate::{
    cache_probe::{parse_message_start_usage, usage_from_capture, Usage},
    transform::TransformUsage,
};

/// A usage entry: the observed usage plus when it was recorded (the eviction clock).
#[derive(Debug, Clone, Copy)]
struct UsageEntry {
    usage: TransformUsage,
    last_record_ms: i64,
    /// Sequence of the latest causally replaceable record. Overlapping or older
    /// completions MAX-combine usage without advancing this fence.
    sequence: u64,
    /// Last clean response's actual input count and counted request-byte basis.
    /// Kept separate from causally MAX-combined pressure, which is not a ratio.
    measurement: Option<(u64, u64)>,
}

/// Causal ingress facts carried from lineage begin to response recording.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageRecordCausality {
    pub sequence: u64,
    pub idle_at_begin: bool,
}

/// What a forwarding pass was, carried to the point where its response is recorded.
///
/// Grouped rather than passed alongside each other because these describe ONE pass and
/// only mean anything together: the token count a response reports is the cost of the
/// bytes named here, under the limit named here. Separate parameters invite a caller to
/// supply them from different passes, which yields a plausible ratio describing nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObservedPass {
    /// The model's context window: the denominator for this conversation's fill.
    pub context_limit_tokens: u64,
    /// Request JSON bytes excluding base64 image/document data, when known.
    pub counted_bytes: Option<u64>,
    pub causality: UsageRecordCausality,
}

/// A cloneable handle to the per-conversation usage map, keyed on the conversation
/// key (so a subagent / a post-`/clear` lineage tracks its own fill).
#[derive(Clone)]
pub struct UsageStore {
    inner: Arc<Mutex<HashMap<String, UsageEntry>>>,
}

impl Default for UsageStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl UsageStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// The freshest usage observed for a conversation key, if any.
    pub fn latest(&self, key: &str) -> Option<TransformUsage> {
        self.entries().get(key).map(|e| e.usage)
    }

    /// Estimate token cost from counted_request_bytes, excluding media payloads.
    ///
    /// Anchored on this conversation's own most recent pass rather than on a constant.
    /// A fixed bytes-per-token figure cannot carry the load: across real traffic the
    /// ratio ranges from about 1.4 to 4.5 depending on what a session holds, so a
    /// constant is wrong by up to three times and a decision resting on it would refuse
    /// healthy requests. Within one conversation the ratio barely moves between
    /// consecutive passes, because the content that sets it is mostly the same content.
    ///
    /// Returns None when no clean response has supplied a usable counted-byte
    /// measurement; estimate_request supplies the explicitly biased-low cold case.
    pub fn estimate_tokens_for(&self, key: &str, bytes: u64) -> Option<u64> {
        let entry = self.entries().get(key).copied()?;
        let (observed_tokens, observed_bytes) = entry.measurement?;
        if observed_bytes == 0 || observed_tokens == 0 {
            return None;
        }
        Some(
            (bytes as u128 * observed_tokens as u128)
                .div_ceil(observed_bytes as u128)
                .min(u64::MAX as u128) as u64,
        )
    }

    /// Take the map, including after a thread panicked while holding it.
    ///
    /// Every entry here is built before it is inserted, so a panic can leave an update
    /// missing but never half-applied: there is no invariant that refusing the data would
    /// protect. Refusing it is also not the safe direction, because these accessors have no
    /// way to say "unavailable" -- a refused lock reads as an empty store, so the process
    /// would report no conversations under pressure while continuing to hold them, and
    /// every later reading would be silently wrong rather than absent.
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<String, UsageEntry>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record usage with the request's causal state frozen at lineage begin.
    ///
    /// Fill may fall only when a request began from an idle lineage and is not older
    /// than the stored sequence. An overlapping or late-older response MAX-combines
    /// token count instead; this safely biases genuinely concurrent turns toward an
    /// earlier fold rather than allowing a stale subset to under-report pressure.
    /// The context denominator remains a monotonic-MAX latch on every path.
    pub fn record(
        &self,
        key: &str,
        usage: TransformUsage,
        now_ms: i64,
        sequence: u64,
        idle_at_begin: bool,
    ) {
        self.record_with_counted_bytes(key, usage, now_ms, sequence, idle_at_begin, None)
    }

    /// Record a clean response with the counted-request-byte basis that produced
    /// its measured input. Pressure still follows the causal/MAX policy above;
    /// the sizing ratio always uses this one real response, never a MAX mixture.
    pub fn record_with_counted_bytes(
        &self,
        key: &str,
        usage: TransformUsage,
        now_ms: i64,
        sequence: u64,
        idle_at_begin: bool,
        counted_bytes: Option<u64>,
    ) {
        let measurement = counted_bytes
            .filter(|bytes| *bytes > 0)
            .map(|bytes| (usage.current_total_input_tokens, bytes));
        let mut entries = self.entries();
        let Some(previous) = entries.get(key).copied() else {
            entries.insert(
                key.to_string(),
                UsageEntry {
                    usage,
                    last_record_ms: now_ms,
                    sequence,
                    measurement,
                },
            );
            return;
        };

        let replace = idle_at_begin && sequence >= previous.sequence;
        let usage = TransformUsage {
            current_total_input_tokens: if replace {
                usage.current_total_input_tokens
            } else {
                usage
                    .current_total_input_tokens
                    .max(previous.usage.current_total_input_tokens)
            },
            context_limit_tokens: usage
                .context_limit_tokens
                .max(previous.usage.context_limit_tokens),
        };
        entries.insert(
            key.to_string(),
            UsageEntry {
                usage,
                last_record_ms: now_ms,
                sequence: if replace { sequence } else { previous.sequence },
                measurement: measurement.or(previous.measurement),
            },
        );
    }

    /// Record input/cache usage only after the caller classifies the complete
    /// response as clean. SSE uses message_start (input is already final there);
    /// non-streaming Messages replies use usage. The byte basis must come from
    /// counted_request_bytes on the exact request that produced this response.
    pub fn record_from_response(
        &self,
        key: &str,
        body: &[u8],
        content_encoding: Option<&str>,
        now_ms: i64,
        pass: ObservedPass,
    ) {
        let usage = usage_from_response_prefix(body, content_encoding)
            .ok()
            .flatten()
            .or_else(|| {
                let decoded = crate::cache_probe::decode_body(body, content_encoding).ok()?;
                let value: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
                if value["type"] != "message" {
                    return None;
                }
                let fields = value.get("usage")?.as_object()?;
                let count = |key: &str| {
                    fields
                        .get(key)
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0)
                };
                Some(crate::cache_probe::Usage {
                    input_tokens: count("input_tokens"),
                    cache_read_input_tokens: count("cache_read_input_tokens"),
                    cache_creation_input_tokens: count("cache_creation_input_tokens"),
                    output_tokens: count("output_tokens"),
                })
            });
        if let Some(usage) = usage {
            // A usage object carrying no input-side field at all is not a measurement of
            // zero, it is a response nothing was measured for -- and recording it as zero
            // states the one thing that suppresses folding. The parser fills an absent
            // field with 0 because a fill denominator needs a number, which is right for
            // a field that is merely missing from a usage object that reported the
            // others, and wrong when none of them arrived. Treating an unmeasured pass
            // as zero would suppress the next fold even though no fill was reported.
            //
            // Measured unreachable on 3,599 recorded provider responses, none of which
            // omitted every input-side field. Kept because a fallback indistinguishable
            // from a legitimate value has no other way to become visible: a real 0% fill
            // and an unmeasured pass would read identically, and the wrong one of those
            // says there is nothing to reclaim.
            if usage.total_input() == 0 && usage.output_tokens == 0 {
                return;
            }
            self.record_with_counted_bytes(
                key,
                to_transform_usage(usage, pass.context_limit_tokens),
                now_ms,
                pass.causality.sequence,
                pass.causality.idle_at_begin,
                pass.counted_bytes,
            );
        }
    }

    /// Evict entries not recorded within `idle_ttl_ms` before `now_ms`. This is the
    /// usage store's OWN eviction clock (`last_record`), deliberately independent of
    /// the instance map's (`last_traffic`) even though they share one sweep loop — so
    /// a change to one policy can never silently move the other. Returns evicted count.
    pub fn sweep_idle(&self, now_ms: i64, idle_ttl_ms: i64) -> usize {
        let mut m = self.entries();
        let before = m.len();
        m.retain(|_, e| now_ms.saturating_sub(e.last_record_ms) < idle_ttl_ms);
        before - m.len()
    }

    /// The number of tracked conversations (for tests / observability).
    pub fn len(&self) -> usize {
        self.entries().len()
    }

    /// Whether the store is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Extract `message_start` usage from a captured response body. Plain bodies keep
/// the existing full decode path; gzip bodies are scanned incrementally so a
/// truncated side-copy can still yield usage once the first SSE event is decoded.
fn usage_from_response_prefix(
    body: &[u8],
    content_encoding: Option<&str>,
) -> Result<Option<Usage>, String> {
    match content_encoding
        .map(|encoding| encoding.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("gzip") => usage_from_gzip_prefix(body),
        _ => usage_from_capture(body, content_encoding),
    }
}

/// Max decompressed bytes scanned for `message_start` usage (gzip bomb defense).
const GZIP_USAGE_DECODE_CAP: usize = 256 * 1024;

fn usage_from_gzip_prefix(body: &[u8]) -> Result<Option<Usage>, String> {
    let mut decoder = flate2::read::GzDecoder::new(body);
    let mut decoded = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match decoder.read(&mut chunk) {
            Ok(0) => {
                return Ok(parse_message_start_usage(&String::from_utf8_lossy(
                    &decoded,
                )))
            }
            Ok(n) => {
                if decoded.len() >= GZIP_USAGE_DECODE_CAP {
                    return Ok(None);
                }
                let take = n.min(GZIP_USAGE_DECODE_CAP - decoded.len());
                decoded.extend_from_slice(&chunk[..take]);
                if let Some(usage) = parse_message_start_usage(&String::from_utf8_lossy(&decoded)) {
                    return Ok(Some(usage));
                }
                if decoded.len() >= GZIP_USAGE_DECODE_CAP {
                    return Ok(None);
                }
            }
            Err(e) => {
                if let Some(usage) = parse_message_start_usage(&String::from_utf8_lossy(&decoded)) {
                    return Ok(Some(usage));
                }
                return Err(format!("gzip decode: {e}"));
            }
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

    /// A response nothing was measured for leaves the previous pressure standing.
    ///
    /// The fallback that makes this necessary is invisible by construction: an absent
    /// token count becomes 0, and 0% fill is a legitimate reading for a genuinely small
    /// turn. So an unmeasured pass and an empty one are the same number, and the one
    /// that is wrong says there is nothing to reclaim -- on an idle-begin pass, which is
    /// allowed to lower fill, that number replaces a real one.
    #[test]
    fn a_response_with_no_measured_tokens_does_not_lower_recorded_pressure() {
        let store = UsageStore::new();
        let measured = br#"event: message_start
data: {"type":"message_start","message":{"usage":{"input_tokens":120000,"output_tokens":5}}}

"#;
        let unmeasured = br#"event: message_start
data: {"type":"message_start","message":{"usage":{}}}

"#;
        let pass = |sequence: u64, idle: bool| ObservedPass {
            context_limit_tokens: 167_000,
            causality: UsageRecordCausality {
                sequence,
                idle_at_begin: idle,
            },
            counted_bytes: None,
        };

        store.record_from_response("k", measured, None, 1, pass(1, true));
        let after_measured = store.latest("k").expect("a measured pass records");
        assert_eq!(after_measured.current_total_input_tokens, 120_000);

        // Idle-begin and newer, so this pass is allowed to LOWER the recorded fill. The
        // guard is what stops it, not the ordering rules.
        store.record_from_response("k", unmeasured, None, 2, pass(2, true));
        let after_unmeasured = store.latest("k").expect("the prior figure stands");
        assert_eq!(
            after_unmeasured.current_total_input_tokens, 120_000,
            "an unreported measurement must not be recorded as a zero-token pass"
        );
    }

    /// A panic elsewhere does not freeze recorded pressure.
    ///
    /// `latest` reports an unavailable store exactly as it reports an unseen conversation,
    /// so declining a poisoned lock would leave every conversation looking new: token
    /// pressure would read as unknown while the real figures sat in memory, and the request
    /// budget that depends on them would be chosen from the wrong tier.
    ///
    /// The pre-poison assertion comes first: without it, a store that never recorded
    /// anything would satisfy everything asserted afterwards.
    #[test]
    fn a_panic_elsewhere_does_not_freeze_recorded_pressure() {
        let store = UsageStore::new();
        let usage = TransformUsage {
            current_total_input_tokens: 120_000,
            context_limit_tokens: 167_000,
        };
        store.record("session", usage, 1_000, 1, true);
        assert_eq!(
            store.latest("session"),
            Some(usage),
            "nothing was recorded to survive"
        );

        let inner = Arc::clone(&store.inner);
        let panicked = std::thread::spawn(move || {
            let _held = inner.lock().unwrap();
            panic!("a request task panicked while holding this store");
        })
        .join();
        assert!(
            panicked.is_err(),
            "the thread did not panic, so the lock is not poisoned"
        );
        assert!(store.inner.is_poisoned(), "the lock was not left poisoned");

        assert_eq!(
            store.latest("session"),
            Some(usage),
            "recorded pressure became unreadable, which reads as a conversation never seen"
        );
        let newer = TransformUsage {
            current_total_input_tokens: 150_000,
            context_limit_tokens: 167_000,
        };
        store.record("session", newer, 2_000, 2, true);
        assert_eq!(
            store.latest("session"),
            Some(newer),
            "later readings were dropped"
        );
        assert_eq!(
            store.sweep_idle(9_999_999, 1),
            1,
            "the sweep stopped evicting"
        );
    }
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
            1000,
            1,
            true,
        );
        assert_eq!(s.latest("s1").unwrap().current_total_input_tokens, 100);
        assert_eq!(s.latest("s2"), None);
    }

    #[test]
    fn context_limit_latches_to_the_max_never_shrinks() {
        // A lineage that saw the 1M window keeps it even if a later request presents a
        // smaller denominator (a hypothetical mid-session beta drop) — shrinking would
        // false-trigger an emergency fold on a 1M session, the harm direction.
        let s = UsageStore::new();
        s.record(
            "k",
            TransformUsage {
                current_total_input_tokens: 300_000,
                context_limit_tokens: 1_000_000,
            },
            1,
            1,
            true,
        );
        // A later request with the small (167k) denominator must NOT shrink the latch.
        s.record(
            "k",
            TransformUsage {
                current_total_input_tokens: 310_000,
                context_limit_tokens: 167_000,
            },
            2,
            2,
            true,
        );
        let u = s.latest("k").unwrap();
        assert_eq!(
            u.context_limit_tokens, 1_000_000,
            "denominator latched to the max"
        );
        assert_eq!(
            u.current_total_input_tokens, 310_000,
            "token count takes the fresh value"
        );
        // Growing the denominator IS allowed (safe, under-trigger direction).
        s.record(
            "k",
            TransformUsage {
                current_total_input_tokens: 320_000,
                context_limit_tokens: 1_000_000,
            },
            3,
            3,
            true,
        );
        assert_eq!(s.latest("k").unwrap().context_limit_tokens, 1_000_000);
    }

    #[test]
    fn idle_sweep_evicts_on_last_record_clock() {
        let s = UsageStore::new();
        let u = TransformUsage {
            current_total_input_tokens: 1,
            context_limit_tokens: 200_000,
        };
        s.record("live", u, 10_000, 1, true);
        s.record("dead", u, 1_000, 2, true);
        // TTL 5s at t=10_000: "dead" (age 9000) evicts, "live" survives.
        assert_eq!(s.sweep_idle(10_000, 5_000), 1);
        assert!(s.latest("live").is_some());
        assert!(s.latest("dead").is_none());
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
        s.record_from_response(
            "s1",
            &gz,
            Some("gzip"),
            1000,
            ObservedPass {
                context_limit_tokens: 200_000,
                counted_bytes: None,
                causality: UsageRecordCausality {
                    sequence: 1,
                    idle_at_begin: true,
                },
            },
        );
        let u = s.latest("s1").unwrap();
        // total_input = 10 + 35000 + 120
        assert_eq!(u.current_total_input_tokens, 35_130);
        assert_eq!(u.context_limit_tokens, 200_000);
    }

    #[test]
    fn response_without_usage_is_ignored() {
        let s = UsageStore::new();
        s.record_from_response(
            "s1",
            b"event: ping\ndata: {}\n\n",
            None,
            1000,
            ObservedPass {
                context_limit_tokens: 200_000,
                counted_bytes: None,
                causality: UsageRecordCausality {
                    sequence: 1,
                    idle_at_begin: true,
                },
            },
        );
        assert_eq!(s.latest("s1"), None);
    }

    #[test]
    fn truncated_gzip_after_message_start_still_records_usage() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;

        let sse = "event: message_start\n\
            data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":11,\"cache_read_input_tokens\":22000,\"cache_creation_input_tokens\":9}}}\n\n\
            event: content_block_delta\n\
            data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"tail\"}}\n\n";
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(sse.as_bytes()).unwrap();
        let gz = enc.finish().unwrap();
        let truncated = &gz[..gz.len() - 8];

        let s = UsageStore::new();
        s.record_from_response(
            "s1",
            truncated,
            Some("gzip"),
            1000,
            ObservedPass {
                context_limit_tokens: 200_000,
                counted_bytes: None,
                causality: UsageRecordCausality {
                    sequence: 1,
                    idle_at_begin: true,
                },
            },
        );
        let usage = s.latest("s1").unwrap();
        assert_eq!(usage.current_total_input_tokens, 22_020);
        assert_eq!(usage.context_limit_tokens, 200_000);
    }

    #[test]
    fn stale_raw_completion_cannot_replace_newer_overlapping_fill() {
        let store = UsageStore::new();
        let high = TransformUsage {
            current_total_input_tokens: 150_000,
            context_limit_tokens: 1_000_000,
        };
        let low = TransformUsage {
            current_total_input_tokens: 40_000,
            context_limit_tokens: 167_000,
        };

        // A(seq1) began idle, then B(seq2) overlapped and completed first.
        store.record("k", high, 100, 2, false);
        store.record("k", low, 101, 1, true);

        let recorded = store.latest("k").unwrap();
        assert_eq!(recorded.current_total_input_tokens, 150_000);
        assert_eq!(recorded.context_limit_tokens, 1_000_000);
    }

    #[test]
    fn overlapping_spinner_subset_max_combines_without_advancing_sequence() {
        let store = UsageStore::new();
        store.record(
            "k",
            TransformUsage {
                current_total_input_tokens: 120_000,
                context_limit_tokens: 1_000_000,
            },
            100,
            1,
            true,
        );
        store.record(
            "k",
            TransformUsage {
                current_total_input_tokens: 30_000,
                context_limit_tokens: 167_000,
            },
            101,
            2,
            false,
        );

        let recorded = store.latest("k").unwrap();
        assert_eq!(recorded.current_total_input_tokens, 120_000);
        assert_eq!(recorded.context_limit_tokens, 1_000_000);
        assert_eq!(store.inner.lock().unwrap()["k"].sequence, 1);
    }

    #[test]
    fn idle_post_fold_successor_can_legitimately_drop_fill() {
        let store = UsageStore::new();
        store.record(
            "k",
            TransformUsage {
                current_total_input_tokens: 150_000,
                context_limit_tokens: 1_000_000,
            },
            100,
            1,
            true,
        );
        store.record(
            "k",
            TransformUsage {
                current_total_input_tokens: 25_000,
                context_limit_tokens: 167_000,
            },
            200,
            2,
            true,
        );

        let recorded = store.latest("k").unwrap();
        assert_eq!(recorded.current_total_input_tokens, 25_000);
        assert_eq!(recorded.context_limit_tokens, 1_000_000);
        assert_eq!(store.inner.lock().unwrap()["k"].sequence, 2);
    }

    #[test]
    fn gzip_decode_stops_at_cap_without_panic() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;
        let huge = vec![b'x'; 2 * 1024 * 1024];
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(&huge).unwrap();
        let gz = enc.finish().unwrap();
        let result = usage_from_gzip_prefix(&gz);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), None);
    }

    /// The estimate scales with the body being asked about, using the conversation's own
    /// last pass as the anchor.
    #[test]
    fn estimates_a_body_from_this_conversations_own_ratio() {
        let store = UsageStore::new();
        store.record_with_counted_bytes(
            "k",
            TransformUsage {
                current_total_input_tokens: 100_000,
                context_limit_tokens: 167_000,
            },
            1,
            1,
            true,
            Some(300_000),
        );
        // 3 bytes per token on this conversation's last pass.
        assert_eq!(store.estimate_tokens_for("k", 300_000), Some(100_000));
        assert_eq!(store.estimate_tokens_for("k", 600_000), Some(200_000));
    }

    /// Two conversations with different content have different ratios, and each must be
    /// judged by its own. A shared constant would be wrong for both: measured across real
    /// traffic the ratio spans roughly 1.4 to 4.5 bytes per token.
    #[test]
    fn estimates_each_conversation_by_its_own_ratio() {
        let store = UsageStore::new();
        let usage = |tokens| TransformUsage {
            current_total_input_tokens: tokens,
            context_limit_tokens: 167_000,
        };
        store.record_with_counted_bytes("dense", usage(100_000), 1, 1, true, Some(150_000));
        store.record_with_counted_bytes("sparse", usage(100_000), 1, 1, true, Some(450_000));
        assert_eq!(store.estimate_tokens_for("dense", 300_000), Some(200_000));
        assert_eq!(store.estimate_tokens_for("sparse", 300_000), Some(66_667));
    }

    /// Without an anchor there is no estimate, and saying so is the point: a caller must
    /// be able to tell "this conversation is under the limit" from "nothing is known about
    /// it yet", which is the state every session's first pass is in.
    #[test]
    fn refuses_to_estimate_without_an_anchor_from_this_conversation() {
        let store = UsageStore::new();
        assert_eq!(store.estimate_tokens_for("never-seen", 300_000), None);

        // Recorded through the plain path, which carries no byte size.
        store.record(
            "no-bytes",
            TransformUsage {
                current_total_input_tokens: 100_000,
                context_limit_tokens: 167_000,
            },
            1,
            1,
            true,
        );
        assert_eq!(store.estimate_tokens_for("no-bytes", 300_000), None);
    }

    /// Causal pressure remains MAX-combined, but sizing uses the actual input
    /// and counted-byte pair of the latest clean response, never that MAX mixture.
    #[test]
    fn overlapping_pressure_does_not_corrupt_the_last_clean_ratio() {
        let store = UsageStore::new();
        let usage = |tokens| TransformUsage {
            current_total_input_tokens: tokens,
            context_limit_tokens: 167_000,
        };
        store.record_with_counted_bytes("k", usage(100_000), 1, 5, true, Some(300_000));
        assert_eq!(store.estimate_tokens_for("k", 300_000), Some(100_000));
        store.record_with_counted_bytes("k", usage(60_000), 2, 6, false, Some(600_000));
        assert_eq!(
            store.latest("k").unwrap().current_total_input_tokens,
            100_000
        );
        assert_eq!(store.estimate_tokens_for("k", 300_000), Some(30_000));
    }
}
