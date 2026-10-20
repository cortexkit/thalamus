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
//! Pressure is process-local, but the measured request-size ratio is durable for the
//! async Claude Code gateway. Keeping those signals separate lets a restart recover
//! the estimate without inventing provider usage or context pressure.

use std::{
    collections::{HashMap, HashSet},
    io::Read,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, OptionalExtension};

use crate::{
    cache_probe::{parse_message_start_usage, usage_from_capture, Usage},
    transform::TransformUsage,
};

/// Schema namespace for persisted request-size measurements.
pub const RATIO_NAMESPACE: &str = "cc_usage_token_ratio";
const RATIO_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
/// Migration creating the per-conversation request-size measurement table.
pub const RATIO_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE cc_usage_token_ratio (
        conversation_key TEXT PRIMARY KEY,
        input_tokens INTEGER NOT NULL CHECK (input_tokens > 0),
        counted_bytes INTEGER NOT NULL CHECK (counted_bytes > 0),
        updated_at_ms INTEGER NOT NULL CHECK (updated_at_ms >= 0)
    );",
}];

type Measurement = (u64, u64);

/// One response's measured input-token count and its matching request-byte basis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestSizeMeasurement {
    pub input_tokens: u64,
    pub counted_bytes: u64,
    pub updated_at_ms: i64,
}

fn current_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn read_measurement(row: &rusqlite::Row<'_>) -> rusqlite::Result<Measurement> {
    let integer = |index| {
        let value: i64 = row.get(index)?;
        u64::try_from(value).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                index,
                rusqlite::types::Type::Integer,
                Box::new(error),
            )
        })
    };
    Ok((integer(0)?, integer(1)?))
}

fn ratios_equal(left: Option<Measurement>, right: Option<Measurement>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some((left_tokens, left_bytes)), Some((right_tokens, right_bytes))) => {
            left_tokens as u128 * right_bytes as u128 == right_tokens as u128 * left_bytes as u128
        }
        _ => false,
    }
}

fn load_measurement(store: &SqliteStore, key: &str) -> Result<Option<Measurement>, StoreError> {
    store.with_conn(|conn| {
        conn.query_row(
            "SELECT input_tokens, counted_bytes FROM cc_usage_token_ratio WHERE conversation_key = ?1",
            [key],
            read_measurement,
        )
        .optional()
    })
}

fn save_measurement_if_changed(
    store: &SqliteStore,
    key: &str,
    measurement: Measurement,
    updated_at_ms: i64,
) -> Result<(), StoreError> {
    store.with_conn(|conn| {
        persist_measurement_on(
            conn,
            key,
            RequestSizeMeasurement {
                input_tokens: measurement.0,
                counted_bytes: measurement.1,
                updated_at_ms,
            },
        )
    })
}

/// Add this response's request-size ratio to the caller's SQLite transaction so it
/// commits with the response's terminal completion. Leave the row unchanged when the
/// old and new ratios are equivalent.
pub fn persist_measurement_on(
    conn: &rusqlite::Connection,
    key: &str,
    measurement: RequestSizeMeasurement,
) -> rusqlite::Result<()> {
    if measurement.input_tokens == 0 || measurement.counted_bytes == 0 {
        return Ok(());
    }
    let input_tokens = i64::try_from(measurement.input_tokens)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let counted_bytes = i64::try_from(measurement.counted_bytes)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let previous = conn
        .query_row(
            "SELECT input_tokens, counted_bytes FROM cc_usage_token_ratio WHERE conversation_key = ?1",
            [key],
            read_measurement,
        )
        .optional()?;
    // Equivalent numerator/denominator pairs describe the same calibration, so a
    // changed request that leaves its measured ratio intact needs no database write.
    if ratios_equal(
        previous,
        Some((measurement.input_tokens, measurement.counted_bytes)),
    ) {
        return Ok(());
    }
    conn.execute(
        "INSERT INTO cc_usage_token_ratio
         (conversation_key, input_tokens, counted_bytes, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(conversation_key) DO UPDATE SET
             input_tokens = excluded.input_tokens,
             counted_bytes = excluded.counted_bytes,
             updated_at_ms = excluded.updated_at_ms",
        params![key, input_tokens, counted_bytes, measurement.updated_at_ms],
    )?;
    Ok(())
}

fn response_usage(body: &[u8], content_encoding: Option<&str>) -> Option<Usage> {
    usage_from_response_prefix(body, content_encoding)
        .ok()
        .flatten()
        .or_else(|| {
            let decoded = crate::cache_probe::decode_body(body, content_encoding).ok()?;
            let value: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
            if value["type"] != "message" {
                return None;
            }
            let fields = value.get("usage")?.as_object()?;
            // Cache counts cannot replace an absent base input count in a non-streaming
            // reply; without that field, this response gives no usable size measurement.
            let input_tokens = fields
                .get("input_tokens")
                .and_then(serde_json::Value::as_u64)?;
            let count = |key: &str| {
                fields
                    .get(key)
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0)
            };
            Some(Usage {
                input_tokens,
                cache_read_input_tokens: count("cache_read_input_tokens"),
                cache_creation_input_tokens: count("cache_creation_input_tokens"),
                output_tokens: count("output_tokens"),
            })
        })
}

/// A usage entry: the observed usage plus when it was recorded (the eviction clock).
#[derive(Debug, Clone, Copy)]
struct UsageEntry {
    usage: TransformUsage,
    last_record_ms: i64,
    /// Sequence of the latest causally replaceable record. Overlapping or older
    /// completions MAX-combine usage without advancing this fence.
    sequence: u64,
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
    measurements: Arc<Mutex<HashMap<String, Option<Measurement>>>>,
    persistence: Arc<Mutex<Option<Arc<SqliteStore>>>>,
    measurement_write_gate: Arc<Mutex<()>>,
}

impl Default for UsageStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            measurements: Arc::new(Mutex::new(HashMap::new())),
            persistence: Arc::new(Mutex::new(None)),
            measurement_write_gate: Arc::new(Mutex::new(())),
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

    /// Request-size ratios use the daemon's SQLite store so they survive restarts;
    /// usage-pressure entries remain process-local. Attach the store once the caller has
    /// resolved the daemon's `store.db` handle.
    pub fn attach_persistence(&self, store: Arc<SqliteStore>) -> Result<(), StoreError> {
        let _writes = self
            .measurement_write_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let migration = store.migrate(RATIO_NAMESPACE, RATIO_MIGRATIONS)?;
        if migration.store_ahead() {
            return Err(StoreError::Io(std::io::Error::other(
                "token ratio schema is ahead of this binary",
            )));
        }
        let now_ms = current_time_ms();
        let expired_before_ms = now_ms.saturating_sub(RATIO_RETENTION_MS);
        store.with_conn(|conn| {
            conn.execute(
                "DELETE FROM cc_usage_token_ratio WHERE updated_at_ms < ?1",
                [expired_before_ms],
            )?;
            Ok(())
        })?;
        let cached = {
            let measurements = self
                .measurements
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            measurements
                .iter()
                .filter_map(|(key, measurement)| measurement.map(|value| (key.clone(), value)))
                .collect::<Vec<_>>()
        };
        *self
            .persistence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(store.clone());
        for (key, measurement) in cached {
            if let Err(error) = save_measurement_if_changed(&store, &key, measurement, now_ms) {
                tracing::warn!(%error, "persisting pre-existing request-size measurement failed");
            }
        }
        Ok(())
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
    /// Returns None when neither a clean response nor the store has supplied a
    /// usable counted-byte measurement; estimate_request applies its one-token-per-four-counted-bytes fallback.
    pub fn estimate_tokens_for(&self, key: &str, bytes: u64) -> Option<u64> {
        let (observed_tokens, observed_bytes) = self.measurement_for(key)?;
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

    fn measurement_for(&self, key: &str) -> Option<Measurement> {
        {
            let measurements = self
                .measurements
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(measurement) = measurements.get(key) {
                return *measurement;
            }
        }
        let store = self
            .persistence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let Some(store) = store else {
            return self
                .measurements
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(key)
                .copied()
                .flatten();
        };
        let measurement = match load_measurement(&store, key) {
            Ok(measurement) => measurement,
            Err(error) => {
                tracing::warn!(%error, "loading persisted request-size measurement failed");
                return self
                    .measurements
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(key)
                    .copied()
                    .flatten();
            }
        };
        let mut measurements = self
            .measurements
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *measurements.entry(key.to_string()).or_insert(measurement)
    }

    fn record_measurement(
        &self,
        key: &str,
        measurement: Measurement,
        updated_at_ms: i64,
        persist: bool,
    ) {
        {
            self.measurements
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(key.to_string(), Some(measurement));
        }
        if persist {
            let store = self
                .persistence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(store) = store {
                // Direct callers have no terminal turn transaction to join; SQLite skips
                // a write when this conversation's stored ratio is unchanged.
                if let Err(error) =
                    save_measurement_if_changed(&store, key, measurement, updated_at_ms)
                {
                    tracing::warn!(%error, "persisting request-size measurement failed");
                }
            }
        }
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
        self.record_with_counted_bytes_inner(
            key,
            usage,
            now_ms,
            UsageRecordCausality {
                sequence,
                idle_at_begin,
            },
            counted_bytes,
            true,
        );
    }

    fn record_with_counted_bytes_inner(
        &self,
        key: &str,
        usage: TransformUsage,
        now_ms: i64,
        causality: UsageRecordCausality,
        counted_bytes: Option<u64>,
        persist: bool,
    ) {
        let UsageRecordCausality {
            sequence,
            idle_at_begin,
        } = causality;
        let _writes = self
            .measurement_write_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A response may report output while omitting or reporting zero input. That is
        // useful pressure data, but it cannot provide a request-bytes-per-input-token measurement.
        if usage.current_total_input_tokens > 0 {
            if let Some(bytes) = counted_bytes.filter(|bytes| *bytes > 0) {
                self.record_measurement(
                    key,
                    (usage.current_total_input_tokens, bytes),
                    now_ms,
                    persist,
                );
            }
        }
        let mut entries = self.entries();
        let Some(previous) = entries.get(key).copied() else {
            entries.insert(
                key.to_string(),
                UsageEntry {
                    usage,
                    last_record_ms: now_ms,
                    sequence,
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
        self.record_from_response_inner(key, body, content_encoding, now_ms, pass, true);
    }

    pub(crate) fn record_from_response_in_turn(
        &self,
        key: &str,
        body: &[u8],
        content_encoding: Option<&str>,
        now_ms: i64,
        pass: ObservedPass,
    ) {
        self.record_from_response_inner(key, body, content_encoding, now_ms, pass, false);
    }

    fn record_from_response_inner(
        &self,
        key: &str,
        body: &[u8],
        content_encoding: Option<&str>,
        now_ms: i64,
        pass: ObservedPass,
        persist: bool,
    ) {
        let usage = response_usage(body, content_encoding);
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
            self.record_with_counted_bytes_inner(
                key,
                to_transform_usage(usage, pass.context_limit_tokens),
                now_ms,
                pass.causality,
                pass.counted_bytes,
                persist,
            );
        }
    }

    /// Return the request-size measurement a clean response would provide without
    /// changing usage state. The proxy sends this with the turn's durable completion.
    pub fn request_measurement_from_response(
        &self,
        body: &[u8],
        content_encoding: Option<&str>,
        counted_bytes: u64,
        updated_at_ms: i64,
    ) -> Option<RequestSizeMeasurement> {
        let input_tokens = response_usage(body, content_encoding)?.total_input();
        (input_tokens > 0 && counted_bytes > 0).then_some(RequestSizeMeasurement {
            input_tokens,
            counted_bytes,
            updated_at_ms,
        })
    }

    /// Evict entries not recorded within `idle_ttl_ms` before `now_ms`. This is the
    /// usage store's OWN eviction clock (`last_record`), deliberately independent of
    /// the instance map's (`last_traffic`) even though they share one sweep loop — so
    /// a change to one policy can never silently move the other. The ratio cache is kept
    /// only for conversations that remain active on this same clock; persisted ratios
    /// reload when an evicted conversation is estimated again. Returns evicted count.
    pub fn sweep_idle(&self, now_ms: i64, idle_ttl_ms: i64) -> usize {
        let _writes = self
            .measurement_write_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (evicted, active) = {
            let mut entries = self.entries();
            let before = entries.len();
            entries.retain(|_, entry| now_ms.saturating_sub(entry.last_record_ms) < idle_ttl_ms);
            let active = entries.keys().cloned().collect::<HashSet<_>>();
            (before - entries.len(), active)
        };
        self.measurements
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|key, _| active.contains(key));
        evicted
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

    fn persistent_db(dir: &tempfile::TempDir) -> Arc<SqliteStore> {
        let descriptor = cortexkit_store::StorageDescriptor {
            module_id: "thalamus-usage-tests".into(),
            storage_namespace: "thalamus-usage-tests".into(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: dir.path().join("store.db").to_string_lossy().into_owned(),
            },
        };
        Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap())
    }

    fn measured_usage(tokens: u64) -> TransformUsage {
        TransformUsage {
            current_total_input_tokens: tokens,
            context_limit_tokens: 200_000,
        }
    }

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
    fn sweep_idle_evicts_cached_measurements_and_reloads_persisted_ratio() {
        let dir = tempfile::tempdir().unwrap();
        let db = persistent_db(&dir);
        let store = UsageStore::new();
        store.attach_persistence(db).unwrap();
        let recorded_at = current_time_ms();
        store.record_with_counted_bytes(
            "idle",
            measured_usage(100),
            recorded_at,
            1,
            true,
            Some(200),
        );
        assert!(store.measurements.lock().unwrap().contains_key("idle"));
        assert_eq!(store.estimate_tokens_for("unknown", 100), None);
        assert!(store.measurements.lock().unwrap().contains_key("unknown"));

        assert_eq!(store.sweep_idle(recorded_at + 10_000, 5_000), 1);
        let measurements = store.measurements.lock().unwrap();
        assert!(!measurements.contains_key("idle"));
        assert!(!measurements.contains_key("unknown"));
        drop(measurements);

        assert_eq!(store.estimate_tokens_for("idle", 100), Some(50));
        assert_eq!(store.measurements.lock().unwrap()["idle"], Some((100, 200)));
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
    fn non_streaming_response_without_input_tokens_is_not_a_reading() {
        let store = UsageStore::new();
        let body =
            br#"{"type":"message","usage":{"cache_read_input_tokens":120,"output_tokens":5}}"#;
        assert_eq!(response_usage(body, None), None);
        assert_eq!(
            store.request_measurement_from_response(body, None, 200, current_time_ms()),
            None
        );
        store.record_from_response(
            "session",
            body,
            None,
            current_time_ms(),
            ObservedPass {
                context_limit_tokens: 200_000,
                counted_bytes: Some(200),
                causality: UsageRecordCausality {
                    sequence: 1,
                    idle_at_begin: true,
                },
            },
        );
        assert_eq!(store.latest("session"), None);
        assert_eq!(store.estimate_tokens_for("session", 200), None);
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

    #[test]
    fn a_measured_estimate_survives_a_usage_store_restart() {
        let dir = tempfile::tempdir().unwrap();
        let body = vec![b'x'; 400];
        let first = UsageStore::new();
        let db = persistent_db(&dir);
        first.attach_persistence(db.clone()).unwrap();

        let cold = first.estimate_request("session", &body);
        assert_eq!(cold.basis, crate::token_estimate::EstimateBasis::Cold);
        assert_eq!(cold.tokens, 100);
        first.record_with_counted_bytes(
            "session",
            measured_usage(600),
            current_time_ms(),
            1,
            true,
            Some(300),
        );
        let measured = first.estimate_request("session", &body);
        assert_eq!(
            measured.basis,
            crate::token_estimate::EstimateBasis::Measured
        );
        assert_eq!(measured.tokens, 800);

        drop(first);
        drop(db);
        let restarted = UsageStore::new();
        restarted.attach_persistence(persistent_db(&dir)).unwrap();
        let after_restart = restarted.estimate_request("session", &body);
        assert_eq!(
            after_restart.basis,
            crate::token_estimate::EstimateBasis::Measured
        );
        assert_eq!(after_restart.tokens, 800);
    }

    #[test]
    fn attach_persistence_prunes_ratios_older_than_thirty_days() {
        let dir = tempfile::tempdir().unwrap();
        let db = persistent_db(&dir);
        let first = UsageStore::new();
        first.attach_persistence(db.clone()).unwrap();
        let now = current_time_ms();
        first.record_with_counted_bytes(
            "expired",
            measured_usage(100),
            now - RATIO_RETENTION_MS - 60_000,
            1,
            true,
            Some(200),
        );
        first.record_with_counted_bytes(
            "recent",
            measured_usage(100),
            now - RATIO_RETENTION_MS + 60_000,
            2,
            true,
            Some(200),
        );

        drop(first);
        drop(db);
        let restarted_db = persistent_db(&dir);
        let restarted = UsageStore::new();
        restarted.attach_persistence(restarted_db.clone()).unwrap();
        assert_eq!(restarted.estimate_tokens_for("expired", 100), None);
        assert_eq!(restarted.estimate_tokens_for("recent", 100), Some(50));
        let rows: i64 = restarted_db
            .with_conn(|conn| {
                conn.query_row("SELECT count(*) FROM cc_usage_token_ratio", [], |row| {
                    row.get(0)
                })
            })
            .unwrap();
        assert_eq!(rows, 1);
    }

    #[test]
    fn zero_or_absent_input_usage_does_not_replace_the_persisted_ratio() {
        let dir = tempfile::tempdir().unwrap();
        let db = persistent_db(&dir);
        let first = UsageStore::new();
        first.attach_persistence(db.clone()).unwrap();
        first.record_with_counted_bytes(
            "session",
            measured_usage(100),
            current_time_ms(),
            1,
            true,
            Some(200),
        );
        let pass = |sequence| ObservedPass {
            context_limit_tokens: 200_000,
            counted_bytes: Some(400),
            causality: UsageRecordCausality {
                sequence,
                idle_at_begin: true,
            },
        };
        first.record_from_response(
            "session",
            br#"event: message_start
data: {"type":"message_start","message":{"usage":{"input_tokens":0,"output_tokens":5}}}

"#,
            None,
            2,
            pass(2),
        );
        first.record_from_response(
            "session",
            br#"event: message_start
data: {"type":"message_start","message":{"usage":{"output_tokens":5}}}

"#,
            None,
            3,
            pass(3),
        );

        assert_eq!(first.estimate_tokens_for("session", 100), Some(50));
        drop(first);
        drop(db);
        let restarted = UsageStore::new();
        restarted.attach_persistence(persistent_db(&dir)).unwrap();
        assert_eq!(restarted.estimate_tokens_for("session", 100), Some(50));
    }

    #[test]
    fn persisted_conversations_keep_independent_ratios() {
        let dir = tempfile::tempdir().unwrap();
        let db = persistent_db(&dir);
        let first = UsageStore::new();
        first.attach_persistence(db.clone()).unwrap();
        let parent = crate::conversation_key::conversation_key("session", None, 0);
        let subagent = crate::conversation_key::conversation_key("session", Some("agent-1"), 0);
        let now = current_time_ms();
        first.record_with_counted_bytes(&parent, measured_usage(60), now, 1, true, Some(120));
        first.record_with_counted_bytes(&subagent, measured_usage(60), now, 1, true, Some(360));

        drop(first);
        drop(db);
        let restarted = UsageStore::new();
        restarted.attach_persistence(persistent_db(&dir)).unwrap();
        assert_eq!(restarted.estimate_tokens_for(&parent, 360), Some(180));
        assert_eq!(restarted.estimate_tokens_for(&subagent, 360), Some(60));
    }

    #[test]
    fn a_clear_lineage_does_not_inherit_the_previous_ratio() {
        let dir = tempfile::tempdir().unwrap();
        let old_key = crate::conversation_key::conversation_key("session", None, 0);
        let cleared_key = crate::conversation_key::conversation_key("session", None, 1);
        let db = persistent_db(&dir);
        let first = UsageStore::new();
        first.attach_persistence(db.clone()).unwrap();
        first.record_with_counted_bytes(
            &old_key,
            measured_usage(100),
            current_time_ms(),
            1,
            true,
            Some(200),
        );

        drop(first);
        drop(db);
        let restarted = UsageStore::new();
        restarted.attach_persistence(persistent_db(&dir)).unwrap();
        assert_eq!(restarted.estimate_tokens_for(&old_key, 100), Some(50));
        assert_eq!(restarted.estimate_tokens_for(&cleared_key, 100), None);
        let cleared = restarted.estimate_request(&cleared_key, &[b'x'; 100]);
        assert_eq!(cleared.basis, crate::token_estimate::EstimateBasis::Cold);
        assert_eq!(cleared.tokens, 25);
    }

    #[test]
    fn an_unchanged_ratio_does_not_rewrite_its_stored_measurement() {
        let dir = tempfile::tempdir().unwrap();
        let db = persistent_db(&dir);
        let store = UsageStore::new();
        store.attach_persistence(db.clone()).unwrap();
        let observer = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        let data_version = || {
            observer
                .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
                .unwrap()
        };
        let before_measurement = data_version();
        store.record_with_counted_bytes("session", measured_usage(100), 1, 1, true, Some(200));
        let after_insert = data_version();
        assert_ne!(
            after_insert, before_measurement,
            "the first ratio was not saved"
        );
        store.record_with_counted_bytes("session", measured_usage(200), 2, 2, true, Some(400));
        assert_eq!(
            data_version(),
            after_insert,
            "an equivalent ratio wrote to SQLite"
        );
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
