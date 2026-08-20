//! Cache-read probe: measure prompt-cache behavior across proxied turns.
//!
//! The value-milestone gate is cache-stability: driving a real Claude Code
//! session through the proxy and proving the provider's prompt-cache `cache_read`
//! ratio stays high across turns (a transform that reflows the prefix would bust
//! the cache; a stable frozen prefix keeps it warm). This module is the
//! MEASUREMENT half of that gate, built decode-independent so it can establish a
//! baseline under the identity transform NOW and be re-run unchanged after the
//! transform swap — one unknown at a time.
//!
//! Anthropic reports per-request cache usage in the SSE `message_start` event's
//! `message.usage` object:
//! - `input_tokens` — non-cached input this request.
//! - `cache_creation_input_tokens` — tokens WRITTEN to the cache (a cache miss
//!   that seeds it — a bust shows up here).
//! - `cache_read_input_tokens` — tokens SERVED from the cache (a warm hit).
//! - `output_tokens` — a PLACEHOLDER here. See the warning below.
//!
//! # This module reads the FIRST usage event, which is complete only for input
//!
//! Usage arrives TWICE in a streamed response, and the two are not the same fact.
//! Measured over 183 real captured responses:
//!
//! - The input figures are byte-identical in both events, 183 of 183. That is why
//!   reading the first one is correct for everything here and for the fill
//!   denominator, which is built from input alone.
//! - `output_tokens` DIFFERS in 183 of 183. The first event carries a placeholder
//!   in the low single digits (2, 3, 2 in the sampled runs) while the terminal
//!   `message_delta` carries the true count (496, 301, 229).
//!
//! The terminal event also carries fields absent here entirely:
//! `output_tokens_details.thinking_tokens` (non-zero on 114 of 183, agreeing with
//! whether the response contained thinking blocks on all 183), and an `iterations`
//! array.
//!
//! THE HAZARD IS THAT THE FIRST EVENT LOOKS FINISHED. It is a well-formed usage
//! object with every field present and every value plausible, so nothing about it
//! invites a second look. Anything that needs OUTPUT — billing, spend attribution,
//! anything reported to a ledger — must read the terminal `message_delta` instead,
//! or it will under-report by two orders of magnitude, uniformly, in a way no
//! consumer can detect: a small output count from a gateway is indistinguishable
//! from a gateway on a quiet box.
//!
//! Two further fields are dropped by the struct below rather than by the wire.
//! `cache_creation` arrives as a `{ephemeral_5m_input_tokens,
//! ephemeral_1h_input_tokens}` object beside the flat total, and the provider bills
//! 1h writes at a higher rate; this gateway places 1h markers deliberately, so its
//! writes measured 17,711 of 17,711 as 1h. `service_tier` and `inference_geo` are
//! present on every response observed. None of them are needed for cache
//! measurement, which is what this module is for — but a future consumer that
//! prices anything will need them, and they are unrecoverable once discarded.
//!
//! The proxy captures the response body byte-verbatim; since Claude Code
//! advertises `gzip`, the captured body is gzipped SSE. [`decode_body`] undoes
//! the transport encoding to recover the event text; [`parse_message_start_usage`]
//! pulls the usage; [`CacheReport`] tabulates a sequence into per-turn rows plus
//! the aggregate cache-read ratio.

use std::io::Read;

use serde::{Deserialize, Serialize};

/// Per-request cache usage, from a `message_start` event's `message.usage`.
///
/// Deliberately the four fields cache measurement needs, NOT the provider's whole
/// usage object — `output_tokens` here is the first event's placeholder, and the
/// thinking count, the 5m/1h cache-write split, `service_tier` and `inference_geo`
/// are all dropped. See this module's header before reusing this type for anything
/// that reports usage rather than measuring cache behaviour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Usage {
    pub input_tokens: u64,
    pub cache_creation_input_tokens: u64,
    pub cache_read_input_tokens: u64,
    pub output_tokens: u64,
}

impl Usage {
    /// Total input the model saw (fresh + cache-write + cache-read). The
    /// denominator for the cache-read ratio.
    pub fn total_input(&self) -> u64 {
        self.input_tokens + self.cache_creation_input_tokens + self.cache_read_input_tokens
    }

    /// Fraction of input served from the cache, in `[0.0, 1.0]`. Zero total input
    /// yields 0.0 (a degenerate request, not a cache failure).
    pub fn cache_read_ratio(&self) -> f64 {
        let total = self.total_input();
        if total == 0 {
            0.0
        } else {
            self.cache_read_input_tokens as f64 / total as f64
        }
    }
}

/// Maximum decompressed response bytes retained by diagnostic consumers.
pub const MAX_DECODED_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Undo a response body's transport `Content-Encoding` to recover bounded raw bytes.
/// `gzip` is decompressed; an empty/absent/`identity` encoding is passed through.
/// An unrecognized encoding or a decoded body over the cap is an error.
pub fn decode_body(body: &[u8], content_encoding: Option<&str>) -> Result<Vec<u8>, String> {
    decode_body_with_limit(body, content_encoding, MAX_DECODED_BODY_BYTES)
}

fn decode_body_with_limit(
    body: &[u8],
    content_encoding: Option<&str>,
    limit: usize,
) -> Result<Vec<u8>, String> {
    match content_encoding
        .map(|encoding| encoding.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("") | Some("identity") => {
            if body.len() > limit {
                return Err(format!("decoded body exceeds {limit} byte diagnostic cap"));
            }
            Ok(body.to_vec())
        }
        Some("gzip") => {
            let take_limit = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
            let mut decoder = flate2::read::GzDecoder::new(body).take(take_limit);
            let mut out = Vec::new();
            decoder
                .read_to_end(&mut out)
                .map_err(|error| format!("gzip decode: {error}"))?;
            if out.len() > limit {
                return Err(format!("decoded body exceeds {limit} byte diagnostic cap"));
            }
            Ok(out)
        }
        Some(other) => Err(format!("unsupported content-encoding '{other}'")),
    }
}

/// Parse the `message_start` event's `message.usage` out of an SSE stream.
///
/// The SSE body is a sequence of `event: <name>\ndata: <json>\n\n` records. We
/// scan for the `data:` line whose JSON has `type == "message_start"` and read
/// its `message.usage`. Returns `None` if no message_start usage is present
/// (a non-streaming or error response).
pub fn parse_message_start_usage(sse: &str) -> Option<Usage> {
    for line in sse.lines() {
        let payload = match line.strip_prefix("data:") {
            Some(p) => p.trim(),
            None => continue,
        };
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(payload) else {
            continue;
        };
        if value.get("type").and_then(|t| t.as_str()) != Some("message_start") {
            continue;
        }
        let usage = value.get("message").and_then(|m| m.get("usage"))?;
        return Some(usage_from_json(usage));
    }
    None
}

fn usage_from_json(usage: &serde_json::Value) -> Usage {
    let get = |k: &str| usage.get(k).and_then(|v| v.as_u64()).unwrap_or(0);
    Usage {
        input_tokens: get("input_tokens"),
        cache_creation_input_tokens: get("cache_creation_input_tokens"),
        cache_read_input_tokens: get("cache_read_input_tokens"),
        output_tokens: get("output_tokens"),
    }
}

/// Decode a captured response body (applying `content_encoding`) and extract its
/// `message_start` usage. Convenience over [`decode_body`] + [`parse_message_start_usage`].
pub fn usage_from_capture(
    body: &[u8],
    content_encoding: Option<&str>,
) -> Result<Option<Usage>, String> {
    let decoded = decode_body(body, content_encoding)?;
    let text = String::from_utf8_lossy(&decoded);
    Ok(parse_message_start_usage(&text))
}

/// One turn's measured cache behavior.
#[derive(Debug, Clone, Serialize)]
pub struct TurnRow {
    /// The exchange id (capture ordinal), for cross-referencing the dump dir.
    pub exchange_id: u64,
    pub usage: Usage,
    pub cache_read_ratio: f64,
}

/// A cache-behavior report over a sequence of turns, with the aggregate ratio.
#[derive(Debug, Clone, Serialize)]
pub struct CacheReport {
    pub turns: Vec<TurnRow>,
    /// Aggregate cache-read ratio = Σ cache_read / Σ total_input across turns.
    pub aggregate_cache_read_ratio: f64,
    pub total_input_tokens: u64,
    pub total_cache_read_tokens: u64,
    pub total_cache_creation_tokens: u64,
}

impl CacheReport {
    /// Build a report from `(exchange_id, usage)` rows, in turn order.
    pub fn from_turns(rows: impl IntoIterator<Item = (u64, Usage)>) -> Self {
        let mut turns = Vec::new();
        let mut total_input = 0u64;
        let mut total_read = 0u64;
        let mut total_create = 0u64;
        for (exchange_id, usage) in rows {
            total_input += usage.total_input();
            total_read += usage.cache_read_input_tokens;
            total_create += usage.cache_creation_input_tokens;
            turns.push(TurnRow {
                exchange_id,
                usage,
                cache_read_ratio: usage.cache_read_ratio(),
            });
        }
        let aggregate = if total_input == 0 {
            0.0
        } else {
            total_read as f64 / total_input as f64
        };
        Self {
            turns,
            aggregate_cache_read_ratio: aggregate,
            total_input_tokens: total_input,
            total_cache_read_tokens: total_read,
            total_cache_creation_tokens: total_create,
        }
    }

    /// Render a compact human-readable table (for the probe binary's stdout).
    pub fn render_table(&self) -> String {
        let mut out = String::new();
        out.push_str("exchange  input   cache_write  cache_read  output   read%\n");
        for t in &self.turns {
            out.push_str(&format!(
                "{:>8}  {:>5}  {:>11}  {:>10}  {:>6}  {:>5.1}\n",
                t.exchange_id,
                t.usage.input_tokens,
                t.usage.cache_creation_input_tokens,
                t.usage.cache_read_input_tokens,
                t.usage.output_tokens,
                t.cache_read_ratio * 100.0,
            ));
        }
        out.push_str(&format!(
            "AGGREGATE cache_read ratio: {:.1}%  (read {} / total_input {}, cache_write {})\n",
            self.aggregate_cache_read_ratio * 100.0,
            self.total_cache_read_tokens,
            self.total_input_tokens,
            self.total_cache_creation_tokens,
        ));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    // A representative message_start event (the exact usage shape observed live
    // from Claude Code 2.1.187 in the P0 probe), followed by a message_stop.
    const SSE: &str = "event: message_start\n\
        data: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-haiku-4-5\",\"usage\":{\"input_tokens\":10,\"cache_creation_input_tokens\":35559,\"cache_read_input_tokens\":0,\"output_tokens\":4}}}\n\n\
        event: message_stop\n\
        data: {\"type\":\"message_stop\"}\n\n";

    #[test]
    fn parses_usage_from_plain_sse() {
        let usage = parse_message_start_usage(SSE).unwrap();
        assert_eq!(usage.input_tokens, 10);
        assert_eq!(usage.cache_creation_input_tokens, 35559);
        assert_eq!(usage.cache_read_input_tokens, 0);
        assert_eq!(usage.output_tokens, 4);
    }

    #[test]
    fn decode_body_passes_through_plain() {
        assert_eq!(decode_body(b"hello", None).unwrap(), b"hello");
        assert_eq!(decode_body(b"hello", Some("identity")).unwrap(), b"hello");
    }

    #[test]
    fn decode_body_gunzips() {
        let gz = gzip(SSE.as_bytes());
        let decoded = decode_body(&gz, Some("gzip")).unwrap();
        assert_eq!(decoded, SSE.as_bytes());
    }

    #[test]
    fn decode_body_rejects_unknown_encoding() {
        assert!(decode_body(b"x", Some("br")).is_err());
    }

    #[test]
    fn bounded_decode_rejects_plain_and_gzip_expansion_over_limit() {
        let oversized = vec![b'x'; 33];
        assert!(decode_body_with_limit(&oversized, None, 32).is_err());
        let compressed = gzip(&oversized);
        assert!(decode_body_with_limit(&compressed, Some("gzip"), 32).is_err());
    }

    #[test]
    fn usage_from_gzipped_capture() {
        let gz = gzip(SSE.as_bytes());
        let usage = usage_from_capture(&gz, Some("gzip")).unwrap().unwrap();
        assert_eq!(usage.cache_creation_input_tokens, 35559);
    }

    #[test]
    fn cache_read_ratio_math() {
        // A warm turn: mostly cache_read.
        let warm = Usage {
            input_tokens: 10,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 990,
            output_tokens: 5,
        };
        assert!((warm.cache_read_ratio() - 0.99).abs() < 1e-9);
        // A cold turn: all cache_creation (a bust seeds the cache).
        let cold = Usage {
            input_tokens: 10,
            cache_creation_input_tokens: 990,
            cache_read_input_tokens: 0,
            output_tokens: 5,
        };
        assert_eq!(cold.cache_read_ratio(), 0.0);
    }

    #[test]
    fn zero_input_ratio_is_zero_not_nan() {
        let u = Usage::default();
        assert_eq!(u.cache_read_ratio(), 0.0);
    }

    #[test]
    fn report_aggregates_across_turns() {
        // Turn 1 seeds the cache (cold), turn 2+ read it warm — the shape a
        // stable frozen prefix produces (cold fold, then warm defers).
        let cold = Usage {
            input_tokens: 10,
            cache_creation_input_tokens: 1000,
            cache_read_input_tokens: 0,
            output_tokens: 5,
        };
        let warm = Usage {
            input_tokens: 10,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 1000,
            output_tokens: 5,
        };
        let report = CacheReport::from_turns([(0, cold), (1, warm), (2, warm)]);
        assert_eq!(report.turns.len(), 3);
        assert_eq!(report.total_cache_read_tokens, 2000);
        assert_eq!(report.total_cache_creation_tokens, 1000);
        // total_input = (10+1000) + (10+1000) + (10+1000) = 3030; read = 2000.
        assert!((report.aggregate_cache_read_ratio - (2000.0 / 3030.0)).abs() < 1e-9);
        assert!(report.render_table().contains("AGGREGATE cache_read ratio"));
    }

    #[test]
    fn no_message_start_is_none() {
        let sse = "event: error\ndata: {\"type\":\"error\"}\n\n";
        assert!(parse_message_start_usage(sse).is_none());
    }

    #[test]
    fn partial_usage_fields_fail_soft_to_zero() {
        // Anthropic omits the cache fields when they are zero, so a message_start
        // whose usage carries only input_tokens/output_tokens must parse (not
        // panic), with the absent cache fields read as 0 (the correct meaning of
        // "omitted when zero"), not a crash.
        let sse = "event: message_start\n\
            data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":42,\"output_tokens\":7}}}\n\n";
        let usage = parse_message_start_usage(sse).unwrap();
        assert_eq!(usage.input_tokens, 42);
        assert_eq!(usage.output_tokens, 7);
        assert_eq!(usage.cache_creation_input_tokens, 0);
        assert_eq!(usage.cache_read_input_tokens, 0);
        // total_input is just the present input; ratio is 0 (no cache read), not NaN.
        assert_eq!(usage.total_input(), 42);
        assert_eq!(usage.cache_read_ratio(), 0.0);
    }

    #[test]
    fn message_start_without_usage_object_is_none() {
        // A message_start that carries no usage object at all (malformed / an
        // unexpected shape) yields None (skipped), never a panic.
        let sse = "event: message_start\n\
            data: {\"type\":\"message_start\",\"message\":{\"model\":\"m\"}}\n\n";
        assert!(parse_message_start_usage(sse).is_none());
    }

    #[test]
    fn non_json_data_lines_are_skipped_not_fatal() {
        // A stray non-JSON data: line (ping/keepalive) must not crash the scan;
        // the real message_start is still found.
        let sse = "event: ping\n\
            data: not-json-just-a-ping\n\n\
            event: message_start\n\
            data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":5}}}\n\n";
        let usage = parse_message_start_usage(sse).unwrap();
        assert_eq!(usage.input_tokens, 5);
    }
}
