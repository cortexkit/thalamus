//! Response-stream interception for the agent-directed `ctx_reduce` tool.
//!
//! `ctx_reduce` lets the model mark spent, tagged context discardable for a later
//! eligible transform pass. On the Claude Code leg it is a registered-but-inert MCP
//! tool: the subc shim answers every call with a fixed constant ack (it cannot know the
//! calling lineage, so it must not carry the destructive effect), and the real effect
//! rides HERE. The gateway already tees every response body; this module reads the
//! model's `tool_use` for `ctx_reduce` out of that tee and hands back the requested drop
//! so the caller can enqueue it against the conversation the response belongs to — which
//! is exact by construction (the response is for one lineage, subagents keyed by their
//! agent id). The gateway never mutates the wire: the `tool_use` still streams to the
//! harness verbatim and the harness still runs the inert shim tool; interception is a
//! pure read of the streamed bytes, off the hot path.
//!
//! The harness echoes the `tool_use`/`tool_result` pair back on the next request as
//! ordinary conversation content. Interception lives strictly on the response tee, never
//! on request parsing, so an echoed pair is never re-read. Delivery uses the tool-use id
//! as a durable command identity; the server records it atomically with the append, making
//! outcome-unknown retries safe even after the original drop has been consumed.
//!
//! The parser accepts only the exact tool name authorized from this request's canonical
//! `tools` entry. A renamed, stale, or schema-drifted surface cannot trigger an effect.

use serde::Deserialize;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Mutex,
};

/// Parsing limits for one semantically complete response stream.
const MAX_REDUCE_CALLS_PER_RESPONSE: usize = 16;
const MAX_COMMAND_ID_BYTES: usize = 128;
const MAX_DROP_ARGUMENT_BYTES: usize = 4 * 1024;
const MAX_TOTAL_DROP_BYTES: usize = 16 * 1024;

/// The `ctx_reduce` input argument that carries the drop ranges, e.g. `{"drop":"3-5,9"}`.
/// This is the canonical `ctx_reduce` tool contract; the raw string is forwarded to
/// magic-context, which owns range canonicalization (so canonicalization lives in exactly
/// one place and the two sides cannot drift).
pub const REDUCE_DROP_ARG: &str = "drop";

/// A `ctx_reduce` call recovered from a response stream: the tool-use id (for
/// diagnostics/correlation) and the raw drop-range string exactly as the model emitted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReduceCall {
    /// The `tool_use` block id (e.g. `toolu_01...`). On the full-array path it is sent to
    /// Magic Context as the durable command id. On the step-contract path, which sends the
    /// drop over the daemon channel that served the response, it only lets this process
    /// skip a call it already delivered on that channel.
    pub tool_use_id: String,
    /// The raw value of the `drop` argument, verbatim (e.g. `"3-5,9"`). Empty when the
    /// model emitted the tool with no/empty `drop` — the caller may skip enqueuing those.
    pub drop_ranges_raw: String,
}

/// A bounded response-tee queue rejected work without blocking the stream path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReduceQueueError {
    Full,
    Closed,
}

impl std::fmt::Display for ReduceQueueError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full => formatter.write_str("reduce enqueue queue is full"),
            Self::Closed => formatter.write_str("reduce enqueue queue is closed"),
        }
    }
}

impl std::error::Error for ReduceQueueError {}

/// Nonblocking bridge from the response tee to the module-owned async enqueue worker.
/// Implementations must return immediately and must never perform network or storage I/O.
pub trait ReduceSink: Send + Sync {
    fn try_enqueue(
        &self,
        conversation_key: String,
        calls: Vec<ReduceCall>,
    ) -> Result<(), ReduceQueueError>;
}

/// A request-local delivery endpoint, captured before a response starts streaming.
#[derive(Clone)]
pub struct ResponseReduceSink(pub std::sync::Arc<dyn ReduceSink>);

impl std::fmt::Debug for ResponseReduceSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseReduceSink").finish_non_exhaustive()
    }
}

/// Bounded counters for the complete interception and enqueue path.
#[derive(Debug, Default)]
pub struct ReduceStats {
    armed: AtomicU64,
    intercepted: AtomicU64,
    queued: AtomicU64,
    queue_dropped: AtomicU64,
    parse_failed: AtomicU64,
    last_parse_error: Mutex<Option<String>>,
    server_queued: AtomicU64,
    server_noop: AtomicU64,
    server_duplicate: AtomicU64,
    server_unknown: AtomicU64,
    server_unknown_after_retry: AtomicU64,
    step_tags_acknowledged: AtomicU64,
    step_delivered: AtomicU64,
    step_duplicate: AtomicU64,
    enqueue_failed: AtomicU64,
    resolved: AtomicU64,
    tool_unauthorized: AtomicU64,
    // Cleared by the next authorized declaration; tool-less requests carry no verdict.
    last_tool_refused: AtomicBool,
}

/// A point-in-time `proxy.status` view of [`ReduceStats`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReduceStatsSnapshot {
    /// Forwarded requests whose response was watched for reduction calls.
    ///
    /// Every counter below this one starts from a reduction call appearing in a response,
    /// so when they are all zero they cannot say whether any response was watched in the
    /// first place. Two very different situations produce that same reading: nothing was
    /// ever watched (reduction is not reaching the response path at all), or everything
    /// was watched and no reduction was ever requested (ordinary, and not a fault). This
    /// counter separates them.
    pub armed: u64,
    pub intercepted: u64,
    pub queued: u64,
    pub queue_dropped: u64,
    pub parse_failed: u64,
    pub server_queued: u64,
    pub server_noop: u64,
    pub server_duplicate: u64,
    /// Tag numbers Magic Context did not recognize on a first-attempt tool reply.
    pub server_unknown: u64,
    /// Tag numbers Magic Context did not recognize after a transport retry; an
    /// earlier attempt may already have applied their drops.
    pub server_unknown_after_retry: u64,
    /// Sum of N from Magic Context's "N tags stamped" replies on the step-contract path.
    /// Magic Context counts tags that were already waiting to be dropped too, so this is
    /// the number of tags it acknowledged, not the number newly queued. `server_queued`
    /// counts only the full-array path's append receipts.
    pub step_tags_acknowledged: u64,
    /// Step-contract drop calls (`ctx_reduce` sent as a Magic Context tool call) that got
    /// a reply, including replies naming only unknown tags or refusing the call. Transport
    /// or module errors, and calls this process skipped as duplicates, don't count.
    pub step_delivered: u64,
    /// Step-contract drop calls skipped because the same daemon channel had already
    /// answered a call with that `tool_use` id.
    pub step_duplicate: u64,
    pub enqueue_failed: u64,
    /// Queued calls whose delivery reached a verdict, successful or not.
    ///
    /// This exists to be subtracted from `queued`, which is the only way to see calls that
    /// were admitted and then never resolved. The counters beside it cannot answer that:
    /// `server_noop` and `server_duplicate` fire only on their own shapes, `enqueue_failed`
    /// only on failure, and an ordinary success raises `server_queued` or
    /// `step_tags_acknowledged` by a tag count rather than by one per call.
    /// So none of them totals the calls
    /// that finished, and the difference this one makes computable would otherwise be
    /// invisible rather than merely uncounted.
    ///
    /// A small non-zero difference is ordinary in-flight work. A difference that persists
    /// while nothing is in flight is work the process accepted and lost, which is what a
    /// restart with a non-empty queue leaves behind.
    pub resolved: u64,
    /// Requests offering the authorized tool name with a definition this build refused.
    ///
    /// Refusing is correct, but it is otherwise invisible: the tool is advertised to the
    /// model, reduction silently does not arm, and no error appears anywhere. A non-zero
    /// value here means the two sides disagree about the tool's shape, which is
    /// indistinguishable from the tool simply being absent without this counter.
    pub tool_unauthorized: u64,
    /// Whether the latest request carrying the authorized tool name was refused.
    pub tool_refused_now: bool,
}

impl ReduceStats {
    pub fn record_intercepted(&self, count: usize) {
        self.intercepted.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn record_queued(&self, count: usize) {
        self.queued.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn record_queue_drop(&self, count: usize) {
        self.queue_dropped
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn record_parse_failure(&self, error: impl Into<String>) {
        const MAX_ERROR_BYTES: usize = 512;

        self.parse_failed.fetch_add(1, Ordering::Relaxed);
        let mut error = error.into();
        if error.len() > MAX_ERROR_BYTES {
            let mut end = MAX_ERROR_BYTES;
            while !error.is_char_boundary(end) {
                end -= 1;
            }
            error.truncate(end);
            error.push_str("...");
        }
        if let Ok(mut last) = self.last_parse_error.lock() {
            *last = Some(error);
        }
    }

    pub fn last_parse_error(&self) -> Option<String> {
        self.last_parse_error
            .lock()
            .ok()
            .and_then(|last| last.clone())
    }

    pub fn record_enqueue_result(&self, queued: u64, duplicate: bool) {
        self.server_queued.fetch_add(queued, Ordering::Relaxed);
        if duplicate {
            self.server_duplicate.fetch_add(1, Ordering::Relaxed);
        } else if queued == 0 {
            self.server_noop.fetch_add(1, Ordering::Relaxed);
        }
        self.resolved.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_enqueue_failure(&self, count: usize) {
        self.enqueue_failed
            .fetch_add(count as u64, Ordering::Relaxed);
        self.resolved.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub fn record_unknown(&self, count: u64, after_retry: bool) {
        let counter = if after_retry {
            &self.server_unknown_after_retry
        } else {
            &self.server_unknown
        };
        counter.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_step_answered(&self) {
        self.step_delivered.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_step_result(&self, acknowledged: u64, duplicate: bool) {
        self.step_tags_acknowledged
            .fetch_add(acknowledged, Ordering::Relaxed);
        if duplicate {
            self.step_duplicate.fetch_add(1, Ordering::Relaxed);
        }
        self.resolved.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns true only on entry into the refused state, for transition-only logging.
    pub fn record_tool_unauthorized(&self) -> bool {
        self.tool_unauthorized.fetch_add(1, Ordering::Relaxed);
        !self.last_tool_refused.swap(true, Ordering::Relaxed)
    }

    /// Tool-less requests cannot establish whether the advertised schema has recovered.
    pub fn record_tool_surface(&self, surface: crate::tool_surface::ReduceToolSurface) -> bool {
        use crate::tool_surface::ReduceToolSurface;
        match surface {
            ReduceToolSurface::Unauthorized => self.record_tool_unauthorized(),
            ReduceToolSurface::Authorized(_) => {
                self.last_tool_refused.store(false, Ordering::Relaxed);
                false
            }
            ReduceToolSurface::Absent => false,
        }
    }

    pub fn record_armed(&self) {
        self.armed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> ReduceStatsSnapshot {
        ReduceStatsSnapshot {
            armed: self.armed.load(Ordering::Relaxed),
            intercepted: self.intercepted.load(Ordering::Relaxed),
            queued: self.queued.load(Ordering::Relaxed),
            queue_dropped: self.queue_dropped.load(Ordering::Relaxed),
            parse_failed: self.parse_failed.load(Ordering::Relaxed),
            server_queued: self.server_queued.load(Ordering::Relaxed),
            server_noop: self.server_noop.load(Ordering::Relaxed),
            server_duplicate: self.server_duplicate.load(Ordering::Relaxed),
            server_unknown: self.server_unknown.load(Ordering::Relaxed),
            server_unknown_after_retry: self.server_unknown_after_retry.load(Ordering::Relaxed),
            step_tags_acknowledged: self.step_tags_acknowledged.load(Ordering::Relaxed),
            step_delivered: self.step_delivered.load(Ordering::Relaxed),
            step_duplicate: self.step_duplicate.load(Ordering::Relaxed),
            enqueue_failed: self.enqueue_failed.load(Ordering::Relaxed),
            resolved: self.resolved.load(Ordering::Relaxed),
            tool_unauthorized: self.tool_unauthorized.load(Ordering::Relaxed),
            tool_refused_now: self.last_tool_refused.load(Ordering::Relaxed),
        }
    }
}

/// Whether a response tool name exactly matches the definition authorized by the
/// corresponding provider request.
pub fn is_reduce_tool(name: &str, expected_name: &str) -> bool {
    name == expected_name
}

// ---- Anthropic streaming SSE event shapes (only the fields we read) --------------------

#[derive(Deserialize)]
struct SseEvent {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    index: u64,
    #[serde(default)]
    content_block: Option<ContentBlock>,
    #[serde(default)]
    delta: Option<Delta>,
}

#[derive(Deserialize)]
struct ContentBlock {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Deserialize)]
struct Delta {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    partial_json: Option<String>,
}

/// One tracked `tool_use` block being assembled across streamed deltas.
struct PendingBlock {
    tool_use_id: String,
    /// Concatenated `input_json_delta.partial_json` fragments (the tool input JSON).
    input_json: String,
}

/// The `drop` argument shape once the assembled tool input JSON is parsed.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReduceInput {
    #[serde(default)]
    drop: Option<String>,
}

/// Parse all `ctx_reduce` calls out of a complete decoded Anthropic SSE stream.
///
/// A destructive call is returned only when the stream is structurally sound and
/// terminates with `message_stop`. Any malformed event, unfinished tracked block,
/// invalid tool input, or unknown event kind rejects the entire interception. The
/// provider response is still forwarded unchanged; only the side effect is skipped.
/// Input must already be decompressed.
pub fn parse_reduce_calls(sse: &str, expected_tool_name: &str) -> Result<Vec<ReduceCall>, String> {
    use std::collections::HashMap;

    let mut pending: HashMap<u64, PendingBlock> = HashMap::new();
    let mut out: Vec<ReduceCall> = Vec::new();
    let mut total_drop_bytes = 0usize;
    let mut message_stopped = false;

    for (line_index, line) in sse.lines().enumerate() {
        let Some(payload) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = payload.trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let event: SseEvent = serde_json::from_str(payload)
            .map_err(|error| format!("invalid SSE JSON at line {}: {error}", line_index + 1))?;
        if message_stopped {
            return Err(format!(
                "event '{}' appears after message_stop at line {}",
                event.kind,
                line_index + 1
            ));
        }

        match event.kind.as_str() {
            "message_start" | "message_delta" | "ping" => {}
            "message_stop" => message_stopped = true,
            "error" => return Err("Anthropic stream contains an error event".to_string()),
            "content_block_start" => {
                let Some(block) = event.content_block else {
                    return Err(format!(
                        "content_block_start at line {} has no content_block",
                        line_index + 1
                    ));
                };
                if block.kind == "tool_use"
                    && block
                        .name
                        .as_deref()
                        .is_some_and(|name| is_reduce_tool(name, expected_tool_name))
                {
                    let tool_use_id = block.id.filter(|id| !id.is_empty()).ok_or_else(|| {
                        format!(
                            "ctx_reduce content_block_start at line {} has no tool id",
                            line_index + 1
                        )
                    })?;
                    if tool_use_id.len() > MAX_COMMAND_ID_BYTES {
                        return Err(format!(
                            "ctx_reduce tool id exceeds the {MAX_COMMAND_ID_BYTES} byte command-id limit"
                        ));
                    }
                    if pending
                        .insert(
                            event.index,
                            PendingBlock {
                                tool_use_id,
                                input_json: String::new(),
                            },
                        )
                        .is_some()
                    {
                        return Err(format!(
                            "duplicate ctx_reduce block index {} at line {}",
                            event.index,
                            line_index + 1
                        ));
                    }
                }
            }
            "content_block_delta" => {
                if let Some(block) = pending.get_mut(&event.index) {
                    let delta = event.delta.ok_or_else(|| {
                        format!(
                            "ctx_reduce delta at line {} has no delta body",
                            line_index + 1
                        )
                    })?;
                    if delta.kind != "input_json_delta" {
                        return Err(format!(
                            "ctx_reduce block {} received unsupported delta '{}'",
                            event.index, delta.kind
                        ));
                    }
                    let fragment = delta.partial_json.ok_or_else(|| {
                        format!(
                            "ctx_reduce input_json_delta at line {} has no partial_json",
                            line_index + 1
                        )
                    })?;
                    block.input_json.push_str(&fragment);
                }
            }
            "content_block_stop" => {
                if let Some(block) = pending.remove(&event.index) {
                    let input: ReduceInput =
                        serde_json::from_str(&block.input_json).map_err(|error| {
                            format!(
                                "ctx_reduce block {} has invalid input JSON: {error}",
                                event.index
                            )
                        })?;
                    let drop_ranges_raw = input.drop.ok_or_else(|| {
                        format!("ctx_reduce block {} has no drop argument", event.index)
                    })?;
                    if drop_ranges_raw.len() > MAX_DROP_ARGUMENT_BYTES {
                        return Err(format!(
                            "ctx_reduce block {} exceeds the {} byte drop limit",
                            event.index, MAX_DROP_ARGUMENT_BYTES
                        ));
                    }
                    if out.len() >= MAX_REDUCE_CALLS_PER_RESPONSE {
                        return Err(format!(
                            "Anthropic SSE exceeds the {MAX_REDUCE_CALLS_PER_RESPONSE} ctx_reduce call limit"
                        ));
                    }
                    total_drop_bytes = total_drop_bytes.saturating_add(drop_ranges_raw.len());
                    if total_drop_bytes > MAX_TOTAL_DROP_BYTES {
                        return Err(format!(
                            "Anthropic SSE exceeds the {MAX_TOTAL_DROP_BYTES} byte aggregate drop limit"
                        ));
                    }
                    out.push(ReduceCall {
                        tool_use_id: block.tool_use_id,
                        drop_ranges_raw,
                    });
                }
            }
            other => {
                return Err(format!(
                    "unsupported Anthropic SSE event '{other}' at line {}",
                    line_index + 1
                ))
            }
        }
    }

    if !message_stopped {
        return Err("Anthropic SSE ended without message_stop".to_string());
    }
    if !pending.is_empty() {
        return Err("Anthropic SSE ended with unfinished ctx_reduce blocks".to_string());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_verdict_refusal_and_authorization_track_transitions() {
        use crate::tool_surface::{ReduceToolSurface, CTX_REDUCE_TOOL_NAME};
        let stats = ReduceStats::default();
        assert!(!stats.snapshot().tool_refused_now);
        assert!(stats.record_tool_surface(ReduceToolSurface::Unauthorized));
        assert!(stats.snapshot().tool_refused_now);
        assert!(!stats.record_tool_surface(ReduceToolSurface::Unauthorized));
        assert_eq!(stats.snapshot().tool_unauthorized, 2);
        assert!(!stats.record_tool_surface(ReduceToolSurface::Authorized(CTX_REDUCE_TOOL_NAME)));
        assert!(!stats.snapshot().tool_refused_now);
        assert!(stats.record_tool_surface(ReduceToolSurface::Unauthorized));
        assert_eq!(stats.snapshot().tool_unauthorized, 3);
    }

    #[test]
    fn tool_verdict_absent_preserves_latest_refusal() {
        use crate::tool_surface::ReduceToolSurface;
        let stats = ReduceStats::default();
        assert!(!stats.record_tool_surface(ReduceToolSurface::Absent));
        assert!(!stats.snapshot().tool_refused_now);
        stats.record_tool_surface(ReduceToolSurface::Unauthorized);
        assert!(!stats.record_tool_surface(ReduceToolSurface::Absent));
        assert!(stats.snapshot().tool_refused_now);
        assert_eq!(stats.snapshot().tool_unauthorized, 1);
    }

    #[test]
    fn enqueue_stats_distinguish_durable_duplicates_from_noops() {
        let stats = ReduceStats::default();
        stats.record_enqueue_result(0, true);
        stats.record_enqueue_result(0, false);
        stats.record_enqueue_result(2, false);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.server_duplicate, 1);
        assert_eq!(snapshot.server_noop, 1);
        assert_eq!(snapshot.server_queued, 2);
    }

    /// Every verdict shape has to raise `resolved`, or the difference from `queued`
    /// silently stops meaning "admitted and never finished" and starts meaning "admitted
    /// and not finished in one of the ways this happens to count". So this spans all four
    /// shapes at once: a success carrying several dropped tags, a success carrying none, a
    /// durable duplicate, and an exhausted delivery. Asserting the total rather than each
    /// shape is what makes it fail if any single arm stops counting.
    #[test]
    fn every_delivery_verdict_is_counted_so_the_unfinished_remainder_is_computable() {
        let stats = ReduceStats::default();
        stats.record_queued(5);
        // Seven dropped tags on one call, so the tag total and the call count cannot be
        // confused: an implementation counting tags would read 8 here rather than 4.
        stats.record_enqueue_result(7, false);
        stats.record_enqueue_result(0, false);
        stats.record_enqueue_result(0, true);
        stats.record_enqueue_failure(1);

        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot.resolved, 4,
            "a delivery reached a verdict without being counted, so the remainder overstates \
             what was lost"
        );
        assert_eq!(
            snapshot.queued - snapshot.resolved,
            1,
            "the unfinished remainder is wrong: {} admitted against {} resolved",
            snapshot.queued,
            snapshot.resolved
        );
        // The remainder counts calls, not the tags a call dropped. Pinning the tag total
        // separately is what keeps the two from being fed from each other.
        assert_eq!(
            snapshot.server_queued, 7,
            "the store's tag total moved unexpectedly"
        );
    }

    /// A queue drop is not a verdict. Nothing was delivered and nothing reported back, so
    /// counting it as resolved would hide exactly the calls this remainder exists to expose.
    #[test]
    fn a_dropped_call_never_reaches_a_verdict() {
        let stats = ReduceStats::default();
        stats.record_queued(2);
        stats.record_queue_drop(1);

        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot.resolved, 0,
            "a call that was never delivered was counted as having finished"
        );
        assert_eq!(
            snapshot.queued - snapshot.resolved,
            2,
            "both admitted calls are still unfinished"
        );
    }

    #[test]
    fn parse_stats_retain_the_latest_failure_reason() {
        let stats = ReduceStats::default();
        stats.record_parse_failure("first");
        stats.record_parse_failure("second");
        assert_eq!(stats.snapshot().parse_failed, 2);
        assert_eq!(stats.last_parse_error().as_deref(), Some("second"));

        stats.record_parse_failure("é".repeat(300));
        let bounded = stats.last_parse_error().unwrap();
        assert!(bounded.len() <= 515);
        assert!(bounded.ends_with("..."));
    }

    #[test]
    #[ignore]
    fn replay_captured_anthropic_response_is_semantically_complete() {
        let path = std::env::var("AIPROXY_REDUCE_RESPONSE")
            .expect("set AIPROXY_REDUCE_RESPONSE to a captured response body");
        let body = std::fs::read(path).expect("read captured response body");
        let encoding = std::env::var("AIPROXY_REDUCE_RESPONSE_ENCODING").ok();
        let decoded = crate::cache_probe::decode_body(&body, encoding.as_deref())
            .expect("decode captured response body");
        let sse = std::str::from_utf8(&decoded).expect("decoded response must be UTF-8");
        parse_reduce_calls(sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME)
            .expect("captured response must be a complete Anthropic stream");
    }

    #[test]
    fn matcher_accepts_only_the_request_authorized_exact_name() {
        let expected = crate::tool_surface::CTX_REDUCE_TOOL_NAME;
        assert!(is_reduce_tool(expected, expected));
        for other in [
            "mcp__myserver__magic-context_ctx_reduce",
            "magic-context_ctx_reduce",
            "mcp__subc__magic-context_ctx_search",
            "Read",
            "xmagic-context_ctx_reduce",
        ] {
            assert!(
                !is_reduce_tool(other, expected),
                "unexpected match for {other}"
            );
        }
    }

    /// Build a streamed tool_use block the way Anthropic emits it: a start event, the
    /// input JSON split across arbitrary delta fragments, then a stop. Mirrors the real
    /// captured shape (verified against dogfood capture 312).
    fn stream_tool_use(index: u64, id: &str, name: &str, input_fragments: &[&str]) -> String {
        let mut s = String::new();
        s.push_str(&format!(
            "event: content_block_start\ndata: {{\"type\":\"content_block_start\",\"index\":{index},\"content_block\":{{\"type\":\"tool_use\",\"id\":\"{id}\",\"name\":\"{name}\",\"input\":{{}}}}}}\n\n"
        ));
        for frag in input_fragments {
            // `partial_json` is itself a JSON string, so escape the fragment.
            let escaped = serde_json::to_string(frag).unwrap();
            s.push_str(&format!(
                "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":{index},\"delta\":{{\"type\":\"input_json_delta\",\"partial_json\":{escaped}}}}}\n\n"
            ));
        }
        s.push_str(&format!(
            "event: content_block_stop\ndata: {{\"type\":\"content_block_stop\",\"index\":{index}}}\n\n"
        ));
        s.push_str("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
        s
    }

    #[test]
    fn extracts_a_single_reduce_call_split_across_deltas() {
        // `{"drop":"3-5,9"}` split the way a real stream fragments it.
        let sse = stream_tool_use(
            1,
            "toolu_abc",
            "mcp__subc__magic-context_ctx_reduce",
            &["{\"", "drop", "\":", " \"3-5", ",9\"}"],
        );
        let calls = parse_reduce_calls(&sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME).unwrap();
        assert_eq!(
            calls,
            vec![ReduceCall {
                tool_use_id: "toolu_abc".to_string(),
                drop_ranges_raw: "3-5,9".to_string(),
            }]
        );
    }

    #[test]
    fn ignores_non_reduce_tool_uses() {
        // A `Read` tool call must not be mistaken for a reduce call.
        let sse = stream_tool_use(1, "toolu_read", "Read", &["{\"file_path\":\"/x\"}"]);
        assert!(
            parse_reduce_calls(&sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn accepts_terminal_message_delta_without_nested_type() {
        let sse = concat!(
            "data: {\"type\":\"message_start\"}\n\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\"}}\n\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\"}}\n\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null}}\n\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        assert!(
            parse_reduce_calls(sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn extracts_reduce_among_interleaved_blocks_by_index() {
        // A `Read` at index 1 and a reduce at index 2, deltas interleaved by index —
        // the parser must key accumulation on index and only emit the reduce.
        let sse = concat_interleaved();
        let calls = parse_reduce_calls(&sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].drop_ranges_raw, "1,2-4");
    }

    /// Two tool_use blocks whose delta events are interleaved on the wire (index 1 = Read,
    /// index 2 = reduce), exercising per-index accumulation.
    fn concat_interleaved() -> String {
        let mut s = String::new();
        let start = |idx: u64, id: &str, name: &str| {
            format!("data: {{\"type\":\"content_block_start\",\"index\":{idx},\"content_block\":{{\"type\":\"tool_use\",\"id\":\"{id}\",\"name\":\"{name}\"}}}}\n")
        };
        let delta = |idx: u64, frag: &str| {
            let esc = serde_json::to_string(frag).unwrap();
            format!("data: {{\"type\":\"content_block_delta\",\"index\":{idx},\"delta\":{{\"type\":\"input_json_delta\",\"partial_json\":{esc}}}}}\n")
        };
        let stop =
            |idx: u64| format!("data: {{\"type\":\"content_block_stop\",\"index\":{idx}}}\n");
        s.push_str(&start(1, "toolu_read", "Read"));
        s.push_str(&start(
            2,
            "toolu_red",
            "mcp__subc__magic-context_ctx_reduce",
        ));
        s.push_str(&delta(1, "{\"file_path\":"));
        s.push_str(&delta(2, "{\"drop\":\"1,"));
        s.push_str(&delta(1, "\"/a\"}"));
        s.push_str(&delta(2, "2-4\"}"));
        s.push_str(&stop(1));
        s.push_str(&stop(2));
        s.push_str("data: {\"type\":\"message_stop\"}\n");
        s
    }

    #[test]
    fn missing_drop_argument_rejects_the_interception() {
        let sse = stream_tool_use(
            1,
            "toolu_empty",
            "mcp__subc__magic-context_ctx_reduce",
            &["{}"],
        );
        let error =
            parse_reduce_calls(&sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME).unwrap_err();
        assert!(error.contains("no drop argument"), "{error}");
    }

    #[test]
    fn oversized_drop_argument_rejects_the_entire_interception() {
        let input = format!(
            r#"{{"drop":"{}"}}"#,
            "1".repeat(MAX_DROP_ARGUMENT_BYTES + 1)
        );
        let sse = stream_tool_use(
            0,
            "toolu_big",
            crate::tool_surface::CTX_REDUCE_TOOL_NAME,
            &[&input],
        );
        assert!(
            parse_reduce_calls(&sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME)
                .unwrap_err()
                .contains("drop limit")
        );
    }

    #[test]
    fn unknown_event_rejects_the_entire_interception() {
        let sse = "data: {\"type\":\"future_destructive_event\"}\n\ndata: {\"type\":\"message_stop\"}\n\n";
        assert!(
            parse_reduce_calls(sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME)
                .unwrap_err()
                .contains("unsupported Anthropic SSE event")
        );
    }

    #[test]
    fn incomplete_stream_rejects_all_completed_calls() {
        let mut sse = stream_tool_use(
            1,
            "toolu_done",
            "mcp__subc__magic-context_ctx_reduce",
            &["{\"drop\":\"7\"}"],
        );
        let terminal = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let position = sse.rfind(terminal).expect("helper has terminal event");
        sse.truncate(position);
        sse.push_str("data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_cut\",\"name\":\"mcp__subc__magic-context_ctx_reduce\"}}\n");
        sse.push_str("data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"drop\"}\n");

        assert!(parse_reduce_calls(&sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME).is_err());
    }

    /// A complete tool block without the terminal event violates only this gate.
    /// Adding malformed JSON or another unfinished block would let an earlier
    /// parser refusal mask the missing message_stop check.
    #[test]
    fn completed_call_without_message_stop_is_refused_by_name() {
        let mut sse = stream_tool_use(
            1,
            "toolu_done",
            crate::tool_surface::CTX_REDUCE_TOOL_NAME,
            &["{\"drop\":\"7\"}"],
        );
        let terminal = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let position = sse.rfind(terminal).expect("helper has terminal event");
        sse.truncate(position);
        let error = parse_reduce_calls(&sse, crate::tool_surface::CTX_REDUCE_TOOL_NAME)
            .expect_err("a clipped stream must not return completed destructive calls");
        assert_eq!(error, "Anthropic SSE ended without message_stop");
    }
}
