//! Response-stream interception for the agent-directed `ctx_reduce` tool.
//!
//! `ctx_reduce` lets the model mark spent, tagged context discardable so the next
//! compaction pass drops it. On the Claude Code leg it is a REGISTERED-BUT-INERT MCP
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
//! Idempotency: the harness echoes the `tool_use`/`tool_result` pair back on the next
//! request as ordinary conversation content. Interception lives STRICTLY on the response
//! tee, never on request parsing, so an echoed pair is never re-read. The enqueue op is
//! additionally deduped server-side on `(conversation_key, canonicalized ranges)` as a
//! structural backstop.
//!
//! Name matching is by STABLE SUFFIX (`magic-context_ctx_reduce`), tolerating any
//! `mcp__<server-key>__` prefix: the suffix is layer-1 of the subc-mcp name
//! (`{module_id}_{tool}`, module-owned, never user-editable), while the middle
//! server-key segment lives in the user's `~/.claude.json` and is only convention-pinned
//! to `subc`. Suffix-matching means a hand-renamed MCP server entry still reduces instead
//! of silently no-opping.

use serde::Deserialize;

/// The stable, module-owned suffix of the registered `ctx_reduce` tool name. The full
/// canonical name on a standard install is `mcp__subc__magic-context_ctx_reduce`; only
/// this suffix is guaranteed stable (the `mcp__<server-key>__` prefix can drift if the
/// user renames the MCP server entry).
pub const REDUCE_TOOL_SUFFIX: &str = "magic-context_ctx_reduce";

/// The `ctx_reduce` input argument that carries the drop ranges, e.g. `{"drop":"3-5,9"}`.
/// This is the canonical `ctx_reduce` tool contract; the raw string is forwarded to
/// magic-context, which owns range canonicalization (so canonicalization lives in exactly
/// one place and the two sides cannot drift).
pub const REDUCE_DROP_ARG: &str = "drop";

/// A `ctx_reduce` call recovered from a response stream: the tool-use id (for
/// diagnostics/correlation) and the raw drop-range string exactly as the model emitted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReduceCall {
    /// The `tool_use` block id (e.g. `toolu_01...`). Kept for decision-log correlation;
    /// NOT used for dedup (dedup is on conversation_key + canonicalized ranges).
    pub tool_use_id: String,
    /// The raw value of the `drop` argument, verbatim (e.g. `"3-5,9"`). Empty when the
    /// model emitted the tool with no/empty `drop` — the caller may skip enqueuing those.
    pub drop_ranges_raw: String,
}

/// Whether `name` is the `ctx_reduce` tool, tolerating any `mcp__<server-key>__` prefix.
///
/// Matches on the module-owned suffix so a renamed MCP server entry still resolves. The
/// suffix is required to sit at a name boundary (start of string or right after a `_`
/// separator) so an unrelated tool that merely ends in the same characters cannot match.
pub fn is_reduce_tool(name: &str) -> bool {
    match name.strip_suffix(REDUCE_TOOL_SUFFIX) {
        // Exact match (no prefix) or the suffix follows the `__` namespace separator.
        Some(prefix) => prefix.is_empty() || prefix.ends_with("__"),
        None => false,
    }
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
    #[serde(rename = "type")]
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
struct ReduceInput {
    #[serde(default)]
    drop: Option<String>,
}

/// Parse all `ctx_reduce` calls out of a decoded response SSE stream.
///
/// The stream carries one or more `tool_use` content blocks, each streamed as a
/// `content_block_start` (with the block id + name), a run of
/// `content_block_delta`/`input_json_delta` fragments (the input JSON, split arbitrarily),
/// and a `content_block_stop`. Blocks are keyed by `index` because several stream
/// concurrently (a single response commonly emits multiple tool calls). Only blocks whose
/// tool name suffix-matches `ctx_reduce` are tracked; on their stop the assembled input is
/// parsed and the `drop` argument recovered.
///
/// Input MUST be already decompressed (the caller decodes gzip/deflate first, mirroring
/// the usage parse). Malformed events are skipped rather than aborting the scan, so a
/// truncated tail (e.g. a body clipped at the tee cap) still yields every complete call
/// ahead of the truncation.
pub fn parse_reduce_calls(sse: &str) -> Vec<ReduceCall> {
    use std::collections::HashMap;

    let mut pending: HashMap<u64, PendingBlock> = HashMap::new();
    let mut out: Vec<ReduceCall> = Vec::new();

    for line in sse.lines() {
        // SSE payloads live on `data:` lines; `event:` lines are redundant (the JSON
        // carries its own `type`). Tolerate optional whitespace after the colon.
        let Some(payload) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = payload.trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<SseEvent>(payload) else {
            continue;
        };

        match ev.kind.as_str() {
            "content_block_start" => {
                if let Some(cb) = ev.content_block {
                    if cb.kind == "tool_use"
                        && cb.name.as_deref().is_some_and(is_reduce_tool)
                    {
                        pending.insert(
                            ev.index,
                            PendingBlock {
                                tool_use_id: cb.id.unwrap_or_default(),
                                input_json: String::new(),
                            },
                        );
                    }
                }
            }
            "content_block_delta" => {
                if let Some(block) = pending.get_mut(&ev.index) {
                    if let Some(delta) = ev.delta {
                        if delta.kind == "input_json_delta" {
                            if let Some(frag) = delta.partial_json {
                                block.input_json.push_str(&frag);
                            }
                        }
                    }
                }
            }
            "content_block_stop" => {
                if let Some(block) = pending.remove(&ev.index) {
                    // An empty input streams as no deltas at all; treat as empty `drop`.
                    let drop_ranges_raw = if block.input_json.trim().is_empty() {
                        String::new()
                    } else {
                        match serde_json::from_str::<ReduceInput>(&block.input_json) {
                            Ok(parsed) => parsed.drop.unwrap_or_default(),
                            // Unparseable input (e.g. clipped at the cap): record the call
                            // with an empty range so the caller can surface it rather than
                            // silently dropping the whole interception.
                            Err(_) => String::new(),
                        }
                    };
                    out.push(ReduceCall {
                        tool_use_id: block.tool_use_id,
                        drop_ranges_raw,
                    });
                }
            }
            _ => {}
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matcher_accepts_canonical_and_renamed_prefixes() {
        // Canonical standard-install name.
        assert!(is_reduce_tool("mcp__subc__magic-context_ctx_reduce"));
        // Hand-renamed MCP server entry: prefix differs, suffix holds.
        assert!(is_reduce_tool("mcp__myserver__magic-context_ctx_reduce"));
        // Bare suffix (defensive; no MCP prefix).
        assert!(is_reduce_tool("magic-context_ctx_reduce"));
    }

    #[test]
    fn matcher_rejects_other_tools_and_near_misses() {
        assert!(!is_reduce_tool("mcp__subc__magic-context_ctx_search"));
        assert!(!is_reduce_tool("mcp__subc__magic-context_ctx_memory"));
        assert!(!is_reduce_tool("Read"));
        // A tool whose name merely ENDS in the characters but not at a `_` boundary must
        // not match (guards against `..._notreallymagic-context_ctx_reduce` collisions —
        // the char right before the suffix is not part of a `__` separator).
        assert!(!is_reduce_tool("xmagic-context_ctx_reduce"));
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
        let calls = parse_reduce_calls(&sse);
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
        let sse = stream_tool_use(
            1,
            "toolu_read",
            "Read",
            &["{\"file_path\":\"/x\"}"],
        );
        assert!(parse_reduce_calls(&sse).is_empty());
    }

    #[test]
    fn extracts_reduce_among_interleaved_blocks_by_index() {
        // A `Read` at index 1 and a reduce at index 2, deltas interleaved by index —
        // the parser must key accumulation on index and only emit the reduce.
        let sse = concat_interleaved();
        let calls = parse_reduce_calls(&sse);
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
        let stop = |idx: u64| format!("data: {{\"type\":\"content_block_stop\",\"index\":{idx}}}\n");
        s.push_str(&start(1, "toolu_read", "Read"));
        s.push_str(&start(2, "toolu_red", "mcp__subc__magic-context_ctx_reduce"));
        s.push_str(&delta(1, "{\"file_path\":"));
        s.push_str(&delta(2, "{\"drop\":\"1,"));
        s.push_str(&delta(1, "\"/a\"}"));
        s.push_str(&delta(2, "2-4\"}"));
        s.push_str(&stop(1));
        s.push_str(&stop(2));
        s
    }

    #[test]
    fn empty_drop_input_yields_empty_ranges_not_a_skip() {
        // The model emitted the tool with no `drop` (or an empty object): recorded with
        // empty ranges so the caller can observe/skip, not silently vanished.
        let sse = stream_tool_use(
            1,
            "toolu_empty",
            "mcp__subc__magic-context_ctx_reduce",
            &["{}"],
        );
        let calls = parse_reduce_calls(&sse);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].drop_ranges_raw, "");
    }

    #[test]
    fn truncated_tail_still_yields_completed_calls() {
        // A reduce completes, then a second block is clipped mid-stream (no stop) — the
        // completed one is still returned; the truncated one is dropped without aborting.
        let mut sse = stream_tool_use(
            1,
            "toolu_done",
            "mcp__subc__magic-context_ctx_reduce",
            &["{\"drop\":\"7\"}"],
        );
        sse.push_str("data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_cut\",\"name\":\"mcp__subc__magic-context_ctx_reduce\"}}\n");
        sse.push_str("data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"drop\"}\n");
        let calls = parse_reduce_calls(&sse);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].tool_use_id, "toolu_done");
        assert_eq!(calls[0].drop_ranges_raw, "7");
    }
}
