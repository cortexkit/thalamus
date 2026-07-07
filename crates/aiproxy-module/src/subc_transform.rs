//! `SubcTransform` — the value-leg transform: decode the intercepted Anthropic
//! request into CK, route it to magic-context's transform over subc, and
//! byte-splice the compacted prefix back into the original request bytes.
//!
//! Flow (see docs/p2-value-design.md):
//!   decode(raw) → strip leading system → assign per-message mids (sidecar) →
//!   submit v2 {mid,ordinal,ck} envelope (serializer_profile "claude-code-anthropic",
//!   full_array_fingerprint, usage) → parse TransformResponse → split by
//!   coverage_ordinal → verbatim-tail tripwire → map synthetic prefix to
//!   SummaryMessage → byte-splice → Rewritten.
//!
//! Degrade (never fails the turn, feeds aiproxy-core's decide_forward):
//!   - DecodeError (structural garbage — real CC never produces it) → Unavailable.
//!   - CallError NotSent/OutcomeUnknown/Module → Unavailable.
//!   - need_full_sync → Unavailable (the transform could not answer).
//!   - a tripwire mismatch / unsupported summary shape / malformed response →
//!     RawOnlyFence (forward only the current raw request; never replay LKG).
//!   - coverage_ordinal None (MC did not fold this pass) → Passthrough (forward
//!     the raw request verbatim; nothing was compacted).

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aiproxy_core::{
    byte_splice::{locate_messages, splice_messages_prefix, SummaryMessage},
    check_splice, MidStore, SpliceElement, Transform, TransformInput, TransformOutcome,
    TransformResult, TransformUsage, UsageStore,
};
use async_trait::async_trait;
use llmr_ck::{CkMessage, Role};
use llmr_provider::families::anthropic_decode;
use serde::{Deserialize, Serialize};
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::ck_map::{
    content_fingerprint_ck, is_synthetic, splice_element, strip_transport_cache_directives,
    summary_message,
};

const HARNESS_CLAUDE_CODE: &str = "claude-code";
const SERIALIZER_PROFILE: &str = "claude-code-anthropic";

/// One submitted message on the transform wire: the `{mid, ordinal, ck}` envelope
/// (mid/ordinal are sidecar fields, never part of the rendered CK).
#[derive(Debug, Clone, Serialize)]
struct WireMessage<'a> {
    mid: String,
    ordinal: u64,
    ck: &'a CkMessage,
}

/// The v2 transform request (mirrors MC's TransformRequest — the fields ai-proxy
/// sends; MC-owned fields it ignores are omitted). `usage` and
/// `full_array_fingerprint` ARE sent (this leg is the LKG consumer).
#[derive(Debug, Clone, Serialize)]
struct TransformRequest<'a> {
    kind: &'static str,
    v: u32,
    serializer_profile: &'static str,
    session_id: &'a str,
    render_config: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    full_array_fingerprint: Option<String>,
    messages: Vec<WireMessage<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    usage: Option<WireUsage>,
}

#[derive(Debug, Clone, Serialize)]
struct WireUsage {
    current_total_input_tokens: u64,
    context_limit_tokens: u64,
}

/// The v2 transform response (the fields ai-proxy reads; MC diagnostics are
/// ignored via serde's unknown-field default).
#[derive(Debug, Clone, Deserialize)]
struct TransformResponse {
    status: String,
    #[serde(default)]
    full_array_fingerprint: Option<String>,
    #[serde(default)]
    coverage_ordinal: Option<u64>,
    #[serde(default)]
    ck_messages: Option<Vec<CkMessage>>,
}

/// Fill-tiered request deadlines for the compaction transform, keyed on the
/// request's context fill. These are CO-OWNED contract constants sourced from
/// `magic-context`'s `mc-module::historian` and consumed VERBATIM (no consumer-side
/// margin arithmetic) — a retune propagates by re-vendoring the value here, never a
/// silent divergence. See the tier logic in [`request_budget`].
///
/// Below the emergency fill the transform NEVER blocks the request on model work
/// (magic-context fires the summarizer async, between passes), so a multi-minute
/// wait there is a wedge, not a working fold: this shorter budget turns a wedge
/// stall from ~22 minutes into 2. It also covers unknown fill (first pass / no usage
/// history), where the session is nearly always small.
const MAX_NONEMERGENCY_REQUEST_BUDGET: Duration = Duration::from_secs(120);

/// The request budget at emergency fill (`>= EMERGENCY_PERCENTAGE`). At emergency,
/// magic-context runs inline compaction that legitimately takes minutes, AND
/// forwarding the raw request would overflow the context — so waiting beats failing.
/// Unchanged from the original single-timeout backstop.
const MAX_EMERGENCY_REQUEST_BUDGET: Duration = Duration::from_secs(1500);

/// The context-fill percentage at or above which magic-context enters emergency
/// (inline) compaction — mirrors `magic-context`'s `scheduler::EMERGENCY_PERCENTAGE`.
/// Computing fill from the same wire `usage` magic-context tiers on means this
/// proxy's tier selection and magic-context's emergency determination agree by
/// construction.
const EMERGENCY_PERCENTAGE: f64 = 95.0;

/// Per-tier deadline-trip counters for `proxy.status`. A trip in the NONEMERGENCY
/// tier is a wedge caught (working as designed — a below-emergency request should
/// never take minutes). A trip in the EMERGENCY tier is either a genuinely
/// pathological fold or a wrong budget — the two must be distinguishable at a
/// glance, so they are counted separately rather than as one "timeout" number.
#[derive(Debug, Default)]
pub struct DeadlineStats {
    pub nonemergency_trips: AtomicU64,
    pub emergency_trips: AtomicU64,
}

impl DeadlineStats {
    /// A snapshot `(nonemergency_trips, emergency_trips)` for `proxy.status`.
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.nonemergency_trips.load(Ordering::Relaxed),
            self.emergency_trips.load(Ordering::Relaxed),
        )
    }
}

/// The request budget for a fill signal: emergency fill gets the long inline budget,
/// everything else (including UNKNOWN fill — no usage yet) gets the short
/// non-emergency budget. Returns the budget and whether it is the emergency tier
/// (for trip attribution).
fn request_budget(usage: Option<TransformUsage>) -> (Duration, bool) {
    let is_emergency = usage
        .filter(|u| u.context_limit_tokens > 0)
        .map(|u| {
            100.0 * u.current_total_input_tokens as f64 / u.context_limit_tokens as f64
                >= EMERGENCY_PERCENTAGE
        })
        .unwrap_or(false);
    if is_emergency {
        (MAX_EMERGENCY_REQUEST_BUDGET, true)
    } else {
        (MAX_NONEMERGENCY_REQUEST_BUDGET, false)
    }
}

fn record_deadline_trip(stats: &DeadlineStats, is_emergency: bool) {
    let counter = if is_emergency {
        &stats.emergency_trips
    } else {
        &stats.nonemergency_trips
    };
    counter.fetch_add(1, Ordering::Relaxed);
}

async fn call_with_budget<F>(
    call: F,
    budget: Duration,
    is_emergency: bool,
    deadline_stats: &DeadlineStats,
) -> Result<Vec<u8>, TransformOutcome>
where
    F: Future<Output = Result<Vec<u8>, CallError>>,
{
    let started = Instant::now();
    match tokio::time::timeout(budget, call).await {
        Ok(Ok(bytes)) => Ok(bytes),
        // Surface a module-handler rejection verbatim: it carries the actionable
        // code+message (e.g. magic-context's `transform_failed: CK message block
        // identity drift`). Every other CallError is a transport-tier failure that
        // degrades the same way, so a catch-all maps them all to Unavailable — and
        // keeps this compiling if the sibling CallError enum gains new variants.
        Ok(Err(CallError::Module(err))) => Err(TransformOutcome::Unavailable(format!(
            "transform error: {} — {}",
            err.code, err.message
        ))),
        Ok(Err(other)) => {
            // Attribute a deadline trip to its tier: an error at/after the budget is
            // the deadline firing (nonemergency trip = wedge caught; emergency trip =
            // pathological fold or wrong budget). A faster error is an ordinary
            // transport failure, not a trip.
            if started.elapsed() >= budget {
                record_deadline_trip(deadline_stats, is_emergency);
            }
            Err(TransformOutcome::Unavailable(format!(
                "transform call failed: {other}"
            )))
        }
        Err(_) => {
            record_deadline_trip(deadline_stats, is_emergency);
            Err(TransformOutcome::Unavailable(format!(
                "transform call deadline exceeded after {}ms",
                budget.as_millis()
            )))
        }
    }
}

/// The transform backed by a subc consumer route to magic-context, plus the mid
/// sidecar it assigns per-message identities with.
pub struct SubcTransform {
    consumer: Arc<SubcConsumer>,
    module_id: String,
    call_opts: CallOptions,
    mids: Arc<MidStore>,
    /// The per-conversation token-pressure store, read by the RESOLVED conversation
    /// key (not the bare session-id) so a subagent and a post-`/clear` lineage read
    /// their own fill, never the parent's. The stored `TransformUsage` already
    /// carries its context-limit denominator (baked in at record time), so no
    /// separate limit is needed here.
    usage_store: UsageStore,
    deadline_stats: Arc<DeadlineStats>,
}

impl SubcTransform {
    pub fn new(
        consumer: Arc<SubcConsumer>,
        module_id: impl Into<String>,
        mids: Arc<MidStore>,
        usage_store: UsageStore,
    ) -> Self {
        Self {
            consumer,
            module_id: module_id.into(),
            // The per-call timeout is set from the fill-tiered request budget at call
            // time (see request_budget); the value here is a placeholder overwritten
            // before every call, never used as-is.
            call_opts: CallOptions::default(),
            mids,
            usage_store,
            deadline_stats: Arc::new(DeadlineStats::default()),
        }
    }

    /// The shared per-tier deadline-trip counters (for `proxy.status`).
    pub fn deadline_stats(&self) -> Arc<DeadlineStats> {
        Arc::clone(&self.deadline_stats)
    }

    fn target(&self) -> RouteTarget {
        RouteTarget::ToolProvider {
            module_id: self.module_id.clone(),
        }
    }

    /// Build the magic-context bind identity on the RESOLVED conversation key — the
    /// composite `(session_id, agent_id?, epoch)`, not the bare session-id. This is
    /// the load-bearing propagation: magic-context scopes its per-conversation
    /// boundary/frozen-set on `session`, so binding on the composite is what keeps a
    /// parent, its subagents, and a post-`/clear` lineage as SEPARATE conversations
    /// to magic-context — the piece that closes the silent-truncation path.
    fn bind_identity(&self, key: &str, input: &TransformInput) -> BindIdentity {
        BindIdentity {
            project_root: input
                .project_root
                .as_deref()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            harness: HARNESS_CLAUDE_CODE.to_string(),
            session: key.to_string(),
        }
    }
}

#[async_trait]
impl Transform for SubcTransform {
    async fn apply(&self, input: &TransformInput) -> TransformResult {
        let agent_id = input.agent_id.as_deref();

        // A degrade before the lineage is resolved still needs a scope key for the
        // LKG lookup: use the CURRENT lineage key (a read-only epoch lookup, no switch
        // detection — a pre-decode failure is never a lineage switch). `None` only if
        // even that store read fails, in which case the pipeline falls back to the
        // bare session-id.
        let degrade = |outcome: TransformOutcome| TransformResult {
            conversation_key: self
                .mids
                .current_conversation_key(&input.session_id, agent_id)
                .ok(),
            outcome,
        };

        // 1. decode the intercepted request into CK. Structural garbage → degrade.
        let decoded = match anthropic_decode::decode(&input.body) {
            Ok(d) => d,
            Err(e) => return degrade(TransformOutcome::Unavailable(format!("decode: {e}"))),
        };

        // 2. strip the leading Role::System run decode prepends — submit
        //    conversation messages only (1:1 with the wire messages array).
        let mut conversation: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|m| m.role == Role::System)
            .collect();

        // 2b. Strip transport-layer cache directives before submitting: a directive
        //    like Claude Code's cache_control moves between turns, and magic-context
        //    would read that as a same-id-changed-bytes identity violation under our
        //    (deliberately directive-insensitive) ids. The forwarded request is spliced
        //    from the original bytes (directives intact), so only the copy magic-context
        //    sees is normalized. See strip_transport_cache_directives.
        for msg in &mut conversation {
            strip_transport_cache_directives(msg);
        }

        // 3. Resolve the conversation lineage AND assign mids in one atomic step. For
        //    a parent this runs switch-detection (a `/clear` bumps the epoch and forks
        //    the key BEFORE the bind below); a subagent reads the parent's epoch. The
        //    resolved key is THE scope key for the MC bind, usage, and LKG.
        let fps: Vec<String> = conversation.iter().map(content_fingerprint_ck).collect();
        let resolved =
            match self
                .mids
                .resolve_and_assign_fps(&input.session_id, agent_id, &fps, now_ms())
            {
                Ok(r) => r,
                Err(e) => return degrade(TransformOutcome::Unavailable(format!("lineage: {e:?}"))),
            };
        let key = resolved.conversation_key;
        let assigned = resolved.assigned;

        // 4. Read the token-pressure signal under the RESOLVED key (a fresh lineage
        //    reads no stale fill), and build + send the v2 request keyed on it.
        let usage = self.usage_store.latest(&key);
        let messages: Vec<WireMessage> = conversation
            .iter()
            .zip(&assigned)
            .map(|(ck, a)| WireMessage {
                mid: a.mid.clone(),
                ordinal: a.ordinal,
                ck,
            })
            .collect();
        let fingerprint = array_fingerprint(&conversation);
        let request = TransformRequest {
            kind: "transform",
            v: 2,
            serializer_profile: SERIALIZER_PROFILE,
            session_id: &key,
            render_config: format!("{SERIALIZER_PROFILE}\u{241f}claude-code"),
            full_array_fingerprint: Some(fingerprint.clone()),
            messages,
            usage: usage.map(|u| WireUsage {
                current_total_input_tokens: u.current_total_input_tokens,
                context_limit_tokens: u.context_limit_tokens,
            }),
        };
        let body = match serde_json::to_vec(&request) {
            Ok(b) => b,
            Err(e) => {
                return TransformResult {
                    outcome: TransformOutcome::Unavailable(format!("encode request: {e}")),
                    conversation_key: Some(key),
                }
            }
        };

        // Fill-tiered deadline: a wedged transform below emergency fill must fail
        // open fast (raw passthrough is safe there), while the emergency inline fold
        // keeps its long budget (raw would overflow). The budget is both the SDK call
        // timeout and an outer timeout around the entire call future, so queueing or
        // flow-control waits outside the SDK's own timer cannot wedge this request.
        let (budget, is_emergency) = request_budget(usage);
        let call_opts = CallOptions {
            timeout: budget,
            ..self.call_opts.clone()
        };
        let call = self.consumer.call(
            self.target(),
            self.bind_identity(&key, input),
            body,
            call_opts,
        );
        let resp_bytes =
            match call_with_budget(call, budget, is_emergency, &self.deadline_stats).await {
                Ok(bytes) => bytes,
                Err(outcome) => {
                    return TransformResult {
                        outcome,
                        conversation_key: Some(key),
                    }
                }
            };
        let resp: TransformResponse = match serde_json::from_slice(&resp_bytes) {
            Ok(r) => r,
            Err(e) => {
                return TransformResult {
                    outcome: TransformOutcome::RawOnlyFence(format!("decode response: {e}")),
                    conversation_key: Some(key),
                }
            }
        };

        // 5. plan the byte-splice from the response (pure).
        let outcome = plan_outcome(&input.body, &conversation, &assigned, &fingerprint, &resp);
        TransformResult {
            outcome,
            conversation_key: Some(key),
        }
    }
}

/// Resolve MC's response into a forward outcome. Pure over (original body,
/// submitted conversation CK, their assigned mids/ordinals, the sent fingerprint,
/// the response) so the whole decode→split→tripwire→splice decision is testable
/// without a live consumer.
fn plan_outcome(
    body: &[u8],
    conversation: &[CkMessage],
    assigned: &[aiproxy_core::AssignedMid],
    sent_fingerprint: &str,
    resp: &TransformResponse,
) -> TransformOutcome {
    // need_full_sync (we send full arrays, so this is a staleness signal) → degrade;
    // the next pass re-sends full and recovers.
    if resp.status != "ok" {
        return TransformOutcome::Unavailable(format!("transform status {}", resp.status));
    }
    // The echoed fingerprint is a cross-check, never the key.
    if let Some(echo) = &resp.full_array_fingerprint {
        if echo != sent_fingerprint {
            return TransformOutcome::RawOnlyFence("fingerprint echo mismatch".into());
        }
    }
    // coverage_ordinal absent → MC did not fold this pass → forward raw verbatim.
    let Some(coverage) = resp.coverage_ordinal else {
        return TransformOutcome::Passthrough;
    };
    let Some(ck_messages) = resp.ck_messages.as_deref() else {
        return TransformOutcome::RawOnlyFence("ok response missing ck_messages".into());
    };

    // wire_boundary = count of submitted messages with ordinal <= coverage (the
    // compacted prefix). Ordinals increase monotonically with position, so this is
    // a clean leading count.
    let wire_boundary = assigned.iter().filter(|a| a.ordinal <= coverage).count();

    // Split MC's returned array: leading synthetic messages are the summary; the
    // rest is the returned tail.
    let synthetic_count = ck_messages.iter().take_while(|m| is_synthetic(m)).count();
    let returned_tail = &ck_messages[synthetic_count..];
    let original_tail = &conversation[wire_boundary..];

    // Verbatim-tail tripwire: MC must return my tail unchanged (v1). A mismatch is
    // an MC gate violation, so the only safe forward is the current raw request.
    if returned_tail.len() != original_tail.len() {
        return TransformOutcome::RawOnlyFence(format!(
            "tail length mismatch: returned {} vs original {}",
            returned_tail.len(),
            original_tail.len()
        ));
    }
    for (r, o) in returned_tail.iter().zip(original_tail) {
        if content_fingerprint_ck(r) != content_fingerprint_ck(o) {
            return TransformOutcome::RawOnlyFence("verbatim-tail tripwire: tail modified".into());
        }
    }

    // Map the synthetic summary prefix to renderable SummaryMessages (text-only).
    let mut summary: Vec<SummaryMessage> = Vec::with_capacity(synthetic_count);
    for m in &ck_messages[..synthetic_count] {
        match summary_message(m) {
            Ok(s) => summary.push(s),
            Err(e) => return TransformOutcome::RawOnlyFence(format!("summary shape: {}", e.0)),
        }
    }

    // Nothing to compact (no leading prefix covered) → forward raw.
    if wire_boundary == 0 {
        return TransformOutcome::Passthrough;
    }

    // Splice-validity fence (defense-in-depth behind magic-context's own boundary
    // fencing): confirm the cut at `wire_boundary` does not sever a tool/approval
    // arc, split an assembly group, or strand signed thinking. A trip means the
    // transform's fence failed or this proxy's mapping is wrong — a BUG, not an
    // outage — so it returns SpliceUnsafe: forward the current raw request, never
    // consult LKG, and surface a page-worthy counter. Crucially NOT a boundary
    // back-off: the boundary is the transform's durable minted state (it froze the
    // summary against exactly this cut), so splicing at a different one would fork
    // the transform's frozen view of the session.
    let elements: Vec<SpliceElement> = conversation
        .iter()
        .zip(assigned)
        .map(|(ck, a)| splice_element(&a.mid, ck))
        .collect();
    if let Err(e) = check_splice(&elements, wire_boundary) {
        let mid = elements
            .get(wire_boundary.saturating_sub(1))
            .map(|el| el.id.as_str())
            .unwrap_or("?");
        return TransformOutcome::SpliceUnsafe(format!("boundary at mid={mid} unsafe: {e:?}"));
    }

    // Byte-splice the summary into the original request bytes.
    let located = match locate_messages(body) {
        Ok(l) => l,
        Err(e) => return TransformOutcome::RawOnlyFence(format!("locate messages: {e:?}")),
    };
    match splice_messages_prefix(body, &located, wire_boundary, &summary) {
        Ok(bytes) => TransformOutcome::Rewritten(bytes),
        Err(e) => TransformOutcome::RawOnlyFence(format!("splice: {e:?}")),
    }
}

/// A stable fingerprint over the submitted CK array's marker-insensitive content
/// (the LKG identity cross-check the response echoes).
fn array_fingerprint(conversation: &[CkMessage]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for m in conversation {
        h.update(content_fingerprint_ck(m).as_bytes());
        h.update(b"\x1e");
    }
    let d = h.finalize();
    let mut s = String::with_capacity(d.len() * 2);
    for b in d {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aiproxy_core::AssignedMid;
    use llmr_ck::{ContentBlock, ContentKind, HarnessMeta};

    fn text(role: Role, t: &str, synthetic: bool) -> CkMessage {
        CkMessage {
            role,
            content: vec![ContentBlock {
                kind: ContentKind::Text { text: t.into() },
                provider_extras: Default::default(),
            }],
            origin: None,
            provider_extras: Default::default(),
            meta: HarnessMeta {
                synthetic,
                ..Default::default()
            },
        }
    }

    fn assigned(ords: &[u64]) -> Vec<AssignedMid> {
        ords.iter()
            .map(|&o| AssignedMid {
                mid: format!("ccm-{o}"),
                ordinal: o,
            })
            .collect()
    }

    fn body_with(n: usize) -> Vec<u8> {
        let msgs: Vec<String> = (0..n)
            .map(|i| format!(r#"{{"role":"user","content":"m{i}"}}"#))
            .collect();
        format!(r#"{{"messages":[{}],"system":"s"}}"#, msgs.join(",")).into_bytes()
    }

    #[test]
    fn server_tool_use_opaque_round_trips_through_submit_serialization() {
        // The decoder maps server-executed tool blocks (server_tool_use /
        // web_search_tool_result) to Opaque CK blocks, whereas ordinary text and
        // client tool_use/tool_result map to typed CK kinds. Before submitting to the
        // compaction service the whole message array is reserialized to JSON, so any
        // Opaque block a request contains must serialize and parse back cleanly. This
        // test pins that round-trip for an Opaque block (it would have failed on an
        // earlier, unserializable form of the Opaque source field).
        let wire = br#"{
            "model": "claude-sonnet-4-5",
            "system": "s",
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "search please"}]},
                {"role": "assistant", "content": [
                    {"type": "server_tool_use", "id": "srvtu_1",
                     "name": "web_search", "input": {"query": "rust 1.83"}}
                ]}
            ]
        }"#;
        let decoded = anthropic_decode::decode(wire).expect("decode server_tool_use");
        let conversation: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|m| m.role == Role::System)
            .collect();

        // The server_tool_use block must have decoded to Opaque (not a typed kind).
        let assistant = conversation
            .iter()
            .find(|m| m.role == Role::Assistant)
            .expect("assistant message");
        assert!(
            assistant
                .content
                .iter()
                .any(|b| matches!(b.kind, ContentKind::Opaque(_))),
            "server_tool_use must decode to Opaque"
        );

        // Serialize through the EXACT submit path (WireMessage -> TransformRequest)
        // and parse the Opaque block back — this is the round-trip that would have
        // crashed on the old (unserializable) OpaqueSource newtype.
        let assigned = assign_seq(&conversation);
        let messages: Vec<WireMessage> = conversation
            .iter()
            .zip(&assigned)
            .map(|(ck, a)| WireMessage {
                mid: a.mid.clone(),
                ordinal: a.ordinal,
                ck,
            })
            .collect();
        let request = TransformRequest {
            kind: "transform",
            v: 2,
            serializer_profile: SERIALIZER_PROFILE,
            session_id: "s1",
            render_config: "p\u{241f}claude-code".into(),
            full_array_fingerprint: None,
            messages,
            usage: None,
        };
        let bytes = serde_json::to_vec(&request).expect("submit serialization must not fail");

        // Round-trips back to an equal CK array (Opaque block byte-identical).
        #[derive(serde::Deserialize)]
        struct EchoReq {
            messages: Vec<EchoMsg>,
        }
        #[derive(serde::Deserialize)]
        struct EchoMsg {
            ck: CkMessage,
        }
        let echoed: EchoReq = serde_json::from_slice(&bytes).expect("submit bytes must parse back");
        let echoed_conv: Vec<CkMessage> = echoed.messages.into_iter().map(|m| m.ck).collect();
        assert_eq!(
            echoed_conv, conversation,
            "the Opaque block must survive the submit round-trip byte-identically"
        );
    }

    fn assign_seq(conv: &[CkMessage]) -> Vec<AssignedMid> {
        (0..conv.len() as u64)
            .map(|o| AssignedMid {
                mid: format!("ccm-{o}"),
                ordinal: o,
            })
            .collect()
    }

    #[test]
    fn coverage_none_is_passthrough() {
        let conv = vec![text(Role::User, "a", false)];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: None,
            coverage_ordinal: None,
            ck_messages: None,
        };
        assert_eq!(
            plan_outcome(&body_with(1), &conv, &assigned(&[0]), "fp", &resp),
            TransformOutcome::Passthrough
        );
    }

    #[test]
    fn need_full_sync_degrades() {
        let conv = vec![text(Role::User, "a", false)];
        let resp = TransformResponse {
            status: "need_full_sync".into(),
            full_array_fingerprint: None,
            coverage_ordinal: None,
            ck_messages: None,
        };
        assert!(matches!(
            plan_outcome(&body_with(1), &conv, &assigned(&[0]), "fp", &resp),
            TransformOutcome::Unavailable(_)
        ));
    }

    #[tokio::test]
    async fn outer_deadline_trips_counter_and_returns_unavailable() {
        let stats = DeadlineStats::default();
        let outcome = call_with_budget(
            async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok::<Vec<u8>, CallError>(b"late".to_vec())
            },
            Duration::from_millis(5),
            false,
            &stats,
        )
        .await
        .expect_err("over-budget call must fail open");
        assert!(matches!(
            outcome,
            TransformOutcome::Unavailable(reason) if reason.contains("deadline exceeded")
        ));
        let (nonemergency, emergency) = stats.snapshot();
        assert_eq!(nonemergency, 1);
        assert_eq!(emergency, 0);
    }

    #[test]
    fn request_budget_tiers_on_emergency_fill() {
        let usage = |cur: u64, lim: u64| {
            Some(TransformUsage {
                current_total_input_tokens: cur,
                context_limit_tokens: lim,
            })
        };
        // Below emergency (94%) → non-emergency budget.
        let (b, emerg) = request_budget(usage(94_000, 100_000));
        assert_eq!(b, MAX_NONEMERGENCY_REQUEST_BUDGET);
        assert!(!emerg);
        // Exactly at EMERGENCY_PERCENTAGE (95%) → emergency budget.
        let (b, emerg) = request_budget(usage(95_000, 100_000));
        assert_eq!(b, MAX_EMERGENCY_REQUEST_BUDGET);
        assert!(emerg);
        // Above → emergency.
        let (b, emerg) = request_budget(usage(99_000, 100_000));
        assert_eq!(b, MAX_EMERGENCY_REQUEST_BUDGET);
        assert!(emerg);
        // Unknown fill (no usage) → non-emergency (the wedge-kill floor).
        let (b, emerg) = request_budget(None);
        assert_eq!(b, MAX_NONEMERGENCY_REQUEST_BUDGET);
        assert!(!emerg);
        // Zero context limit (malformed) → treated as unknown → non-emergency, no
        // divide-by-zero.
        let (b, emerg) = request_budget(usage(50_000, 0));
        assert_eq!(b, MAX_NONEMERGENCY_REQUEST_BUDGET);
        assert!(!emerg);
    }

    #[test]
    fn block_identity_is_independent_of_request_model() {
        // Pinned decoder obligation (MC source-verified): magic-context's per-mid
        // drift guard fingerprints BLOCK-level bytes, so block-level identity must be
        // a pure function of the source block — never carry a request-varying stamp.
        // The decoder derives origin.model from the request model, but origin is
        // MESSAGE-level; a /model switch mid-session must NOT change any block's
        // fingerprint, or the same mid would look like changed bytes and MC would
        // reject the fold permanently for that session. Decode the same conversation
        // under two request models and assert identical per-message content
        // fingerprints (the exact inputs to the mid identity).
        let body_for = |model: &str| {
            format!(
                r#"{{"model":"{model}","messages":[
                    {{"role":"user","content":[{{"type":"text","text":"hello"}}]}},
                    {{"role":"assistant","content":[{{"type":"text","text":"hi there"}}]}}
                ]}}"#
            )
            .into_bytes()
        };
        let decode_conv = |model: &str| -> Vec<CkMessage> {
            anthropic_decode::decode(&body_for(model))
                .unwrap()
                .messages
                .into_iter()
                .skip_while(|m| m.role == Role::System)
                .collect()
        };
        let haiku = decode_conv("claude-haiku-4-5");
        let opus = decode_conv("claude-opus-4-8");
        assert_eq!(haiku.len(), opus.len());
        for (h, o) in haiku.iter().zip(&opus) {
            assert_eq!(
                content_fingerprint_ck(h),
                content_fingerprint_ck(o),
                "block identity must not depend on the request model"
            );
        }
        // Sanity: the assistant message DID get a model-dependent origin (so the test
        // is non-vacuous — it proves origin is excluded, not that origin is absent).
        let assistant = haiku.iter().find(|m| m.role == Role::Assistant).unwrap();
        assert!(
            assistant.origin.is_some(),
            "assistant origin is populated (and must stay out of the fingerprint)"
        );
    }

    #[test]
    fn fold_splices_summary_and_keeps_tail() {
        // 3 conversation messages [m0,m1,m2]; MC folds [m0,m1] into one synthetic
        // summary, keeps m2 as the verbatim tail. coverage_ordinal=1 → wire_boundary=2.
        let conv = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m2", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true), // synthetic prefix
            text(Role::User, "m2", false),     // returned tail == original tail
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            ck_messages: Some(ck_messages),
        };
        let out = plan_outcome(&body_with(3), &conv, &assigned(&[0, 1, 2]), "fp", &resp);
        match out {
            TransformOutcome::Rewritten(bytes) => {
                let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                let msgs = v["messages"].as_array().unwrap();
                assert_eq!(msgs.len(), 2, "summary + 1 tail");
                assert_eq!(msgs[0]["content"][0]["text"], "SUMMARY");
                assert_eq!(msgs[1]["content"], "m2");
                assert_eq!(v["system"], "s", "top-level preserved");
            }
            other => panic!("expected Rewritten, got {other:?}"),
        }
    }

    fn tool_call(role: Role, id: &str, request: bool) -> CkMessage {
        let kind = if request {
            ContentKind::ToolCall {
                id: id.into(),
                name: "read".into(),
                input: serde_json::json!({}),
                provider_executed: false,
            }
        } else {
            ContentKind::ToolResult {
                id: id.into(),
                tool_name: "read".into(),
                output: llmr_ck::ToolResultOutput::bare(llmr_ck::ToolResultOutputKind::Text {
                    text: "ok".into(),
                }),
                provider_executed: false,
            }
        };
        CkMessage {
            role,
            content: vec![ContentBlock::bare(kind)],
            origin: None,
            provider_extras: Default::default(),
            meta: HarnessMeta::default(),
        }
    }

    #[test]
    fn arc_cutting_boundary_is_splice_unsafe_not_rewritten() {
        // magic-context's boundary fencing should never hand us a cut between a
        // tool_call and its tool_result — but if it (or our mapping) is wrong, the
        // splice-validity fence must catch it: forward raw, NOT a corrupting splice.
        // Here [m0=tool_call(tc-1), m1=tool_result(tc-1), m2=text] with the fold
        // covering only m0 (coverage_ordinal=0 → wire_boundary=1) severs the arc.
        let conv = vec![
            tool_call(Role::Assistant, "tc-1", true),
            tool_call(Role::Tool, "tc-1", false),
            text(Role::User, "m2", false),
        ];
        let ck_messages = vec![
            text(Role::Assistant, "SUMMARY", true), // synthetic prefix (covers m0)
            tool_call(Role::Tool, "tc-1", false),   // returned tail m1
            text(Role::User, "m2", false),          // returned tail m2
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(0),
            ck_messages: Some(ck_messages),
        };
        let out = plan_outcome(&body_with(3), &conv, &assigned(&[0, 1, 2]), "fp", &resp);
        match out {
            TransformOutcome::SpliceUnsafe(reason) => {
                assert!(
                    reason.contains("ccm-0"),
                    "names the offending mid: {reason}"
                );
                assert!(
                    reason.contains("ArcCut"),
                    "names the failed check: {reason}"
                );
            }
            other => panic!("expected SpliceUnsafe, got {other:?}"),
        }
    }

    #[test]
    fn ok_response_missing_ck_messages_is_raw_only_fence() {
        let conv = vec![text(Role::User, "m0", false)];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(0),
            ck_messages: None,
        };
        assert!(matches!(
            plan_outcome(&body_with(1), &conv, &assigned(&[0]), "fp", &resp),
            TransformOutcome::RawOnlyFence(reason) if reason.contains("missing ck_messages")
        ));
    }

    #[test]
    fn tail_mutation_fires_tripwire() {
        // MC returns a MODIFIED tail (m2 → m2_CHANGED) — the tripwire must fire.
        let conv = vec![text(Role::User, "m0", false), text(Role::User, "m2", false)];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "m2_CHANGED", false),
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(0),
            ck_messages: Some(ck_messages),
        };
        assert!(matches!(
            plan_outcome(&body_with(2), &conv, &assigned(&[0, 1]), "fp", &resp),
            TransformOutcome::RawOnlyFence(_)
        ));
    }

    #[test]
    fn fingerprint_echo_mismatch_is_raw_only_fence() {
        let conv = vec![text(Role::User, "a", false)];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("WRONG".into()),
            coverage_ordinal: Some(0),
            ck_messages: Some(vec![]),
        };
        assert!(matches!(
            plan_outcome(&body_with(1), &conv, &assigned(&[0]), "sent-fp", &resp),
            TransformOutcome::RawOnlyFence(_)
        ));
    }

    #[test]
    fn non_text_summary_is_raw_only_fence() {
        let conv = vec![text(Role::User, "m0", false), text(Role::User, "m1", false)];
        let mut bad_summary = text(Role::User, "x", true);
        bad_summary.content[0].kind = ContentKind::ToolCall {
            id: "t".into(),
            name: "n".into(),
            input: serde_json::json!({}),
            provider_executed: false,
        };
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(0),
            ck_messages: Some(vec![bad_summary, text(Role::User, "m1", false)]),
        };
        assert!(matches!(
            plan_outcome(&body_with(2), &conv, &assigned(&[0, 1]), "fp", &resp),
            TransformOutcome::RawOnlyFence(_)
        ));
    }
}
