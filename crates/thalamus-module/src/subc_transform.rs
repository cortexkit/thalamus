//! `SubcTransform` — the value-leg transform: decode the received Anthropic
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
//! Degrade (never fails the turn, feeds thalamus-core's decide_forward):
//!   - DecodeError (structural garbage — real CC never produces it) → Unavailable.
//!   - CallError NotSent/OutcomeUnknown → Unavailable.
//!   - CallError Module code `store_unavailable` → Unavailable; code
//!     `transform_failed` or an unknown code → RawOnlyFence.
//!   - need_full_sync → Unavailable (the transform could not answer).
//!   - a tripwire mismatch / unsupported summary shape / malformed response →
//!     RawOnlyFence (forward only the current raw request; never replay LKG).
//!   - coverage_ordinal None (MC did not fold this pass) → Passthrough (forward
//!     the raw request verbatim; nothing was compacted).

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use thalamus_core::{
    byte_splice::{locate_messages, splice_messages_prefix_parts, PrefixPart, SummaryMessage},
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
    content_fingerprint_ck, identity_fingerprint_ck, is_synthetic, splice_element,
    strip_transport_cache_directives, summary_message,
};
use crate::guidance_client::GuidanceCache;

pub const HARNESS_CLAUDE_CODE: &str = "claude-code";
const SERIALIZER_PROFILE: &str = "claude-code-anthropic";

/// Epoch pins for the `claude-code-anthropic` profile: the render-format version
/// numbers this build expects magic-context to report on its `status` op at attach.
/// They are the compatibility contract between the two binaries — each names a distinct
/// format magic-context can render m0/m1 in, and this build only understands one value
/// of each:
///   - `PROFILE_EPOCH` (`pe`): the message-composition format version.
///   - `TAGGER_EPOCH` (`tf`): the tagger-feature format version.
///   - `MEMORY_RENDER_EPOCH` (`mre`): the m0 memory-block render format version.
///
/// Only `pe` and `tf` are sent in the render_config STRING below (that string is an
/// input to magic-context's per-session fold discipline; `mre` is one magic-context
/// folds into its own effective config, so this build pins it for the attach check but
/// does not send it). All three are checked at attach: a STRUCTURAL problem (a field
/// absent or unparseable) means the binaries cannot agree on the format → disable the
/// transform, forward raw; a pure VALUE difference (present, parseable, but != the pin)
/// is logged loudly but does NOT disable — magic-context self-coordinates a
/// content-only recomposition for every version bump, so the served bytes stay correct
/// and a difference only means this build's expectations are stale and it should be
/// rebuilt. Change these ONLY in a deploy coordinated with magic-context.
pub const PROFILE_EPOCH: u32 = 1;
pub const TAGGER_EPOCH: u32 = 0;
pub const MEMORY_RENDER_EPOCH: u32 = 1;

/// Build the render_config v2 string: `{profile}␟{harness}␟pe{pe}␟tf{tf}␟g{g16}`,
/// U+241F-joined, no spaces. This string is an input to MC's fold discipline (stored
/// per session as `last_render_config`): any member changing forces one coordinated
/// HARD fold, so every byte-affecting knob on this side rides in it. `g16` is the
/// session's frozen guidance content-hash prefix, or `"0"` when the session has no
/// guidance — it MUST be the same value for every submit of a session's lifetime (the
/// guidance cache freezes it at first consult), or a mid-session change would force a
/// spurious fold.
pub fn build_render_config(guidance_hash16: &str) -> String {
    format!(
        "{SERIALIZER_PROFILE}\u{241f}{HARNESS_CLAUDE_CODE}\u{241f}pe{PROFILE_EPOCH}\u{241f}tf{TAGGER_EPOCH}\u{241f}g{guidance_hash16}"
    )
}

/// One submitted message on the transform wire: the `{mid, ordinal, ck}` envelope
/// (mid/ordinal are sidecar fields, never part of the rendered CK).
#[derive(Debug, Clone, Serialize)]
struct WireMessage<'a> {
    mid: String,
    ordinal: u64,
    ck: &'a CkMessage,
}

/// The v2 transform request (mirrors MC's TransformRequest — the fields thalamus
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

/// The v2 transform response (the fields thalamus reads; MC diagnostics are
/// ignored via serde's unknown-field default).
#[derive(Debug, Clone, Deserialize)]
struct TransformResponse {
    status: String,
    #[serde(default)]
    full_array_fingerprint: Option<String>,
    #[serde(default)]
    coverage_ordinal: Option<u64>,
    #[serde(default)]
    boundary_id: Option<String>,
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
        // A module Error frame can mean either a handler-signaled outage or a
        // correctness rejection. Only the explicit outage code may replay LKG:
        // `store_unavailable` is magic-context's storage-down signal (the module
        // answered but cannot serve state). `transform_failed` is a correctness
        // rejection, and unknown future codes take the raw-only side too, because
        // losing replay is safe while replaying LKG on a correctness rejection can
        // silently fork the transform's durable view. A module that is down entirely
        // never produces a Module frame — that arrives transport-tier (NotSent /
        // OutcomeUnknown) and stays Unavailable below.
        Ok(Err(CallError::Module(err))) => {
            let reason = format!("transform error: {} — {}", err.code, err.message);
            match err.code.as_str() {
                "store_unavailable" => Err(TransformOutcome::Unavailable(reason)),
                "transform_failed" => Err(TransformOutcome::RawOnlyFence(reason)),
                _ => Err(TransformOutcome::RawOnlyFence(reason)),
            }
        }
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
    /// The per-session guidance cache. `apply` resolves (fetches + freezes on the
    /// first turn) the guidance here BEFORE building the render_config, so the `g`
    /// member and the block the proxy later appends come from one frozen value. `None`
    /// when guidance is not wired (the render_config `g` member is then `"0"`).
    guidance: Option<Arc<GuidanceCache>>,
    /// Opt-in diagnostic: when set, the RAW magic-context TransformResponse bytes are
    /// written here per pass (keyed by the array fingerprint so a response file
    /// correlates 1:1 with the submitted module-request). This is the instrument that
    /// makes the coverage_ordinal magic-context RETURNED directly observable, ending
    /// cross-boundary inference about what the transform actually served vs what the
    /// proxy forwarded. Off unless a dump dir is configured.
    response_dump_dir: Option<std::path::PathBuf>,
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
            guidance: None,
            response_dump_dir: None,
        }
    }

    /// Wire the shared per-session guidance cache into the transform. At the top of
    /// `apply` the transform resolves the frozen `g` member (the render_config guidance
    /// hash) from it; the proxy forward path holds the SAME cache and appends the
    /// corresponding frozen guidance block, so both come from one per-session freeze.
    pub fn with_guidance(mut self, guidance: Arc<GuidanceCache>) -> Self {
        self.guidance = Some(guidance);
        self
    }

    /// Enable raw TransformResponse capture into `dir` (a diagnostic instrument; see
    /// the field docs). Creates the directory; a create failure leaves capture off
    /// (diagnostics must never fail the transform).
    pub fn with_response_dump(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        let dir = dir.into();
        if std::fs::create_dir_all(&dir).is_ok() {
            self.response_dump_dir = Some(dir);
        }
        self
    }

    /// Write the raw response bytes for a pass, keyed by the array fingerprint (so it
    /// pairs with the NNN-module-req.json / the submitted request). Best-effort; never
    /// blocks or fails the transform. The sidecar carries the conversation key + the
    /// parsed `coverage_ordinal` for a one-look answer to "what boundary did MC return".
    fn dump_response(&self, key: &str, fingerprint: &str, resp_bytes: &[u8]) {
        let Some(dir) = &self.response_dump_dir else {
            return;
        };
        let fp16 = &fingerprint[..fingerprint.len().min(16)];
        let ts = now_ms();
        // Parse coverage_ordinal for the sidecar (best-effort; a shallow/None boundary
        // is exactly the signal we are hunting).
        let coverage = serde_json::from_slice::<serde_json::Value>(resp_bytes)
            .ok()
            .and_then(|v| v.get("coverage_ordinal").cloned())
            .unwrap_or(serde_json::Value::Null);
        let sidecar = serde_json::json!({
            "ts_ms": ts,
            "conversation_key": key,
            "full_array_fingerprint": fingerprint,
            "coverage_ordinal": coverage,
            "response_len": resp_bytes.len(),
        });
        let base = dir.join(format!("{ts}-{fp16}"));
        let _ = std::fs::write(base.with_extension("response.json"), resp_bytes);
        let _ = std::fs::write(
            base.with_extension("meta.json"),
            serde_json::to_vec_pretty(&sidecar).unwrap_or_default(),
        );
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

        // Step 0: resolve (fetch + freeze on the session's first turn) the guidance
        // `g` member BEFORE building the render_config. Keyed on the bare wire
        // session-id (the value the proxy forward path also reads under), so the `g`
        // member here and the block the proxy appends come from one frozen value for
        // the whole session — the freeze is idempotent per session. `"0"` when no
        // guidance is wired or the fetch failed (lifetime-none for this session).
        //
        // SESSION-STICKY, NOT per-request-gated (magic-context requirement): `g` is an
        // input to magic-context's fold IDENTITY (meta.last_render_config), and it folds
        // on any render_config identity change. So `g` must be the SAME string on every
        // transform for this conversation key — including a string-system side-request.
        // Gating `g` on the per-request system shape would make it alternate
        // g<hash>/g0 turn-over-turn and force a HARD m0 rebuild on every alternation
        // (the exact cache churn the epoch machinery prevents). The WIRE append is
        // gated per-request (a string-system request gets no append), but that is
        // DECOUPLED from `g`: magic-context's output never embeds guidance (the gateway
        // adds it at system level), so submitting g<hash> without a wire append
        // desyncs nothing on its side.
        let guidance_hash16 = match &self.guidance {
            Some(g) => g.resolve_frozen(&input.session_id).await,
            None => "0".to_string(),
        };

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

        // 1. decode the received request into CK. Structural garbage → degrade.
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
        //
        //    Each message carries a fingerprint PAIR: the structural fp (prefix match +
        //    switch classification) and the exact identity fp of the normalized bytes
        //    submitted to MC — the guard that lets a displaced-then-returning message
        //    (spinner swap, truncation) recover its ORIGINAL mid only when MC would see
        //    byte-identical content under it.
        let fps: Vec<thalamus_core::MessageFps> = conversation
            .iter()
            .map(|m| thalamus_core::MessageFps {
                content_fp: content_fingerprint_ck(m),
                identity_fp: Some(identity_fingerprint_ck(m)),
            })
            .collect();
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
            render_config: build_render_config(&guidance_hash16),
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
        // Diagnostic: capture the raw response (with its coverage_ordinal) so what MC
        // RETURNED is directly observable, independent of what the proxy forwards.
        self.dump_response(&key, &fingerprint, &resp_bytes);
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
///
/// magic-context's build_output for the claude-code-anthropic profile returns the
/// canonical CK array already in wire order: `[m0 (synthetic user), m1 (synthetic
/// user), verbatim tail]`, with ZERO system-role messages in the synthetic prefix.
/// Any mid-array systems the fold covered are absorbed into m0's text (a
/// `<covered-system-messages>` block) on MC's side, so the proxy no longer carves,
/// tripwires, or re-splices covered systems — it maps the synthetic prefix to
/// rendered summaries and splices `[m0, m1..] ++ verbatim tail`. A system-role
/// message appearing in the synthetic prefix would be an MC regression; we fence it
/// to raw (fail-safe) rather than emit an invalid `[…, system, user, …]` shape.
fn plan_outcome(
    body: &[u8],
    conversation: &[CkMessage],
    assigned: &[thalamus_core::AssignedMid],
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
    if resp.full_array_fingerprint.is_none() {
        return TransformOutcome::RawOnlyFence("fold missing fingerprint echo".into());
    }
    let Some(ck_messages) = resp.ck_messages.as_deref() else {
        return TransformOutcome::RawOnlyFence("ok response missing ck_messages".into());
    };

    // wire_boundary = count of submitted messages with ordinal <= coverage (the
    // compacted prefix). Ordinals increase monotonically with position, so this is
    // a clean leading count.
    let wire_boundary = assigned.iter().filter(|a| a.ordinal <= coverage).count();

    // Coverage must land on the last assigned ordinal in the compacted prefix. The
    // sidecar can mint monotonic ordinals with gaps after a revert or truncation; a
    // stale coverage watermark inside such a gap must not splice at the leading-count
    // boundary because that boundary is not the transform's covered anchor.
    if wire_boundary > 0 && assigned[wire_boundary - 1].ordinal != coverage {
        return TransformOutcome::RawOnlyFence(format!(
            "coverage ordinal {coverage} does not match assigned boundary ordinal {}",
            assigned[wire_boundary - 1].ordinal
        ));
    }
    // boundary_id is MC's flat block anchor (`mid#content_block_index`, index
    // 0-based over the message's CK content array). When MC includes it, its mid
    // must name the last covered message — otherwise coverage and the returned
    // anchor disagree about where the fold ended. The block index is deliberately
    // NOT pinned to the last block: MC mints the anchor over the message's
    // non-synthetic blocks (original indices kept) and falls back to `mid#0` on
    // zero-usable-block edges, so a trailing synthetic block yields a valid
    // non-last index. Requiring it to parse keeps the anchor well-formed without
    // false-fencing those edges.
    if wire_boundary > 0 {
        if let Some(boundary_id) = resp.boundary_id.as_deref() {
            let expected_mid = &assigned[wire_boundary - 1].mid;
            let well_formed = boundary_id
                .strip_prefix(expected_mid.as_str())
                .and_then(|rest| rest.strip_prefix('#'))
                .is_some_and(|idx| idx.parse::<usize>().is_ok());
            if !well_formed {
                return TransformOutcome::RawOnlyFence(format!(
                    "boundary_id mismatch: returned {boundary_id:?}, expected {expected_mid}#<block-index>"
                ));
            }
        }
    }

    // Two-segment split of MC's canonical CK array: [ synthetic m0/m1 ] ++ [ tail ].
    // Post-absorb the synthetic prefix is user-text only (covered systems live inside
    // m0's text), so the leading synthetic run is exactly m0/m1 and everything after
    // is the verbatim tail. take_while over the synthetic head captures the summary;
    // the tail is asserted verbatim below.
    let synthetic_count = ck_messages.iter().take_while(|m| is_synthetic(m)).count();
    let synthetic = &ck_messages[..synthetic_count];
    let returned_tail = &ck_messages[synthetic_count..];
    let original_tail = &conversation[wire_boundary..];

    // SYSTEM-IN-PREFIX FENCE (defense against an MC regression): MC's build_output
    // guarantees no system-role message in the synthetic prefix (covered systems are
    // absorbed into m0's text). If one ever appears, splicing it would emit a
    // provider-invalid `[…, system, user, …]` shape (Anthropic 400s a system not
    // followed by an assistant). Fence to raw rather than trust the invariant.
    if let Some(bad) = synthetic.iter().find(|m| m.role == Role::System) {
        return TransformOutcome::RawOnlyFence(format!(
            "synthetic prefix contains a {:?} message (covered systems must be absorbed into m0)",
            bad.role
        ));
    }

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

    // Map the synthetic summary (m0/m1) to renderable SummaryMessages (text-only). A
    // non-user/assistant-text synthetic (the synthetic-todo pair — impossible on the CC
    // leg, tail_reclaim gated off) fences loud here rather than being mis-rendered.
    let mut summary: Vec<SummaryMessage> = Vec::with_capacity(synthetic_count);
    for m in synthetic {
        match summary_message(m) {
            Ok(s) => summary.push(s),
            Err(e) => return TransformOutcome::RawOnlyFence(format!("summary shape: {}", e.0)),
        }
    }

    // Nothing to compact (no leading prefix covered) → forward raw.
    if wire_boundary == 0 {
        return TransformOutcome::Passthrough;
    }

    // A fold that covered a prefix (wire_boundary > 0) but returned NO synthetic summary
    // would splice an empty `parts` list, deleting the compacted region with nothing in
    // its place — dropping conversation context, or emitting an empty messages array when
    // the whole array was covered. Neither is safe; fence.
    if summary.is_empty() {
        return TransformOutcome::RawOnlyFence(
            "fold covered a prefix but returned no synthetic summary".into(),
        );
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

    // Build the compacted prefix [ m0, m1.. ] and splice it in front of the verbatim
    // tail. All prefix parts are rendered synthetic summaries — no covered-system
    // verbatim interleave, since MC absorbs covered systems into m0's text.
    let located = match locate_messages(body) {
        Ok(l) => l,
        Err(e) => return TransformOutcome::RawOnlyFence(format!("locate messages: {e:?}")),
    };
    // INDEX-ALIGNMENT FENCE (load-bearing): the splice copies tail bytes from
    // `located.elements[wire_boundary..]`, correct ONLY if conversation[i] ==
    // located.elements[i]. That holds because `conversation` is the wire messages array
    // with the leading Role::System run (decoded from the top-level `system` field)
    // stripped, and Claude Code always sends a user message at wire index 0 (so the
    // strip is a no-op). Equal lengths prove no wire-leading message was stripped, so
    // the mapping is 1:1. Fence loud rather than splice a shifted index.
    if located.elements.len() != conversation.len() {
        return TransformOutcome::RawOnlyFence(format!(
            "message index misalignment: {} wire elements vs {} conversation messages",
            located.elements.len(),
            conversation.len()
        ));
    }
    let parts: Vec<PrefixPart> = summary.iter().map(PrefixPart::Rendered).collect();
    let bytes = match splice_messages_prefix_parts(body, &located, wire_boundary, &parts) {
        Ok(b) => b,
        Err(e) => return TransformOutcome::RawOnlyFence(format!("splice: {e:?}")),
    };

    // Post-splice validity gate: a successful-but-malformed output would 400 a live
    // user. Confirm the result parses, does not put a system at messages[0], every
    // in-array system is followed by an assistant or ends the array, and stays within
    // Anthropic's cache_control marker cap — else forward raw.
    match validate_rewritten(&bytes) {
        Ok(()) => TransformOutcome::Rewritten(bytes),
        Err(e) => TransformOutcome::RawOnlyFence(format!("post-splice gate: {e}")),
    }
}

/// The final outbound-request validity gate (pure): the request we are about to
/// forward must be a provider-valid Anthropic Messages request, or we fail-open to
/// CC's raw original bytes rather than forward a shape that would 400 a live turn.
/// This is the last line before the wire, so it fences every provider-invalidity a
/// rewrite could introduce:
///   - valid JSON with a NON-EMPTY `messages` array (absent / non-array / empty → reject),
///   - `messages[0].role != "system"` (a leading system message is rejected by the API),
///   - every in-array `system` message is immediately followed by an `assistant`
///     message or ends the array — Anthropic's exact rule ("role 'system' must precede
///     an 'assistant' message or end the array"). A `system` followed by a `user` (or by
///     another `system`) 400s. This subsumes the adjacent-system check (system→system is
///     one failing case of it).
///   - within Anthropic's 4 `cache_control` marker cap.
/// Fails CLOSED — a rewrite that would 400 is strictly worse than forwarding CC's raw
/// bytes, so an invalid shape here becomes a safe raw-forward instead of a user-facing
/// 400. This is not belt-and-suspenders: the covered-system splice emits
/// `[m0(user), system, m1(user), tail]`, whose in-array system is followed by a user —
/// exactly the shape this gate now catches (it 400'd real prod traffic on the covered
/// path's first live exercise).
fn validate_rewritten(bytes: &[u8]) -> Result<(), String> {
    let v: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| format!("rewritten body is not valid JSON: {e}"))?;
    let messages = v
        .get("messages")
        .and_then(|m| m.as_array())
        .ok_or("rewritten body has no messages array")?;
    let first = messages
        .first()
        .ok_or("rewritten body has an empty messages array")?;
    if first.get("role").and_then(|r| r.as_str()) == Some("system") {
        return Err("messages[0].role == system".into());
    }
    // An in-array system message must be immediately followed by an assistant or end the
    // array (Anthropic's rule). A system followed by a user — or by another system — 400s.
    fn role_at(m: &serde_json::Value) -> Option<&str> {
        m.get("role").and_then(|r| r.as_str())
    }
    for i in 0..messages.len() {
        if role_at(&messages[i]) != Some("system") {
            continue;
        }
        match messages.get(i + 1).and_then(role_at) {
            None => {} // last message — a trailing system ends the array, valid.
            Some("assistant") => {} // valid: system precedes an assistant.
            Some(next) => {
                return Err(format!(
                    "messages[{i}] system is followed by '{next}' (must be 'assistant' or end the array)"
                ));
            }
        }
    }
    let markers = count_cache_control(&v);
    if markers > 4 {
        return Err(format!("{markers} cache_control markers exceed the cap of 4"));
    }
    Ok(())
}

/// Recursively count `cache_control` object keys anywhere in a JSON value (system
/// field, message blocks, nested tool-result outputs) — every real cache breakpoint.
fn count_cache_control(v: &serde_json::Value) -> usize {
    match v {
        serde_json::Value::Object(map) => {
            let here = usize::from(map.contains_key("cache_control"));
            here + map.values().map(count_cache_control).sum::<usize>()
        }
        serde_json::Value::Array(arr) => arr.iter().map(count_cache_control).sum(),
        _ => 0,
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
    use crate::ck_map::tests::text_msg as text;
    use thalamus_core::AssignedMid;
    use llmr_ck::{ContentBlock, ContentKind, HarnessMeta};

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

    /// Feed magic-context's REAL returned TransformResponse bytes through the proxy's
    /// `plan_outcome` pure function, for a captured pass, and report the exact outcome —
    /// settling "does the splice consume a DEEP-collapse response" with zero cross-boundary
    /// inference. Inputs (all files):
    ///   - AIPROXY_REPLAY_DIR/<NNN>-req-body     : the original CC request bytes.
    ///   - AIPROXY_REPLAY_DIR/<NNN>-module-req.json : the {mid,ordinal,ck} array the proxy
    ///     submitted (gives conversation + assigned + fingerprint, exactly as sent).
    ///   - AIPROXY_MC_RESPONSE_FILE              : magic-context's raw response bytes.
    ///
    /// Run:
    ///   AIPROXY_REPLAY_DIR=~/.local/share/cortexkit/thalamus/thalamus-dump \
    ///   AIPROXY_REPLAY_CAP=185 \
    ///   AIPROXY_MC_RESPONSE_FILE=/tmp/mc-replay-out/185-module-req.json.response.json \
    ///   cargo test -p ck-thalamus plan_outcome_over_real_mc_response -- --ignored --nocapture
    #[test]
    #[ignore]
    fn plan_outcome_over_real_mc_response() {
        use std::path::PathBuf;
        let dir = PathBuf::from(std::env::var("AIPROXY_REPLAY_DIR").expect("AIPROXY_REPLAY_DIR"));
        let cap = std::env::var("AIPROXY_REPLAY_CAP").expect("AIPROXY_REPLAY_CAP");
        let resp_file =
            PathBuf::from(std::env::var("AIPROXY_MC_RESPONSE_FILE").expect("AIPROXY_MC_RESPONSE_FILE"));

        let body = std::fs::read(dir.join(format!("{cap}-req-body"))).expect("req-body");
        let modreq: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join(format!("{cap}-module-req.json"))).unwrap())
                .unwrap();
        let resp_bytes = std::fs::read(&resp_file).expect("mc response bytes");

        // Reconstruct conversation + assigned from the submitted module-request (exactly
        // what plan_outcome saw live).
        let msgs = modreq["messages"].as_array().unwrap();
        let mut conversation: Vec<CkMessage> = Vec::with_capacity(msgs.len());
        let mut assigned: Vec<thalamus_core::AssignedMid> = Vec::with_capacity(msgs.len());
        for m in msgs {
            conversation.push(serde_json::from_value(m["ck"].clone()).expect("ck decode"));
            assigned.push(thalamus_core::AssignedMid {
                mid: m["mid"].as_str().unwrap().to_string(),
                ordinal: m["ordinal"].as_u64().unwrap(),
            });
        }
        let fingerprint = modreq["full_array_fingerprint"].as_str().unwrap_or("").to_string();

        let resp: TransformResponse = serde_json::from_slice(&resp_bytes).expect("MC response parse");
        println!(
            "MC response: status={} coverage_ordinal={:?} ck_messages_len={:?}",
            resp.status,
            resp.coverage_ordinal,
            resp.ck_messages.as_ref().map(|m| m.len())
        );
        println!(
            "submitted: {} messages, fingerprint={}",
            conversation.len(),
            &fingerprint[..fingerprint.len().min(16)]
        );

        let outcome = plan_outcome(&body, &conversation, &assigned, &fingerprint, &resp);
        match &outcome {
            TransformOutcome::Rewritten(bytes) => {
                let v: serde_json::Value = serde_json::from_slice(bytes).unwrap();
                let arr = v["messages"].as_array().cloned().unwrap_or_default();
                let n = arr.len();
                let big = arr.iter().filter(|m| serde_json::to_vec(m).unwrap().len() > 20000).count();
                println!(
                    "\n==> REWRITTEN: forwarded {} messages, {} KB, {} file-reads(>20KB) surviving",
                    n,
                    bytes.len() / 1024,
                    big
                );
                // Role sequence — the 400 was "messages.1: role system must precede an
                // assistant or end the array", so print each message's role to see the
                // system placement.
                let roles: Vec<String> = arr
                    .iter()
                    .map(|m| m["role"].as_str().unwrap_or("?").to_string())
                    .collect();
                println!("    role sequence: {roles:?}");
                for (i, w) in roles.windows(2).enumerate() {
                    if w[0] == "system" && w[1] != "assistant" {
                        println!(
                            "    !! INVALID: system at messages[{i}] is followed by '{}' (not assistant, not end) -> Anthropic 400",
                            w[1]
                        );
                    }
                }
                if roles.last().map(|r| r == "system").unwrap_or(false) {
                    println!("    (a trailing system is valid: ends the array)");
                }
                let _ = std::fs::write("/tmp/thalamus-ex185-rewritten.json", bytes);
                println!("    wrote forwarded body -> /tmp/thalamus-ex185-rewritten.json");
            }
            other => {
                println!("\n==> {other:?}");
                println!("    => the splice does NOT consume the deep response — real (B), splice fix needed.");
            }
        }
    }

    /// Replay real captured Claude Code request bodies through the REAL
    /// decode → strip → fingerprint → mid-assign pipeline against a fresh store,
    /// evolving the sidecar state turn-by-turn exactly as prod did. Emits the
    /// module-bound TransformRequest per capture as `NNN-module-req.json` (for
    /// magic-context to replay through the real transform), and independently reports
    /// drift on MC's identity basis (role + block.kind + block-level provider_extras,
    /// which content_fingerprint_ck excludes) so a marker/extras drift invisible to the
    /// proxy's own fingerprint is surfaced here.
    ///
    /// Ignored by default (reads a real capture dir). Run against the prod dump:
    ///   AIPROXY_REPLAY_DIR=~/.local/share/cortexkit/thalamus/thalamus-dump \
    ///   cargo test -p ck-thalamus replay_real_captures -- --ignored --nocapture
    #[test]
    #[ignore]
    fn replay_real_captures_emit_module_reqs_and_report_drift() {
        use thalamus_core::{extract_identity, MidStore};
        use std::path::PathBuf;

        let dir = PathBuf::from(
            std::env::var("AIPROXY_REPLAY_DIR")
                .expect("set AIPROXY_REPLAY_DIR to the capture dump directory"),
        );
        // Fresh store from empty — the transform is a pure function of durable state +
        // input sequence, so replaying the session from ordinal 0 reproduces the exact
        // lineage including any first-drift.
        let store_dir = std::env::temp_dir().join(format!("thalamus-replay-{}", std::process::id()));
        std::fs::create_dir_all(&store_dir).unwrap();
        let descriptor = cortexkit_store::StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: "thalamus".to_string(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: store_dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let shared = std::sync::Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
        let mids = MidStore::from_shared(shared).unwrap();

        // MC-basis fingerprint of a post-strip CkMessage: role + kind + block-level
        // provider_extras (what flatten_block hashes) — the basis content_fingerprint_ck
        // EXCLUDES. A recurring mid whose MC-basis bytes change turn-to-turn is the
        // IdentityDrift trigger.
        let mc_basis = |m: &CkMessage| -> String {
            use sha2::{Digest, Sha256};
            let mut h = Sha256::new();
            h.update(serde_json::to_vec(m).unwrap());
            format!("{:x}", h.finalize())
        };

        // Keyed by (resolved conversation key, mid): mids are only unique WITHIN a
        // conversation, so a mixed-session dump replayed against one store would
        // otherwise cross-match ccm-0 of one session against ccm-0 of another and
        // report phantom drift.
        let mut seen_mid_basis: std::collections::HashMap<(String, String), (String, u32)> =
            std::collections::HashMap::new();
        let mut drift_hits: Vec<String> = Vec::new();
        let mut seen_identity_mid: std::collections::HashMap<
            (String, usize, String),
            (String, u32),
        > = std::collections::HashMap::new();
        let mut reverse_churn_hits: Vec<String> = Vec::new();
        let mut now = 1_000_000i64;
        let mut emitted = 0;
        // Optional filter: only replay captures whose x-claude-code-session-id starts
        // with this prefix (so one session can be isolated out of a mixed dump for a
        // targeted module-request emit, instead of replaying every session).
        let session_filter = std::env::var("AIPROXY_REPLAY_SESSION_PREFIX").ok();

        for i in 0..=400u32 {
            let body_path = dir.join(format!("{i:03}-req-body"));
            let meta_path = dir.join(format!("{i:03}-req-meta.json"));
            if !body_path.exists() {
                continue;
            }
            let body = std::fs::read(&body_path).unwrap();
            let meta: serde_json::Value = std::fs::read(&meta_path)
                .ok()
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or(serde_json::Value::Null);
            // Reconstruct the header pairs the proxy saw, for identity extraction.
            let headers: Vec<(String, String)> = meta
                .get("headers")
                .and_then(|h| h.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|p| {
                            let arr = p.as_array()?;
                            Some((arr.first()?.as_str()?.to_string(), arr.get(1)?.as_str()?.to_string()))
                        })
                        .collect()
                })
                .unwrap_or_default();

            let Ok(body_json) = serde_json::from_slice::<serde_json::Value>(&body) else {
                continue;
            };
            let header_refs: Vec<(&str, &str)> =
                headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            let Some(identity) = extract_identity(header_refs, &body_json) else {
                continue;
            };
            // Session filter: skip captures from other sessions when a prefix is set.
            if let Some(prefix) = &session_filter {
                if !identity.session_id.starts_with(prefix.as_str()) {
                    continue;
                }
            }
            // Exact compactable gate the proxy applies.
            if identity.project_root.is_none() || !identity.agent.is_compactable() {
                println!("cap {i:03}: SKIP (non-compactable: project_root or agent gate)");
                continue;
            }

            let Ok(decoded) = anthropic_decode::decode(&body) else {
                println!("cap {i:03}: DECODE FAILED");
                continue;
            };
            let mut conversation: Vec<CkMessage> = decoded
                .messages
                .into_iter()
                .skip_while(|m| m.role == Role::System)
                .collect();
            for msg in &mut conversation {
                strip_transport_cache_directives(msg);
            }
            let fps: Vec<thalamus_core::MessageFps> = conversation
                .iter()
                .map(|m| thalamus_core::MessageFps {
                    content_fp: content_fingerprint_ck(m),
                    identity_fp: Some(identity_fingerprint_ck(m)),
                })
                .collect();
            now += 1;
            let resolved = mids
                .resolve_and_assign_fps(&identity.session_id, identity.agent.agent_id(), &fps, now)
                .expect("resolve_and_assign_fps");
            let assigned = resolved.assigned;

            // Reverse no-churn check: if the same exact post-strip identity returns at
            // the same position under one resolved key, it must keep the first mid.
            // This catches a returning message that is assigned a fresh identity even
            // when no existing mid has yet revealed a Magic Context identity-basis drift.
            for (array_index, (fps, assigned_mid)) in fps.iter().zip(&assigned).enumerate() {
                let identity_fp = fps
                    .identity_fp
                    .as_ref()
                    .expect("replay fingerprints always include exact identity");
                let identity_key = (
                    resolved.conversation_key.clone(),
                    array_index,
                    identity_fp.clone(),
                );
                if let Some((first_mid, first_cap)) = seen_identity_mid.get(&identity_key) {
                    if first_mid != &assigned_mid.mid {
                        reverse_churn_hits.push(format!(
                            "cap {i:03}: key {} index {} identity {} MID CHURN vs first-seen cap {:03} — {} became {}",
                            resolved.conversation_key,
                            array_index,
                            &identity_fp[..identity_fp.len().min(16)],
                            first_cap,
                            first_mid,
                            assigned_mid.mid
                        ));
                    }
                } else {
                    seen_identity_mid.insert(identity_key, (assigned_mid.mid.clone(), i));
                }
            }

            // Drift check on MC's basis: for each (mid, post-strip block), has this mid
            // been seen with DIFFERENT MC-basis bytes before?
            let sys_count = conversation.iter().filter(|m| m.role == Role::System).count();
            for (ck, a) in conversation.iter().zip(&assigned) {
                let basis = mc_basis(ck);
                let mid_key = (resolved.conversation_key.clone(), a.mid.clone());
                if let Some((prev, first_cap)) = seen_mid_basis.get(&mid_key) {
                    if prev != &basis {
                        drift_hits.push(format!(
                            "cap {i:03}: key {} mid {} (ordinal {}) DRIFT vs first-seen cap {:03} — MC-basis bytes changed (role={:?})",
                            resolved.conversation_key, a.mid, a.ordinal, first_cap, ck.role
                        ));
                    }
                } else {
                    seen_mid_basis.insert(mid_key, (basis, i));
                }
            }

            // Emit the real module-bound request for MC's replay.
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
                session_id: &resolved.conversation_key,
                render_config: format!("{SERIALIZER_PROFILE}\u{241f}claude-code"),
                full_array_fingerprint: Some(fingerprint),
                messages,
                usage: None,
            };
            let out = dir.join(format!("{i:03}-module-req.json"));
            std::fs::write(&out, serde_json::to_vec_pretty(&request).unwrap()).unwrap();
            emitted += 1;
            println!(
                "cap {i:03}: EMIT ({} msgs, {} systems, match_len via switched={}, key={})",
                conversation.len(),
                sys_count,
                resolved.switched,
                resolved.conversation_key
            );
        }

        println!("\n=== emitted {emitted} module-req.json files to {} ===", dir.display());
        if drift_hits.is_empty() {
            println!("NO MC-basis drift: every recurring mid kept identical role+kind+block-extras bytes across all turns.");
        } else {
            println!("MC-BASIS DRIFT DETECTED ({} hits):", drift_hits.len());
            for h in &drift_hits {
                println!("  {h}");
            }
        }
        if reverse_churn_hits.is_empty() {
            println!("NO reverse mid churn: every recurring (key, index, identity) kept its first mid.");
        } else {
            println!("REVERSE MID CHURN DETECTED ({} hits):", reverse_churn_hits.len());
            for hit in &reverse_churn_hits {
                println!("  {hit}");
            }
        }
        assert!(
            drift_hits.is_empty(),
            "MC-basis drift detected:\n{}",
            drift_hits.join("\n")
        );
        assert!(
            reverse_churn_hits.is_empty(),
            "reverse mid churn detected:\n{}",
            reverse_churn_hits.join("\n")
        );
    }

    #[test]
    fn coverage_none_is_passthrough() {
        let conv = vec![text(Role::User, "a", false)];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: None,
            coverage_ordinal: None,
            boundary_id: None,
            ck_messages: None,
        };
        assert_eq!(
            plan_outcome(&body_with(1), &conv, &assigned(&[0]), "fp", &resp),
            TransformOutcome::Passthrough
        );
    }

    #[test]
    fn folded_response_missing_fingerprint_echo_is_raw_only_fence() {
        let conv = vec![text(Role::User, "m0", false), text(Role::User, "m1", false)];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: None,
            coverage_ordinal: Some(0),
            boundary_id: None,
            ck_messages: Some(vec![text(Role::User, "SUMMARY", true), text(Role::User, "m1", false)]),
        };

        let out = plan_outcome(&body_with(2), &conv, &assigned(&[0, 1]), "fp", &resp);
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("missing fingerprint")),
            "folded response without fingerprint echo must fence to raw, got {out:?}"
        );
    }

    #[test]
    fn passthrough_response_may_omit_fingerprint_echo() {
        let conv = vec![text(Role::User, "a", false)];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: None,
            coverage_ordinal: None,
            boundary_id: None,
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
            boundary_id: None,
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

    async fn module_error_outcome(code: &str, message: &str) -> TransformOutcome {
        let stats = DeadlineStats::default();
        let code = code.to_string();
        let message = message.to_string();
        call_with_budget(
            async move {
                Err::<Vec<u8>, CallError>(CallError::Module(subc_protocol::ErrorBody {
                    code,
                    message,
                }))
            },
            Duration::from_secs(1),
            false,
            &stats,
        )
        .await
        .expect_err("module Error frame must fail open")
    }

    #[tokio::test]
    async fn module_error_rejections_are_raw_only_fences() {
        let outcome =
            module_error_outcome("transform_failed", "CK message block identity drift").await;

        match outcome {
            TransformOutcome::RawOnlyFence(reason) => {
                assert!(reason.contains("transform_failed"), "preserves code: {reason}");
                assert!(
                    reason.contains("CK message block identity drift"),
                    "preserves message: {reason}"
                );
            }
            other => panic!("expected RawOnlyFence, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn store_unavailable_module_error_is_lkg_eligible_unavailable() {
        let outcome = module_error_outcome("store_unavailable", "store handle absent").await;

        match outcome {
            TransformOutcome::Unavailable(reason) => {
                assert!(
                    reason.contains("store_unavailable"),
                    "preserves code: {reason}"
                );
                assert!(
                    reason.contains("store handle absent"),
                    "preserves message: {reason}"
                );
            }
            other => panic!("expected Unavailable, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_module_error_code_is_raw_only_fence() {
        let outcome = module_error_outcome("some_new_code", "new rejection class").await;

        match outcome {
            TransformOutcome::RawOnlyFence(reason) => {
                assert!(
                    reason.contains("some_new_code"),
                    "preserves code: {reason}"
                );
                assert!(
                    reason.contains("new rejection class"),
                    "preserves message: {reason}"
                );
            }
            other => panic!("expected RawOnlyFence, got {other:?}"),
        }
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
            boundary_id: None,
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

    #[test]
    fn coverage_ordinal_inside_assigned_gap_is_raw_only_fence() {
        // Ordinals can have gaps after a revert/truncate. A stale watermark inside a
        // gap (3 between assigned ordinals 1 and 4) would otherwise count the first two
        // messages as covered and splice at a boundary that MC did not anchor.
        let conv = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m4", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "m4", false),
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(3),
            boundary_id: None,
            ck_messages: Some(ck_messages),
        };

        let out = plan_outcome(&body_with(3), &conv, &assigned(&[0, 1, 4]), "fp", &resp);
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("coverage ordinal 3")),
            "a gap watermark must fence to raw, got {out:?}"
        );
    }

    #[test]
    fn coverage_ordinal_on_assigned_anchor_still_rewrites() {
        // The ordinal-gap fence must not reject a watermark that lands exactly on an
        // assigned ordinal. Here 1 is a real assigned ordinal even though the next
        // message's ordinal jumps to 4.
        let conv = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m4", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "m4", false),
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            boundary_id: None,
            ck_messages: Some(ck_messages),
        };

        let out = plan_outcome(&body_with(3), &conv, &assigned(&[0, 1, 4]), "fp", &resp);
        assert!(
            matches!(out, TransformOutcome::Rewritten(_)),
            "an exact assigned-ordinal watermark must still fold"
        );
    }

    #[test]
    fn boundary_id_cross_check_matches_last_covered_block() {
        let conv = vec![
            text(Role::User, "m0", false),
            text(Role::User, "m1", false),
            text(Role::User, "m2", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "m2", false),
        ];
        let matching = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            boundary_id: Some("ccm-1#0".into()),
            ck_messages: Some(ck_messages.clone()),
        };
        assert!(
            matches!(
                plan_outcome(&body_with(3), &conv, &assigned(&[0, 1, 2]), "fp", &matching),
                TransformOutcome::Rewritten(_)
            ),
            "matching mid#content-block boundary_id must fold"
        );

        let mismatched = TransformResponse {
            boundary_id: Some("ccm-0#0".into()),
            ..matching
        };
        let out = plan_outcome(&body_with(3), &conv, &assigned(&[0, 1, 2]), "fp", &mismatched);
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("boundary_id mismatch")),
            "mismatched boundary_id must fence to raw, got {out:?}"
        );
    }

    #[test]
    fn decoder_types_mid_array_system_as_system_role() {
        // Real Claude Code traffic carries a role="system" message INSIDE the messages
        // array (a <system-reminder> at wire index 1). The decoder must type it as
        // Role::System at that position, and the leading-system strip (which removes only
        // the run of system messages the decoder prepends from the top-level `system`
        // field) must leave it in place — index 0 here is a user, so the strip is a no-op
        // and the submitted array stays 1:1 with the wire messages. A decoder that
        // rejected the in-array system would make every real turn fail to decode.
        let wire = br#"{
            "model": "claude-sonnet-4-5",
            "system": "base system prompt",
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "system", "content": "system-reminder text"},
                {"role": "assistant", "content": [{"type": "text", "text": "hi"}]}
            ]
        }"#;
        let decoded = anthropic_decode::decode(wire).expect("mid-array system must decode");
        // Strip the LEADING system run exactly as apply() does (the top-level `system`
        // field is prepended as a leading Role::System; the in-array one is not leading).
        let conversation: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|m| m.role == Role::System)
            .collect();
        // 1:1 with the wire messages array: [User, System, Assistant].
        assert_eq!(
            conversation.iter().map(|m| m.role).collect::<Vec<_>>(),
            vec![Role::User, Role::System, Role::Assistant],
            "the mid-array system must survive as Role::System at wire index 1"
        );
    }

    // The body shape real Claude Code sends: user at index 0, a role=system
    // <system-reminder> at index 1, user at index 2. `content` on the system is a
    // scalar string (the real wire form). locate_messages sees 3 elements.
    const SYSTEM_AT_1_BODY: &[u8] = br#"{"messages":[{"role":"user","content":"u0"},{"role":"system","content":"sysreminder"},{"role":"user","content":"u1"}],"system":"s"}"#;

    #[test]
    fn transition_pass_absorbs_covered_system_into_m0() {
        // The one transition-window shape (MC's pinned edge): a CC session whose PRIOR
        // wire array carried a role=system <system-reminder> at index 1 takes its first
        // pass under the absorb-enabled mc-module. That pass is a HARD whose m0 carries the
        // covered system as text — so the returned ck_messages have NO system-role message
        // (the covered system disappears from the array and reappears inside m0's text),
        // just [m0(user), m1(user), verbatim tail]. plan_outcome must produce a clean
        // Rewritten [m0, m1, tail] with no system-role message anywhere and a byte-verbatim
        // tail. The wire body still has the system at index 1 (this turn's live array), but
        // the fold covers [u0, system] (coverage_ordinal=1 → wire_boundary=2), so both are
        // compacted into the summary and only u1 survives as the tail.
        let conv = vec![
            text(Role::User, "u0", false),
            text(Role::System, "sysreminder", false),
            text(Role::User, "u1", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY0", true), // m0 (carries the covered system as text, MC-side)
            text(Role::User, "SUMMARY1", true), // m1 (volatile delta)
            text(Role::User, "u1", false),      // verbatim tail
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            boundary_id: None,
            ck_messages: Some(ck_messages),
        };
        let out = plan_outcome(SYSTEM_AT_1_BODY, &conv, &assigned(&[0, 1, 2]), "fp", &resp);
        match out {
            TransformOutcome::Rewritten(bytes) => {
                let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                let msgs = v["messages"].as_array().unwrap();
                assert_eq!(msgs.len(), 3, "[m0, m1, tail]");
                assert_eq!(msgs[0]["content"][0]["text"], "SUMMARY0");
                assert_eq!(msgs[1]["content"][0]["text"], "SUMMARY1");
                assert_eq!(msgs[2]["content"], "u1", "verbatim tail preserved");
                // No system-role message anywhere in the rewritten array.
                assert!(
                    msgs.iter().all(|m| m["role"] != "system"),
                    "post-absorb output must contain no system-role message"
                );
                assert_eq!(v["system"], "s", "top-level preserved");
            }
            other => panic!("expected Rewritten, got {other:?}"),
        }
    }

    #[test]
    fn system_role_in_synthetic_prefix_fences_to_raw() {
        // DEFENSE against an absorb regression: MC's build_output guarantees no system-role
        // message in the synthetic prefix (covered systems are absorbed into m0's text). If
        // one ever appeared, splicing it would emit a provider-invalid [m0(user), system,
        // m1(user), …] shape (Anthropic 400s a system not followed by an assistant). The
        // synthetic-prefix fence must catch it and forward raw, never emit the 400 shape.
        let conv = vec![
            text(Role::User, "u0", false),
            text(Role::System, "sysreminder", false),
            text(Role::User, "u1", false),
        ];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::System, "leaked", true), // a system-role message inside the synthetic prefix
            text(Role::User, "u1", false),
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(1),
            boundary_id: None,
            ck_messages: Some(ck_messages),
        };
        let out = plan_outcome(SYSTEM_AT_1_BODY, &conv, &assigned(&[0, 1, 2]), "fp", &resp);
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("synthetic prefix contains")),
            "a system-role message in the synthetic prefix must fence to raw, got {out:?}"
        );
    }

    #[test]
    fn fold_with_coverage_but_no_synthetic_summary_fences() {
        // A fold that covers a prefix (coverage_ordinal set) but returns NO synthetic
        // summary must fence: splicing empty parts would delete the compacted region with
        // nothing in its place (context loss / empty messages array), never Rewritten.
        // Post-absorb the returned array is all verbatim tail with no synthetic head.
        let body = br#"{"messages":[{"role":"user","content":"u0"},{"role":"user","content":"u1"}],"system":"s"}"#;
        let conv = vec![text(Role::User, "u0", false), text(Role::User, "u1", false)];
        // Coverage says the prefix folded, but the array carries only the tail — no m0/m1.
        let ck_messages = vec![text(Role::User, "u1", false)];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(0),
            boundary_id: None,
            ck_messages: Some(ck_messages),
        };
        let out = plan_outcome(body, &conv, &assigned(&[0, 1]), "fp", &resp);
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("no synthetic summary")),
            "expected no-summary fence, got {out:?}"
        );
    }

    #[test]
    fn index_misalignment_fences() {
        // If the submitted `conversation` is SHORTER than the wire messages array (a
        // wire-leading system message was stripped), the tail splice would copy bytes from
        // a shifted element → fence rather than splice a shifted index. Here the wire body
        // has 3 messages but conversation has 2, simulating a stripped wire-leading system.
        let body = br#"{"messages":[{"role":"system","content":"wire-lead"},{"role":"user","content":"u0"},{"role":"user","content":"u1"}],"system":"s"}"#;
        let conv = vec![text(Role::User, "u0", false), text(Role::User, "u1", false)];
        let ck_messages = vec![
            text(Role::User, "SUMMARY", true),
            text(Role::User, "u1", false),
        ];
        let resp = TransformResponse {
            status: "ok".into(),
            full_array_fingerprint: Some("fp".into()),
            coverage_ordinal: Some(0),
            boundary_id: None,
            ck_messages: Some(ck_messages),
        };
        let out = plan_outcome(body, &conv, &assigned(&[0, 1]), "fp", &resp);
        assert!(
            matches!(&out, TransformOutcome::RawOnlyFence(r) if r.contains("misalignment")),
            "expected index-misalignment fence, got {out:?}"
        );
    }

    #[test]
    fn validate_rewritten_fails_closed_on_empty_messages() {
        assert!(validate_rewritten(br#"{"messages":[]}"#).is_err(), "empty array");
        assert!(validate_rewritten(br#"{"model":"m"}"#).is_err(), "no messages key");
        assert!(
            validate_rewritten(br#"{"messages":"nope"}"#).is_err(),
            "non-array"
        );
        assert!(
            validate_rewritten(br#"{"messages":[{"role":"system"}]}"#).is_err(),
            "leading system"
        );
        assert!(
            validate_rewritten(br#"{"messages":[{"role":"user"}]}"#).is_ok(),
            "valid"
        );
    }

    #[test]
    fn validate_rewritten_enforces_system_precede_assistant_or_end() {
        // The real Anthropic rule (from a live 400): an in-array system must be followed
        // by an assistant or be the last message.
        // INVALID — the covered-system splice shape [user m0, system, user m1, ...]:
        // system at [1] is followed by a user → must fail-closed (this exact shape 400'd
        // real prod traffic on the covered path's first live exercise).
        assert!(
            validate_rewritten(
                br#"{"messages":[{"role":"user","content":"m0"},{"role":"system","content":"s"},{"role":"user","content":"m1"}]}"#
            )
            .is_err(),
            "system followed by user must be rejected"
        );
        // VALID — system followed by an assistant.
        assert!(
            validate_rewritten(
                br#"{"messages":[{"role":"user","content":"u"},{"role":"system","content":"s"},{"role":"assistant","content":"a"}]}"#
            )
            .is_ok(),
            "system followed by assistant is valid"
        );
        // VALID — a trailing system ends the array.
        assert!(
            validate_rewritten(
                br#"{"messages":[{"role":"user","content":"u"},{"role":"assistant","content":"a"},{"role":"system","content":"s"}]}"#
            )
            .is_ok(),
            "a trailing system ends the array and is valid"
        );
    }

    #[test]
    fn validate_rewritten_rejects_adjacent_system_messages() {
        // Two adjacent system messages ([user, system, system, assistant]) must be
        // rejected: the first system is followed by a system (not an assistant, not
        // end-of-array), which Anthropic 400s. This is a special case of the broader rule
        // pinned in validate_rewritten_enforces_system_precede_assistant_or_end.
        assert!(
            validate_rewritten(
                br#"{"messages":[{"role":"user"},{"role":"system"},{"role":"system"},{"role":"assistant"}]}"#
            )
            .is_err(),
            "adjacent systems must be rejected"
        );
    }

    #[test]
    fn count_cache_control_counts_all_breakpoints() {
        // The post-splice cap guard must see markers in the system field, message blocks,
        // AND nested tool-result content — a non-recursive count would under-count and
        // let a >4 request through.
        let v: serde_json::Value = serde_json::from_str(
            r#"{
                "system":[{"type":"text","cache_control":{"type":"ephemeral"}}],
                "messages":[
                    {"role":"user","content":[{"type":"text","cache_control":{"x":1}}]},
                    {"role":"user","content":[{"type":"tool_result","content":[{"type":"text","cache_control":{"y":2}}]}]}
                ]
            }"#,
        )
        .unwrap();
        assert_eq!(count_cache_control(&v), 3, "system + message block + nested tool-result");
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
            boundary_id: None,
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
            boundary_id: None,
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
            boundary_id: None,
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
            boundary_id: None,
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
            boundary_id: None,
            ck_messages: Some(vec![bad_summary, text(Role::User, "m1", false)]),
        };
        assert!(matches!(
            plan_outcome(&body_with(2), &conv, &assigned(&[0, 1]), "fp", &resp),
            TransformOutcome::RawOnlyFence(_)
        ));
    }
}
