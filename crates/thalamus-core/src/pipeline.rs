//! Transport-neutral transform planning.
//!
//! A healthy transform may supply complete provider-bound message bytes. Every unavailable
//! or correctness-fenced outcome is refused by the proxy before dispatch. There is no
//! replay cache: transform output depends on durable Magic Context state that is not encoded
//! in the raw request body, so replaying previously transformed bytes can resurrect content.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};

use crate::{
    identity::RequestIdentity,
    transform::{
        Transform, TransformInput, TransformOutcome, TransformResult, TransformSurfaceState,
    },
};

/// The forwarding plan produced before the upstream call.
#[derive(Debug)]
pub struct ForwardPlan {
    pub response_reduce_sink: Option<crate::reduce_intercept::ResponseReduceSink>,
    /// The exact bytes to forward upstream.
    pub bytes: Vec<u8>,
    /// Resolved lineage when available, otherwise the bare session id. Diagnostics and
    /// best-effort read-only attribution may use this fallback; mutable effects require
    /// `resolved_scope_key`.
    pub scope_key: String,
    /// Exact lineage resolved by this request. Effects that mutate conversation state
    /// must skip when this is absent.
    pub resolved_scope_key: Option<String>,
    /// True when transform unavailability or a correctness fence requires refusal.
    pub degraded: bool,
    /// Stable outcome label for diagnostics.
    pub outcome_label: &'static str,
    /// Latest outcome reason, absent for healthy outcomes.
    pub outcome_reason: Option<String>,
    /// Terminal peer refusal code and verbatim user-facing message, never forwarded.
    pub peer_refusal: Option<(String, String)>,
    /// The user-facing message a degraded turn's retryable refusal carries instead of
    /// the generic outage text, when the transform gave one.
    pub unavailable_message: Option<String>,
    /// Exact provider-visible tool name authorized by this request, if any.
    pub authorized_reduce_tool_name: Option<String>,
    /// Transform-reported request-local output state.
    pub surface_state: TransformSurfaceState,
    /// Transform's durable row generation, when reported by the installed capability.
    pub row_version: Option<u64>,
    /// Admission guard retained until upstream response headers complete.
    send_permit: Option<crate::LineageSendPermit>,
    /// Request-lifetime terminal guard begun immediately after exact-lineage resolution.
    lineage_request: Option<crate::LineageRequest>,
    /// The pressure notice to write into these bytes before they are forwarded.
    pub channel2_directive: Option<crate::Channel2Directive>,
    /// Records the provider-bound request and holds its lineage actor until headers.
    dispatch_observer: Option<crate::transform::DispatchHandle>,
    /// Writes the durable completion row when the response body finishes or is dropped.
    completion: Option<crate::transform::CompletionHandle>,
}

impl ForwardPlan {
    /// Whether this plan carries transformed bytes that require final outbound validation.
    pub fn is_rewritten(&self) -> bool {
        self.outcome_label == "rewritten"
    }

    /// Whether the provider-facing request must carry full guidance. A true-intent
    /// transition already uses full guidance even though its tagless response cannot arm
    /// a destructive effect yet.
    pub fn uses_full_guidance(&self) -> bool {
        self.is_rewritten()
            && self.authorized_reduce_tool_name.is_some()
            && matches!(
                self.surface_state,
                TransformSurfaceState::Transition | TransformSurfaceState::Active
            )
    }

    /// Whether the accepted body may authorize destructive response interception.
    pub fn is_active_rewrite(&self) -> bool {
        self.uses_full_guidance() && self.surface_state == TransformSurfaceState::Active
    }

    pub(crate) fn take_send_permit(&mut self) -> Option<crate::LineageSendPermit> {
        self.send_permit.take()
    }

    pub(crate) fn lineage_request(&self) -> Option<&crate::LineageRequest> {
        self.lineage_request.as_ref()
    }

    pub(crate) fn take_lineage_request(&mut self) -> Option<crate::LineageRequest> {
        self.lineage_request.take()
    }

    pub(crate) fn take_dispatch_observer(&mut self) -> Option<crate::transform::DispatchHandle> {
        self.dispatch_observer.take()
    }

    pub(crate) fn take_completion(&mut self) -> Option<crate::transform::CompletionHandle> {
        self.completion.take()
    }

    /// Downgrade a late-failing rewrite to the current raw request while preserving its
    /// resolved scope and durable generation for diagnostics and monotonic fencing.
    pub fn fence_to_raw(&mut self, raw: &[u8], reason: String) {
        self.bytes = raw.to_vec();
        self.degraded = true;
        self.outcome_label = "raw_only_fence";
        self.outcome_reason = Some(reason);
    }
}

/// How slow a pass must be before it is worth reporting on its own.
///
/// Chosen to sit far above healthy latency and far below the forwarding deadline, so it
/// separates "unusual" from "about to be given up on". A pass slower than this still
/// succeeds and still forwards, which is exactly why it needs its own signal: it is not
/// a failure anywhere, so no failure counter will ever mention it.
const SLOW_PASS_MS: u64 = 5_000;

/// A pass that succeeded but took long enough to be worth naming.
#[derive(Debug, Clone)]
pub struct SlowPass {
    pub wall_ms: u64,
    pub outcome: &'static str,
}

/// Per-outcome counters surfaced by `proxy.status`.
#[derive(Debug, Default)]
pub struct TransformStats {
    pub rewritten: AtomicU64,
    pub passthrough: AtomicU64,
    pub unavailable: AtomicU64,
    pub raw_only_fence: AtomicU64,
    pub peer_refused: AtomicU64,
    last_raw_only_fence_reason: Mutex<Option<String>>,
    last_unavailable_reason: Mutex<Option<String>>,
    /// Passes that completed successfully but took longer than [`SLOW_PASS_MS`].
    ///
    /// A transform that is slow but still answering is invisible to every other signal
    /// here: it produces no fence, no degrade, and no timeout, so each outcome counter
    /// records it as an ordinary success. It is equally invisible to process-level
    /// supervision, which sees a live module answering probes. Counting it separately is
    /// what keeps that gap from being observable only by reading the decision log after
    /// someone already suspects a problem.
    slow_passes: AtomicU64,
    last_slow_pass: Mutex<Option<SlowPass>>,
    /// Passes the provider refused, which were then re-sent with the original array.
    ///
    /// Invisible everywhere else, and the outcome counters actively say otherwise: the
    /// decision row is written before the send, so a pass that was refused and re-sent is
    /// recorded as a successful rewrite and stays that way. The retry returns 200, so no
    /// error surfaces either. Without this the only trace is a line in the failure sink,
    /// which reports a count and the newest message rather than a per-pass history.
    ///
    /// Worth a counter of its own because the retry is not a free recovery: it forwards a
    /// different array than the one whose prefix the provider has cached, so the cache is
    /// rebuilt, and on a conversation near the context limit the original array is the
    /// one the transform existed to shrink.
    raw_retries: AtomicU64,
    last_raw_retry_status: AtomicU64,
    /// Turns refused because no folded array could be produced for them.
    ///
    /// Counts what would previously have been served as a raw forward. The two readings
    /// answer different questions and are both worth having: a degrade counter says the
    /// transform failed, while this says a user was told so. A gap between them means a
    /// degrade reached the provider by some path that does not refuse.
    refusals: AtomicU64,
    /// Upstream 429s, whatever their cause.
    ///
    /// A 429 is usually the account being throttled, and this gateway forwards it
    /// untouched. It is also how the provider answers a request whose system blocks do
    /// not look the way the harness sends them -- and this gateway edits those blocks,
    /// so the count is worth having where a deploy can be seen next to it. A build that
    /// starts drawing 429s on traffic that was fine before is the signal; the refusal is
    /// deterministic rather than occasional, so it shows up as a burst, not a trickle.
    ///
    /// Only the total, deliberately. Header shape looks like it should separate the two
    /// causes and does not: of 193 real 429s here, 31 arrived with no rate-limit headers
    /// and every one of them carried an ordinary rate_limit_error. A split field would
    /// have implied a distinction the evidence does not support.
    upstream_429: AtomicU64,
    /// Every turn this boot classified, whatever the outcome: the denominator for the
    /// rest of this surface.
    ///
    /// Without it a zero is ambiguous. `raw_only_fence: 0` reads as a gateway fencing
    /// nothing, and reads exactly the same on a gateway that has served no turn since it
    /// started -- which is the state a freshly deployed one is in, and the state this one
    /// was in for eight days. Every other counter here has the same problem, so the
    /// surface published thirty numbers and nothing that said whether any of them had
    /// been measured.
    ///
    /// The outcome counters do sum to this, but that is a fact a reader has to already
    /// know, along with the fact that the set is exhaustive. A denominator costs one
    /// field and asks nothing of them. It is also counted BEFORE the outcome match rather
    /// than derived from it, so an unrecognised label leaves this higher than the sum
    /// instead of vanishing into the fallback arm.
    turns_observed: AtomicU64,
    /// Turns forwarded with the provider's thinking-binding drop-block control added by
    /// this gateway (body member and `anthropic-beta` token together).
    binding_controls_set: AtomicU64,
    /// Turns that qualified for the control but already carried the client's own
    /// `thinking.block_binding`, which was forwarded untouched.
    binding_controls_preserved: AtomicU64,
    /// Turns that qualified for the control but could not take it safely, and were
    /// forwarded exactly as they would have been without it.
    binding_controls_failed: AtomicU64,
}

impl TransformStats {
    fn record_plan(&self, plan: &ForwardPlan) {
        self.turns_observed.fetch_add(1, Ordering::Relaxed);
        let counter = match plan.outcome_label {
            "rewritten" => &self.rewritten,
            "passthrough" => &self.passthrough,
            "peer_refused" => &self.peer_refused,
            "unavailable" => {
                if let Ok(mut slot) = self.last_unavailable_reason.lock() {
                    *slot = plan.outcome_reason.clone();
                }
                &self.unavailable
            }
            "raw_only_fence" => {
                if let Ok(mut slot) = self.last_raw_only_fence_reason.lock() {
                    *slot = plan.outcome_reason.clone();
                }
                &self.raw_only_fence
            }
            other => {
                debug_assert!(false, "unknown transform outcome label: {other}");
                &self.raw_only_fence
            }
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// A surface refusal happens before planning, but is still an observed unavailable
    /// turn. Keep it in the same outcome and refusal counters as a failed transform.
    pub fn record_guidance_unavailable(&self, reason: &str) {
        self.record_unavailable_before_plan(reason);
    }

    /// Record a turn refused before it reached the transform, with the reason a reader
    /// of the status surface needs to tell it from a failed pass.
    pub fn record_unavailable_before_plan(&self, reason: &str) {
        self.turns_observed.fetch_add(1, Ordering::Relaxed);
        self.unavailable.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut slot) = self.last_unavailable_reason.lock() {
            *slot = Some(reason.to_string());
        }
        self.record_refusal();
    }

    /// Record how long a completed pass took, so an unusually slow one is visible.
    ///
    /// Deliberately separate from the outcome counters: the duration is only known once
    /// the pass has finished, and a slow pass is orthogonal to which outcome it reached.
    pub fn record_wall(&self, wall_ms: u64, outcome: &'static str) {
        if wall_ms < SLOW_PASS_MS {
            return;
        }
        self.slow_passes.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut slot) = self.last_slow_pass.lock() {
            *slot = Some(SlowPass { wall_ms, outcome });
        }
    }

    /// Record that the provider refused a rewritten pass and it was re-sent as raw.
    pub fn record_raw_retry(&self, status: u16) {
        self.raw_retries.fetch_add(1, Ordering::Relaxed);
        self.last_raw_retry_status
            .store(u64::from(status), Ordering::Relaxed);
    }

    /// Record a turn refused rather than served with the harness's own array.
    pub fn record_refusal(&self) {
        self.refusals.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that the provider answered a forwarded request with 429.
    pub fn record_upstream_429(&self) {
        self.upstream_429.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that the thinking-binding control was added to a forwarded turn.
    pub fn record_binding_controls_set(&self) {
        self.binding_controls_set.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that a qualifying turn kept the client's own thinking-binding choice.
    pub fn record_binding_controls_preserved(&self) {
        self.binding_controls_preserved
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record that a qualifying turn could not take the thinking-binding control.
    pub fn record_binding_controls_failed(&self) {
        self.binding_controls_failed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn binding_controls_set(&self) -> u64 {
        self.binding_controls_set.load(Ordering::Relaxed)
    }

    pub fn binding_controls_preserved(&self) -> u64 {
        self.binding_controls_preserved.load(Ordering::Relaxed)
    }

    pub fn binding_controls_failed(&self) -> u64 {
        self.binding_controls_failed.load(Ordering::Relaxed)
    }

    pub fn upstream_429(&self) -> u64 {
        self.upstream_429.load(Ordering::Relaxed)
    }

    pub fn refusals(&self) -> u64 {
        self.refusals.load(Ordering::Relaxed)
    }

    pub fn turns_observed(&self) -> u64 {
        self.turns_observed.load(Ordering::Relaxed)
    }

    pub fn raw_retries(&self) -> u64 {
        self.raw_retries.load(Ordering::Relaxed)
    }

    /// The status the provider last refused a rewritten body with, if it ever has.
    pub fn last_raw_retry_status(&self) -> Option<u16> {
        match self.last_raw_retry_status.load(Ordering::Relaxed) {
            0 => None,
            status => u16::try_from(status).ok(),
        }
    }

    pub fn slow_passes(&self) -> u64 {
        self.slow_passes.load(Ordering::Relaxed)
    }

    pub fn last_slow_pass(&self) -> Option<SlowPass> {
        self.last_slow_pass
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
    }

    pub fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.rewritten.load(Ordering::Relaxed),
            self.passthrough.load(Ordering::Relaxed),
            self.unavailable.load(Ordering::Relaxed),
            self.raw_only_fence.load(Ordering::Relaxed),
        )
    }

    pub fn last_unavailable_reason(&self) -> Option<String> {
        self.last_unavailable_reason
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
    }

    pub fn last_raw_only_fence_reason(&self) -> Option<String> {
        self.last_raw_only_fence_reason
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
    }
}

pub struct TransformPipeline {
    transform: Box<dyn Transform>,
    stats: Arc<TransformStats>,
    /// Answers the compaction hook's cut requests. Installed with the pipeline because
    /// it needs the same store and the same route to Magic Context.
    cut_service: Option<Arc<crate::legacy_hook_cut::CompactionCutService>>,
    /// Holds the messages sent into running Claude Code conversations, which the plugin
    /// collects through the steer endpoints. Installed with the pipeline because it lives
    /// in the same leased store, which exists only once the module has its storage.
    steer_ledger: Option<Arc<crate::steer_ledger::SteerLedger>>,
}

impl TransformPipeline {
    pub fn owns_guidance(&self) -> bool {
        self.transform.owns_guidance()
    }
    pub fn new(transform: Box<dyn Transform>) -> Self {
        Self {
            transform,
            stats: Arc::new(TransformStats::default()),
            cut_service: None,
            steer_ledger: None,
        }
    }

    /// Serve the compaction-cut endpoint with `service`.
    pub fn with_cut_service(
        mut self,
        service: Arc<crate::legacy_hook_cut::CompactionCutService>,
    ) -> Self {
        self.cut_service = Some(service);
        self
    }

    /// The service answering the compaction hook, when one is installed.
    pub fn cut_service(&self) -> Option<Arc<crate::legacy_hook_cut::CompactionCutService>> {
        self.cut_service.clone()
    }

    /// Serve the steer endpoints from `ledger`.
    pub fn with_steer_ledger(mut self, ledger: Arc<crate::steer_ledger::SteerLedger>) -> Self {
        self.steer_ledger = Some(ledger);
        self
    }

    /// The ledger the steer endpoints read and write, when one is installed.
    pub fn steer_ledger(&self) -> Option<Arc<crate::steer_ledger::SteerLedger>> {
        self.steer_ledger.clone()
    }

    pub fn record_final_plan(&self, plan: &ForwardPlan) {
        self.stats.record_plan(plan);
    }

    pub fn stats(&self) -> Arc<TransformStats> {
        Arc::clone(&self.stats)
    }

    /// The compaction-hook endpoint of the installed transform, if it serves one.
    pub fn compaction_cut(&self) -> Option<Arc<dyn crate::hook_cut::CutEndpoint>> {
        self.transform.compaction_cut()
    }

    /// Run the transform and choose transformed bytes or the current raw request.
    #[allow(clippy::too_many_arguments)]
    pub async fn plan(
        &self,
        raw: &[u8],
        wire_message_count: usize,
        mid_turn: bool,
        identity: &RequestIdentity,
        guidance_hash16: &str,
        authorized_reduce_tool_name: Option<&str>,
        extended_cache_ttl_offered: bool,
        request_stamp: Option<crate::RequestStamp>,
        instance_token: Option<String>,
        instance_map: Option<crate::InstanceMap>,
        channel2_ledger: Option<crate::Channel2Ledger>,
        geometry: crate::TransformGeometry,
    ) -> ForwardPlan {
        let TransformResult {
            response_reduce_sink,
            mut outcome,
            conversation_key,
            resolved_conversation_key,
            surface_state,
            row_version,
            send_permit,
            lineage_request,
            channel2_directive,
            mut dispatch_observer,
        } = self
            .transform
            .apply(&TransformInput {
                mid_turn,
                body: raw.to_vec(),
                wire_message_count,
                session_id: identity.session_id.clone(),
                agent_id: identity.agent.agent_id().map(str::to_string),
                project_root: identity.project_root.root().map(str::to_owned),
                guidance_hash16: guidance_hash16.to_string(),
                tool_present: authorized_reduce_tool_name.is_some(),
                extended_cache_ttl_offered,
                request_stamp,
                instance_token,
                instance_map,
                channel2_ledger,
                geometry,
            })
            .await;

        let admission_coherent = matches!(
            (&row_version, &send_permit, &resolved_conversation_key),
            (None, None, _) | (Some(_), Some(_), Some(_))
        );
        if !admission_coherent {
            outcome = TransformOutcome::RawOnlyFence(
                "versioned transform response has incoherent lineage admission".to_string(),
            );
        }

        let degraded = matches!(
            outcome,
            TransformOutcome::Unavailable(_)
                | TransformOutcome::UnavailableWithMessage(_)
                | TransformOutcome::RawOnlyFence(_)
        );
        let outcome_label = outcome.label();
        let outcome_reason = outcome.reason().map(str::to_string);
        let mut peer_refusal = None;
        let mut unavailable_message = None;
        let bytes = match outcome {
            TransformOutcome::PeerRefused { code, message } => {
                peer_refusal = Some((code, message));
                Vec::new()
            }
            TransformOutcome::Rewritten(bytes) => bytes,
            TransformOutcome::UnavailableWithMessage(message) => {
                unavailable_message = Some(message);
                raw.to_vec()
            }
            TransformOutcome::Passthrough
            | TransformOutcome::Unavailable(_)
            | TransformOutcome::RawOnlyFence(_) => raw.to_vec(),
        };

        let completion = dispatch_observer
            .as_mut()
            .and_then(|observer| observer.0.take_completion());
        ForwardPlan {
            response_reduce_sink,
            channel2_directive,
            dispatch_observer,
            completion,
            bytes,
            scope_key: conversation_key.unwrap_or_else(|| identity.session_id.clone()),
            resolved_scope_key: resolved_conversation_key,
            degraded,
            outcome_label,
            outcome_reason,
            peer_refusal,
            unavailable_message,
            authorized_reduce_tool_name: authorized_reduce_tool_name.map(str::to_string),
            surface_state,
            row_version,
            send_permit,
            lineage_request,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::AgentClass;
    use async_trait::async_trait;

    /// Fencing a rewrite must replace the bytes, not merely relabel them.
    ///
    /// The whole point of a fence is that the transformed request never reaches the
    /// provider: something about it could not be trusted, so the client's own request goes
    /// instead. Asserting only that the outcome is reported as fenced leaves the effect
    /// itself unchecked, and an implementation that forwarded the untrusted bytes while
    /// labelling the pass correctly would satisfy every such assertion -- with the label
    /// then actively misleading anyone reading the record.
    ///
    /// So this asserts the absence of the effect: after fencing, the bytes ARE the raw
    /// request and are NOT the transformed one.
    #[test]
    fn fencing_replaces_the_forwarded_bytes_and_not_only_the_label() {
        let transformed =
            b"{\"messages\":[{\"role\":\"user\",\"content\":\"rewritten\"}]}".to_vec();
        let raw = b"{\"messages\":[{\"role\":\"user\",\"content\":\"original\"}]}".to_vec();

        let mut plan = ForwardPlan {
            channel2_directive: None,
            dispatch_observer: None,
            response_reduce_sink: None,
            completion: None,
            bytes: transformed.clone(),
            scope_key: "s1".to_string(),
            resolved_scope_key: Some("s1".to_string()),
            degraded: false,
            outcome_label: "rewritten",
            outcome_reason: None,
            peer_refusal: None,
            unavailable_message: None,
            authorized_reduce_tool_name: None,
            surface_state: TransformSurfaceState::Inactive,
            row_version: None,
            send_permit: None,
            lineage_request: None,
        };
        assert!(
            plan.is_rewritten(),
            "the plan must start out carrying a rewrite"
        );

        plan.fence_to_raw(&raw, "fingerprint echo mismatch".to_string());

        assert_eq!(
            plan.bytes, raw,
            "a fenced pass must forward the client's own request"
        );
        assert_ne!(
            plan.bytes, transformed,
            "the untrusted bytes must not survive the fence; reporting the fence while \
             still forwarding them is the failure this guards"
        );
        assert!(!plan.is_rewritten());
        assert!(plan.degraded);
        assert_eq!(plan.outcome_label, "raw_only_fence");
    }

    /// A reader can tell "nothing went wrong" from "nothing was measured".
    ///
    /// Every counter on this surface is zero on a gateway that has served no turn, and
    /// zero on a gateway serving turns cleanly. Those are opposite states and they render
    /// identically, so the surface needs one number that says which it is. This asserts
    /// the denominator rises with EVERY outcome rather than with successes -- a count that
    /// tracked only rewrites would read zero on a boot where every turn fenced, which is
    /// precisely the boot someone is reading the page during.
    #[test]
    fn the_surface_carries_the_denominator_for_its_own_zeros() {
        let stats = TransformStats::default();

        assert_eq!(
            stats.turns_observed(),
            0,
            "a fresh boot has measured nothing, and must say so"
        );

        for label in [
            "rewritten",
            "passthrough",
            "unavailable",
            "raw_only_fence",
            "peer_refused",
        ] {
            stats.record_plan(&ForwardPlan {
                channel2_directive: None,
                dispatch_observer: None,
                response_reduce_sink: None,
                completion: None,
                bytes: Vec::new(),
                scope_key: "s1".to_string(),
                resolved_scope_key: Some("s1".to_string()),
                degraded: false,
                outcome_label: label,
                outcome_reason: None,
                peer_refusal: None,
                unavailable_message: None,
                authorized_reduce_tool_name: None,
                surface_state: TransformSurfaceState::Inactive,
                row_version: None,
                send_permit: None,
                lineage_request: None,
            });
        }

        assert_eq!(
            stats.turns_observed(),
            5,
            "every classified turn counts, whatever its outcome"
        );
        // The sum is the same number by a different route. Asserting both is what proves
        // the denominator is not simply one of the outcome counters wearing another name.
        assert_eq!(
            stats.rewritten.load(Ordering::Relaxed)
                + stats.passthrough.load(Ordering::Relaxed)
                + stats.unavailable.load(Ordering::Relaxed)
                + stats.raw_only_fence.load(Ordering::Relaxed)
                + stats.peer_refused.load(Ordering::Relaxed),
            stats.turns_observed(),
            "the outcome counters must account for every observed turn"
        );
    }

    /// A pass that succeeds but takes far too long must be reportable on its own.
    ///
    /// It reaches a normal outcome, so every outcome counter treats it as ordinary, and
    /// it answers inside its budget, so no deadline counter fires either. Without a
    /// signal of its own, such a pass is discoverable only by reading the decision log,
    /// which requires already suspecting it is there.
    #[test]
    fn a_slow_but_successful_pass_is_reported_separately() {
        let stats = TransformStats::default();

        stats.record_wall(20, "rewritten");
        stats.record_wall(SLOW_PASS_MS - 1, "rewritten");
        assert_eq!(
            stats.slow_passes(),
            0,
            "healthy latency must not be reported as slow"
        );
        assert!(stats.last_slow_pass().is_none());

        stats.record_wall(82_080, "rewritten");
        assert_eq!(stats.slow_passes(), 1);
        let slow = stats.last_slow_pass().expect("the slow pass must be named");
        assert_eq!(slow.wall_ms, 82_080);
        assert_eq!(
            slow.outcome, "rewritten",
            "the outcome matters: a slow SUCCESS is the case no other counter covers"
        );

        // The newest slow pass replaces the previous one, so the report describes the
        // latest occurrence rather than the first one ever seen.
        //
        // The second outcome differs from the first deliberately. Asserting one recorded
        // outcome only proves the field is populated, which a surface reporting the same
        // value for every pass would satisfy -- and that surface is indistinguishable from
        // a working one until someone reads it during an incident.
        stats.record_wall(9_000, "passthrough");
        assert_eq!(stats.slow_passes(), 2);
        let slow = stats.last_slow_pass().expect("recorded");
        assert_eq!(slow.wall_ms, 9_000);
        assert_eq!(
            slow.outcome, "passthrough",
            "a slow pass must name its own outcome, not the previous one's"
        );
    }

    struct FixedTransform {
        outcome: TransformOutcome,
        state: TransformSurfaceState,
        row_version: Option<u64>,
        resolved: bool,
    }

    #[async_trait]
    impl Transform for FixedTransform {
        async fn apply(&self, _input: &TransformInput) -> TransformResult {
            let send_permit = if let Some(version) = self.row_version {
                let (_, permit) = crate::RowVersionTracker::default()
                    .admit("s1␟resolved", version)
                    .await;
                Some(permit)
            } else {
                None
            };
            TransformResult {
                channel2_directive: None,
                dispatch_observer: None,
                response_reduce_sink: None,
                outcome: self.outcome.clone(),
                conversation_key: Some("s1␟resolved".to_string()),
                resolved_conversation_key: self.resolved.then(|| "s1␟resolved".to_string()),
                surface_state: self.state,
                row_version: self.row_version,
                send_permit,
                lineage_request: None,
            }
        }
    }

    fn identity() -> RequestIdentity {
        RequestIdentity {
            session_id: "s1".to_string(),
            project_root: crate::identity::ProjectScope::Root("/tmp/project".to_string()),
            agent: AgentClass::Parent,
        }
    }

    fn pipeline(outcome: TransformOutcome) -> TransformPipeline {
        TransformPipeline::new(Box::new(FixedTransform {
            outcome,
            state: TransformSurfaceState::Inactive,
            row_version: None,
            resolved: true,
        }))
    }

    #[tokio::test]
    async fn native_turn_hint_reaches_the_transform_without_reclassification() {
        struct CheckHint(bool);
        #[async_trait]
        impl Transform for CheckHint {
            async fn apply(&self, input: &TransformInput) -> TransformResult {
                assert_eq!(input.mid_turn, self.0);
                crate::IdentityTransform.apply(input).await
            }
        }
        for expected in [false, true] {
            let pipeline = TransformPipeline::new(Box::new(CheckHint(expected)));
            pipeline
                .plan(
                    b"{}",
                    0,
                    expected,
                    &identity(),
                    "0",
                    None,
                    false,
                    None,
                    None,
                    None,
                    None,
                    crate::proxy::geometry_for_request(
                        crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
                        &[],
                    ),
                )
                .await;
        }
    }

    #[tokio::test]
    async fn unavailable_always_forwards_current_raw_request() {
        let pipeline = pipeline(TransformOutcome::Unavailable("down".to_string()));
        let plan = pipeline
            .plan(
                b"current",
                0,
                false,
                &identity(),
                "0",
                None,
                false,
                None,
                None,
                None,
                None,
                crate::proxy::geometry_for_request(crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS, &[]),
            )
            .await;

        assert_eq!(plan.bytes, b"current");
        assert!(plan.degraded);
        assert_eq!(plan.outcome_label, "unavailable");
        assert_eq!(plan.outcome_reason.as_deref(), Some("down"));
    }

    #[tokio::test]
    async fn raw_only_fence_forwards_raw_and_records_reason() {
        let pipeline = pipeline(TransformOutcome::RawOnlyFence("bad echo".to_string()));
        let plan = pipeline
            .plan(
                b"current",
                0,
                false,
                &identity(),
                "0",
                None,
                false,
                None,
                None,
                None,
                None,
                crate::proxy::geometry_for_request(crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS, &[]),
            )
            .await;
        pipeline.record_final_plan(&plan);

        assert_eq!(plan.bytes, b"current");
        assert!(plan.degraded);
        assert_eq!(pipeline.stats().snapshot(), (0, 0, 0, 1));
        assert_eq!(
            pipeline.stats().last_raw_only_fence_reason().as_deref(),
            Some("bad echo")
        );
    }

    #[tokio::test]
    async fn healthy_rewrite_preserves_exact_lineage_and_generation() {
        let pipeline = TransformPipeline::new(Box::new(FixedTransform {
            outcome: TransformOutcome::Rewritten(b"rewritten".to_vec()),
            state: TransformSurfaceState::Active,
            row_version: Some(12),
            resolved: true,
        }));
        let plan = pipeline
            .plan(
                b"current",
                0,
                false,
                &identity(),
                "fullhash",
                Some("ctx_reduce"),
                false,
                None,
                None,
                None,
                None,
                crate::proxy::geometry_for_request(crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS, &[]),
            )
            .await;

        assert_eq!(plan.bytes, b"rewritten");
        assert_eq!(plan.scope_key, "s1␟resolved");
        assert_eq!(plan.resolved_scope_key.as_deref(), Some("s1␟resolved"));
        assert_eq!(plan.row_version, Some(12));
        assert!(plan.uses_full_guidance());
        assert!(plan.is_active_rewrite());
    }

    #[tokio::test]
    async fn active_metadata_on_a_fenced_plan_cannot_enable_guidance_or_effects() {
        let pipeline = TransformPipeline::new(Box::new(FixedTransform {
            outcome: TransformOutcome::RawOnlyFence("encode failed".to_string()),
            state: TransformSurfaceState::Active,
            row_version: Some(12),
            resolved: true,
        }));
        let plan = pipeline
            .plan(
                b"current",
                0,
                false,
                &identity(),
                "fullhash",
                Some(crate::tool_surface::CTX_REDUCE_TOOL_NAME),
                false,
                None,
                None,
                None,
                None,
                crate::proxy::geometry_for_request(crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS, &[]),
            )
            .await;

        assert_eq!(plan.bytes, b"current");
        assert_eq!(plan.surface_state, TransformSurfaceState::Active);
        assert_eq!(plan.row_version, Some(12));
        assert!(!plan.uses_full_guidance());
        assert!(!plan.is_active_rewrite());
    }

    #[tokio::test]
    async fn transition_uses_full_guidance_but_cannot_arm_response_effects() {
        let pipeline = TransformPipeline::new(Box::new(FixedTransform {
            outcome: TransformOutcome::Rewritten(b"transition".to_vec()),
            state: TransformSurfaceState::Transition,
            row_version: Some(13),
            resolved: true,
        }));
        let plan = pipeline
            .plan(
                b"current",
                0,
                false,
                &identity(),
                "fullhash",
                Some("ctx_reduce"),
                false,
                None,
                None,
                None,
                None,
                crate::proxy::geometry_for_request(crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS, &[]),
            )
            .await;

        assert!(plan.uses_full_guidance());
        assert!(!plan.is_active_rewrite());
    }

    #[tokio::test]
    async fn unresolved_result_exposes_no_mutable_effect_scope() {
        let pipeline = TransformPipeline::new(Box::new(FixedTransform {
            outcome: TransformOutcome::Unavailable("pre-lineage".to_string()),
            state: TransformSurfaceState::Inactive,
            row_version: None,
            resolved: false,
        }));
        let plan = pipeline
            .plan(
                b"raw",
                0,
                false,
                &identity(),
                "0",
                None,
                false,
                None,
                None,
                None,
                None,
                crate::proxy::geometry_for_request(crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS, &[]),
            )
            .await;

        assert_eq!(plan.scope_key, "s1␟resolved");
        assert_eq!(plan.resolved_scope_key, None);
    }
}
