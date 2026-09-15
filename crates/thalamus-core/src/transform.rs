//! The transport-neutral boundary for an external context transform.
//!
//! The gateway forwards either the transform's complete output or the current raw
//! request. Keeping this trait in the core crate makes transform outages and integrity
//! fences testable without any daemon or wire dependency.

use async_trait::async_trait;

/// A generic token-pressure signal, provider-neutral so this crate stays
/// transport-agnostic. The module maps it onto the transform wire's `usage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransformUsage {
    /// The most recent total input tokens observed for this session (the fill
    /// numerator: non-cached + cache-read + cache-write input).
    pub current_total_input_tokens: u64,
    /// The model's context window (the fill denominator).
    pub context_limit_tokens: u64,
}

/// The two ceilings a request is scheduled against, resolved per request.
///
/// One number cannot answer both questions. `usable_soft` is the denominator for
/// deciding when to act, and is deliberately below the provider's window because the
/// harness needs room to compact itself. `usable_hard` is where acting stops helping:
/// past it the harness cannot assemble another turn and the conversation cannot be
/// resumed. Two real forwards separate them -- one at 176k recovered on the next pass,
/// one at 191k ended its session permanently, and both were above soft.
///
/// Resolved here rather than by the consumer because the geometry is a property of the
/// REQUEST, not of the model: the same model id arrives with and without the beta token
/// that changes its window, and only this side sees the headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransformGeometry {
    /// The denominator for scheduling: when folding should happen.
    pub usable_soft: u64,
    /// The provider wall: past this a turn cannot be assembled at all.
    pub usable_hard: u64,
    /// How the two numbers above were arrived at, in words.
    ///
    /// Carried so a band that fires at the wrong time can be traced to the rule that
    /// produced its denominator without reading this source. Names the rule and its
    /// inputs rather than a version, since a version tag only identifies the code that
    /// was wrong, not what it believed.
    pub derivation: String,
}

/// A context-pressure notice the compaction module wants the model to see.
///
/// Carried on the response rather than in the served array, so the pass that computes it
/// is not changed by computing it. The gateway writes the text into the request it is
/// about to forward and, once that request has actually reached the provider, reports the
/// id back so the module stops serving it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Channel2Directive {
    /// Plain text. The gateway owns how it is dressed for its harness.
    pub text: String,
    /// Identifies this notice across re-serves, so reporting it twice settles it once.
    pub directive_id: String,
}

/// A request as seen by the transform: the raw forwarded bytes plus the extracted
/// compaction identity. The transform reads the body to decide a rewrite; the
/// identity scopes the downstream route + any stored state. The identity fields
/// are plain strings (not a wire type) so this crate stays transport-agnostic —
/// the module's real transform maps them onto a subc BindIdentity.
#[derive(Debug, Clone)]
pub struct TransformInput {
    /// Shared durable preservation runtime installed with this pipeline.
    pub d5_runtime: Option<std::sync::Arc<crate::d5_admission::D5Runtime>>,
    /// Whether the native request continues the newest assistant tool batch.
    pub mid_turn: bool,
    /// The raw request body bytes (the self-contained Anthropic request).
    pub body: Vec<u8>,
    /// Number of entries in the raw body's top-level `messages` array.
    pub wire_message_count: usize,
    /// The compaction session key (the wire session-id) — the FIRST component of the
    /// conversation key, shared by a parent and all its subagents.
    pub session_id: String,
    /// The subagent id for a subagent turn, `None` for a parent — the SECOND
    /// component of the conversation key (the epoch is the third, resolved inside the
    /// transform against the durable lineage state). An `Untrusted` request is
    /// guarded out before the transform runs, so only parent/subagent reach here.
    pub agent_id: Option<String>,
    /// The project root scope (the working directory), when present.
    pub project_root: Option<String>,
    /// Request-local frozen guidance hash resolved by the proxy, or `"0"`.
    /// The proxy appends the block from the same resolution result.
    pub guidance_hash16: String,
    /// Whether this exact provider request advertises one canonical `ctx_reduce`
    /// definition. Missing or malformed tool surfaces fail closed to false.
    pub tool_present: bool,
    /// Whether this exact request may carry a one-hour cache marker.
    ///
    /// The provider gates the extended ttl behind an `anthropic-beta` token the harness
    /// sends. Read per request rather than assumed, so a harness release that stops
    /// sending it degrades the marker rather than producing a body the provider refuses.
    pub extended_cache_ttl_offered: bool,
    /// Ingress timing and causal sequence allocated before body collection.
    pub request_stamp: Option<crate::RequestStamp>,
    /// Exactly one valid wrapper instance header, or `None` for duplicates and invalid values.
    pub instance_token: Option<String>,
    /// Shared publish target for parent lineage resolution, when compaction is configured.
    pub instance_map: Option<crate::InstanceMap>,
    /// Where a delivered pressure notice waits to be reported back.
    pub channel2_ledger: Option<crate::Channel2Ledger>,
    /// The soft and hard ceilings this exact request is scheduled against.
    pub geometry: TransformGeometry,
}

/// The transform's forwarding decision and scope resolution. `conversation_key` is
/// best-effort diagnostic scope, with the bare session id as pipeline fallback.
/// `resolved_conversation_key` is present only after this request completed atomic
/// lineage resolution; usage, instance mapping, and destructive response effects must
/// use that exact key and skip work when it is absent.
#[derive(Debug)]
pub struct TransformResult {
    /// Local transport/decoding failures stay distinct from an absent carry field.
    pub d5_failure: Option<crate::d5_carry::D5Failure>,
    pub d5_carry: Option<crate::d5_protocol::CarryProjectionV1>,
    /// Actual pre-marker output, constructed only for a local outstanding obligation.
    pub d5_returned: Option<crate::d5_carry::ReturnedCarryPass>,
    pub outcome: TransformOutcome,
    pub conversation_key: Option<String>,
    pub resolved_conversation_key: Option<String>,
    /// Request-local reduce-surface state returned by the transform. Old binaries may
    /// omit it and are treated as inactive only while the reduce tool is absent.
    pub surface_state: TransformSurfaceState,
    /// Durable transform row generation. Required with an explicit reduce-surface
    /// state; old inactive responses may omit it.
    pub row_version: Option<u64>,
    /// Exact-lineage admission acquired before local rendering for this generation.
    /// Public because the subc-backed transform is implemented in the sibling module
    /// crate; [`TransformPipeline`](crate::TransformPipeline) validates its coherence
    /// with the reported row version and resolved key before forwarding.
    #[doc(hidden)]
    pub send_permit: Option<crate::LineageSendPermit>,
    /// Terminal ownership begun at exact-lineage resolution and carried into the response tee.
    #[doc(hidden)]
    pub lineage_request: Option<crate::LineageRequest>,
    /// A pressure notice to write into the request this result is for.
    pub channel2_directive: Option<Channel2Directive>,
}

/// The transform's exact request-local reduce-surface output state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransformSurfaceState {
    /// The request did not expose the reduce tool; no tags or reduce effects are active.
    Inactive,
    /// Coordinated hard transition. The output is deliberately untagged.
    Transition,
    /// Steady-state tagged output with the authorized reduce surface active.
    Active,
}

/// The transform's decision for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransformOutcome {
    /// Forward these (transformed) bytes instead of the raw request.
    Rewritten(Vec<u8>),
    /// The transform is healthy but declined to change this request; forward it verbatim.
    Passthrough,
    /// The transform is unavailable (route down / errored). Carries a readable reason
    /// for diagnostics. The gateway forwards the current raw request.
    Unavailable(String),
    /// The transform service answered, but its response failed a structural, encoding,
    /// or response-integrity fence. The only safe answer is the current raw request.
    RawOnlyFence(String),
}

impl TransformOutcome {
    /// True when the outcome came from a healthy transform rather than a degrade signal.
    pub fn is_healthy(&self) -> bool {
        matches!(self, Self::Rewritten(_) | Self::Passthrough)
    }

    /// A stable one-word label for the decision log / metrics.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Rewritten(_) => "rewritten",
            Self::Passthrough => "passthrough",
            Self::Unavailable(_) => "unavailable",
            Self::RawOnlyFence(_) => "raw_only_fence",
        }
    }

    /// The degrade reason string, when the outcome carries one (the step reached is
    /// encoded in the reason, e.g. `decode:` / `lineage:` / `deadline exceeded`).
    /// `None` for a healthy outcome.
    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Rewritten(_) | Self::Passthrough => None,
            Self::Unavailable(reason) | Self::RawOnlyFence(reason) => Some(reason),
        }
    }
}

/// The existing Anthropic per-model configuration identity, shared by transform
/// and final-capacity requests so their reserve configuration cannot diverge.
pub fn anthropic_model_key(wire_model_id: &str) -> Option<String> {
    let id = wire_model_id.trim();
    (!id.is_empty()).then(|| format!("anthropic/{}", id.to_ascii_lowercase()))
}

/// Native source coordinates resolved through the same MID sidecar as ordinary
/// transforms, before any remote preservation attempt is admitted.
pub struct D5SourceMaterial {
    pub predecessor_key: crate::d5_protocol::SessionKey,
    pub agent: crate::d5_protocol::AgentId,
    pub messages: Vec<crate::d5_protocol::NormalizedMessage>,
    pub positions: Vec<crate::mid::d5_store::PositionalIdentity>,
}

/// The transform seam for ordinary forwarding and native preservation capture.
#[async_trait]
pub trait Transform: Send + Sync {
    async fn apply(&self, input: &TransformInput) -> TransformResult;

    /// Resolve only the native source after removing a recognized compaction
    /// addition. Implementations without durable positional identity cannot capture.
    async fn capture_compaction(
        &self,
        _body: &[u8],
        _identity: &crate::RequestIdentity,
        _jobs: &crate::d5_admission::DurableJobGate,
    ) -> Result<D5SourceMaterial, String> {
        Err("durable native source capture is unavailable".to_owned())
    }

    /// The conversation a request belongs to, without disturbing it.
    ///
    /// Read-only by contract: resolving a conversation normally mints message identities
    /// and can move it onto a new lineage, which is the right behaviour for a turn and the
    /// wrong behaviour for anything that merely needs to name the conversation. Callers
    /// that are not processing a turn use this instead.
    ///
    /// The returned key includes the conversation's current lineage, so a key taken before
    /// that lineage forks no longer matches one taken after. Anything correlating a key
    /// back to stored state depends on this: a key minted before a fork must fail to match
    /// afterwards rather than resolve onto the superseded lineage's rows.
    ///
    /// Returns `None` when the conversation has no history to name yet, or when the
    /// implementation keeps no such state.
    fn conversation_key(&self, _session_id: &str, _agent_id: Option<&str>) -> Option<String> {
        None
    }
}

/// The identity transform: healthy, always declines to rewrite. This is the P1
/// implementation and the integration-test stand-in until the real transform
/// route lands.
#[derive(Debug, Default, Clone)]
pub struct IdentityTransform;

#[async_trait]
impl Transform for IdentityTransform {
    async fn apply(&self, _input: &TransformInput) -> TransformResult {
        // The identity transform resolves no lineage: the pipeline falls back to the
        // bare session-id key (backward-compatible).
        TransformResult {
            d5_failure: None,
            d5_carry: None,
            d5_returned: None,
            channel2_directive: None,
            outcome: TransformOutcome::Passthrough,
            conversation_key: None,
            resolved_conversation_key: None,
            surface_state: TransformSurfaceState::Inactive,
            row_version: None,
            send_permit: None,
            lineage_request: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn identity_always_passes_through() {
        let t = IdentityTransform;
        let result = t
            .apply(&TransformInput {
                d5_runtime: None,
                mid_turn: false,
                body: b"{}".to_vec(),
                wire_message_count: 0,
                session_id: "s1".to_string(),
                agent_id: None,
                project_root: Some("/w/p".to_string()),
                guidance_hash16: "0".to_string(),
                tool_present: false,
                extended_cache_ttl_offered: false,
                request_stamp: None,
                instance_token: None,
                instance_map: None,
                channel2_ledger: None,
                geometry: crate::proxy::geometry_for_request(
                    crate::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
                    &[],
                ),
            })
            .await;
        assert_eq!(result.outcome, TransformOutcome::Passthrough);
        assert!(result.outcome.is_healthy());
        // The identity transform resolves no lineage → the pipeline falls back to the
        // bare session-id key.
        assert_eq!(result.conversation_key, None);
    }

    #[test]
    fn unavailable_is_not_healthy() {
        assert!(!TransformOutcome::Unavailable("down".into()).is_healthy());
        assert!(TransformOutcome::Rewritten(vec![1]).is_healthy());
        assert!(TransformOutcome::Passthrough.is_healthy());
    }
}
