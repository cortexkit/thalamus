//! The transform boundary — the seam the compaction transform wires into.
//!
//! The proxy forwards a request either verbatim or rewritten. This trait is where
//! that decision is made. In this milestone the only implementation is the
//! IDENTITY transform (always declines to rewrite); later work replaces it with a
//! real route to an external compaction transform over the module's downstream
//! connection. Isolating it as a trait means the degrade logic (last-known-good
//! replay) can be built and tested against a controllable transform now, without
//! waiting on the external transform or its codec.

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

/// A request as seen by the transform: the raw forwarded bytes plus the extracted
/// compaction identity. The transform reads the body to decide a rewrite; the
/// identity scopes the downstream route + any stored state. The identity fields
/// are plain strings (not a wire type) so this crate stays transport-agnostic —
/// the module's real transform maps them onto a subc BindIdentity.
#[derive(Debug, Clone)]
pub struct TransformInput {
    /// The raw request body bytes (the self-contained Anthropic request).
    pub body: Vec<u8>,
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
}

/// The transform's forwarding decision and scope resolution. `conversation_key` is
/// the best-effort scope used only for LKG lookup, with the bare session id as pipeline
/// fallback. `resolved_conversation_key` is present only after this request completed
/// atomic lineage resolution; usage, instance mapping, and destructive response effects
/// must use that exact key and skip work when it is absent.
#[derive(Debug, Clone)]
pub struct TransformResult {
    pub outcome: TransformOutcome,
    pub conversation_key: Option<String>,
    pub resolved_conversation_key: Option<String>,
}

/// The transform's decision for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransformOutcome {
    /// Forward these (transformed) bytes instead of the raw request.
    Rewritten(Vec<u8>),
    /// The transform is healthy but declined to change this request; forward it
    /// verbatim. (Under the identity transform this is always the outcome.)
    Passthrough,
    /// The transform is unavailable (route down / errored). Carries a readable
    /// reason for the durable failure state. The proxy must degrade by replaying
    /// last-known-good if present, else forwarding raw — never fail.
    Unavailable(String),
    /// The transform service answered, but its response failed a structural,
    /// encoding, or response-integrity fence. This is not a route outage: the only
    /// safe answer is to forward the CURRENT RAW request and bypass last-known-good
    /// entirely, because a stored transform for the same request identity may be stale
    /// relative to the service's durable state.
    RawOnlyFence(String),
}

impl TransformOutcome {
    /// True when the outcome came from a HEALTHY transform (a real decision about
    /// what to forward), as opposed to the degrade signal. Only healthy outcomes
    /// are eligible to be written to the last-known-good store.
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

/// The transform seam. A single async method: given a request, decide how to
/// forward it (or report unavailable).
#[async_trait]
pub trait Transform: Send + Sync {
    async fn apply(&self, input: &TransformInput) -> TransformResult;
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
            outcome: TransformOutcome::Passthrough,
            conversation_key: None,
            resolved_conversation_key: None,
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
                body: b"{}".to_vec(),
                session_id: "s1".to_string(),
                agent_id: None,
                project_root: Some("/w/p".to_string()),
                guidance_hash16: "0".to_string(),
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
