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
}

/// The transform's result: its forwarding decision plus the conversation key it
/// resolved the request under. The key flows back to the pipeline so LKG, usage, and
/// the post-forward record all key on the SAME lineage the transform bound to MC.
/// `conversation_key` is `None` for a transform that resolves no lineage (the
/// identity transform / no store), in which case the pipeline falls back to the bare
/// session-id (backward-compatible).
#[derive(Debug, Clone)]
pub struct TransformResult {
    pub outcome: TransformOutcome,
    pub conversation_key: Option<String>,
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
    /// The transform service answered, but its response failed a structural or
    /// response-integrity fence before the proxy could safely splice it. This is not
    /// a route outage: the only safe answer is to forward the CURRENT RAW request and
    /// bypass last-known-good entirely, because a stored transform for the same
    /// request identity may be stale relative to the service's durable boundary.
    RawOnlyFence(String),
    /// The transform folded, but the returned boundary is NOT splice-safe (it would
    /// cut a tool/approval arc, split an assembly group, or strand signed thinking).
    /// This is a CORRECTNESS-FENCE trip, not an outage: it means either the
    /// transform's own boundary fencing failed or this proxy's CK→SpliceElement
    /// mapping is wrong — a bug that must surface, not self-heal. The proxy forwards
    /// the CURRENT RAW request and NEVER consults the last-known-good store (a stored
    /// entry could be a prior transform of the same body, now stale relative to the
    /// transform's moved durable boundary — replaying it would fork the transform's
    /// frozen view of the session). Carries the failed check + offending message id.
    SpliceUnsafe(String),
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
            Self::SpliceUnsafe(_) => "splice_unsafe",
        }
    }

    /// The degrade reason string, when the outcome carries one (the step reached is
    /// encoded in the reason, e.g. `decode:` / `lineage:` / `deadline exceeded`).
    /// `None` for a healthy outcome.
    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Rewritten(_) | Self::Passthrough => None,
            Self::Unavailable(r) | Self::RawOnlyFence(r) | Self::SpliceUnsafe(r) => Some(r),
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
