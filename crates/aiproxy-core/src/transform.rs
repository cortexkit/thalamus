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
    /// The compaction session key (the wire session-id).
    pub session_id: String,
    /// The project root scope (the working directory), when present.
    pub project_root: Option<String>,
    /// The token-pressure signal for the transform's fold/emergency decisions
    /// (the freshest usage observed for this session — turn N carries turn N-1's).
    /// `None` on the first turn / when no usage has been observed yet; the
    /// transform reads 0% fill and does not fold, which is correct for turn 1.
    pub usage: Option<TransformUsage>,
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
}

/// The transform seam. A single async method: given a request, decide how to
/// forward it (or report unavailable).
#[async_trait]
pub trait Transform: Send + Sync {
    async fn apply(&self, input: &TransformInput) -> TransformOutcome;
}

/// The identity transform: healthy, always declines to rewrite. This is the P1
/// implementation and the integration-test stand-in until the real transform
/// route lands.
#[derive(Debug, Default, Clone)]
pub struct IdentityTransform;

#[async_trait]
impl Transform for IdentityTransform {
    async fn apply(&self, _input: &TransformInput) -> TransformOutcome {
        TransformOutcome::Passthrough
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn identity_always_passes_through() {
        let t = IdentityTransform;
        let out = t
            .apply(&TransformInput {
                body: b"{}".to_vec(),
                session_id: "s1".to_string(),
                project_root: Some("/w/p".to_string()),
                usage: None,
            })
            .await;
        assert_eq!(out, TransformOutcome::Passthrough);
        assert!(out.is_healthy());
    }

    #[test]
    fn unavailable_is_not_healthy() {
        assert!(!TransformOutcome::Unavailable("down".into()).is_healthy());
        assert!(TransformOutcome::Rewritten(vec![1]).is_healthy());
        assert!(TransformOutcome::Passthrough.is_healthy());
    }
}
