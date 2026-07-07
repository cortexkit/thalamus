//! Last-known-good replay + the degrade decision.
//!
//! When the transform is healthy, the proxy forwards its decision (rewritten or
//! verbatim) and records the forwarded bytes as the last-known-good for the
//! request's identity. When the transform is UNAVAILABLE, the proxy must still
//! answer the harness — it degrades:
//!
//! ```text
//! transform Unavailable:
//!   exact LKG match for (session_id, identity_hash) → replay stored bytes
//!   no match                                        → forward the RAW request
//!   never: fail the request; replay on a partial/weak-key match
//! transform RawOnlyFence / SpliceUnsafe:
//!   forward the RAW request and do not consult LKG
//! ```
//!
//! The replay is safe because the LKG key is the full request body minus only
//! proven-volatile fields (see `identity_hash`): same non-volatile body ⇒ same hash
//! ⇒ the stored bytes are the correct forward for exactly this request. A missed
//! volatile field only costs a spurious miss (forward-raw), never a wrong replay.
//!
//! The replayed bytes may be less compacted than what this turn would normally
//! produce. LKG stores the last transformed bytes, and while the transform is down
//! it cannot compute a freshly compacted version, so replaying the last good bytes
//! is the best available answer (compaction is best-effort when the transform is
//! down). Adding the compaction level to the key would only lower the cache-hit rate
//! without improving the served bytes, since LKG could still only return what it
//! stored.

pub mod identity_hash;
pub mod store;

pub use identity_hash::identity_hash;
pub use store::{LkgEntry, LkgStore, PER_SESSION_CAP, SESSION_TTL_MS};

use crate::transform::TransformOutcome;

/// What the proxy should forward upstream, and whether the result may be recorded
/// as last-known-good afterward.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForwardDecision {
    /// Forward these bytes. `record_lkg` is true only when the bytes came from a
    /// healthy transform decision (eligible for the LKG store once the upstream
    /// accepts them); false on the degrade path (replay or raw pass-through).
    Forward { bytes: Vec<u8>, record_lkg: bool },
}

/// Resolve a transform outcome into a forward decision, consulting the LKG store
/// only on the degrade path.
///
/// - Healthy `Rewritten(bytes)` → forward those bytes, eligible to record LKG.
/// - Healthy `Passthrough` → forward the raw request, eligible to record LKG
///   (the healthy transform's decision was "no change").
/// - `Unavailable` → degrade: replay an exact LKG match if present, else forward
///   the raw request; NEVER eligible to record LKG.
/// - `RawOnlyFence` → forward the CURRENT RAW request WITHOUT consulting the store
///   at all, and never record. The store is bypassed by construction: a stored
///   entry for this identity could be a prior successful transform of the same
///   body that is now stale relative to the transform's moved durable boundary, and
///   replaying it would fork the transform's frozen view of the session. The only
///   safe answer to a response-integrity fence trip is the untransformed current
///   bytes.
/// - `SpliceUnsafe` → same raw-only, no-store path for a failed splice-boundary
///   fence.
///
/// `raw` is the original request body. `lkg` is looked up ONLY on `Unavailable`.
pub fn decide_forward(
    outcome: TransformOutcome,
    raw: &[u8],
    lkg_lookup: impl FnOnce() -> Option<LkgEntry>,
) -> ForwardDecision {
    match outcome {
        TransformOutcome::Rewritten(bytes) => ForwardDecision::Forward {
            bytes,
            record_lkg: true,
        },
        TransformOutcome::Passthrough => ForwardDecision::Forward {
            bytes: raw.to_vec(),
            record_lkg: true,
        },
        TransformOutcome::Unavailable(_) => match lkg_lookup() {
            Some(entry) => ForwardDecision::Forward {
                bytes: entry.transformed,
                record_lkg: false,
            },
            None => ForwardDecision::Forward {
                bytes: raw.to_vec(),
                record_lkg: false,
            },
        },
        TransformOutcome::RawOnlyFence(_) | TransformOutcome::SpliceUnsafe(_) => {
            ForwardDecision::Forward {
                bytes: raw.to_vec(),
                record_lkg: false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(bytes: &[u8]) -> LkgEntry {
        LkgEntry {
            transformed: bytes.to_vec(),
            upstream_status: 200,
        }
    }

    #[test]
    fn healthy_rewritten_forwards_transformed_and_records() {
        let d = decide_forward(
            TransformOutcome::Rewritten(b"compacted".to_vec()),
            b"raw",
            || panic!("LKG must not be consulted on the healthy path"),
        );
        assert_eq!(
            d,
            ForwardDecision::Forward {
                bytes: b"compacted".to_vec(),
                record_lkg: true
            }
        );
    }

    #[test]
    fn healthy_passthrough_forwards_raw_and_records() {
        let d = decide_forward(TransformOutcome::Passthrough, b"raw", || {
            panic!("LKG must not be consulted on the healthy path")
        });
        assert_eq!(
            d,
            ForwardDecision::Forward {
                bytes: b"raw".to_vec(),
                record_lkg: true
            }
        );
    }

    #[test]
    fn unavailable_with_exact_match_replays_and_does_not_record() {
        let d = decide_forward(TransformOutcome::Unavailable("down".into()), b"raw", || {
            Some(entry(b"last-good"))
        });
        assert_eq!(
            d,
            ForwardDecision::Forward {
                bytes: b"last-good".to_vec(),
                record_lkg: false
            }
        );
    }

    #[test]
    fn unavailable_with_no_match_passes_through_raw_and_does_not_record() {
        let d = decide_forward(TransformOutcome::Unavailable("down".into()), b"raw", || {
            None
        });
        assert_eq!(
            d,
            ForwardDecision::Forward {
                bytes: b"raw".to_vec(),
                record_lkg: false
            }
        );
    }

    #[test]
    fn raw_only_fence_forwards_raw_and_never_consults_the_store() {
        // A response-integrity fence must forward the CURRENT raw bytes without ever
        // reading LKG: a stored entry could be a prior transform of the same body
        // that is now stale relative to the transform's moved boundary, and replaying
        // it would fork the transform's frozen session view. The lookup closure
        // panics to prove it is never invoked.
        let d = decide_forward(
            TransformOutcome::RawOnlyFence("verbatim-tail tripwire: tail modified".into()),
            b"raw",
            || panic!("the store must NOT be consulted on a response-integrity fence"),
        );
        assert_eq!(
            d,
            ForwardDecision::Forward {
                bytes: b"raw".to_vec(),
                record_lkg: false
            }
        );
    }

    #[test]
    fn splice_unsafe_forwards_raw_and_never_consults_the_store() {
        // A fence trip must forward the CURRENT raw bytes without ever reading LKG:
        // a stored entry could be a prior transform of the same body that is now
        // stale relative to the transform's moved boundary, and replaying it would
        // fork the transform's frozen session view. The lookup closure panics to
        // prove it is never invoked.
        let d = decide_forward(
            TransformOutcome::SpliceUnsafe("boundary at mid=ccm-3 unsafe: ArcCut".into()),
            b"raw",
            || panic!("the store must NOT be consulted on a splice-unsafe trip"),
        );
        assert_eq!(
            d,
            ForwardDecision::Forward {
                bytes: b"raw".to_vec(),
                record_lkg: false
            }
        );
    }
}
