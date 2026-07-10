//! Pure per-message identity (`mid`) assignment for the CC positional array.
//!
//! Claude Code's request carries a positional message array with NO native
//! per-message ids. The compaction transform keys its durable per-message state
//! (fold anchors, reduction targets) on a `mid`, which MUST be a STABLE per-message
//! identity across passes in BOTH directions: no reuse (a `mid` never maps to
//! different content across passes) and no churn (a message that PERSISTS across
//! passes keeps the SAME `mid`). A bare-positional id (mid == index) violates both
//! the moment the array shifts, so the id is content-anchored + first-seen-pinned
//! via a per-session sidecar.
//!
//! Assignment is a greedy COMMON-PREFIX match against the prior pass's pinned
//! entries, which is exactly right for CC's array evolution (append a turn, or
//! revert-truncate then diverge — never a mid-array insertion):
//!   - the longest prefix whose content fingerprints still match keeps its pinned
//!     `{mid, ordinal}` (persistent messages → no churn);
//!   - every message beyond that prefix is new-or-changed → mint a FRESH monotonic
//!     ordinal (and `mid = "ccm-<ordinal>"`), never reusing a retired ordinal
//!     (→ no reuse, even of the string form).
//!
//! The content fingerprint is MARKER-INSENSITIVE: CC's sole message-level
//! `cache_control` marker relocates to the new last message each turn, so the
//! prior last message loses its marker between passes. Fingerprinting `cache_control`
//! would re-mint that persistent message every turn (churn); the fingerprint
//! therefore strips `cache_control` and hashes only the semantic content.

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::canonical::canonical_json_bytes;

/// A pinned per-message identity: the first-seen monotonic ordinal and the
/// marker-insensitive content fingerprint it was pinned to. The `mid` string is
/// derived from the ordinal (`ccm-<ordinal>`), so only these two fields persist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedMid {
    pub ordinal: u64,
    pub content_fp: String,
}

/// One message's assigned identity for this pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignedMid {
    /// The stable `mid` (`ccm-<ordinal>`), used as `mid#block_index` by the transform.
    pub mid: String,
    /// The first-seen monotonic ordinal (the transform's `coverage_ordinal` compares
    /// against this to identify the verbatim tail).
    pub ordinal: u64,
}

/// The result of assigning mids for one pass: the per-message assignments (in
/// array order), the new pinned state to persist, and the advanced counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MidAssignment {
    pub assigned: Vec<AssignedMid>,
    pub pinned: Vec<PinnedMid>,
    pub next_ordinal: u64,
    /// The longest-common-prefix length between the prior pinned state and the
    /// current pass (how many leading messages kept their pinned identity). This is
    /// the lineage-switch discriminator: `match_len < prior.len() && match_len <
    /// current.len()` means the array was rewritten to something that is neither an
    /// extension of nor a prefix of the prior state (a `/clear` or native compaction)
    /// — a lineage switch. `match_len == prior.len()` is a normal append;
    /// `match_len == current.len() < prior.len()` is a prefix-preserving revert.
    /// Exposed here (not recomputed elsewhere) so switch-detection and mid assignment
    /// share one fingerprint basis by construction.
    pub match_len: usize,
    /// The prior pinned state's length, so a caller can classify the switch case
    /// without re-loading pins.
    pub prior_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssignError {
    OrdinalOverflow,
}

impl std::fmt::Display for AssignError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AssignError::OrdinalOverflow => {
                write!(f, "mid assignment exhausted the ordinal space")
            }
        }
    }
}

impl std::error::Error for AssignError {}

/// Derive the `mid` string from an ordinal. `ccm` = claude-code message.
pub fn mid_for_ordinal(ordinal: u64) -> String {
    format!("ccm-{ordinal}")
}

/// The marker-insensitive content fingerprint of one wire message value:
/// SHA-256 (hex) over the canonical bytes of the message with every
/// `cache_control` key stripped recursively. Two messages that differ only in a
/// (relocated / absent) `cache_control` marker fingerprint identically.
pub fn content_fingerprint(message: &Value) -> String {
    let stripped = strip_cache_control(message);
    let bytes = canonical_json_bytes(&stripped);
    hex(&Sha256::digest(&bytes))
}

/// Recursively drop every `cache_control` object member (and recurse into arrays
/// and remaining object values). Everything else is preserved verbatim.
fn strip_cache_control(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(k, _)| k.as_str() != "cache_control")
                .map(|(k, v)| (k.clone(), strip_cache_control(v)))
                .collect(),
        ),
        Value::Array(arr) => Value::Array(arr.iter().map(strip_cache_control).collect()),
        other => other.clone(),
    }
}

/// Assign mids for the current pass's messages given the prior pinned state and
/// the next free ordinal. Pure: no I/O, fully determined by its inputs.
///
/// `current_fps` are the content fingerprints of the current messages in array
/// order. `prior` is the pinned state from the last pass (array order). The
/// common-prefix of matching fingerprints reuses pinned identities; the divergent
/// suffix mints fresh monotonic ordinals.
pub fn assign_mids(
    prior: &[PinnedMid],
    current_fps: &[String],
    next_ordinal: u64,
) -> Result<MidAssignment, AssignError> {
    // Longest common prefix where prior[i].content_fp == current_fps[i].
    let mut match_len = 0;
    while match_len < prior.len()
        && match_len < current_fps.len()
        && prior[match_len].content_fp == current_fps[match_len]
    {
        match_len += 1;
    }

    let mut assigned = Vec::with_capacity(current_fps.len());
    let mut pinned = Vec::with_capacity(current_fps.len());

    // Reused prefix: keep the pinned ordinal/mid.
    for entry in &prior[..match_len] {
        assigned.push(AssignedMid {
            mid: mid_for_ordinal(entry.ordinal),
            ordinal: entry.ordinal,
        });
        pinned.push(entry.clone());
    }

    // Divergent suffix: mint fresh monotonic ordinals.
    let mut ordinal = next_ordinal;
    for fp in &current_fps[match_len..] {
        assigned.push(AssignedMid {
            mid: mid_for_ordinal(ordinal),
            ordinal,
        });
        pinned.push(PinnedMid {
            ordinal,
            content_fp: fp.clone(),
        });
        ordinal = ordinal
            .checked_add(1)
            .ok_or(AssignError::OrdinalOverflow)?;
    }

    Ok(MidAssignment {
        assigned,
        pinned,
        next_ordinal: ordinal,
        match_len,
        prior_len: prior.len(),
    })
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fps(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn cache_control_is_stripped_from_the_fingerprint() {
        let with = json!({
            "role": "user",
            "content": [{"type": "text", "text": "hi", "cache_control": {"type": "ephemeral"}}]
        });
        let without = json!({
            "role": "user",
            "content": [{"type": "text", "text": "hi"}]
        });
        assert_eq!(content_fingerprint(&with), content_fingerprint(&without));
    }

    #[test]
    fn different_content_fingerprints_differ() {
        let a = json!({"role": "user", "content": "a"});
        let b = json!({"role": "user", "content": "b"});
        assert_ne!(content_fingerprint(&a), content_fingerprint(&b));
    }

    #[test]
    fn first_pass_mints_from_zero() {
        let r = assign_mids(&[], &fps(&["a", "b", "c"]), 0).unwrap();
        assert_eq!(
            r.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(r.assigned[0].mid, "ccm-0");
        assert_eq!(r.next_ordinal, 3);
    }

    #[test]
    fn append_keeps_prefix_mids_and_mints_the_tail() {
        let first = assign_mids(&[], &fps(&["a", "b"]), 0).unwrap();
        // Next turn appends "c"; a/b persist.
        let second = assign_mids(&first.pinned, &fps(&["a", "b", "c"]), first.next_ordinal).unwrap();
        assert_eq!(
            second
                .assigned
                .iter()
                .map(|a| a.ordinal)
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(second.assigned[2].mid, "ccm-2");
        assert_eq!(second.next_ordinal, 3);
    }

    #[test]
    fn relocated_marker_does_not_churn_the_prior_last_message() {
        // Turn 1: [user, toolresult(marked)]. Turn 2 appends and the marker moves
        // to the new last message — but fingerprints are marker-insensitive, so the
        // prior last message keeps its mid.
        let t1 = assign_mids(&[], &fps(&["u0", "t1"]), 0).unwrap();
        // "t1" fingerprint is identical whether or not it now carries the marker.
        let t2 = assign_mids(&t1.pinned, &fps(&["u0", "t1", "u2"]), t1.next_ordinal).unwrap();
        assert_eq!(
            t2.assigned[1].ordinal, 1,
            "prior last message keeps its mid"
        );
        assert_eq!(t2.assigned[2].ordinal, 2, "new message minted fresh");
    }

    #[test]
    fn revert_truncate_diverge_remints_the_suffix_never_reuses() {
        let t1 = assign_mids(&[], &fps(&["a", "b", "c", "d"]), 0).unwrap();
        // Revert to length 2, then continue with new content "x".
        let t2 = assign_mids(&t1.pinned, &fps(&["a", "b", "x"]), t1.next_ordinal).unwrap();
        assert_eq!(t2.assigned[0].ordinal, 0);
        assert_eq!(t2.assigned[1].ordinal, 1);
        // "x" gets a FRESH ordinal (4), never reusing c(2)/d(3).
        assert_eq!(t2.assigned[2].ordinal, 4);
        assert_eq!(t2.next_ordinal, 5);
    }

    #[test]
    fn duplicate_content_at_different_positions_gets_distinct_mids() {
        // Two identical messages in one array are distinct messages → distinct mids
        // (disambiguated by position in the pinned prefix).
        let r = assign_mids(&[], &fps(&["a", "a"]), 0).unwrap();
        assert_ne!(r.assigned[0].ordinal, r.assigned[1].ordinal);
        assert_eq!(r.assigned[0].ordinal, 0);
        assert_eq!(r.assigned[1].ordinal, 1);
    }

    #[test]
    fn mid_change_in_middle_remints_from_that_point() {
        let t1 = assign_mids(&[], &fps(&["a", "b", "c"]), 0).unwrap();
        // b changes to b'; b' and everything after re-mint.
        let t2 = assign_mids(&t1.pinned, &fps(&["a", "b2", "c"]), t1.next_ordinal).unwrap();
        assert_eq!(t2.assigned[0].ordinal, 0, "a persists");
        assert_eq!(t2.assigned[1].ordinal, 3, "b' fresh");
        assert_eq!(
            t2.assigned[2].ordinal, 4,
            "c re-minted after the divergence"
        );
    }

    #[test]
    fn ordinal_overflow_returns_an_error() {
        let err = assign_mids(&[], &fps(&["a", "b"]), u64::MAX).unwrap_err();
        assert_eq!(err, AssignError::OrdinalOverflow);
    }
}
