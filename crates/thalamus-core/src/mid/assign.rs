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

/// A pinned per-message identity: the first-seen monotonic ordinal, the
/// marker-insensitive structural content fingerprint it was pinned to, and (when
/// known) the exact identity fingerprint of the normalized bytes submitted
/// downstream. The `mid` string is derived from the ordinal (`ccm-<ordinal>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedMid {
    pub ordinal: u64,
    pub content_fp: String,
    /// The exact identity fingerprint (see [`MessageFps::identity_fp`]) captured when
    /// this pin was written. `None` only for rows persisted before the history
    /// mechanism existed (backfilled on the next reuse); a pin without it is never
    /// recovered from history (fail-safe: mint fresh).
    pub identity_fp: Option<String>,
}

/// One superseded pin retained for historical recovery: a message that vanished from
/// its array position (displaced by a spinner side-request's ephemeral swap, or a
/// prefix truncation) whose original ordinal can be RECOVERED if byte-identical
/// content returns at the SAME position. Position is part of the key: identical
/// content at a different index must never inherit this ordinal (it would produce
/// out-of-order ordinals and a false identity).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoricalPin {
    /// The array index this pin occupied when it was superseded.
    pub index: u64,
    pub ordinal: u64,
    pub content_fp: String,
    /// The exact identity fingerprint — REQUIRED for recovery (a structural match
    /// alone cannot prove the downstream-visible bytes are identical, and recovering
    /// a mid whose downstream bytes differ would convert a safe re-mint into an
    /// identity-drift poison).
    pub identity_fp: String,
}

/// Per-message fingerprint pair for one pass, in array order.
///
/// `content_fp` is the STRUCTURAL fingerprint (marker-insensitive role and block
/// kinds) used for prefix matching and lineage-switch classification — deliberately
/// insensitive to relocating transport directives. `identity_fp` is the EXACT
/// fingerprint of the normalized message as submitted downstream (role, block kinds,
/// and block-level provider extras, post directive-strip); it is the stronger
/// condition history recovery requires. Message-level fields (`origin`, `meta`) are
/// excluded: they are request-varying annotations (a mid-session model switch
/// re-stamps `origin` on every assistant message) and are structurally excluded from
/// the downstream per-mid identity, so including them would only cause mass spurious
/// re-mints without protecting anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageFps {
    pub content_fp: String,
    /// `None` for legacy callers that only compute the structural fingerprint; those
    /// passes reuse the prefix exactly as before but never recover from history.
    pub identity_fp: Option<String>,
}

/// Bound on retained history entries per array index (a spinner alternates one index
/// per pass pair, so a small depth covers the real patterns).
pub const MAX_HISTORY_PER_INDEX: usize = 4;
/// Bound on total retained history entries per conversation.
pub const MAX_HISTORY_TOTAL: usize = 256;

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
/// array order), the new pinned state to persist, the evolved history to persist,
/// and the advanced counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MidAssignment {
    pub assigned: Vec<AssignedMid>,
    pub pinned: Vec<PinnedMid>,
    /// The evolved historical-pin set (superseded pins archived, recovered pins
    /// removed, caps enforced), MRU-first. Persisted alongside the active pins.
    pub history: Vec<HistoricalPin>,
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
    /// The assigned ordinal sequence came out non-strictly-increasing. Magic Context
    /// and the response coverage-anchor fence require array order to agree with ordinal
    /// order. Only corrupted persisted state can reach this error; historical recovery
    /// enforces the ordering by construction.
    NonMonotonic,
}

impl std::fmt::Display for AssignError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AssignError::OrdinalOverflow => {
                write!(f, "mid assignment exhausted the ordinal space")
            }
            AssignError::NonMonotonic => {
                write!(
                    f,
                    "mid assignment produced a non-increasing ordinal sequence"
                )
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

/// Assign mids for the current pass's messages given the prior pinned state, the
/// historical (superseded) pins, and the next free ordinal. Pure: no I/O, fully
/// determined by its inputs.
///
/// `current` carries per-message fingerprint pairs in array order. `prior` is the
/// pinned state from the last pass (array order). The common-prefix of matching
/// STRUCTURAL fingerprints reuses pinned identities (unchanged semantics —
/// `match_len` stays the lineage-switch discriminator and is computed BEFORE any
/// history recovery, so recovery can never turn a rewrite into an apparent prefix
/// continuation).
///
/// Beyond the prefix, each index first tries HISTORICAL RECOVERY: a message that
/// vanished (spinner displacement, prefix truncation) and returned byte-identically
/// AT THE SAME POSITION recovers its original ordinal instead of minting — the
/// no-churn half of the identity contract extended across leave-and-return. Recovery
/// requires ALL of:
///   - the current pass carries an exact `identity_fp` (legacy callers never recover);
///   - a UNIQUE candidate at `(index, content_fp, identity_fp)` — either the prior
///     pin displaced from this exact position or a retained historical pin;
///   - the candidate ordinal is below the high-water mark (`next_ordinal`), above the
///     previously assigned ordinal (strict in-array ordering — the coverage-boundary
///     count downstream assumes ordinal order matches array order), and not already
///     assigned this pass.
///
/// The FIRST index that does not recover CUTS recovery for all later indices: once
/// a fresh ordinal (at the high-water mark) is minted, every valid historical
/// ordinal is below it and would violate strict ordering anyway; cutting makes that
/// explicit and keeps the recovered region a contiguous extension of the prefix.
///
/// Superseded prior pins (positions whose identity changed this pass) are archived
/// into the returned history when they carry an exact `identity_fp`; recovered
/// entries leave history; per-index and total caps apply MRU-first, preferring lower
/// indices on same-pass archives (recovery cuts at the first miss, so the head of a
/// vanished suffix is the recoverable part).
pub fn assign_mids(
    prior: &[PinnedMid],
    history: &[HistoricalPin],
    current: &[MessageFps],
    next_ordinal: u64,
) -> Result<MidAssignment, AssignError> {
    // Longest common prefix where prior[i].content_fp == current[i].content_fp.
    // Structural-only on purpose: this feeds lineage-switch classification, which
    // must be insensitive to identity_fp-only differences (a provider-extras change
    // on one message must re-mint that message, not fork the lineage).
    let mut match_len = 0;
    while match_len < prior.len()
        && match_len < current.len()
        && prior[match_len].content_fp == current[match_len].content_fp
    {
        match_len += 1;
    }

    // Pin REUSE is additionally identity-gated: a structurally-identical message
    // whose exact submitted bytes changed (both identity fingerprints known and
    // different) must NOT keep its mid — the downstream per-mid identity hashes the
    // full block bytes, so reusing the pin would present same-mid-different-bytes
    // (identity drift, which poisons the session's fold). Re-minting from that
    // point is the safe direction. `match_len` above deliberately ignores this:
    // lineage classification stays structural.
    let mut reuse_len = match_len;
    for (i, (entry, fps)) in prior[..match_len]
        .iter()
        .zip(&current[..match_len])
        .enumerate()
    {
        if let (Some(pinned_id), Some(current_id)) = (&entry.identity_fp, &fps.identity_fp) {
            if pinned_id != current_id {
                reuse_len = i;
                break;
            }
        }
    }

    let mut assigned = Vec::with_capacity(current.len());
    let mut pinned = Vec::with_capacity(current.len());

    // Reused prefix: keep the pinned ordinal/mid; backfill a missing identity_fp
    // from the current pass (legacy rows persisted before the history mechanism).
    for (entry, fps) in prior[..reuse_len].iter().zip(&current[..reuse_len]) {
        assigned.push(AssignedMid {
            mid: mid_for_ordinal(entry.ordinal),
            ordinal: entry.ordinal,
        });
        pinned.push(PinnedMid {
            ordinal: entry.ordinal,
            content_fp: entry.content_fp.clone(),
            identity_fp: entry
                .identity_fp
                .clone()
                .or_else(|| fps.identity_fp.clone()),
        });
    }

    // Divergent suffix: try historical recovery, then mint fresh. `recovery_open`
    // implements the cut-at-first-miss rule.
    let mut recovery_open = true;
    let mut prev_ordinal: Option<u64> = pinned.last().map(|p| p.ordinal);
    let mut ordinal = next_ordinal;
    for (i, fps) in current.iter().enumerate().skip(reuse_len) {
        let recovered = if recovery_open {
            recovery_candidate(prior, history, i, fps, next_ordinal, prev_ordinal)
        } else {
            None
        };
        match recovered {
            Some(rec) => {
                assigned.push(AssignedMid {
                    mid: mid_for_ordinal(rec.ordinal),
                    ordinal: rec.ordinal,
                });
                pinned.push(PinnedMid {
                    ordinal: rec.ordinal,
                    content_fp: rec.content_fp,
                    identity_fp: Some(rec.identity_fp),
                });
                prev_ordinal = Some(rec.ordinal);
            }
            None => {
                recovery_open = false;
                assigned.push(AssignedMid {
                    mid: mid_for_ordinal(ordinal),
                    ordinal,
                });
                pinned.push(PinnedMid {
                    ordinal,
                    content_fp: fps.content_fp.clone(),
                    identity_fp: fps.identity_fp.clone(),
                });
                prev_ordinal = Some(ordinal);
                ordinal = ordinal.checked_add(1).ok_or(AssignError::OrdinalOverflow)?;
            }
        }
    }

    // Defense-in-depth: the construction above guarantees strict in-array ordinal
    // ordering; verify it anyway so corrupted persisted state can never leak a
    // invalid ordinal-to-array mapping downstream.
    if assigned.windows(2).any(|w| w[0].ordinal >= w[1].ordinal) {
        return Err(AssignError::NonMonotonic);
    }

    // Archive from the REUSE boundary (not match_len): an identity-gated re-mint
    // inside the structural prefix also supersedes those pins, and their original
    // bytes may return.
    let history = evolve_history(prior, history, &pinned, reuse_len);

    Ok(MidAssignment {
        assigned,
        pinned,
        history,
        next_ordinal: ordinal,
        match_len,
        prior_len: prior.len(),
    })
}

/// The unique safe recovery candidate for position `i`, or `None` (mint fresh).
///
/// Candidates are the prior pin displaced from exactly this position and any
/// retained historical pins at `(i, content_fp, identity_fp)`. Ambiguity (two
/// candidates with DIFFERENT ordinals for the same key) fails safe to `None`; the
/// same ordinal appearing via both sources is one candidate.
fn recovery_candidate(
    prior: &[PinnedMid],
    history: &[HistoricalPin],
    i: usize,
    fps: &MessageFps,
    high_water: u64,
    prev_ordinal: Option<u64>,
) -> Option<HistoricalPin> {
    // No exact identity on the current pass → never recover.
    let identity_fp = fps.identity_fp.as_deref()?;

    let mut candidate: Option<HistoricalPin> = None;
    let mut ambiguous = false;
    let mut consider = |ordinal: u64, content_fp: &str, id_fp: &str| {
        if content_fp != fps.content_fp || id_fp != identity_fp {
            return;
        }
        match &candidate {
            Some(c) if c.ordinal != ordinal => ambiguous = true,
            Some(_) => {}
            None => {
                candidate = Some(HistoricalPin {
                    index: i as u64,
                    ordinal,
                    content_fp: content_fp.to_string(),
                    identity_fp: id_fp.to_string(),
                });
            }
        }
    };

    // The prior pin at this exact position (displaced this pass, not yet archived).
    if let Some(p) = prior.get(i) {
        if let Some(id) = &p.identity_fp {
            consider(p.ordinal, &p.content_fp, id);
        }
    }
    for h in history.iter().filter(|h| h.index == i as u64) {
        consider(h.ordinal, &h.content_fp, &h.identity_fp);
    }

    if ambiguous {
        return None;
    }
    let rec = candidate?;
    // Ordering + freshness guards: below the high-water mark (never "recover" an
    // ordinal that was never durably minted), strictly above the previous assigned
    // ordinal (in-array ordering), and never at/after the mark (already implied).
    if rec.ordinal >= high_water {
        return None;
    }
    if let Some(prev) = prev_ordinal {
        if rec.ordinal <= prev {
            return None;
        }
    }
    Some(rec)
}

/// Evolve the historical-pin set for persistence: archive prior pins whose position
/// now holds a different identity, drop entries recovered into the active set, then
/// enforce the per-index and total caps (MRU-first: this pass's archives are newest;
/// among same-pass archives lower indices are retained preferentially).
fn evolve_history(
    prior: &[PinnedMid],
    history: &[HistoricalPin],
    new_pinned: &[PinnedMid],
    match_len: usize,
) -> Vec<HistoricalPin> {
    // Ordinals active after this pass must not sit in history.
    let active: std::collections::HashSet<u64> = new_pinned.iter().map(|p| p.ordinal).collect();

    let mut evolved: Vec<HistoricalPin> = Vec::new();

    // Newly superseded prior pins (beyond the reused prefix, where the new pass pinned
    // a different ordinal at that position). Lower index first == retained
    // preferentially under the caps.
    for (i, p) in prior.iter().enumerate().skip(match_len) {
        if active.contains(&p.ordinal) {
            continue;
        }
        // Only pins with an exact identity are recoverable; archiving one without it
        // would create an entry recovery must ignore anyway.
        let Some(id) = &p.identity_fp else { continue };
        evolved.push(HistoricalPin {
            index: i as u64,
            ordinal: p.ordinal,
            content_fp: p.content_fp.clone(),
            identity_fp: id.clone(),
        });
    }

    // Retained older history, minus anything recovered this pass and minus exact
    // duplicates of the newly archived entries (newest wins per key).
    for h in history {
        if active.contains(&h.ordinal) {
            continue;
        }
        let dup = evolved.iter().any(|e| {
            e.index == h.index && e.content_fp == h.content_fp && e.identity_fp == h.identity_fp
        });
        if !dup {
            evolved.push(h.clone());
        }
    }

    // Enforce the per-index cap first (MRU: earlier in `evolved` == newer), then the
    // total cap.
    let mut per_index: std::collections::HashMap<u64, usize> = std::collections::HashMap::new();
    evolved.retain(|e| {
        let n = per_index.entry(e.index).or_insert(0);
        *n += 1;
        *n <= MAX_HISTORY_PER_INDEX
    });
    evolved.truncate(MAX_HISTORY_TOTAL);
    evolved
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

    /// Fingerprint pairs from short labels: the structural fp IS the label; the
    /// identity fp is derived deterministically from it (`id-<label>`), so tests can
    /// exercise recovery (same label == same exact identity) and diverge the two
    /// bases explicitly where a test needs a structural-match/identity-mismatch case.
    fn fps(v: &[&str]) -> Vec<MessageFps> {
        v.iter()
            .map(|s| MessageFps {
                content_fp: s.to_string(),
                identity_fp: Some(format!("id-{s}")),
            })
            .collect()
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
        let r = assign_mids(&[], &[], &fps(&["a", "b", "c"]), 0).unwrap();
        assert_eq!(
            r.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(r.assigned[0].mid, "ccm-0");
        assert_eq!(r.next_ordinal, 3);
    }

    #[test]
    fn append_keeps_prefix_mids_and_mints_the_tail() {
        let first = assign_mids(&[], &[], &fps(&["a", "b"]), 0).unwrap();
        // Next turn appends "c"; a/b persist.
        let second = assign_mids(
            &first.pinned,
            &first.history,
            &fps(&["a", "b", "c"]),
            first.next_ordinal,
        )
        .unwrap();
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
        let t1 = assign_mids(&[], &[], &fps(&["u0", "t1"]), 0).unwrap();
        // "t1" fingerprint is identical whether or not it now carries the marker.
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["u0", "t1", "u2"]),
            t1.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t2.assigned[1].ordinal, 1,
            "prior last message keeps its mid"
        );
        assert_eq!(t2.assigned[2].ordinal, 2, "new message minted fresh");
    }

    #[test]
    fn revert_truncate_diverge_remints_the_suffix_never_reuses() {
        let t1 = assign_mids(&[], &[], &fps(&["a", "b", "c", "d"]), 0).unwrap();
        // Revert to length 2, then continue with new content "x".
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "b", "x"]),
            t1.next_ordinal,
        )
        .unwrap();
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
        let r = assign_mids(&[], &[], &fps(&["a", "a"]), 0).unwrap();
        assert_ne!(r.assigned[0].ordinal, r.assigned[1].ordinal);
        assert_eq!(r.assigned[0].ordinal, 0);
        assert_eq!(r.assigned[1].ordinal, 1);
    }

    #[test]
    fn mid_change_in_middle_remints_from_that_point() {
        let t1 = assign_mids(&[], &[], &fps(&["a", "b", "c"]), 0).unwrap();
        // b changes to b'; b' and everything after re-mint.
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "b2", "c"]),
            t1.next_ordinal,
        )
        .unwrap();
        assert_eq!(t2.assigned[0].ordinal, 0, "a persists");
        assert_eq!(t2.assigned[1].ordinal, 3, "b' fresh");
        assert_eq!(
            t2.assigned[2].ordinal, 4,
            "c re-minted after the divergence"
        );
    }

    #[test]
    fn ordinal_overflow_returns_an_error() {
        let err = assign_mids(&[], &[], &fps(&["a", "b"]), u64::MAX).unwrap_err();
        assert_eq!(err, AssignError::OrdinalOverflow);
    }

    /// The headline recovery case: a spinner side-request displaces the last real
    /// message, and the next real turn brings it back (plus an append). The returning
    /// message must recover its ORIGINAL ordinal, not re-mint.
    #[test]
    fn spinner_displaced_message_recovers_its_original_ordinal() {
        // Real: [a,b,c,d] -> [0,1,2,3]
        let t1 = assign_mids(&[], &[], &fps(&["a", "b", "c", "d"]), 0).unwrap();
        // Spinner: [a,b,c,SPIN] — d's pin (ordinal 3) is superseded into history.
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "b", "c", "SPIN"]),
            t1.next_ordinal,
        )
        .unwrap();
        assert_eq!(t2.assigned[3].ordinal, 4, "SPIN mints fresh");
        assert!(
            t2.history.iter().any(|h| h.index == 3 && h.ordinal == 3),
            "d's displaced pin is archived at its position"
        );
        // Real: [a,b,c,d,e] — d RECOVERS ordinal 3; e mints fresh at the high-water mark.
        let t3 = assign_mids(
            &t2.pinned,
            &t2.history,
            &fps(&["a", "b", "c", "d", "e"]),
            t2.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t3.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 5],
            "d recovers 3 (not a re-mint), e mints 5"
        );
        assert_eq!(
            t3.assigned[3].mid, "ccm-3",
            "the original mid string returns"
        );
        assert_eq!(t3.next_ordinal, 6);
        assert!(
            !t3.history.iter().any(|h| h.ordinal == 3),
            "a recovered pin leaves history"
        );
    }

    /// Prefix truncation then exact return: [a,b,c,d] -> [a,b,c] -> [a,b,c,d].
    /// The truncation pass is prefix-preserving (no divergence), and the return
    /// recovers d's original ordinal without advancing the high-water mark.
    #[test]
    fn truncate_then_exact_return_recovers_and_does_not_advance_the_mark() {
        let t1 = assign_mids(&[], &[], &fps(&["a", "b", "c", "d"]), 0).unwrap();
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "b", "c"]),
            t1.next_ordinal,
        )
        .unwrap();
        assert!(
            t2.history.iter().any(|h| h.index == 3 && h.ordinal == 3),
            "the truncated d is archived"
        );
        let t3 = assign_mids(
            &t2.pinned,
            &t2.history,
            &fps(&["a", "b", "c", "d"]),
            t2.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t3.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2, 3]
        );
        assert_eq!(t3.next_ordinal, 4, "a recovery-only pass mints nothing");
    }

    /// The ordering counterexample from the design review: interleaved histories at
    /// adjacent indices must never produce a non-increasing ordinal sequence. Blind
    /// per-index recovery would yield [0,1,4,3]; the ordering guard recovers x=4 and
    /// re-mints d instead.
    #[test]
    fn recovery_never_produces_out_of_order_ordinals() {
        // [a,b,c,d] -> [0,1,2,3]
        let t1 = assign_mids(&[], &[], &fps(&["a", "b", "c", "d"]), 0).unwrap();
        // [a,b,x,y] — c,d superseded; x=4, y=5.
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "b", "x", "y"]),
            t1.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t2.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 4, 5]
        );
        // [a,b,x,d] — x recovers 4; d's history candidate (3) is BELOW 4 and must be
        // rejected by the ordering guard; d re-mints 6.
        let t3 = assign_mids(
            &t2.pinned,
            &t2.history,
            &fps(&["a", "b", "x", "d"]),
            t2.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t3.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 4, 6],
            "x recovers 4; d at ordinal 3 would be out of order, so it re-mints"
        );
    }

    /// Identical content returning at a DIFFERENT index must not inherit the old
    /// ordinal — position is part of the recovery key.
    #[test]
    fn same_content_at_a_different_index_never_recovers() {
        // [a,b] -> b displaced by SPIN -> b's pin archived at index 1.
        let t1 = assign_mids(&[], &[], &fps(&["a", "b"]), 0).unwrap();
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "SPIN"]),
            t1.next_ordinal,
        )
        .unwrap();
        // b returns at index 2 (after a new message at index 1): no recovery.
        let t3 = assign_mids(
            &t2.pinned,
            &t2.history,
            &fps(&["a", "n", "b"]),
            t2.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t3.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 3, 4],
            "b at a shifted position re-mints; its index-1 history entry does not apply"
        );
    }

    /// A structural match whose EXACT identity differs (e.g. block-level provider
    /// extras changed) must NOT recover — that would present same-mid-different-bytes
    /// downstream. It re-mints safely instead.
    #[test]
    fn structural_match_with_identity_mismatch_mints_fresh() {
        let t1 = assign_mids(&[], &[], &fps(&["a", "b", "c"]), 0).unwrap();
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "b", "SPIN"]),
            t1.next_ordinal,
        )
        .unwrap();
        // c "returns" structurally, but with different exact bytes.
        let mut ret = fps(&["a", "b", "c"]);
        ret[2].identity_fp = Some("id-c-CHANGED".to_string());
        let t3 = assign_mids(&t2.pinned, &t2.history, &ret, t2.next_ordinal).unwrap();
        assert_eq!(
            t3.assigned[2].ordinal, 4,
            "identity mismatch forces a fresh mint despite the structural match"
        );
    }

    /// An identical spinner re-appearing recovers ITS OWN ordinal (same mid, same
    /// bytes — benign downstream). Real->SPIN->real->SPIN: the second spinner pass
    /// recovers the first spinner's ordinal.
    #[test]
    fn identical_spinner_reappearance_recovers_the_spinner_ordinal() {
        let t1 = assign_mids(&[], &[], &fps(&["a", "b"]), 0).unwrap();
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "SPIN"]),
            t1.next_ordinal,
        )
        .unwrap();
        assert_eq!(t2.assigned[1].ordinal, 2, "first spinner mints");
        let t3 = assign_mids(&t2.pinned, &t2.history, &fps(&["a", "b"]), t2.next_ordinal).unwrap();
        assert_eq!(t3.assigned[1].ordinal, 1, "b recovers");
        let t4 = assign_mids(
            &t3.pinned,
            &t3.history,
            &fps(&["a", "SPIN"]),
            t3.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t4.assigned[1].ordinal, 2,
            "the identical spinner recovers its own prior ordinal"
        );
    }

    /// A caller that provides no identity fingerprints (legacy basis) gets prefix
    /// reuse but never history recovery.
    #[test]
    fn no_identity_fp_means_no_recovery() {
        let bare = |v: &[&str]| -> Vec<MessageFps> {
            v.iter()
                .map(|s| MessageFps {
                    content_fp: s.to_string(),
                    identity_fp: None,
                })
                .collect()
        };
        let t1 = assign_mids(&[], &[], &bare(&["a", "b"]), 0).unwrap();
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &bare(&["a", "SPIN"]),
            t1.next_ordinal,
        )
        .unwrap();
        let t3 = assign_mids(&t2.pinned, &t2.history, &bare(&["a", "b"]), t2.next_ordinal).unwrap();
        assert_eq!(
            t3.assigned[1].ordinal, 3,
            "without exact identity, the returning b re-mints (status quo)"
        );
    }

    /// Ambiguous history (two candidates with different ordinals for one key) fails
    /// safe to a fresh mint.
    #[test]
    fn ambiguous_history_mints_fresh() {
        let t1 = assign_mids(&[], &[], &fps(&["a", "b"]), 0).unwrap();
        let t2 = assign_mids(
            &t1.pinned,
            &t1.history,
            &fps(&["a", "SPIN"]),
            t1.next_ordinal,
        )
        .unwrap();
        // Corrupt: a second history entry claims the same (index, fps) with a
        // different ordinal.
        let mut history = t2.history.clone();
        let mut dup = history[0].clone();
        dup.ordinal = 0; // bogus
        history.push(dup);
        let t3 = assign_mids(&t2.pinned, &history, &fps(&["a", "b"]), t2.next_ordinal).unwrap();
        assert_eq!(
            t3.assigned[1].ordinal, 3,
            "ambiguity must never guess — fresh mint"
        );
    }

    /// Pin reuse is identity-gated: a structurally-identical message whose exact
    /// bytes changed re-mints (keeping the mid would present same-mid-different-bytes
    /// downstream), while lineage classification (match_len) stays structural.
    #[test]
    fn identity_change_inside_the_prefix_remints_without_forking() {
        let t1 = assign_mids(&[], &[], &fps(&["a", "b", "c"]), 0).unwrap();
        // b's exact bytes change (e.g. block-level extras), structure identical.
        let mut current = fps(&["a", "b", "c"]);
        current[1].identity_fp = Some("id-b-CHANGED".to_string());
        let t2 = assign_mids(&t1.pinned, &t1.history, &current, t1.next_ordinal).unwrap();
        assert_eq!(
            t2.match_len, 3,
            "structural match_len unaffected (no lineage fork)"
        );
        assert_eq!(t2.assigned[0].ordinal, 0, "a reuses");
        assert_eq!(t2.assigned[1].ordinal, 3, "b re-mints on identity change");
        assert_eq!(t2.assigned[2].ordinal, 4, "c re-mints after the cut");
        // b's ORIGINAL bytes return: it recovers its original ordinal from history.
        let t3 = assign_mids(
            &t2.pinned,
            &t2.history,
            &fps(&["a", "b", "c"]),
            t2.next_ordinal,
        )
        .unwrap();
        assert_eq!(
            t3.assigned[1].ordinal, 1,
            "the original b recovers its first-observation ordinal"
        );
    }

    /// History caps: per-index depth is bounded and the total is bounded, evicting
    /// oldest-first (MRU retention).
    #[test]
    fn history_caps_bound_growth() {
        // Cycle >MAX_HISTORY_PER_INDEX distinct variants through one index.
        let mut prior = assign_mids(&[], &[], &fps(&["a", "v0"]), 0).unwrap();
        for i in 1..=(MAX_HISTORY_PER_INDEX + 2) {
            let label = format!("v{i}");
            let current = fps(&["a", &label]);
            prior =
                assign_mids(&prior.pinned, &prior.history, &current, prior.next_ordinal).unwrap();
        }
        let at_index_1 = prior.history.iter().filter(|h| h.index == 1).count();
        assert!(
            at_index_1 <= MAX_HISTORY_PER_INDEX,
            "per-index history is capped (got {at_index_1})"
        );
    }

    #[test]
    fn total_history_cap_retains_recent_wide_suffix_variants() {
        // Rewrite a suffix wider than the global cap twice. The second rewrite must
        // retain its newly archived variants ahead of the older first-rewrite variants.
        let width = MAX_HISTORY_TOTAL + 2;
        let first: Vec<String> = (0..width).map(|i| format!("v0-{i}")).collect();
        let second: Vec<String> = (0..width).map(|i| format!("v1-{i}")).collect();
        let third: Vec<String> = (0..width).map(|i| format!("v2-{i}")).collect();
        let first_fps = || fps(&first.iter().map(String::as_str).collect::<Vec<_>>());
        let second_fps = || fps(&second.iter().map(String::as_str).collect::<Vec<_>>());
        let third_fps = || fps(&third.iter().map(String::as_str).collect::<Vec<_>>());

        let t1 = assign_mids(&[], &[], &first_fps(), 0).unwrap();
        let t2 = assign_mids(&t1.pinned, &t1.history, &second_fps(), t1.next_ordinal).unwrap();
        assert_eq!(t2.history.len(), MAX_HISTORY_TOTAL);
        let t3 = assign_mids(&t2.pinned, &t2.history, &third_fps(), t2.next_ordinal).unwrap();

        assert_eq!(
            t3.history.len(),
            MAX_HISTORY_TOTAL,
            "global history is capped"
        );
        assert!(
            t3.history.iter().all(|h| h.content_fp.starts_with("v1-")),
            "the newest archived suffix replaces older retained history"
        );
        assert!(
            !t3.history.iter().any(|h| h.content_fp == "v0-0"),
            "the oldest variant is evicted when the newer wide suffix fills the cap"
        );

        // A retained recent variant at the first position can recover its original mid.
        let recent_return =
            assign_mids(&t3.pinned, &t3.history, &second_fps(), t3.next_ordinal).unwrap();
        assert_eq!(
            recent_return.assigned[0].ordinal, t2.assigned[0].ordinal,
            "a recently archived variant recovers"
        );

        // The old v0 variant was evicted, so returning it has no recovery candidate and
        // must mint at the high-water mark rather than reusing its original ordinal.
        let old_return =
            assign_mids(&t3.pinned, &t3.history, &first_fps(), t3.next_ordinal).unwrap();
        assert_eq!(old_return.assigned[0].ordinal, t3.next_ordinal);
        assert_ne!(old_return.assigned[0].ordinal, t1.assigned[0].ordinal);
    }

    #[test]
    fn evicted_per_index_variant_mints_fresh_when_it_returns() {
        // Keep replacing one position until its first variant falls beyond the per-index
        // MRU cap. Returning that evicted variant must re-mint instead of promising
        // unbounded historical recovery.
        let mut current = assign_mids(&[], &[], &fps(&["a", "v0"]), 0).unwrap();
        for i in 1..=(MAX_HISTORY_PER_INDEX + 1) {
            let variant = format!("v{i}");
            current = assign_mids(
                &current.pinned,
                &current.history,
                &fps(&["a", &variant]),
                current.next_ordinal,
            )
            .unwrap();
        }

        assert!(
            !current
                .history
                .iter()
                .any(|h| h.index == 1 && h.content_fp == "v0"),
            "the oldest per-index variant is evicted"
        );
        let returned = assign_mids(
            &current.pinned,
            &current.history,
            &fps(&["a", "v0"]),
            current.next_ordinal,
        )
        .unwrap();
        assert_eq!(returned.assigned[1].ordinal, current.next_ordinal);
        assert_ne!(
            returned.assigned[1].ordinal, 1,
            "the evicted v0 mid is not recovered"
        );
    }
}
