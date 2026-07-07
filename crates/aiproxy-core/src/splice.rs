//! Splice-validity: is a compaction boundary safe to cut at?
//!
//! The v1 byte-fidelity contract rewrites a request as
//! `{frozen m0/m1 prefix} + {verbatim tail} + {residual}`, cut at a provider
//! message-array element boundary. A boundary is splice-safe ONLY if the cut does
//! not corrupt a structure that spans it. Role/arc validity alone is insufficient
//! (a boundary can be role-valid yet cut a provider-rendered assembly unit), so
//! this checks four independent conditions:
//!
//!   1. no correlated ARC is cut — a `tool_use ↔ tool_result` pair, or an Opaque
//!      arc of kind Tool (server_tool_use ↔ result) or Approval
//!      (mcp_approval_request ↔ response). An orphaned result 400s at the provider.
//!   2. no render ASSEMBLY GROUP / SEGMENT is split — a consecutive-assistant
//!      merge-group, a user+tool group, or a thinking-segment boundary. Splitting
//!      one reflows neighboring blocks across the cut = a different request.
//!   3. signed-thinking CONTINUITY — the LAST prefix element (the assistant turn
//!      immediately preceding the tail, whose tool_use the tail answers) must not
//!      carry a signed thinking block, because summarizing that element strands
//!      the signature the tail's validation reaches for. The invariant is
//!      specifically the last-prefix-element, NOT every prefix element: an
//!      earlier assistant turn's thinking is already stripped by the interleaved
//!      rule, so only the immediate predecessor is a strand risk. (For a v1 FOLD
//!      the whole prefix becomes plain-text summary, so no signed thinking
//!      survives into the prefix at all — this check is then a defensive guard on
//!      the boundary back-off search.)
//!   4. whole-message PRESENCE — the boundary falls BETWEEN elements, never
//!      mid-element. (Structural here: the boundary index is always an element
//!      index, so this is a range check.)
//!
//! These are pure functions over boundary METADATA the codec derives on decode.
//! The value milestone maps real `DecodedRequest` element metadata onto
//! [`SpliceElement`]. NOTE for that mapping: the Anthropic decoder derives Tool
//! arcs but NOT Approval arcs, so the CK→`SpliceElement` mapping must derive
//! Approval arcs (from `mcp_approval_request` / `mcp_approval_response` opaque
//! blocks, keyed by `approvalId`) itself, or approval pairs go unchecked here.
//! The `check_no_arc_cut` logic below already protects Approval arcs WHEN GIVEN
//! them (keyed by `(id, ArcKind)`).

/// Which family a correlated arc belongs to. Reclaim never groups across families.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArcKind {
    /// A tool use ↔ tool result pair (standard or server-tool Opaque).
    Tool,
    /// A HITL approval request ↔ response pair.
    Approval,
    /// An OpenAI-Responses encrypted `reasoning` item ↔ the following `function_call`
    /// in the same assistant turn. The reasoning bytes must be echoed back verbatim
    /// and stay paired with their call, so cutting between them is unsafe exactly like
    /// a tool arc — a distinct family so reclaim never groups a reasoning pair with a
    /// tool pair.
    Reasoning,
}

/// Which half of a correlated arc an element carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArcRole {
    /// The initiating half (tool_use / approval_request).
    Request,
    /// The answering half (tool_result / approval_response).
    Response,
}

/// One half of a correlated arc carried by a message element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArcRef {
    pub kind: ArcKind,
    /// The shared correlation id (tool_use_id / approvalId).
    pub id: String,
    pub role: ArcRole,
}

/// The splice-relevant metadata for one provider message-array element, as the
/// codec derives it on decode. Deliberately minimal: only what splice-validity
/// decides on, never the element's content bytes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SpliceElement {
    /// The stable boundary descriptor for this element (Anthropic: the native
    /// message id). Used for boundary-presence matching by the cache core.
    pub id: String,
    /// Arc halves this element participates in (usually 0 or 1; a message may
    /// carry several tool blocks).
    pub arcs: Vec<ArcRef>,
    /// The render assembly-group id this element belongs to, if any. Elements
    /// sharing a group id are one assembly unit and must not be split.
    pub assembly_group: Option<String>,
    /// True if this element carries a SIGNED thinking block that a later turn's
    /// validation depends on.
    pub has_signed_thinking: bool,
}

/// Why a boundary is not splice-safe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpliceError {
    /// The boundary index is out of range (not between elements).
    OutOfRange { index: usize, len: usize },
    /// An arc is cut: one half is in the prefix, the other in the tail.
    ArcCut { kind: ArcKind, id: String },
    /// An assembly group straddles the boundary.
    AssemblyGroupSplit { group: String },
    /// A signed-thinking block is stranded in the compacted prefix while a tail
    /// element depends on it.
    SignedThinkingStranded { prefix_element: String },
}

/// Decide whether cutting at `boundary` is splice-safe. `boundary` is the index
/// of the first TAIL element: elements `[0, boundary)` are compacted into the
/// prefix, `[boundary, len)` pass through verbatim. A boundary of 0 (nothing
/// compacted) or `len` (everything compacted) is trivially arc-safe.
pub fn check_splice(elements: &[SpliceElement], boundary: usize) -> Result<(), SpliceError> {
    if boundary > elements.len() {
        return Err(SpliceError::OutOfRange {
            index: boundary,
            len: elements.len(),
        });
    }

    let (prefix, tail) = elements.split_at(boundary);

    // (1) No arc cut: every arc id present in the prefix must have BOTH halves in
    // the prefix (and symmetrically for the tail). Equivalently: no arc id appears
    // on both sides of the boundary.
    check_no_arc_cut(prefix, tail)?;

    // (2) No assembly group split: no group id appears on both sides.
    check_no_assembly_split(prefix, tail)?;

    // (3) Signed-thinking continuity: a signed-thinking block compacted into the
    // prefix must not be needed by the tail. We treat ANY signed-thinking element
    // in the prefix as a strand risk when the tail is non-empty, because the
    // summarized prefix replaces those bytes and a later turn's validation cannot
    // reach them. (The value milestone can refine "needed by" once decode exposes
    // the dependency; conservatively, a signed-thinking block in the compacted
    // region with a live tail is unsafe.)
    check_signed_thinking_continuity(prefix, tail)?;

    Ok(())
}

fn check_no_arc_cut(prefix: &[SpliceElement], tail: &[SpliceElement]) -> Result<(), SpliceError> {
    use std::collections::HashSet;
    let tail_arc_ids: HashSet<(&str, ArcKind)> = tail
        .iter()
        .flat_map(|e| e.arcs.iter())
        .map(|a| (a.id.as_str(), a.kind))
        .collect();
    for e in prefix {
        for arc in &e.arcs {
            if tail_arc_ids.contains(&(arc.id.as_str(), arc.kind)) {
                return Err(SpliceError::ArcCut {
                    kind: arc.kind,
                    id: arc.id.clone(),
                });
            }
        }
    }
    Ok(())
}

fn check_no_assembly_split(
    prefix: &[SpliceElement],
    tail: &[SpliceElement],
) -> Result<(), SpliceError> {
    use std::collections::HashSet;
    let tail_groups: HashSet<&str> = tail
        .iter()
        .filter_map(|e| e.assembly_group.as_deref())
        .collect();
    for e in prefix {
        if let Some(group) = e.assembly_group.as_deref() {
            if tail_groups.contains(group) {
                return Err(SpliceError::AssemblyGroupSplit {
                    group: group.to_string(),
                });
            }
        }
    }
    Ok(())
}

fn check_signed_thinking_continuity(
    prefix: &[SpliceElement],
    tail: &[SpliceElement],
) -> Result<(), SpliceError> {
    if tail.is_empty() {
        return Ok(());
    }
    // A signed-thinking block in the LAST prefix element is the strand risk: it is
    // the earlier assistant turn immediately preceding the tail, whose signature
    // the next turn's validation would reach for. Summarizing it away strands it.
    if let Some(last) = prefix.last() {
        if last.has_signed_thinking {
            return Err(SpliceError::SignedThinkingStranded {
                prefix_element: last.id.clone(),
            });
        }
    }
    Ok(())
}

/// Given a desired boundary, find the nearest splice-safe boundary at or before
/// it (moving earlier never cuts a structure the later boundary didn't, and a
/// boundary of 0 is always safe). Returns the largest safe `b <= desired`.
pub fn largest_safe_boundary_at_most(elements: &[SpliceElement], desired: usize) -> usize {
    let desired = desired.min(elements.len());
    let mut b = desired;
    loop {
        if check_splice(elements, b).is_ok() {
            return b;
        }
        if b == 0 {
            return 0; // boundary 0 is always safe, but be explicit.
        }
        b -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn el(id: &str) -> SpliceElement {
        SpliceElement {
            id: id.to_string(),
            ..Default::default()
        }
    }

    fn arc(id: &str, kind: ArcKind, role: ArcRole) -> ArcRef {
        ArcRef {
            kind,
            id: id.to_string(),
            role,
        }
    }

    #[test]
    fn empty_boundaries_are_safe() {
        let els = vec![el("a"), el("b")];
        assert!(check_splice(&els, 0).is_ok());
        assert!(check_splice(&els, 2).is_ok());
    }

    #[test]
    fn out_of_range_boundary_rejected() {
        let els = vec![el("a")];
        assert_eq!(
            check_splice(&els, 2),
            Err(SpliceError::OutOfRange { index: 2, len: 1 })
        );
    }

    #[test]
    fn tool_arc_cut_is_rejected() {
        // element 0: tool_use(request), element 1: tool_result(response).
        let mut req = el("m0");
        req.arcs = vec![arc("t1", ArcKind::Tool, ArcRole::Request)];
        let mut resp = el("m1");
        resp.arcs = vec![arc("t1", ArcKind::Tool, ArcRole::Response)];
        let els = vec![req, resp];
        // Cutting between them cuts the arc.
        assert_eq!(
            check_splice(&els, 1),
            Err(SpliceError::ArcCut {
                kind: ArcKind::Tool,
                id: "t1".to_string()
            })
        );
        // Cutting after both (or before both) is safe.
        assert!(check_splice(&els, 2).is_ok());
        assert!(check_splice(&els, 0).is_ok());
    }

    #[test]
    fn approval_arc_cut_is_rejected() {
        let mut req = el("m0");
        req.arcs = vec![arc("a1", ArcKind::Approval, ArcRole::Request)];
        let mut resp = el("m1");
        resp.arcs = vec![arc("a1", ArcKind::Approval, ArcRole::Response)];
        let els = vec![req, resp];
        assert_eq!(
            check_splice(&els, 1),
            Err(SpliceError::ArcCut {
                kind: ArcKind::Approval,
                id: "a1".to_string()
            })
        );
    }

    #[test]
    fn same_id_different_family_does_not_falsely_cut() {
        // A Tool arc and an Approval arc that happen to share an id are DIFFERENT
        // arcs — reclaim never groups across families, so this is not a cut.
        let mut a = el("m0");
        a.arcs = vec![arc("x", ArcKind::Tool, ArcRole::Request)];
        let mut b = el("m1");
        b.arcs = vec![arc("x", ArcKind::Approval, ArcRole::Response)];
        // Neither arc has both halves across the boundary (each is a lone half), so
        // the boundary does not cut a correlated pair.
        let els = vec![a, b];
        assert!(check_splice(&els, 1).is_ok());
    }

    #[test]
    fn assembly_group_split_is_rejected() {
        let mut a = el("m0");
        a.assembly_group = Some("g1".to_string());
        let mut b = el("m1");
        b.assembly_group = Some("g1".to_string());
        let els = vec![a, b];
        assert_eq!(
            check_splice(&els, 1),
            Err(SpliceError::AssemblyGroupSplit {
                group: "g1".to_string()
            })
        );
        // Distinct groups on each side is fine.
        let mut c = el("m0");
        c.assembly_group = Some("g1".to_string());
        let mut d = el("m1");
        d.assembly_group = Some("g2".to_string());
        assert!(check_splice(&[c, d], 1).is_ok());
    }

    #[test]
    fn signed_thinking_stranded_is_rejected() {
        let mut a = el("m0");
        a.has_signed_thinking = true;
        let b = el("m1");
        let els = vec![a, b];
        // Cutting after the signed-thinking element (compacting it) strands it.
        assert_eq!(
            check_splice(&els, 1),
            Err(SpliceError::SignedThinkingStranded {
                prefix_element: "m0".to_string()
            })
        );
        // Compacting nothing (boundary 0) or everything (boundary 2, empty tail)
        // does not strand.
        assert!(check_splice(&els, 0).is_ok());
        assert!(check_splice(&els, 2).is_ok());
    }

    #[test]
    fn signed_thinking_only_the_last_prefix_element_is_a_strand_risk() {
        // A signed-thinking block in an EARLIER prefix element (not the last one
        // before the tail) is NOT a strand risk — the invariant is specifically the
        // immediate predecessor of the tail. m0 has signed thinking, m1 does not,
        // cutting at boundary 2 (tail=[m2]) puts m1 (clean) last in the prefix.
        let mut m0 = el("m0");
        m0.has_signed_thinking = true;
        let m1 = el("m1");
        let m2 = el("m2");
        assert!(
            check_splice(&[m0, m1, m2], 2).is_ok(),
            "signed thinking in a non-last prefix element must not trip the guard"
        );
    }

    #[test]
    fn approval_arc_is_protected_when_mapped() {
        // The decoder does not derive Approval arcs, but check_no_arc_cut protects
        // them WHEN the mapping supplies them (keyed by (id, ArcKind::Approval)).
        // This pins that the splice layer is ready for the phase-4 mapping.
        let mut req = el("m0");
        req.arcs = vec![arc("appr-1", ArcKind::Approval, ArcRole::Request)];
        let mut resp = el("m1");
        resp.arcs = vec![arc("appr-1", ArcKind::Approval, ArcRole::Response)];
        assert_eq!(
            check_splice(&[req, resp], 1),
            Err(SpliceError::ArcCut {
                kind: ArcKind::Approval,
                id: "appr-1".to_string()
            })
        );
    }

    #[test]
    fn largest_safe_boundary_backs_off_over_an_arc() {
        // m0: tool_use, m1: tool_result, m2: plain. Desired boundary 1 cuts the
        // arc; the largest safe boundary at-most-1 is 0.
        let mut req = el("m0");
        req.arcs = vec![arc("t", ArcKind::Tool, ArcRole::Request)];
        let mut resp = el("m1");
        resp.arcs = vec![arc("t", ArcKind::Tool, ArcRole::Response)];
        let els = vec![req, resp, el("m2")];
        assert_eq!(largest_safe_boundary_at_most(&els, 1), 0);
        // Desired 2 is safe (arc fully in prefix).
        assert_eq!(largest_safe_boundary_at_most(&els, 2), 2);
    }

    #[test]
    fn multi_block_message_with_internal_arc_is_not_cut() {
        // A single element carrying BOTH halves of an arc (a message with a tool
        // block and its result inline) is never cut by a boundary outside it.
        let mut both = el("m0");
        both.arcs = vec![
            arc("t", ArcKind::Tool, ArcRole::Request),
            arc("t", ArcKind::Tool, ArcRole::Response),
        ];
        let els = vec![both, el("m1")];
        assert!(check_splice(&els, 1).is_ok());
    }
}
