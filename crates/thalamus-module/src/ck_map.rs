//! CkMessage ↔ value-leg-primitive mapping (module-side, keeps thalamus-core pure).
//!
//! thalamus-core's byte-splice primitives are CkMessage-free by design (they take
//! `SummaryMessage`, fingerprint strings, and serde `Value`). This module is the
//! one place that knows `llmr_ck::CkMessage`, mapping between it and those
//! primitives:
//!   - [`is_synthetic`] / [`summary_message`]: detect an MC synthetic prefix
//!     message and render its text into an thalamus-core [`SummaryMessage`], failing
//!     loud if it is not the constrained text-only shape (the local renderer only
//!     handles text).
//!   - [`content_fingerprint_ck`]: a marker-insensitive content fingerprint of a
//!     CkMessage, used for the verbatim-tail tripwire — MC's returned tail CK vs
//!     the decoded original tail CK must fingerprint identically.

use thalamus_core::byte_splice::{SummaryMessage, SummaryRole};
use thalamus_core::{ArcKind, ArcRef, ArcRole, SpliceElement};
use llmr_ck::{
    CkMessage, ContentBlock, ContentKind, OpaqueArcKind, OpaqueArcRole, Role, ToolResultOutputKind,
};
use sha2::{Digest, Sha256};

/// A summary message from MC was not the text-only shape the local renderer supports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsupportedSummary(pub String);

/// True when a CK message is an MC-synthesized summary (carries `meta.synthetic`).
pub fn is_synthetic(msg: &CkMessage) -> bool {
    msg.meta.synthetic
}

/// Map an MC synthetic summary message to an thalamus-core [`SummaryMessage`].
/// Fails loud if the message is not user/assistant text-only (the constrained
/// shape the deterministic local renderer supports) — a non-text summary block
/// means MC produced a shape this leg cannot byte-stably render, so the caller
/// degrades rather than emit drift.
pub fn summary_message(msg: &CkMessage) -> Result<SummaryMessage, UnsupportedSummary> {
    let role = match msg.role {
        Role::User => SummaryRole::User,
        Role::Assistant => SummaryRole::Assistant,
        other => {
            return Err(UnsupportedSummary(format!(
                "summary message role {other:?} is not user/assistant"
            )))
        }
    };
    let mut text_blocks = Vec::with_capacity(msg.content.len());
    for block in &msg.content {
        match &block.kind {
            ContentKind::Text { text } => text_blocks.push(text.clone()),
            other => {
                return Err(UnsupportedSummary(format!(
                    "summary block is not plain text: {}",
                    kind_label(other)
                )))
            }
        }
    }
    if text_blocks.is_empty() {
        return Err(UnsupportedSummary(
            "summary message has no text blocks".into(),
        ));
    }
    Ok(SummaryMessage { role, text_blocks })
}

/// Provider-extras entries that are transport-layer cache DIRECTIVES the harness may
/// relocate or rewrite on ALREADY-SENT messages, keyed `(provider, key)`.
///
/// A directive here is a caching hint, not conversation content, and the harness can
/// move or update it on an old message between turns. That breaks a downstream
/// consumer that pins a per-message identity over the whole block (see
/// [`strip_transport_cache_directives`]). Anthropic's `cache_control` is the only one
/// Claude Code currently relocates; if a future harness field is discovered to mutate
/// retroactively the same way, add it here — the stripping rule then covers it with no
/// other change.
const TRANSPORT_CACHE_DIRECTIVES: &[(&str, &str)] = &[(ANTHROPIC_PROVIDER, "cache_control")];

/// Strip transport-layer cache directives from a CkMessage's provider_extras before it
/// is submitted to the magic-context compaction transform.
///
/// The rule: a caching directive the harness relocates/rewrites on old messages must
/// not reach the transform, because the transform assigns each message a stable id and
/// fingerprints the ENTIRE block (extras included) as that id's identity, rejecting a
/// later turn where the same id's bytes changed. This proxy's ids are deliberately
/// insensitive to such directives (a message keeps its id as the directive moves), so
/// leaving one in would make an unchanged message look like it changed bytes and be
/// rejected as identity drift. The directives are not content: the transform never
/// needs them, and the request this proxy actually forwards is spliced from the
/// ORIGINAL bytes (directive intact), so normalizing them out of the SUBMITTED copy is
/// invisible on the wire. Concretely, Claude Code stamps `cache_control` on the last
/// message of every request, so it moves to a different message each turn.
pub fn strip_transport_cache_directives(msg: &mut CkMessage) {
    for block in &mut msg.content {
        strip_extras(&mut block.provider_extras);
        // The Anthropic decoder also lifts cache_control into the provider_extras of
        // a tool result's OUTPUT and of each block nested inside a `Content` output
        // (see anthropic_decode: decode_result_block / content_block). CC can stamp
        // the marker at any of these standard levels, so the strip must reach them —
        // an unstripped nested marker drifts magic-context's per-message identity
        // exactly like a top-level one. It deliberately stops at Opaque: an Opaque
        // block's `raw` is atomic verbatim bytes (CK#1), so a directive riding inside
        // opaque raw is left in place — corrupting an opaque block's bytes is worse
        // than accepting the identity consequence (which fails loud MC-side).
        if let ContentKind::ToolResult { output, .. } = &mut block.kind {
            strip_extras(&mut output.provider_extras);
            if let ToolResultOutputKind::Content { blocks } = &mut output.kind {
                for nested in blocks {
                    strip_extras(&mut nested.provider_extras);
                    // ResultBlockKind::Opaque is intentionally NOT descended into.
                }
            }
        }
    }
}

/// Remove every transport cache directive from one provider-extras bag, dropping a
/// provider sub-map left empty so the normalized bytes match a block that never
/// carried the directive at all.
fn strip_extras(extras: &mut llmr_ck::ProviderExtras) {
    for (provider, key) in TRANSPORT_CACHE_DIRECTIVES {
        if let Some(sub) = extras.get_mut(*provider) {
            sub.remove(*key);
            if sub.is_empty() {
                extras.remove(*provider);
            }
        }
    }
}

/// The provider-extras namespace under which the request decoder stores Anthropic
/// directives (e.g. `cache_control`).
const ANTHROPIC_PROVIDER: &str = "anthropic";

/// Map one submitted CK message to its splice-validity metadata (one message =
/// one provider array element). This is what lets `thalamus_core::check_splice`
/// verify that magic-context's fold boundary does not cut a structure that spans
/// it, BEFORE the byte-splice runs.
///
/// What is derived, and from where — nothing is inferred from raw bytes:
///   - `id` = the message's assigned mid (the stable boundary descriptor).
///   - arcs: a standard `ToolCall`/`ToolResult` block contributes a `Tool` arc
///     keyed by its tool-call id; an `Opaque` block contributes whatever arc the
///     CK codec already derived (`OpaqueArc{Tool|Approval}`), read straight
///     through — never synthesized. On the Anthropic wire-decode leg the codec
///     only ever produces `Tool` arcs, so the `Approval` arm is structurally
///     present but unused here (approval flows originate from harness-model
///     codecs, never the `/v1/messages` wire).
///   - `assembly_group` = `None`: the Anthropic decoder exposes no cross-message
///     render-assembly id, so `check_no_assembly_split` is vacuous on this leg.
///     That is correct (Anthropic has no cross-message assembly unit), noted
///     explicitly rather than left as a silent empty.
///   - `has_signed_thinking`: true if the message carries a `Reasoning` block with
///     a signature or a `RedactedReasoning` block — both are next-turn-validated by
///     Anthropic, so summarizing either out of the last prefix element strands the
///     signature the tail reaches for. Erring toward degrade.
pub fn splice_element(mid: &str, msg: &CkMessage) -> SpliceElement {
    let mut arcs: Vec<ArcRef> = Vec::new();
    let mut has_signed_thinking = false;
    for block in &msg.content {
        match &block.kind {
            ContentKind::ToolCall { id, .. } => arcs.push(ArcRef {
                kind: ArcKind::Tool,
                id: id.clone(),
                role: ArcRole::Request,
            }),
            ContentKind::ToolResult { id, .. } => arcs.push(ArcRef {
                kind: ArcKind::Tool,
                id: id.clone(),
                role: ArcRole::Response,
            }),
            ContentKind::Opaque(op) => {
                if let Some(arc) = &op.arc {
                    arcs.push(ArcRef {
                        kind: match arc.kind {
                            OpaqueArcKind::Tool => ArcKind::Tool,
                            OpaqueArcKind::Approval => ArcKind::Approval,
                            OpaqueArcKind::Reasoning => ArcKind::Reasoning,
                        },
                        id: arc.id.clone(),
                        role: match arc.role {
                            OpaqueArcRole::Request => ArcRole::Request,
                            OpaqueArcRole::Response => ArcRole::Response,
                        },
                    });
                }
            }
            ContentKind::Reasoning { signature, .. } => {
                if signature.is_some() {
                    has_signed_thinking = true;
                }
            }
            ContentKind::RedactedReasoning { .. } => has_signed_thinking = true,
            ContentKind::Text { .. } | ContentKind::Media(_) => {}
        }
    }
    SpliceElement {
        id: mid.to_string(),
        arcs,
        assembly_group: None,
        has_signed_thinking,
    }
}

/// A marker-insensitive content fingerprint of a CkMessage: hash the role + the
/// semantic content, EXCLUDING `provider_extras` (where decode puts `cache_control`)
/// and `meta`. This mirrors the mid sidecar's marker-insensitive fingerprint so the
/// verbatim-tail tripwire is not tripped by CC's relocating cache_control marker.
pub fn content_fingerprint_ck(msg: &CkMessage) -> String {
    let mut h = Sha256::new();
    h.update(role_tag(msg.role).as_bytes());
    for block in &msg.content {
        h.update(b"\x1f");
        hash_block(&mut h, block);
    }
    hex(&h.finalize())
}

fn hash_block(h: &mut Sha256, block: &ContentBlock) {
    // Serialize ONLY the kind (typed content), never provider_extras — a
    // relocating cache_control marker lives in provider_extras and must not change
    // the fingerprint of an otherwise-identical persisted message.
    let kind_bytes = serde_json::to_vec(&block.kind).unwrap_or_default();
    h.update(&kind_bytes);
}

/// The EXACT identity fingerprint of a normalized CkMessage: role + every content
/// block serialized in full (kind AND block-level provider_extras). This is the
/// stronger companion to [`content_fingerprint_ck`]: the structural fingerprint
/// deliberately ignores provider_extras (so a relocating cache_control marker does
/// not churn mids), but magic-context's per-mid identity hashes the full block
/// bytes — so proving "this returning message is byte-identical to what MC saw
/// under this mid" requires the extras too. Used as the history-recovery guard:
/// recovery on the structural fingerprint alone could resurrect a mid whose
/// MC-visible bytes differ, turning a safe re-mint into an identity-drift poison.
///
/// Call on the POST-normalization message (after `strip_transport_cache_directives`),
/// i.e. the exact object submitted to MC. Message-level `origin` and `meta` are
/// EXCLUDED: they are request-varying annotations (a mid-session model switch
/// re-stamps `origin` on every assistant message) and are structurally excluded from
/// MC's block-level identity, so hashing them would only cause mass spurious missed
/// recoveries without guarding anything MC can see per-mid.
///
/// Serialization is deterministic: `ContentBlock` serializes typed fields in fixed
/// order and `ProviderExtras` is a `BTreeMap` (sorted keys).
pub fn identity_fingerprint_ck(msg: &CkMessage) -> String {
    let mut h = Sha256::new();
    h.update(role_tag(msg.role).as_bytes());
    for block in &msg.content {
        h.update(b"\x1f");
        let block_bytes = serde_json::to_vec(block).unwrap_or_default();
        h.update(&block_bytes);
    }
    hex(&h.finalize())
}

fn role_tag(role: Role) -> &'static str {
    match role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    }
}

fn kind_label(kind: &ContentKind) -> &'static str {
    match kind {
        ContentKind::Text { .. } => "text",
        ContentKind::Reasoning { .. } => "reasoning",
        ContentKind::RedactedReasoning { .. } => "redacted_reasoning",
        ContentKind::ToolCall { .. } => "tool_call",
        ContentKind::ToolResult { .. } => "tool_result",
        ContentKind::Media(_) => "media",
        ContentKind::Opaque(_) => "opaque",
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use llmr_ck::{HarnessMeta, MessageOrigin};

    pub(crate) fn text_msg(role: Role, text: &str, synthetic: bool) -> CkMessage {
        CkMessage {
            role,
            content: vec![ContentBlock {
                kind: ContentKind::Text { text: text.into() },
                provider_extras: Default::default(),
            }],
            origin: None,
            provider_extras: Default::default(),
            meta: HarnessMeta {
                synthetic,
                ..Default::default()
            },
        }
    }

    #[test]
    fn synthetic_detection() {
        assert!(is_synthetic(&text_msg(Role::User, "m0", true)));
        assert!(!is_synthetic(&text_msg(Role::User, "hi", false)));
    }

    #[test]
    fn summary_text_maps() {
        let s = summary_message(&text_msg(Role::User, "SUMMARY", true)).unwrap();
        assert_eq!(s.role, SummaryRole::User);
        assert_eq!(s.text_blocks, vec!["SUMMARY".to_string()]);
    }

    #[test]
    fn non_text_summary_fails_loud() {
        let mut msg = text_msg(Role::User, "x", true);
        msg.content[0].kind = ContentKind::ToolCall {
            id: "t".into(),
            name: "n".into(),
            input: serde_json::json!({}),
            provider_executed: false,
        };
        assert!(summary_message(&msg).is_err());
    }

    #[test]
    fn tool_role_summary_fails_loud() {
        assert!(summary_message(&text_msg(Role::Tool, "x", true)).is_err());
    }

    #[test]
    fn fingerprint_ignores_provider_extras() {
        let mut a = text_msg(Role::User, "same", false);
        let mut b = text_msg(Role::User, "same", false);
        // b carries a cache_control marker in provider_extras; a does not.
        let mut extras = std::collections::BTreeMap::new();
        let mut anthropic = std::collections::BTreeMap::new();
        anthropic.insert(
            "cache_control".to_string(),
            serde_json::json!({"type": "ephemeral"}),
        );
        extras.insert("anthropic".to_string(), anthropic);
        b.content[0].provider_extras = extras;
        assert_eq!(content_fingerprint_ck(&a), content_fingerprint_ck(&b));
        // Different text still differs.
        a.content[0].kind = ContentKind::Text {
            text: "diff".into(),
        };
        assert_ne!(content_fingerprint_ck(&a), content_fingerprint_ck(&b));
    }

    #[test]
    fn identity_fingerprint_includes_block_provider_extras() {
        let plain = text_msg(Role::User, "same", false);
        let marked = with_cache_control(plain.clone());

        assert_eq!(
            content_fingerprint_ck(&plain),
            content_fingerprint_ck(&marked),
            "structural fingerprint intentionally ignores block provider extras"
        );
        assert_ne!(
            identity_fingerprint_ck(&plain),
            identity_fingerprint_ck(&marked),
            "identity fingerprint protects the exact block bytes submitted downstream"
        );
        assert_eq!(
            identity_fingerprint_ck(&plain),
            identity_fingerprint_ck(&plain.clone()),
            "byte-identical messages have identical identity fingerprints"
        );
    }

    #[test]
    fn identity_fingerprint_ignores_message_origin_and_meta() {
        let plain = text_msg(Role::Assistant, "same", false);
        let mut origin_changed = plain.clone();
        origin_changed.origin = Some(MessageOrigin {
            provider: "anthropic".into(),
            model: "claude-test".into(),
            api: "messages".into(),
        });
        assert_eq!(
            identity_fingerprint_ck(&plain),
            identity_fingerprint_ck(&origin_changed),
            "message-level origin does not alter per-mid block identity"
        );

        let mut meta_changed = plain.clone();
        meta_changed.meta.harness_id = Some("different-harness".into());
        meta_changed.meta.ordinal = Some(42);
        meta_changed.meta.synthetic = true;
        assert_eq!(
            identity_fingerprint_ck(&plain),
            identity_fingerprint_ck(&meta_changed),
            "message-level harness metadata does not alter per-mid block identity"
        );
    }

    #[test]
    fn transport_cache_directives_affect_raw_identity_but_not_post_strip_identity() {
        let plain = text_msg(Role::User, "same", false);
        let mut marked = with_cache_control(plain.clone());
        assert_ne!(
            identity_fingerprint_ck(&plain),
            identity_fingerprint_ck(&marked),
            "a cache directive is part of a raw block's exact identity"
        );

        // The real pipeline strips transport directives before calculating identity_fp.
        strip_transport_cache_directives(&mut marked);
        assert_eq!(
            identity_fingerprint_ck(&plain),
            identity_fingerprint_ck(&marked),
            "post-strip identity matches the unmarked message sent to the transform"
        );
    }

    // Mirror canary for the two-layer shared-fingerprint coupling (the thalamus half;
    // magic-context carries the other half). The lineage-switch discriminator is
    // `match_len`, computed over `content_fingerprint_ck`, so ANY per-turn-churning
    // field must be absent from that basis — otherwise a field that churns each turn
    // would perturb `match_len` and false-trigger an epoch switch (and, on MC's side,
    // a spurious pending). content_fingerprint_ck hashes role + block.kind ONLY, so a
    // SYNTHETIC provider_extras field (not just the known cache_control) leaves the
    // fingerprint byte-identical. If a future change ever folds provider_extras into
    // the fingerprint, this canary fails in CI rather than surfacing as a live
    // spurious-switch — the same guard MC added on their side.
    #[test]
    fn synthetic_provider_extras_churn_does_not_move_fingerprint() {
        let base = text_msg(Role::User, "stable content", false);
        let mut churned = text_msg(Role::User, "stable content", false);
        // An arbitrary, non-cache_control provider field that could appear/change per
        // turn in some future wire — it must not enter the identity basis.
        let mut synthetic = std::collections::BTreeMap::new();
        synthetic.insert(
            "some_future_directive".to_string(),
            serde_json::json!({ "turn_nonce": 12345 }),
        );
        let mut extras = std::collections::BTreeMap::new();
        extras.insert("anthropic".to_string(), synthetic);
        churned.content[0].provider_extras = extras;

        assert_eq!(
            content_fingerprint_ck(&base),
            content_fingerprint_ck(&churned),
            "a synthetic provider_extras field must not move the fingerprint (or it \
             would perturb match_len and false-trigger an epoch switch)"
        );
    }

    fn with_cache_control(mut msg: CkMessage) -> CkMessage {
        let mut anthropic = std::collections::BTreeMap::new();
        anthropic.insert(
            "cache_control".to_string(),
            serde_json::json!({ "type": "ephemeral" }),
        );
        let mut extras = std::collections::BTreeMap::new();
        extras.insert("anthropic".to_string(), anthropic);
        msg.content[0].provider_extras = extras;
        msg
    }

    // Invariant: after stripping, a message carrying a cache directive serializes to
    // the same bytes as one that never carried it. This is what keeps magic-context's
    // per-message block identity stable even as the directive moves between turns.
    #[test]
    fn strip_makes_marked_and_unmarked_serialize_identically() {
        let plain = text_msg(Role::User, "hello", false);
        let mut marked = with_cache_control(text_msg(Role::User, "hello", false));
        // Before stripping, the marked block serializes differently (the drift source).
        assert_ne!(
            serde_json::to_string(&plain.content[0]).unwrap(),
            serde_json::to_string(&marked.content[0]).unwrap(),
        );
        strip_transport_cache_directives(&mut marked);
        // After stripping, byte-identical to the never-marked block — no drift for MC.
        assert_eq!(
            serde_json::to_string(&plain.content[0]).unwrap(),
            serde_json::to_string(&marked.content[0]).unwrap(),
        );
    }

    // Stripping removes the whole `anthropic` sub-map when it only held the directive,
    // but preserves other provider extras.
    #[test]
    fn strip_preserves_other_extras() {
        let mut msg = text_msg(Role::User, "x", false);
        let mut anthropic = std::collections::BTreeMap::new();
        anthropic.insert(
            "cache_control".to_string(),
            serde_json::json!({ "type": "ephemeral" }),
        );
        anthropic.insert("other".to_string(), serde_json::json!(true));
        let mut extras = std::collections::BTreeMap::new();
        extras.insert("anthropic".to_string(), anthropic);
        extras.insert("openai".to_string(), {
            let mut m = std::collections::BTreeMap::new();
            m.insert("keep".to_string(), serde_json::json!(1));
            m
        });
        msg.content[0].provider_extras = extras;

        strip_transport_cache_directives(&mut msg);
        let a = &msg.content[0].provider_extras;
        assert!(!a["anthropic"].contains_key("cache_control"));
        assert_eq!(a["anthropic"]["other"], serde_json::json!(true));
        assert_eq!(a["openai"]["keep"], serde_json::json!(1));
    }

    fn cache_control_extras() -> llmr_ck::ProviderExtras {
        let mut anthropic = std::collections::BTreeMap::new();
        anthropic.insert(
            "cache_control".to_string(),
            serde_json::json!({ "type": "ephemeral" }),
        );
        let mut extras = std::collections::BTreeMap::new();
        extras.insert("anthropic".to_string(), anthropic);
        extras
    }

    // The Anthropic decoder can lift cache_control into a tool result's OUTPUT extras
    // and into each block nested under a `Content` output. All standard nesting levels
    // must be stripped, or an unstripped nested marker drifts MC's per-message identity.
    #[test]
    fn strip_reaches_nested_tool_result_blocks() {
        use llmr_ck::{ResultBlock, ResultBlockKind, ToolResultOutput, ToolResultOutputKind};
        let nested = ResultBlock {
            kind: ResultBlockKind::Text { text: "r".into() },
            provider_extras: cache_control_extras(),
        };
        let output = ToolResultOutput {
            kind: ToolResultOutputKind::Content {
                blocks: vec![nested],
            },
            provider_extras: cache_control_extras(),
        };
        let mut msg = CkMessage {
            role: Role::Tool,
            content: vec![ContentBlock {
                kind: ContentKind::ToolResult {
                    id: "tc".into(),
                    tool_name: "read".into(),
                    output,
                    provider_executed: false,
                },
                provider_extras: cache_control_extras(),
            }],
            origin: None,
            provider_extras: Default::default(),
            meta: Default::default(),
        };

        strip_transport_cache_directives(&mut msg);

        // Top-level block extras, output extras, and the nested block extras are all clear.
        assert!(msg.content[0].provider_extras.is_empty());
        if let ContentKind::ToolResult { output, .. } = &msg.content[0].kind {
            assert!(output.provider_extras.is_empty(), "output extras stripped");
            if let ToolResultOutputKind::Content { blocks } = &output.kind {
                assert!(
                    blocks[0].provider_extras.is_empty(),
                    "nested block extras stripped"
                );
            } else {
                panic!("expected Content output");
            }
        } else {
            panic!("expected ToolResult");
        }
    }

    // An Opaque block's raw bytes are atomic (CK#1): the strip must NOT descend into
    // them, even if they carry a cache_control marker. The raw bytes are preserved
    // verbatim; only the block-level provider_extras bag is normalized.
    #[test]
    fn strip_leaves_opaque_raw_untouched() {
        use llmr_ck::{OpaqueBlock, OpaqueSource};
        let raw = br#"{"type":"server_tool_use","cache_control":{"type":"ephemeral"}}"#.to_vec();
        let mut msg = CkMessage {
            role: Role::Assistant,
            content: vec![ContentBlock {
                kind: ContentKind::Opaque(OpaqueBlock {
                    source: OpaqueSource::Wire {
                        wire: "anthropic".into(),
                    },
                    kind: "server_tool_use".into(),
                    raw: raw.clone(),
                    arc: None,
                }),
                provider_extras: cache_control_extras(),
            }],
            origin: None,
            provider_extras: Default::default(),
            meta: Default::default(),
        };

        strip_transport_cache_directives(&mut msg);

        // Block-level extras normalized, but the opaque raw bytes are byte-identical.
        assert!(msg.content[0].provider_extras.is_empty());
        if let ContentKind::Opaque(op) = &msg.content[0].kind {
            assert_eq!(op.raw, raw, "opaque raw must be preserved verbatim");
        } else {
            panic!("expected Opaque");
        }
    }

    // The verbatim-tail tripwire compares content_fingerprint_ck of magic-context's
    // returned tail message against the original tail message. Because the transform
    // sees the STRIPPED copy and echoes it back stripped, the tripwire compares an
    // original that still carries the relocating directive against a returned copy that
    // does not. This guards that the fingerprint's directive-insensitivity holds, so a
    // faithfully-echoed tail is NOT falsely flagged as modified when the directive moved.
    #[test]
    fn tripwire_not_tripped_when_directive_relocates_off_original() {
        // Original tail message as decoded from the wire: carries the cache directive.
        let original = with_cache_control(text_msg(Role::User, "tail", false));
        // What magic-context echoes back: the same message it received (stripped).
        let mut returned = with_cache_control(text_msg(Role::User, "tail", false));
        strip_transport_cache_directives(&mut returned);
        // The tripwire uses content_fingerprint_ck; equal fingerprints => it does not trip.
        assert_eq!(
            content_fingerprint_ck(&original),
            content_fingerprint_ck(&returned),
            "tripwire must not flag a faithful tail whose directive was stripped at submit"
        );
    }

    fn msg_with(role: Role, kind: ContentKind) -> CkMessage {
        CkMessage {
            role,
            content: vec![ContentBlock::bare(kind)],
            origin: None,
            provider_extras: Default::default(),
            meta: Default::default(),
        }
    }

    #[test]
    fn splice_element_derives_tool_arc_from_toolcall_and_toolresult() {
        let call = msg_with(
            Role::Assistant,
            ContentKind::ToolCall {
                id: "tc-1".into(),
                name: "read".into(),
                input: serde_json::json!({}),
                provider_executed: false,
            },
        );
        let result = msg_with(
            Role::Tool,
            ContentKind::ToolResult {
                id: "tc-1".into(),
                tool_name: "read".into(),
                output: llmr_ck::ToolResultOutput::bare(llmr_ck::ToolResultOutputKind::Text {
                    text: "ok".into(),
                }),
                provider_executed: false,
            },
        );
        let ec = splice_element("ccm-0", &call);
        let er = splice_element("ccm-1", &result);
        assert_eq!(ec.arcs.len(), 1);
        assert_eq!(ec.arcs[0].kind, ArcKind::Tool);
        assert_eq!(ec.arcs[0].id, "tc-1");
        assert_eq!(ec.arcs[0].role, ArcRole::Request);
        assert_eq!(er.arcs[0].role, ArcRole::Response);
        // Cutting between the call (prefix) and result (tail) severs the arc.
        assert!(thalamus_core::check_splice(&[ec.clone(), er.clone()], 1).is_err());
        // Cutting after both (whole arc in prefix) is safe.
        assert!(thalamus_core::check_splice(&[ec, er], 2).is_ok());
    }

    #[test]
    fn splice_element_flags_signed_and_redacted_reasoning() {
        let signed = msg_with(
            Role::Assistant,
            ContentKind::Reasoning {
                text: "think".into(),
                signature: Some("sig".into()),
            },
        );
        let unsigned = msg_with(
            Role::Assistant,
            ContentKind::Reasoning {
                text: "think".into(),
                signature: None,
            },
        );
        let redacted = msg_with(
            Role::Assistant,
            ContentKind::RedactedReasoning { data: "enc".into() },
        );
        assert!(splice_element("m", &signed).has_signed_thinking);
        assert!(!splice_element("m", &unsigned).has_signed_thinking);
        assert!(splice_element("m", &redacted).has_signed_thinking);
    }

    #[test]
    fn splice_element_text_has_no_arcs_or_thinking() {
        let el = splice_element("m", &text_msg(Role::User, "hi", false));
        assert!(el.arcs.is_empty());
        assert!(!el.has_signed_thinking);
        assert_eq!(el.assembly_group, None);
        assert_eq!(el.id, "m");
    }
}
