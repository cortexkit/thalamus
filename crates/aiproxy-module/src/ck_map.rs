//! CkMessage ↔ value-leg-primitive mapping (module-side, keeps aiproxy-core pure).
//!
//! aiproxy-core's byte-splice primitives are CkMessage-free by design (they take
//! `SummaryMessage`, fingerprint strings, and serde `Value`). This module is the
//! one place that knows `llmr_ck::CkMessage`, mapping between it and those
//! primitives:
//!   - [`is_synthetic`] / [`summary_message`]: detect an MC synthetic prefix
//!     message and render its text into an aiproxy-core [`SummaryMessage`], failing
//!     loud if it is not the constrained text-only shape (the local renderer only
//!     handles text).
//!   - [`content_fingerprint_ck`]: a marker-insensitive content fingerprint of a
//!     CkMessage, used for the verbatim-tail tripwire — MC's returned tail CK vs
//!     the decoded original tail CK must fingerprint identically.

use aiproxy_core::byte_splice::{SummaryMessage, SummaryRole};
use llmr_ck::{CkMessage, ContentBlock, ContentKind, Role};
use sha2::{Digest, Sha256};

/// A summary message from MC was not the text-only shape the local renderer supports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsupportedSummary(pub String);

/// True when a CK message is an MC-synthesized summary (carries `meta.synthetic`).
pub fn is_synthetic(msg: &CkMessage) -> bool {
    msg.meta.synthetic
}

/// Map an MC synthetic summary message to an aiproxy-core [`SummaryMessage`].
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
        for (provider, key) in TRANSPORT_CACHE_DIRECTIVES {
            if let Some(sub) = block.provider_extras.get_mut(*provider) {
                sub.remove(*key);
                // Drop a provider sub-map that only held the stripped directive, so the
                // normalized bytes match a block that never carried it at all.
                if sub.is_empty() {
                    block.provider_extras.remove(*provider);
                }
            }
        }
    }
}

/// The provider-extras namespace under which the request decoder stores Anthropic
/// directives (e.g. `cache_control`).
const ANTHROPIC_PROVIDER: &str = "anthropic";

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
mod tests {
    use super::*;
    use llmr_ck::HarnessMeta;

    fn text_msg(role: Role, text: &str, synthetic: bool) -> CkMessage {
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
}
