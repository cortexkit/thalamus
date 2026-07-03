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
}
