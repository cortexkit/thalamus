//! Anthropic's thinking-binding control for managed turns.
//!
//! On Claude Fable 5.1, Claude Opus 5.5, and Claude Sonnet 5.5 the provider binds every
//! signed `thinking` block to everything sent before it. When anything in that prefix
//! has changed since the block was produced, the provider refuses the request with a
//! 400 -- unless the
//! request asks it to drop such blocks instead, through
//! `thinking.block_binding.prefix_mismatch_behavior = "drop_block"`.
//!
//! This gateway changes that prefix routinely (history is folded, tool arcs are
//! summarised, system reminders are covered), so a managed turn on those models that
//! replays signed thinking must carry the control or it fails. The provider drops only
//! the blocks that actually fail the check, and does not bill them, so the control is
//! set on every qualifying turn rather than only when the prefix is known to differ.
//!
//! The body field is only accepted alongside the `anthropic-beta` token
//! [`THINKING_BINDING_BETA`]: the field without the token is itself a 400, while the
//! token without the field is harmless. [`plan_thinking_binding_control`] therefore
//! returns the new body and the new header value together, and a caller applies both or
//! neither.

use crate::guidance::{locate_object_value, skip_one_value};
use crate::outbound::validate_anthropic_outbound;

/// The `anthropic-beta` token that makes `thinking.block_binding` a legal field.
pub const THINKING_BINDING_BETA: &str = "thinking-binding-controls-2026-08-01";

/// The member spliced into the request's `thinking` object.
const DROP_BLOCK_MEMBER: &[u8] = br#""block_binding":{"prefix_mismatch_behavior":"drop_block"}"#;

/// What to do with one outbound body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindingControl {
    /// The body does not qualify; forward it and its headers unchanged.
    NotApplicable,
    /// The body qualifies but the client already chose a `block_binding` itself. The
    /// body and headers are forwarded unchanged: the client set the field, so it also
    /// set whatever header the field needs.
    Preserved,
    /// Forward `body` instead of the original. When `anthropic_beta` is `Some`, it
    /// replaces every `anthropic-beta` header value the request carried; when `None`,
    /// the request already carried the token and its headers stay as they are.
    Set {
        body: Vec<u8>,
        anthropic_beta: Option<String>,
    },
    /// The body qualified but the control could not be added safely. Forward the body
    /// and headers unchanged; the string says why.
    Failed(String),
}

/// Whether `model` names a model whose signed thinking is bound to its prefix: Claude
/// Fable 5.1, Claude Opus 5.5, Claude Sonnet 5.5, or Claude Haiku 5.5.
///
/// Matches a `fable`, `opus`, `sonnet`, or `haiku` token followed by the version, with an optional
/// separator between name and version and a required one between the two version
/// digits, bounded on both sides by the start or end of the id or one of `-`, `_`, `.`.
/// So dated and suffixed ids (`claude-opus-5-5-20260901`) match, while
/// `claude-opus-5`, `claude-sonnet-5` and `claude-haiku-5` do not. Case is ignored.
pub fn is_prefix_bound_thinking_model(model: &str) -> bool {
    prefix_bound_thinking_family(model).is_some()
}

fn prefix_bound_thinking_family(model: &str) -> Option<&'static str> {
    let id = model.to_ascii_lowercase();
    let bytes = id.as_bytes();
    let is_sep = |b: u8| matches!(b, b'-' | b'_' | b'.');
    (0..bytes.len()).find_map(|start| {
        if start > 0 && !is_sep(bytes[start - 1]) {
            return None;
        }
        [
            ("fable", b'1'),
            ("opus", b'5'),
            ("sonnet", b'5'),
            ("haiku", b'5'),
        ]
        .into_iter()
        .find_map(|(name, minor)| {
            let rest = &bytes[start..];
            let mut rest = rest.strip_prefix(name.as_bytes())?;
            if let Some((&first, tail)) = rest.split_first() {
                if is_sep(first) {
                    rest = tail;
                }
            }
            match rest {
                [b'5', sep, m, tail @ ..]
                    if is_sep(*sep) && *m == minor && tail.first().is_none_or(|&b| is_sep(b)) =>
                {
                    Some(name)
                }
                _ => None,
            }
        })
    })
}

/// Sonnet 5.5 and Haiku 5.5 accept `block_binding` only with `adaptive` thinking; the
/// API refuses it with `between_tools` on Sonnet 5.5 and with `disabled` on Haiku 5.5.
/// For Fable 5.1 and Opus 5.5, the API only documents `adaptive` and `enabled`.
/// Unknown or absent types must therefore leave the request unchanged.
pub fn accepts_thinking_binding(model: &str, thinking_type: Option<&str>) -> bool {
    matches!(
        (prefix_bound_thinking_family(model), thinking_type),
        (Some("sonnet" | "haiku"), Some("adaptive"))
            | (Some("fable" | "opus"), Some("adaptive" | "enabled"))
    )
}

/// Decide whether `body` needs the drop-block control, and build the body and header
/// that carry it.
///
/// `anthropic_beta` holds every `anthropic-beta` header value the request carries, in
/// order. The control applies only when the body's model is prefix-bound (see
/// [`is_prefix_bound_thinking_model`]), its thinking type accepts the control, and at
/// least one assistant message replays a signed `thinking` block or a
/// `redacted_thinking` block. Without a replayed block there is nothing the provider
/// could refuse, so the request is left alone.
///
/// The member is added by splicing bytes into the existing `thinking` object, as its
/// last member. Every other byte of the body is kept: re-serialising would reorder keys
/// and invalidate the provider's prompt cache for the whole prefix.
pub fn plan_thinking_binding_control(body: &[u8], anthropic_beta: &[&str]) -> BindingControl {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return BindingControl::NotApplicable;
    };
    let Some(model) = value.get("model").and_then(serde_json::Value::as_str) else {
        return BindingControl::NotApplicable;
    };
    let Some(thinking) = value.get("thinking") else {
        return BindingControl::NotApplicable;
    };
    if !accepts_thinking_binding(
        model,
        thinking.get("type").and_then(serde_json::Value::as_str),
    ) {
        return BindingControl::NotApplicable;
    }
    if !replays_signed_thinking(&value) {
        return BindingControl::NotApplicable;
    }
    if thinking.get("block_binding").is_some() {
        return BindingControl::Preserved;
    }

    let spliced = match splice_drop_block(body) {
        Ok(spliced) => spliced,
        Err(reason) => return BindingControl::Failed(reason),
    };
    // Read the result back rather than trusting the splice: a body with two top-level
    // `thinking` keys, for example, would take the splice in the first while the parser
    // keeps the second, and the request would go out without the control it claims.
    let landed = serde_json::from_slice::<serde_json::Value>(&spliced)
        .ok()
        .and_then(|v| {
            v.pointer("/thinking/block_binding/prefix_mismatch_behavior")
                .and_then(serde_json::Value::as_str)
                .map(|s| s == "drop_block")
        })
        .unwrap_or(false);
    if !landed {
        return BindingControl::Failed(
            "the spliced body does not read back with block_binding set to drop_block".to_string(),
        );
    }
    if let Err(error) = validate_anthropic_outbound(&spliced) {
        return BindingControl::Failed(format!(
            "the spliced body fails the outbound gate: {error}"
        ));
    }

    BindingControl::Set {
        body: spliced,
        anthropic_beta: merged_anthropic_beta(anthropic_beta),
    }
}

/// Whether any assistant message replays a signed `thinking` block or a
/// `redacted_thinking` block -- the blocks the provider checks against their prefix.
fn replays_signed_thinking(body: &serde_json::Value) -> bool {
    let Some(messages) = body.get("messages").and_then(serde_json::Value::as_array) else {
        return false;
    };
    messages
        .iter()
        .filter(|m| m.get("role").and_then(serde_json::Value::as_str) == Some("assistant"))
        .filter_map(|m| m.get("content").and_then(serde_json::Value::as_array))
        .flatten()
        .any(
            |block| match block.get("type").and_then(serde_json::Value::as_str) {
                Some("thinking") => block
                    .get("signature")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| !s.is_empty()),
                Some("redacted_thinking") => true,
                _ => false,
            },
        )
}

/// Insert [`DROP_BLOCK_MEMBER`] as the last member of the top-level `thinking` object,
/// directly before its closing brace, leaving every other byte where it was.
fn splice_drop_block(body: &[u8]) -> Result<Vec<u8>, String> {
    let open = locate_object_value(body, 0, "thinking")
        .ok_or("no top-level thinking member found in the body bytes")?;
    if body.get(open) != Some(&b'{') {
        return Err("thinking is not an object".to_string());
    }
    let end = skip_one_value(body, open).ok_or("the thinking object is malformed")?;
    let close = end - 1;
    if body.get(close) != Some(&b'}') {
        return Err("the thinking object does not end in a closing brace".to_string());
    }
    // An object with no members takes the new one bare; otherwise it follows a comma.
    let last_non_ws = body[open + 1..close]
        .iter()
        .rposition(|b| !b.is_ascii_whitespace());
    let mut out = Vec::with_capacity(body.len() + DROP_BLOCK_MEMBER.len() + 1);
    out.extend_from_slice(&body[..close]);
    if last_non_ws.is_some() {
        out.push(b',');
    }
    out.extend_from_slice(DROP_BLOCK_MEMBER);
    out.extend_from_slice(&body[close..]);
    Ok(out)
}

/// The `anthropic-beta` value to send in place of `existing`, or `None` when the token
/// is already there and the header should be left alone.
///
/// Several header lines are joined into one comma-separated value, which HTTP treats as
/// the same field, and the token is appended at the end.
fn merged_anthropic_beta(existing: &[&str]) -> Option<String> {
    let present = existing
        .iter()
        .flat_map(|value| value.split(','))
        .any(|token| token.trim() == THINKING_BINDING_BETA);
    if present {
        return None;
    }
    let mut parts: Vec<&str> = existing
        .iter()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .collect();
    parts.push(THINKING_BINDING_BETA);
    Some(parts.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SIGNED_REPLAY: &str = r#"[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"thinking","thinking":"hm","signature":"sig=="},{"type":"text","text":"yo"}]},{"role":"user","content":"next"}]"#;

    fn body(model: &str, thinking: &str, messages: &str) -> Vec<u8> {
        format!(
            r#"{{"model":"{model}","max_tokens":64000,"thinking":{thinking},"system":[{{"type":"text","text":"s"}}],"messages":{messages},"stream":true}}"#
        )
        .into_bytes()
    }

    /// The spliced body minus the inserted bytes must equal the input exactly.
    fn assert_only_member_inserted(original: &[u8], spliced: &[u8], inserted: &[u8]) {
        let at = spliced
            .windows(inserted.len())
            .position(|w| w == inserted)
            .expect("the inserted member must be present in the spliced bytes");
        let mut rebuilt = spliced[..at].to_vec();
        rebuilt.extend_from_slice(&spliced[at + inserted.len()..]);
        assert_eq!(
            String::from_utf8_lossy(&rebuilt),
            String::from_utf8_lossy(original),
            "every byte outside the inserted member must be unchanged"
        );
    }

    #[test]
    fn model_matching_follows_the_prefix_bound_family() {
        for model in [
            "claude-opus-5-5",
            "claude-fable-5-1",
            "claude-opus-5-5-20260901",
            "claude-fable-5-1-1m",
            "CLAUDE-OPUS-5-5",
            "claude-opus5.5",
            "claude_fable_5_1",
            "opus-5-5",
            "anthropic.claude-opus-5-5-v1",
            "claude-sonnet-5-5",
            "claude-sonnet-5-5-20260901",
            "CLAUDE-SONNET-5-5",
            "claude-sonnet5.5",
            "claude_sonnet_5_5",
            "claude-haiku-5-5",
            "claude-haiku-5-5-20260901",
            "CLAUDE-HAIKU-5-5",
            "claude_haiku_5_5",
        ] {
            assert!(is_prefix_bound_thinking_model(model), "{model} must match");
        }
        for model in [
            "claude-opus-5",
            "claude-sonnet-5",
            "claude-opus-5-50",
            "claude-opus-55",
            "claude-fable-5-2",
            "claude-fable-5",
            "claude-magnum-opus-5-4",
            "xopus-5-5",
            "claude-sonnet-5-20260801",
            "claude-sonnet-4-5",
            "claude-sonnet-5-50",
            "claude-sonnet-55",
            "xsonnet-5-5",
            "claude-sonnet-5-5x",
            "claude-haiku-5",
            "claude-haiku-4-5",
            "claude-haiku-5-50",
            "xhaiku-5-5",
            "",
        ] {
            assert!(
                !is_prefix_bound_thinking_model(model),
                "{model} must not match"
            );
        }
    }

    #[test]
    fn opus_5_5_replaying_signed_thinking_gets_the_member_and_the_token() {
        let original = body("claude-opus-5-5", r#"{"type":"adaptive"}"#, SIGNED_REPLAY);
        let BindingControl::Set {
            body: spliced,
            anthropic_beta,
        } = plan_thinking_binding_control(&original, &["claude-code-20250219"])
        else {
            panic!("an Opus 5.5 turn replaying signed thinking must get the control");
        };
        assert!(String::from_utf8_lossy(&spliced).contains(
            r#""thinking":{"type":"adaptive","block_binding":{"prefix_mismatch_behavior":"drop_block"}}"#
        ));
        assert_only_member_inserted(
            &original,
            &spliced,
            b",\"block_binding\":{\"prefix_mismatch_behavior\":\"drop_block\"}",
        );
        assert_eq!(
            anthropic_beta.as_deref(),
            Some("claude-code-20250219,thinking-binding-controls-2026-08-01")
        );
    }

    #[test]
    fn sonnet_5_5_adaptive_replay_gets_the_member_and_the_token() {
        for model in [
            "claude-sonnet-5-5",
            "claude-sonnet-5-5-20260901",
            "CLAUDE-SONNET-5-5",
        ] {
            let original = body(model, r#"{ "type": "adaptive" }"#, SIGNED_REPLAY);
            let BindingControl::Set {
                body: spliced,
                anthropic_beta,
            } = plan_thinking_binding_control(&original, &["claude-code-20250219"])
            else {
                panic!("{model}: adaptive signed replay must get the control");
            };
            assert_only_member_inserted(
                &original,
                &spliced,
                b",\"block_binding\":{\"prefix_mismatch_behavior\":\"drop_block\"}",
            );
            assert_eq!(
                anthropic_beta.as_deref(),
                Some("claude-code-20250219,thinking-binding-controls-2026-08-01")
            );
        }
    }

    #[test]
    fn fable_and_opus_enabled_replay_still_get_the_control() {
        for model in ["claude-fable-5-1", "claude-opus-5-5"] {
            let original = body(
                model,
                r#"{"type":"enabled","budget_tokens":1024}"#,
                SIGNED_REPLAY,
            );
            let BindingControl::Set {
                body: spliced,
                anthropic_beta,
            } = plan_thinking_binding_control(&original, &[])
            else {
                panic!("{model}: enabled signed replay must get the control");
            };
            assert_only_member_inserted(
                &original,
                &spliced,
                b",\"block_binding\":{\"prefix_mismatch_behavior\":\"drop_block\"}",
            );
            assert_eq!(anthropic_beta.as_deref(), Some(THINKING_BINDING_BETA));
        }
    }

    fn assert_not_applicable(model: &str, thinking: &str) {
        let original = body(model, thinking, SIGNED_REPLAY);
        let headers = ["x-1", "y-2"];
        // NotApplicable carries no body or header replacement, so callers forward both unchanged.
        assert_eq!(
            plan_thinking_binding_control(&original, &headers),
            BindingControl::NotApplicable,
            "{model} / {thinking}: body and headers must stay untouched"
        );
    }

    /// Claude Code sends its side requests (titles, summaries of tool output) to Haiku
    /// with thinking disabled. Adding `block_binding` there would turn every one of them
    /// into a 400, so only adaptive Haiku 5.5 turns may get the control.
    #[test]
    fn haiku_5_5_gets_the_control_only_with_adaptive_thinking() {
        let original = body("claude-haiku-5-5", r#"{"type":"adaptive"}"#, SIGNED_REPLAY);
        let BindingControl::Set { body: spliced, .. } =
            plan_thinking_binding_control(&original, &["claude-code-20250219"])
        else {
            panic!("adaptive Haiku 5.5 signed replay must get the control");
        };
        assert_only_member_inserted(
            &original,
            &spliced,
            b",\"block_binding\":{\"prefix_mismatch_behavior\":\"drop_block\"}",
        );
        for thinking in [
            r#"{"type":"disabled"}"#,
            r#"{"type":"enabled","budget_tokens":1024}"#,
            r#"{"type":"between_tools"}"#,
            "{}",
        ] {
            assert_not_applicable("claude-haiku-5-5", thinking);
        }
    }

    #[test]
    fn sonnet_5_5_non_adaptive_types_are_untouched() {
        for thinking in [
            r#"{"type":"between_tools"}"#,
            r#"{"type":"enabled"}"#,
            r#"{"type":"disabled"}"#,
            r#"{"type":"unknown"}"#,
            "{}",
        ] {
            assert_not_applicable("claude-sonnet-5-5", thinking);
        }
    }

    #[test]
    fn fable_and_opus_undocumented_types_are_untouched() {
        for model in ["claude-fable-5-1", "claude-opus-5-5"] {
            for thinking in [r#"{"type":"between_tools"}"#, r#"{"type":"unknown"}"#, "{}"] {
                assert_not_applicable(model, thinking);
            }
        }
    }

    #[test]
    fn fable_5_1_with_redacted_thinking_gets_the_member_and_the_token() {
        let messages = r#"[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"redacted_thinking","data":"opaque"},{"type":"text","text":"yo"}]},{"role":"user","content":"next"}]"#;
        let original = body(
            "claude-fable-5-1",
            r#"{ "type": "enabled", "budget_tokens": 1024 }"#,
            messages,
        );
        let BindingControl::Set {
            body: spliced,
            anthropic_beta,
        } = plan_thinking_binding_control(&original, &[])
        else {
            panic!("a Fable 5.1 turn replaying redacted thinking must get the control");
        };
        // The member lands after the existing whitespace, directly before the brace.
        assert!(String::from_utf8_lossy(&spliced).contains(
            r#""budget_tokens": 1024 ,"block_binding":{"prefix_mismatch_behavior":"drop_block"}}"#
        ));
        assert_only_member_inserted(
            &original,
            &spliced,
            b",\"block_binding\":{\"prefix_mismatch_behavior\":\"drop_block\"}",
        );
        assert_eq!(anthropic_beta.as_deref(), Some(THINKING_BINDING_BETA));
    }

    #[test]
    fn an_empty_thinking_object_can_be_spliced_without_a_comma() {
        let original = body("claude-opus-5-5", "{}", SIGNED_REPLAY);
        let spliced = splice_drop_block(&original).expect("an empty object can be spliced");
        assert_only_member_inserted(&original, &spliced, DROP_BLOCK_MEMBER);
    }

    #[test]
    fn the_token_is_appended_once_and_never_duplicated() {
        assert_eq!(
            merged_anthropic_beta(&["a-1,b-2, context-1m-2025-08-07"]).as_deref(),
            Some("a-1,b-2, context-1m-2025-08-07,thinking-binding-controls-2026-08-01")
        );
        assert_eq!(
            merged_anthropic_beta(&["a-1", "b-2"]).as_deref(),
            Some("a-1,b-2,thinking-binding-controls-2026-08-01")
        );
        assert_eq!(
            merged_anthropic_beta(&[]).as_deref(),
            Some(THINKING_BINDING_BETA)
        );
        assert_eq!(
            merged_anthropic_beta(&["a-1, thinking-binding-controls-2026-08-01"]),
            None,
            "a request already carrying the token keeps its header as it is"
        );
    }

    #[test]
    fn nothing_is_applied_outside_the_qualifying_shape() {
        let cases = [
            ("claude-sonnet-5", r#"{"type":"adaptive"}"#, SIGNED_REPLAY),
            (
                "claude-sonnet-5-20260801",
                r#"{"type":"adaptive"}"#,
                SIGNED_REPLAY,
            ),
            ("claude-sonnet-4-5", r#"{"type":"adaptive"}"#, SIGNED_REPLAY),
            ("claude-opus-5", r#"{"type":"adaptive"}"#, SIGNED_REPLAY),
            ("claude-opus-5-5", r#"{"type":"disabled"}"#, SIGNED_REPLAY),
            (
                "claude-opus-5-5",
                r#"{"type":"adaptive"}"#,
                r#"[{"role":"user","content":"first turn"}]"#,
            ),
            (
                "claude-opus-5-5",
                r#"{"type":"adaptive"}"#,
                r#"[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"thinking","thinking":"unsigned"}]},{"role":"user","content":"x"}]"#,
            ),
        ];
        for (model, thinking, messages) in cases {
            let original = body(model, thinking, messages);
            assert_eq!(
                plan_thinking_binding_control(&original, &[]),
                BindingControl::NotApplicable,
                "{model} / {thinking} / {messages}"
            );
        }
        let no_thinking = format!(r#"{{"model":"claude-opus-5-5","messages":{SIGNED_REPLAY}}}"#);
        assert_eq!(
            plan_thinking_binding_control(no_thinking.as_bytes(), &[]),
            BindingControl::NotApplicable
        );
    }

    #[test]
    fn a_client_block_binding_is_preserved() {
        let original = body(
            "claude-opus-5-5",
            r#"{"type":"adaptive","block_binding":{"prefix_mismatch_behavior":"error"}}"#,
            SIGNED_REPLAY,
        );
        assert_eq!(
            plan_thinking_binding_control(&original, &["x"]),
            BindingControl::Preserved
        );
    }

    #[test]
    fn a_thinking_value_that_is_not_an_object_is_not_applicable() {
        let original = body("claude-opus-5-5", r#""adaptive""#, SIGNED_REPLAY);
        assert_eq!(
            plan_thinking_binding_control(&original, &[]),
            BindingControl::NotApplicable
        );
    }

    #[test]
    fn a_duplicated_thinking_key_fails_rather_than_claiming_the_control() {
        let original = format!(
            r#"{{"model":"claude-opus-5-5","thinking":{{"type":"adaptive"}},"thinking":{{"type":"adaptive"}},"messages":{SIGNED_REPLAY}}}"#
        );
        assert!(matches!(
            plan_thinking_binding_control(original.as_bytes(), &[]),
            BindingControl::Failed(_)
        ));
    }
}
