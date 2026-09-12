//! Claude Code CK normalization and full-array provider projection helpers.
//!
//! This module is the only Thalamus layer that knows `broca_ck::CkMessage`. It
//! strips transport cache directives before Magic Context submission, computes
//! structural and exact identity fingerprints, and places provider cache markers on its complete
//! output before the shared Anthropic encoder renders it.

use broca_ck::{CkMessage, ContentBlock, ContentKind, Role, ToolResultOutputKind};
use broca_provider::cache_markers::{plan_markers, MarkerViewMessage};
use sha2::{Digest, Sha256};

/// A full-array marker plan cannot be applied within Anthropic's global budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkerPlanError(pub String);

/// A message whose retained render provenance would produce different provider bytes once a
/// block-level cache marker is attached. Marking it forces the encoder off its
/// provenance-preserved shape for that turn; when the marker later relocates, the message
/// reverts, so an unchanged prompt-prefix message would oscillate shape and bust the prompt
/// cache. Today this is exactly the scalar-content set (`content_form == "scalar"`): a scalar
/// message renders `content` as a string but must fall back to a block array once a block carries
/// `cache_control`. The predicate is pinned to the mechanism so a future compact-provenance form
/// inherits the protection.
fn marker_would_mutate_render_shape(msg: &CkMessage) -> bool {
    matches!(
        msg.provider_extras
            .get("anthropic")
            .and_then(|extras| extras.get("content_form")),
        Some(serde_json::Value::String(form)) if form == "scalar"
    )
}

/// What the compaction module said about cache lifetime, and what this gateway can
/// legally place given the request it is answering.
///
/// The module resolves the user's per-model and per-session-class policy; this gateway
/// owns whether that policy is expressible on THIS request. Keeping the two apart is what
/// lets a harness release that drops the extended-ttl beta degrade the marker instead of
/// producing a body the provider refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TtlDecision {
    /// Place the ttl the module asked for.
    Authored(&'static str),
    /// Place markers with no ttl member, so the provider applies its own default.
    ProviderDefault,
    /// The module expressed no policy: keep the harness's authored policy, as before.
    Inherit,
    /// The module expressed a policy this request cannot carry, so nothing changes and
    /// the disagreement is counted rather than guessed at.
    Rejected(&'static str),
}

/// Decide what ttl to place from the module's value and this request's capabilities.
///
/// Absent means the module has no opinion; an empty string means it explicitly wants the
/// provider default. Those are different statements and must not collapse: the first
/// leaves a leg inheriting whatever the harness authors, and the second is a decision the
/// module made. Every other value fails closed to `Inherit`, because an unrenderable ttl
/// reaching the provider is a refused rewrite, and a refused rewrite costs the turn.
pub fn decide_ttl(requested: Option<&str>, extended_offered: bool) -> TtlDecision {
    match requested {
        None => TtlDecision::Inherit,
        Some("") => TtlDecision::ProviderDefault,
        Some("5m") => TtlDecision::Authored("5m"),
        // The provider gates the hour-long ttl behind a beta token the harness sends. It
        // is read from the request being answered rather than assumed, so this cannot
        // become the way a harness release breaks every turn.
        Some("1h") if extended_offered => TtlDecision::Authored("1h"),
        Some("1h") => TtlDecision::Rejected("extended ttl not offered by this request"),
        Some(_) => TtlDecision::Rejected("unrecognised ttl value"),
    }
}

/// The marker policy object to place, given the decision and what the harness authored.
pub fn marker_policy_for(
    decision: TtlDecision,
    authored: Option<&serde_json::Value>,
) -> Option<serde_json::Value> {
    match decision {
        TtlDecision::Authored(ttl) => Some(serde_json::json!({ "type": "ephemeral", "ttl": ttl })),
        TtlDecision::ProviderDefault => Some(serde_json::json!({ "type": "ephemeral" })),
        TtlDecision::Inherit | TtlDecision::Rejected(_) => authored.cloned(),
    }
}

/// Apply Claude Code full-array message markers within the budget left by the raw
/// provider-bound request.
///
/// Magic Context output is marker-free after submit normalization. The provider-facing
/// projection receives message anchors in priority order: newest non-synthetic user-side
/// boundary first, then m0 (the synthetic message at index 0), then m1 (the synthetic
/// message at index 1). Reasoning, media, and raw Opaque blocks are never selected. The
/// shared provider planner owns bounded anchor selection over this ranked candidate view.
///
/// The m1 anchor is what the other harness legs place and this one historically did not.
/// m0 is the settled history and m1 the delta accumulated since it was last materialized,
/// so anchoring both lets a pass that only changes the delta keep the history prefix
/// cached. It is third in priority because it is the one that pays least when the budget
/// cannot seat everything: a provider matches a prefix, so an m1 anchor is worth m1's own
/// bytes and is reachable only when m0 survives too.
pub fn apply_cc_cache_markers(
    messages: &mut [CkMessage],
    existing_markers: usize,
    authored_policy: Option<&serde_json::Value>,
) -> Result<Vec<(usize, usize)>, MarkerPlanError> {
    const PROVIDER_MARKER_LIMIT: usize = 4;
    const MESSAGE_MARKER_LIMIT: usize = 3;
    const LOOKBACK_BLOCKS: u32 = 20;

    if existing_markers > PROVIDER_MARKER_LIMIT {
        return Err(MarkerPlanError(format!(
            "provider-bound request already carries {existing_markers} cache markers (provider limit {PROVIDER_MARKER_LIMIT})"
        )));
    }
    let budget = (PROVIDER_MARKER_LIMIT - existing_markers).min(MESSAGE_MARKER_LIMIT);
    if budget == 0 {
        return Ok(Vec::new());
    }

    let newest_tail = messages
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, message)| {
            (!message.meta.synthetic
                && matches!(message.role, Role::User | Role::Tool)
                && !marker_would_mutate_render_shape(message))
            .then(|| last_cacheable_ck_block(message).map(|block| (index, block)))
            .flatten()
        });
    let m0 = messages.first().and_then(|message| {
        (message.meta.synthetic && !marker_would_mutate_render_shape(message))
            .then(|| last_cacheable_ck_block(message).map(|block| (0, block)))
            .flatten()
    });
    // Only when m0 is also a candidate: an anchor here is reachable exactly when every
    // byte before it survived, so without m0 anchored this one can never be the prefix
    // the provider matches and would spend a slot on nothing.
    let m1 = m0.and_then(|_| {
        messages.get(1).and_then(|message| {
            (message.meta.synthetic && !marker_would_mutate_render_shape(message))
                .then(|| last_cacheable_ck_block(message).map(|block| (1, block)))
                .flatten()
        })
    });

    let candidates: Vec<(usize, usize)> =
        [newest_tail, m0, m1]
            .into_iter()
            .flatten()
            .fold(Vec::new(), |mut ranked, candidate| {
                if !ranked.iter().any(|(index, _)| *index == candidate.0) {
                    ranked.push(candidate);
                }
                ranked
            });
    let views: Vec<MarkerViewMessage> = candidates
        .iter()
        .map(|(message_index, _)| MarkerViewMessage {
            role: messages[*message_index].role,
            block_count: messages[*message_index].content.len(),
            has_cacheable: true,
        })
        .collect();
    let plan = plan_markers(LOOKBACK_BLOCKS, budget as u32, 0, &views);

    let marker_policy = authored_policy
        .cloned()
        .unwrap_or_else(|| serde_json::json!({ "type": "ephemeral" }));
    if !marker_policy.is_object() {
        return Err(MarkerPlanError(
            "authored message cache policy must be an object".to_string(),
        ));
    }

    let mut applied = Vec::new();
    for candidate_index in plan.message_anchors {
        let (message_index, block_index) = candidates[candidate_index];
        messages[message_index].content[block_index]
            .provider_extras
            .entry("anthropic".to_string())
            .or_default()
            .insert("cache_control".to_string(), marker_policy.clone());
        applied.push((message_index, block_index));
    }
    Ok(applied)
}

/// Mirror the shared provider cacheability rule on CK blocks. The shared planner
/// consumes only a compact view; this mapper identifies the concrete CK block that
/// receives the marker. Opaque bytes are atomic and therefore never mutated.
fn last_cacheable_ck_block(message: &CkMessage) -> Option<usize> {
    message.content.iter().rposition(|block| match &block.kind {
        ContentKind::Text { text } => !text.is_empty(),
        ContentKind::ToolCall { .. } | ContentKind::ToolResult { .. } => true,
        ContentKind::Reasoning { .. }
        | ContentKind::RedactedReasoning { .. }
        | ContentKind::Media(_)
        | ContentKind::Opaque(_) => false,
    })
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

/// Strip transport-layer cache directives from a CkMessage's block and tool-result
/// provider extras before it is submitted to the magic-context compaction transform.
/// Message-level provider extras are pass-through wire annotations and remain intact.
///
/// The rule: a caching directive the harness relocates/rewrites on old messages must
/// not reach the transform, because the transform assigns each message a stable id and
/// fingerprints the ENTIRE block (extras included) as that id's identity, rejecting a
/// later turn where the same id's bytes changed. This proxy's ids are deliberately
/// insensitive to such directives (a message keeps its id as the directive moves), so
/// leaving one in would make an unchanged message look like it changed bytes and be
/// rejected as identity drift. The directives are not content: Magic Context never
/// needs them. Its complete returned array is normalized again, then Thalamus places a
/// fresh bounded provider-marker plan on the render-only copy. Concretely, Claude Code
/// stamps `cache_control` on the last message of every request, so it moves to a
/// different message each turn.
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
fn strip_extras(extras: &mut broca_ck::ProviderExtras) {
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

/// A marker-insensitive content fingerprint of a CkMessage: hash the role + the
/// semantic content, EXCLUDING `provider_extras` (where decode puts `cache_control`)
/// and `meta`. The mid sidecar uses this stable basis so Claude Code's relocating
/// transport marker does not remint message identity.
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
    hash_json(h, &block.kind);
}

/// The EXACT identity fingerprint of a normalized CkMessage: role + every content
/// block serialized in full (kind AND block-level provider_extras). This is the
/// stronger companion to [`content_fingerprint_ck`]: the structural fingerprint
/// deliberately ignores provider_extras (so a relocating cache_control marker does
/// not churn mids), but magic-context's per-mid identity hashes the full block
/// bytes, so proving "this returning message is byte-identical to what MC saw
/// under this mid" requires the block extras too. Used as the history-recovery guard:
/// recovery on the structural fingerprint alone could resurrect a mid whose
/// MC-visible bytes differ, turning a safe re-mint into an identity-drift poison.
///
/// Call on the POST-normalization message (after `strip_transport_cache_directives`),
/// i.e. the exact object submitted to MC. Message-level `origin`, `provider_extras`,
/// and `meta` are EXCLUDED because MC's identity projection fingerprints serialized
/// blocks only. In particular, provider-wire annotations such as Anthropic's scalar
/// content shape do not remint a semantically identical message.
///
/// Serialization is deterministic: `ContentBlock` serializes typed fields in fixed
/// order and `ProviderExtras` is a `BTreeMap` (sorted keys).
pub fn identity_fingerprint_ck(msg: &CkMessage) -> String {
    let mut h = Sha256::new();
    h.update(role_tag(msg.role).as_bytes());
    for block in &msg.content {
        h.update(b"\x1f");
        hash_json(&mut h, block);
    }
    hex(&h.finalize())
}

struct Sha256Writer<'a>(&'a mut Sha256);

impl std::io::Write for Sha256Writer<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn hash_json<T: serde::Serialize + ?Sized>(hash: &mut Sha256, value: &T) {
    // `to_vec(...).unwrap_or_default()` previously updated the digest only after a
    // complete successful serialization. Stream into a cloned digest state so a
    // serializer that writes partial JSON and then errors still contributes zero
    // bytes, exactly matching that behavior without buffering the JSON body.
    let mut candidate = hash.clone();
    if serde_json::to_writer(Sha256Writer(&mut candidate), value).is_ok() {
        *hash = candidate;
    }
}

fn role_tag(role: Role) -> &'static str {
    match role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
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
    use broca_ck::{HarnessMeta, MessageOrigin};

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

    fn scalar_text_msg(role: Role, text: &str, synthetic: bool) -> CkMessage {
        let mut message = text_msg(role, text, synthetic);
        message
            .provider_extras
            .entry("anthropic".to_string())
            .or_default()
            .insert("content_form".to_string(), serde_json::json!("scalar"));
        message
    }

    fn has_cache_marker(message: &CkMessage, block_index: usize) -> bool {
        message.content[block_index]
            .provider_extras
            .get("anthropic")
            .is_some_and(|extras| extras.contains_key("cache_control"))
    }

    #[test]
    fn full_array_markers_prioritize_newest_user_side_tail_then_m0() {
        let mut messages = vec![
            text_msg(Role::User, "m0", true),
            text_msg(Role::User, "m1", true),
            text_msg(Role::User, "older tail", false),
            text_msg(Role::Assistant, "newest tail", false),
        ];
        let applied = apply_cc_cache_markers(&mut messages, 2, None).unwrap();
        assert_eq!(applied, vec![(2, 0), (0, 0)]);
        assert!(has_cache_marker(&messages[2], 0));
        assert!(has_cache_marker(&messages[0], 0));
        assert!(!has_cache_marker(&messages[1], 0));
        assert!(!has_cache_marker(&messages[3], 0));

        let encoded = broca_provider::families::anthropic_encode::encode_messages(&messages)
            .expect("marked CK encodes");
        assert!(encoded[2].get().contains("cache_control"));
        assert!(encoded[0].get().contains("cache_control"));
    }

    /// With the freed slot, the delta gets its own anchor; without it, m0 still wins.
    ///
    /// Both directions are the point. The layout only pays when the delta is anchored
    /// separately from the history, and the ranking only holds if a tighter budget still
    /// seats the history first -- an anchor on the delta is unreachable when the block
    /// before it changed, so spending the last slot there would buy nothing.
    #[test]
    fn the_delta_is_anchored_once_the_consolidated_system_frees_a_slot() {
        let array = || {
            vec![
                text_msg(Role::User, "m0", true),
                text_msg(Role::User, "m1", true),
                text_msg(Role::User, "older tail", false),
                text_msg(Role::Assistant, "newest tail", false),
            ]
        };

        let mut consolidated = array();
        let applied = apply_cc_cache_markers(&mut consolidated, 1, None).unwrap();
        assert_eq!(
            applied,
            vec![(2, 0), (0, 0), (1, 0)],
            "one system marker leaves three slots: tail, history, delta"
        );
        assert!(
            has_cache_marker(&consolidated[1], 0),
            "the delta is anchored"
        );

        let mut unconsolidated = array();
        let applied = apply_cc_cache_markers(&mut unconsolidated, 2, None).unwrap();
        assert_eq!(applied, vec![(2, 0), (0, 0)]);
        assert!(
            !has_cache_marker(&unconsolidated[1], 0),
            "without the freed slot the delta must yield to the history"
        );
    }

    /// The delta anchor is withheld when the history cannot be anchored beside it.
    ///
    /// A provider matches a prefix, so an anchor is reachable only when everything before
    /// it survived. Anchoring a delta whose history is unanchored spends a breakpoint on
    /// a prefix the provider will never match.
    #[test]
    fn the_delta_is_not_anchored_alone_when_the_history_is_ineligible() {
        let mut messages = vec![
            text_msg(Role::User, "live turn, not synthetic", false),
            text_msg(Role::User, "m1", true),
            text_msg(Role::Assistant, "newest tail", false),
        ];
        let applied = apply_cc_cache_markers(&mut messages, 1, None).unwrap();
        assert!(
            !applied.iter().any(|(message, _)| *message == 1),
            "m1 must not be anchored when index 0 is not the history block"
        );
    }

    #[test]
    fn scalar_message_bytes_stay_stable_when_marker_moves_across_three_turns() {
        let turn1 = vec![
            text_msg(Role::User, "m0", true),
            scalar_text_msg(Role::User, "scalar prompt", false),
        ];
        let turn2 = vec![
            text_msg(Role::User, "m0", true),
            scalar_text_msg(Role::User, "scalar prompt", false),
            text_msg(Role::User, "newer prompt", false),
        ];
        let turn3 = vec![
            text_msg(Role::User, "m0", true),
            scalar_text_msg(Role::User, "scalar prompt", false),
            text_msg(Role::User, "newer prompt", false),
            text_msg(Role::User, "newest prompt", false),
        ];

        let render = |mut messages: Vec<CkMessage>| {
            apply_cc_cache_markers(&mut messages, 2, None).unwrap();
            broca_provider::families::anthropic_encode::encode_messages(&messages).unwrap()
        };
        let encoded_turn1 = render(turn1);
        let encoded_turn2 = render(turn2);
        let encoded_turn3 = render(turn3);

        let scalar_bytes =
            |encoded: &[Box<serde_json::value::RawValue>]| encoded[1].get().as_bytes().to_vec();
        assert_eq!(scalar_bytes(&encoded_turn1), scalar_bytes(&encoded_turn2));
        assert_eq!(scalar_bytes(&encoded_turn2), scalar_bytes(&encoded_turn3));
        assert_eq!(
            scalar_bytes(&encoded_turn1),
            br#"{"role":"user","content":"scalar prompt"}"#
        );
    }

    #[test]
    fn scalar_newest_tail_is_excluded_and_marker_falls_to_older_user() {
        let mut messages = vec![
            text_msg(Role::User, "m0", true),
            text_msg(Role::User, "older user", false),
            scalar_text_msg(Role::User, "scalar tail", false),
        ];

        let applied = apply_cc_cache_markers(&mut messages, 3, None).unwrap();

        assert_eq!(applied, vec![(1, 0)]);
        assert!(!has_cache_marker(&messages[2], 0));
        assert!(has_cache_marker(&messages[1], 0));
    }

    #[test]
    fn all_scalar_marker_candidates_are_excluded() {
        let mut messages = vec![
            scalar_text_msg(Role::User, "scalar m0", true),
            scalar_text_msg(Role::User, "scalar tail", false),
        ];

        let applied = apply_cc_cache_markers(&mut messages, 2, None).unwrap();

        assert!(applied.is_empty());
        assert!(!has_cache_marker(&messages[0], 0));
        assert!(!has_cache_marker(&messages[1], 0));
    }

    #[test]
    fn assistant_tail_falls_back_to_m0_when_budget_is_reduced() {
        let mut messages = vec![
            text_msg(Role::User, "m0", true),
            text_msg(Role::User, "m1", true),
            text_msg(Role::Assistant, "tail", false),
        ];
        let applied = apply_cc_cache_markers(&mut messages, 3, None).unwrap();
        assert_eq!(applied, vec![(0, 0)]);
        assert!(!has_cache_marker(&messages[2], 0));
        assert!(has_cache_marker(&messages[0], 0));
    }

    #[test]
    fn full_system_budget_adds_no_message_markers() {
        let mut messages = vec![
            text_msg(Role::User, "m0", true),
            text_msg(Role::Assistant, "tail", false),
        ];
        assert!(apply_cc_cache_markers(&mut messages, 4, None)
            .unwrap()
            .is_empty());
        assert!(!has_cache_marker(&messages[0], 0));
        assert!(!has_cache_marker(&messages[1], 0));
    }

    #[test]
    fn newest_reasoning_only_tail_is_skipped() {
        let mut messages = vec![
            text_msg(Role::User, "m0", true),
            text_msg(Role::User, "cacheable tail", false),
            msg_with(
                Role::Assistant,
                ContentKind::Reasoning {
                    text: "private".to_string(),
                    signature: Some("sig".to_string()),
                },
            ),
        ];
        let applied = apply_cc_cache_markers(&mut messages, 3, None).unwrap();
        assert_eq!(applied, vec![(1, 0)]);
        assert!(!has_cache_marker(&messages[2], 0));
    }

    #[test]
    fn raw_conversation_anchors_newest_user_side_boundary() {
        let mut messages = vec![
            text_msg(Role::User, "first", false),
            text_msg(Role::Assistant, "last", false),
        ];
        let applied = apply_cc_cache_markers(&mut messages, 2, None).unwrap();
        assert_eq!(applied, vec![(0, 0)]);
        assert!(has_cache_marker(&messages[0], 0));
    }

    #[test]
    fn marker_policy_encodes_provider_field_order() {
        let authored = serde_json::json!({"type":"ephemeral","ttl":"1h"});
        let mut messages = vec![text_msg(Role::User, "tail", false)];
        apply_cc_cache_markers(&mut messages, 2, Some(&authored)).unwrap();

        let encoded = broca_provider::families::anthropic_encode::encode_messages(&messages)
            .expect("planned marker must encode");
        assert!(
            encoded[0]
                .get()
                .contains(r#""cache_control":{"type":"ephemeral","ttl":"1h"}"#),
            "Anthropic cache_control field order must match Claude Code's authored bytes: {}",
            encoded[0].get()
        );
    }

    #[test]
    fn trailing_system_does_not_steal_authored_user_marker_policy() {
        let mut messages = vec![
            text_msg(Role::User, "prompt", false),
            text_msg(Role::System, "reminder", false),
        ];
        let policy = serde_json::json!({"type":"ephemeral","ttl":"1h"});
        let applied = apply_cc_cache_markers(&mut messages, 2, Some(&policy)).unwrap();
        assert_eq!(applied, vec![(0, 0)]);
        assert_eq!(
            messages[0].content[0].provider_extras["anthropic"]["cache_control"],
            policy
        );
        assert!(!has_cache_marker(&messages[1], 0));
    }

    #[test]
    fn system_marker_overflow_fails_closed() {
        let mut messages = vec![text_msg(Role::User, "tail", false)];
        let error = apply_cc_cache_markers(&mut messages, 5, None).unwrap_err();
        assert!(error.0.contains("provider limit 4"));
    }

    #[test]
    fn opaque_inherited_markers_are_charged_before_planning() {
        use broca_ck::{OpaqueBlock, OpaqueSource};

        let opaque = || CkMessage {
            role: Role::Assistant,
            content: vec![ContentBlock {
                kind: ContentKind::Opaque(OpaqueBlock {
                    source: OpaqueSource::Wire {
                        wire: "anthropic".into(),
                    },
                    kind: "server_tool_use".into(),
                    raw: br#"{"type":"server_tool_use","cache_control":{"type":"ephemeral"}}"#
                        .to_vec(),
                    arc: None,
                }),
                provider_extras: Default::default(),
            }],
            origin: None,
            provider_extras: Default::default(),
            meta: Default::default(),
        };
        let mut messages = vec![opaque(), opaque(), opaque()];
        let encoded = broca_provider::families::anthropic_encode::encode_messages(&messages)
            .expect("opaque messages encode");
        let inherited = thalamus_core::encoded_messages_cache_control_count(&encoded).unwrap();
        assert_eq!(inherited, 3);

        let error = apply_cc_cache_markers(&mut messages, 2 + inherited, None).unwrap_err();
        assert!(error.0.contains("provider limit 4"));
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
    fn streaming_fingerprints_match_buffered_fingerprints_across_ck_shapes() {
        use broca_ck::{OpaqueBlock, OpaqueSource, ToolResultOutput};

        fn buffered_content_fingerprint(msg: &CkMessage) -> String {
            let mut hash = Sha256::new();
            hash.update(role_tag(msg.role).as_bytes());
            for block in &msg.content {
                hash.update(b"\x1f");
                let bytes = serde_json::to_vec(&block.kind).unwrap_or_default();
                hash.update(bytes);
            }
            hex(&hash.finalize())
        }

        fn buffered_identity_fingerprint(msg: &CkMessage) -> String {
            let mut hash = Sha256::new();
            hash.update(role_tag(msg.role).as_bytes());
            for block in &msg.content {
                hash.update(b"\x1f");
                let bytes = serde_json::to_vec(block).unwrap_or_default();
                hash.update(bytes);
            }
            hex(&hash.finalize())
        }

        let tool_use = msg_with(
            Role::Assistant,
            ContentKind::ToolCall {
                id: "toolu-1".into(),
                name: "read".into(),
                input: serde_json::json!({"path": "/tmp/input", "lines": [1, 2, 3]}),
                thought_signature: Some("signature".into()),
                provider_executed: false,
            },
        );
        let tool_result = msg_with(
            Role::Tool,
            ContentKind::ToolResult {
                id: "toolu-1".into(),
                tool_name: "read".into(),
                output: ToolResultOutput::bare(ToolResultOutputKind::Text {
                    text: "result".into(),
                }),
                provider_executed: false,
            },
        );
        let reasoning = msg_with(
            Role::Assistant,
            ContentKind::Reasoning {
                text: "private chain".into(),
                signature: Some("reasoning-signature".into()),
            },
        );
        let opaque = msg_with(
            Role::Assistant,
            ContentKind::Opaque(OpaqueBlock {
                source: OpaqueSource::Wire {
                    wire: "anthropic".into(),
                },
                kind: "server_tool_use".into(),
                raw: br#"{"type":"server_tool_use","id":"srv-1"}"#.to_vec(),
                arc: None,
            }),
        );
        let mut multi_block = text_msg(Role::Assistant, "visible", false);
        multi_block
            .content
            .push(ContentBlock::bare(ContentKind::RedactedReasoning {
                data: "encrypted".into(),
            }));
        let mut empty_content = text_msg(Role::User, "removed", false);
        empty_content.content.clear();
        let with_block_extras = with_cache_control(text_msg(Role::User, "marked", false));

        let messages = [
            ("text", text_msg(Role::User, "hello", false)),
            ("tool_use", tool_use),
            ("tool_result", tool_result),
            ("reasoning", reasoning),
            ("opaque", opaque),
            ("multi_block", multi_block),
            ("empty_content", empty_content),
            ("block_provider_extras", with_block_extras),
        ];

        for (shape, message) in &messages {
            assert_eq!(
                content_fingerprint_ck(message),
                buffered_content_fingerprint(message),
                "streamed structural fingerprint changed for {shape}"
            );
            assert_eq!(
                identity_fingerprint_ck(message),
                buffered_identity_fingerprint(message),
                "streamed identity fingerprint changed for {shape}"
            );
        }
    }

    #[test]
    fn streaming_hash_discards_partial_serialization_on_error() {
        struct PartialThenError;

        impl serde::Serialize for PartialThenError {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                use serde::ser::SerializeSeq;

                let mut sequence = serializer.serialize_seq(Some(2))?;
                sequence.serialize_element("partial")?;
                Err(serde::ser::Error::custom("forced serialization failure"))
            }
        }

        let mut hash = Sha256::new();
        hash.update(b"prefix");
        let unchanged = hash.clone().finalize();

        hash_json(&mut hash, &PartialThenError);

        assert_eq!(
            hash.finalize(),
            unchanged,
            "partial serializer output must not enter the committed digest"
        );
    }

    #[test]
    fn identity_fingerprint_ignores_message_provider_extras() {
        let plain = text_msg(Role::System, "same", false);
        let mut scalar = plain.clone();
        scalar.provider_extras.insert(
            "anthropic".into(),
            std::collections::BTreeMap::from([(
                broca_provider::families::anthropic_decode::CONTENT_FORM_EXTRA.into(),
                serde_json::Value::String(
                    broca_provider::families::anthropic_decode::CONTENT_FORM_SCALAR.into(),
                ),
            )]),
        );

        assert_eq!(
            content_fingerprint_ck(&plain),
            content_fingerprint_ck(&scalar),
            "wire-shape provenance does not change structural message content"
        );
        assert_eq!(
            identity_fingerprint_ck(&plain),
            identity_fingerprint_ck(&scalar),
            "MC's per-mid identity projection fingerprints blocks, not message extras"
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
        msg.provider_extras.insert(
            "anthropic".into(),
            std::collections::BTreeMap::from([(
                broca_provider::families::anthropic_decode::CONTENT_FORM_EXTRA.into(),
                serde_json::Value::String(
                    broca_provider::families::anthropic_decode::CONTENT_FORM_SCALAR.into(),
                ),
            )]),
        );

        strip_transport_cache_directives(&mut msg);
        let a = &msg.content[0].provider_extras;
        assert!(!a["anthropic"].contains_key("cache_control"));
        assert_eq!(a["anthropic"]["other"], serde_json::json!(true));
        assert_eq!(a["openai"]["keep"], serde_json::json!(1));
        assert_eq!(
            msg.provider_extras["anthropic"]
                [broca_provider::families::anthropic_decode::CONTENT_FORM_EXTRA],
            serde_json::Value::String(
                broca_provider::families::anthropic_decode::CONTENT_FORM_SCALAR.into(),
            )
        );
    }

    fn cache_control_extras() -> broca_ck::ProviderExtras {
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
        use broca_ck::{ResultBlock, ResultBlockKind, ToolResultOutput, ToolResultOutputKind};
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
        use broca_ck::{OpaqueBlock, OpaqueSource};
        let raw = br#"{ "type":"server_tool_use", "z":1e+00, "a":"\u0061", "nested": {"z":2,"a":1}, "cache_control":{"ttl":"1h","type":"ephemeral"} }"#.to_vec();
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

        fn decode_block(raw: &[u8]) -> CkMessage {
            decode_role_block(raw, "assistant")
        }

        fn decode_role_block(raw: &[u8], role: &str) -> CkMessage {
            let body = format!(
                r#"{{"model":"test","messages":[{{"role":"{role}","content":[{}]}}]}}"#,
                std::str::from_utf8(raw).unwrap()
            )
            .into_bytes();
            let mut messages = broca_provider::families::anthropic_decode::decode(&body)
                .expect("fixture decodes")
                .messages;
            assert_eq!(messages.len(), 1);
            let mut message = messages.remove(0);
            strip_transport_cache_directives(&mut message);
            message
        }

        #[derive(serde::Deserialize)]
        struct RawMessage {
            content: Vec<Box<serde_json::value::RawValue>>,
        }

        let decoded = decode_block(&raw);
        let encoded = broca_provider::families::anthropic_encode::encode_messages(
            std::slice::from_ref(&decoded),
        )
        .expect("opaque fixture encodes");
        assert_eq!(encoded.len(), 1);
        let emitted: RawMessage = serde_json::from_str(encoded[0].get()).unwrap();
        assert_eq!(emitted.content.len(), 1);
        assert_eq!(emitted.content[0].get().as_bytes(), raw.as_slice());

        // Equal JSON values are not interchangeable opaque identities. Reformatting
        // changes the bytes carried through decoding, normalization, and encoding.
        let value: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        let canonical = serde_json::to_vec(&value).unwrap();
        assert_ne!(canonical, raw);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&canonical).unwrap(),
            value
        );
        let reformatted = decode_block(&canonical);
        assert_ne!(
            content_fingerprint_ck(&decoded),
            content_fingerprint_ck(&reformatted)
        );
        assert_ne!(
            identity_fingerprint_ck(&decoded),
            identity_fingerprint_ck(&reformatted)
        );

        // The decoder boundary depends on payload validity and message role, not
        // just a recognized type spelling. Unsupported media is also opaque here.
        for (role, raw) in [
            ("user", r#"{ "type":"text", "text":[], "z":1e+00 }"#),
            (
                "assistant",
                r#"{ "type":"thinking", "thinking":"x", "z":1e+00 }"#,
            ),
            (
                "user",
                r#"{ "type":"image", "source":{"type":"base64","media_type":"image/png","data":"AA=="} }"#,
            ),
            (
                "user",
                r#"{ "type":"tool_use", "id":"t1", "name":"probe", "input":{} }"#,
            ),
        ] {
            let message = decode_role_block(raw.as_bytes(), role);
            assert!(
                matches!(message.content[0].kind, ContentKind::Opaque(_)),
                "{raw}"
            );
            let encoded =
                broca_provider::families::anthropic_encode::encode_messages(&[message]).unwrap();
            let emitted: RawMessage = serde_json::from_str(encoded[0].get()).unwrap();
            assert_eq!(emitted.content[0].get(), raw);
        }
    }

    // Message identity must remain stable when the raw request carries a transport
    // marker and the normalized submission does not. Exact identity is checked
    // separately when historical mids are recovered.
    #[test]
    fn content_fingerprint_ignores_relocated_transport_directive() {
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
}
