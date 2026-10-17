//! Claude Code cache-marker policy over a CK projection.
//!
//! The step lane renders raw native bytes, but its cache-marker planner is this one:
//! `cc_step_codec::render` decodes a temporary CK view of the finished messages, asks
//! [`apply_cc_cache_markers`] where the anchors go, and splices markers into the raw
//! bytes. The TTL decision and marker policy live here too, because the planner needs
//! them. Identity fingerprints and transport stripping are the native codec's job.

use broca_ck::{CkMessage, ContentKind, Role};
use broca_provider::cache_markers::{plan_markers, MarkerTarget, MarkerViewMessage};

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
    if existing_markers > PROVIDER_MARKER_LIMIT {
        return Err(MarkerPlanError(format!(
            "provider-bound request already carries {existing_markers} cache markers (provider limit {PROVIDER_MARKER_LIMIT})"
        )));
    }
    let budget = (PROVIDER_MARKER_LIMIT - existing_markers).min(MESSAGE_MARKER_LIMIT);
    if budget == 0 {
        return Ok(Vec::new());
    }

    let candidates = cc_marker_candidates(messages);
    let plan = plan_cc_marker_targets(messages, &candidates, budget as u32);

    let marker_policy = authored_policy
        .cloned()
        .unwrap_or_else(|| serde_json::json!({ "type": "ephemeral" }));
    if !marker_policy.is_object() {
        return Err(MarkerPlanError(
            "authored message cache policy must be an object".to_string(),
        ));
    }

    Ok(apply_cc_marker_anchors(messages, plan, &marker_policy))
}

/// Select the user-tail, m0, and conditional m1 candidates in their legacy priority order.
fn cc_marker_candidates(messages: &[CkMessage]) -> Vec<(usize, usize)> {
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

    [newest_tail, m0, m1]
        .into_iter()
        .flatten()
        .fold(Vec::new(), |mut ranked, candidate| {
            if !ranked.iter().any(|(index, _)| *index == candidate.0) {
                ranked.push(candidate);
            }
            ranked
        })
}

fn apply_cc_marker_anchors(
    messages: &mut [CkMessage],
    plan: CkMarkerPlan,
    marker_policy: &serde_json::Value,
) -> Vec<(usize, usize)> {
    // The old gateway applies only message anchors. Applying the bridge would change marker
    // placement and the bytes sent to Anthropic.
    let mut applied = Vec::new();
    for (message_index, block_index) in plan.message_anchors {
        messages[message_index].content[block_index]
            .provider_extras
            .entry("anthropic".to_string())
            .or_default()
            .insert("cache_control".to_string(), marker_policy.clone());
        applied.push((message_index, block_index));
    }
    applied
}

#[derive(Debug, PartialEq, Eq)]
struct CkMarkerPlan {
    message_anchors: Vec<(usize, usize)>,
    bridge_message: Option<(usize, usize)>,
}

/// Translate provider candidate positions to CK message and block positions.
///
/// The gateway passes version `None` to select legacy mode and supplies no fixed tail or
/// harness declarations. That mode chooses a required lookback bridge first, then the first
/// two cacheable candidates, then the latest user-side boundary if budget remains. With no
/// cache-prefix count, every selected message targets its last cacheable block.
fn plan_cc_marker_targets(
    messages: &[CkMessage],
    candidates: &[(usize, usize)],
    budget: u32,
) -> CkMarkerPlan {
    const LOOKBACK_BLOCKS: u32 = 20;

    let views: Vec<MarkerViewMessage> = candidates
        .iter()
        .map(|(message_index, _)| MarkerViewMessage {
            role: messages[*message_index].role,
            block_count: messages[*message_index].content.len(),
            has_cacheable: true,
            cache_prefix_blocks: None,
        })
        .collect();
    let plan = plan_markers(LOOKBACK_BLOCKS, budget, 0, None, &views, None, &[]);
    let map_target = |target: MarkerTarget| {
        assert!(
            target.cacheable_block_index.is_none(),
            "legacy marker views target each message's last cacheable block"
        );
        candidates[target.message_index]
    };

    CkMarkerPlan {
        message_anchors: plan.message_anchors.into_iter().map(map_target).collect(),
        bridge_message: plan.bridge_message.map(map_target),
    }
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use broca_ck::{ContentBlock, HarnessMeta};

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

    fn text_blocks_msg(role: Role, block_count: usize) -> CkMessage {
        let mut message = text_msg(role, "block", false);
        message.content = (0..block_count)
            .map(|index| ContentBlock {
                kind: ContentKind::Text {
                    text: format!("block-{index}"),
                },
                provider_extras: Default::default(),
            })
            .collect();
        message
    }

    fn assert_legacy_plan(
        messages: &[CkMessage],
        candidates: &[(usize, usize)],
        budget: u32,
        expected_anchors: &[(usize, usize)],
        expected_bridge: Option<(usize, usize)>,
    ) {
        let plan = plan_cc_marker_targets(messages, candidates, budget);
        assert_eq!(plan.message_anchors, expected_anchors);
        assert_eq!(plan.bridge_message, expected_bridge);
    }

    #[test]
    fn legacy_marker_plan_preserves_exact_targets_and_bridge() {
        let fewer_than_budget = vec![
            text_blocks_msg(Role::Assistant, 2),
            text_blocks_msg(Role::Assistant, 2),
        ];
        assert_legacy_plan(
            &fewer_than_budget,
            &[(0, 1), (1, 1)],
            3,
            &[(0, 1), (1, 1)],
            None,
        );

        let more_than_budget = vec![
            text_blocks_msg(Role::Assistant, 2),
            text_blocks_msg(Role::Assistant, 2),
            text_blocks_msg(Role::Assistant, 2),
            text_blocks_msg(Role::Assistant, 2),
        ];
        assert_legacy_plan(
            &more_than_budget,
            &[(0, 1), (1, 1), (2, 1), (3, 1)],
            2,
            &[(0, 1), (1, 1)],
            None,
        );

        let lookback_cut = vec![
            text_blocks_msg(Role::User, 1),
            text_blocks_msg(Role::User, 1),
            text_blocks_msg(Role::User, 2),
            text_blocks_msg(Role::User, 25),
        ];
        assert_legacy_plan(
            &lookback_cut,
            &[(0, 0), (1, 0), (2, 1), (3, 24)],
            3,
            &[(0, 0), (1, 0)],
            Some((2, 1)),
        );

        let no_cacheable_messages = vec![msg_with(
            Role::Assistant,
            ContentKind::Reasoning {
                text: "thinking".into(),
                signature: None,
            },
        )];
        assert_legacy_plan(&no_cacheable_messages, &[], 3, &[], None);
    }

    #[test]
    fn legacy_marker_application_ignores_lookback_bridge() {
        let mut messages = vec![
            text_blocks_msg(Role::User, 1),
            text_blocks_msg(Role::User, 1),
            text_blocks_msg(Role::User, 2),
            text_blocks_msg(Role::User, 25),
        ];
        let candidates = [(0, 0), (1, 0), (2, 1), (3, 24)];
        let plan = plan_cc_marker_targets(&messages, &candidates, 3);
        let bridge = plan.bridge_message.expect("lookback cut has a bridge");
        assert_eq!(plan.message_anchors, vec![(0, 0), (1, 0)]);
        assert_eq!(bridge, (2, 1));

        let applied = apply_cc_marker_anchors(
            &mut messages,
            plan,
            &serde_json::json!({ "type": "ephemeral" }),
        );
        assert_eq!(applied, vec![(0, 0), (1, 0)]);
        assert!(has_cache_marker(&messages[0], 0));
        assert!(has_cache_marker(&messages[1], 0));
        assert!(!has_cache_marker(&messages[bridge.0], bridge.1));
    }

    #[test]
    fn cc_marker_candidate_shapes_do_not_create_bridges() {
        let cases = [
            (vec![text_msg(Role::User, "tail", false)], 1),
            (
                vec![
                    text_msg(Role::User, "m0", true),
                    text_msg(Role::User, "tail", false),
                ],
                2,
            ),
            (
                vec![
                    text_msg(Role::User, "m0", true),
                    text_msg(Role::User, "m1", true),
                    text_msg(Role::User, "tail", false),
                ],
                3,
            ),
            (
                vec![
                    text_msg(Role::User, "m0", true),
                    text_msg(Role::User, "m1", true),
                    text_msg(Role::User, "older tail", false),
                    text_msg(Role::User, "newer tail", false),
                    text_msg(Role::User, "latest tail", false),
                ],
                3,
            ),
        ];

        for (mut messages, expected_candidates) in cases {
            let candidates = cc_marker_candidates(&messages);
            assert_eq!(candidates.len(), expected_candidates);
            let plan = plan_cc_marker_targets(&messages, &candidates, 3);
            assert_eq!(plan.bridge_message, None);
            let expected_anchors = plan.message_anchors;
            let applied = apply_cc_cache_markers(&mut messages, 0, None).unwrap();
            assert_eq!(applied, expected_anchors);
        }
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
