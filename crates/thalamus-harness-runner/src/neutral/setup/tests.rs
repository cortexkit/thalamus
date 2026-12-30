use cortexkit_role_compaction::read::Cursor;
use cortexkit_role_compaction::ride::RideCause;
use cortexkit_role_compaction::rules::{EditCost, SignedParts};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::AppliedView;

use super::{request, rules, Session};
use crate::neutral::rides::DETECTS;

fn model(provider: &str, name: &str) -> ModelRef {
    ModelRef::new(provider, name)
}

#[test]
fn signed_parts_are_bound_only_on_the_anthropic_families_the_contract_names() {
    for (provider, name, bound) in [
        ("anthropic", "claude-opus-5-5", true),
        ("anthropic", "claude-sonnet-5-5-20261001", true),
        ("anthropic", "claude-fable-5-1", true),
        ("anthropic", "claude-haiku-5-5", true),
        // Released 9 Nov 2026; Anthropic checks the signed-thinking prefix on every
        // account for these, so a view that edits before signed thinking is a 400.
        ("anthropic", "claude-fable-5-2", true),
        ("anthropic", "claude-mythos-5-1", true),
        ("anthropic", "claude-mythos-5-2", true),
        ("anthropic", "claude-sonnet-5", false),
        ("google", "gemini-3-pro", false),
        ("openai", "gpt-6.1", false),
    ] {
        let rules = rules(&model(provider, name).model, None);
        let expected = if bound {
            SignedParts::Bound
        } else {
            SignedParts::None
        };
        assert_eq!(rules.signed_parts, expected, "{provider}/{name}");
        assert_eq!(rules.history_edit_cost, EditCost::Suffix);
    }
}

#[test]
fn setup_carries_limits_rules_detected_causes_view_and_newest_entry() {
    let opus = model("anthropic", "claude-opus-5-5");
    let session = Session {
        preset: "head",
        model: &opus,
        preserved_reasoning: None,
        context_window: 1_000_000,
        output_reserve: 32_000,
        detects_cache_expiry: false,
        detects_account_change: false,
        child_harness: None,
        host_can_compact: false,
        signed_floor: None,
    };
    let view = AppliedView::new(3, "c");
    let newest = Cursor::new(9, "m9", "d");
    let setup = request(&session, Some(view.clone()), Some(newest.clone()), 42);
    assert_eq!(setup.preset, "head");
    assert_eq!(
        (setup.context_window, setup.output_reserve),
        (1_000_000, 32_000)
    );
    // The page ceilings the runner's reads apply, and no bound it doesn't apply.
    assert_eq!(
        serde_json::to_value(&setup).unwrap()["limits"],
        serde_json::json!({"page": {"max_entries": 512, "max_bytes": 1_048_576}})
    );
    assert_eq!(setup.rules.signed_parts, SignedParts::Bound);
    assert_eq!(setup.detects, DETECTS);
    assert_eq!(
        (setup.applied_view, setup.newest, setup.now),
        (Some(view), Some(newest), 42)
    );
    // A session whose clock can prove its cache expired lists `cache_expired` too.
    let proving = Session {
        detects_cache_expiry: true,
        detects_account_change: false,
        ..session
    };
    let setup = request(&proving, None, None, 42);
    assert_eq!(setup.detects[0], RideCause::CacheExpired);
    assert_eq!(setup.detects[1..], DETECTS);
}

/// Setup names a harness for the provider's child sessions only when the runner gives one
/// (W5.1 `child_harness`), and then exactly that one. Absent, the children run on the
/// session's own harness.
#[test]
fn setup_names_the_child_harness_only_when_it_has_one() {
    let opus = model("anthropic", "claude-opus-5-5");
    let session = Session {
        preset: "head",
        model: &opus,
        preserved_reasoning: None,
        context_window: 1_000_000,
        output_reserve: 32_000,
        detects_cache_expiry: false,
        detects_account_change: false,
        child_harness: None,
        host_can_compact: false,
        signed_floor: None,
    };
    let own = serde_json::to_value(request(&session, None, None, 42)).unwrap();
    assert!(own.get("child_harness").is_none(), "{own}");
    let elsewhere = Session {
        child_harness: Some("opencode2"),
        host_can_compact: false,
        ..session
    };
    let named = serde_json::to_value(request(&elsewhere, None, None, 42)).unwrap();
    assert_eq!(named["child_harness"], "opencode2", "{named}");
}
