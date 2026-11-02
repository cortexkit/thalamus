use ck_contract_draft::read::Cursor;
use ck_contract_draft::rules::{EditCost, SignedParts};
use ck_contract_draft::setup::ModelRef;
use ck_contract_draft::view::AppliedView;

use super::{request, rules, Session};
use crate::neutral::rides::DETECTS;

fn model(provider: &str, name: &str) -> ModelRef {
    ModelRef {
        provider: provider.into(),
        model: name.into(),
        variant: None,
        service_tier: None,
    }
}

#[test]
fn signed_parts_are_bound_only_on_the_anthropic_families_the_contract_names() {
    for (provider, name, bound) in [
        ("anthropic", "claude-opus-5-5", true),
        ("anthropic", "claude-sonnet-5-5-20261001", true),
        ("anthropic", "claude-fable-5-1", true),
        ("anthropic", "claude-haiku-5-5", true),
        ("anthropic", "claude-sonnet-5", false),
        ("google", "gemini-3-pro", false),
        ("openai", "gpt-6.1", false),
    ] {
        let rules = rules(&model(provider, name));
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
        context_window: 1_000_000,
        output_reserve: 32_000,
    };
    let view = AppliedView {
        version: 3,
        checksum: "c".into(),
    };
    let newest = Cursor {
        ordinal: 9,
        mid: "m9".into(),
        digest: "d".into(),
    };
    let setup = request(&session, Some(view.clone()), Some(newest.clone()), 42);
    assert_eq!(setup.preset, "head");
    assert_eq!(
        (setup.context_window, setup.output_reserve),
        (1_000_000, 32_000)
    );
    assert_eq!(setup.rules.signed_parts, SignedParts::Bound);
    assert_eq!(setup.detects, DETECTS);
    assert_eq!(
        (setup.applied_view, setup.newest, setup.now),
        (Some(view), Some(newest), 42)
    );
}
