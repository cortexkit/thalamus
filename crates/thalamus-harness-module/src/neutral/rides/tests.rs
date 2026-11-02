use ck_contract_draft::ride::RideCause;
use ck_contract_draft::setup::ModelRef;

use super::{ride, Before, Ride, COLD_DEADLINE_MS, DEADLINE_MS};

const MINUTE: u64 = 60_000;

fn model(name: &str) -> ModelRef {
    ModelRef {
        provider: "anthropic".into(),
        model: name.into(),
        variant: None,
        service_tier: None,
    }
}

/// A warm session's next request: sent a minute ago, same model and surface, fits.
fn warm<'a>(now: &'a ModelRef, previous: &'a ModelRef) -> Before<'a> {
    Before {
        now_ms: 10 * MINUTE,
        last_sent_ms: Some(9 * MINUTE),
        cache_ttl_ms: 5 * MINUTE,
        model: now,
        previous_model: Some(previous),
        surface: "s1",
        previous_surface: Some("s1"),
        account_changed: false,
        request_tokens: 100_000,
        usable_tokens: 968_000,
    }
}

#[test]
fn a_warm_request_that_fits_rides_for_nothing() {
    let opus = model("claude-opus-5-5");
    assert_eq!(ride(&warm(&opus, &opus)), None);
    let first = Before {
        last_sent_ms: None,
        previous_model: None,
        previous_surface: None,
        ..warm(&opus, &opus)
    };
    assert_eq!(
        ride(&first),
        None,
        "a session's first request has no cache to lose"
    );
}

#[test]
fn every_cause_that_applies_is_named_once() {
    let opus = model("claude-opus-5-5");
    let sonnet = model("claude-sonnet-5-5");
    let before = Before {
        now_ms: 20 * MINUTE,
        previous_surface: Some("s0"),
        account_changed: true,
        request_tokens: 990_000,
        ..warm(&sonnet, &opus)
    };
    assert_eq!(
        ride(&before),
        Some(Ride {
            causes: vec![
                RideCause::CacheExpired,
                RideCause::ModelChange,
                RideCause::AccountChange,
                RideCause::SurfaceChange,
                RideCause::OverLimit,
            ],
            deadline_ms: DEADLINE_MS,
            request_tokens: Some(990_000),
        })
    );
}

#[test]
fn an_unknown_last_request_counts_as_a_cold_cache_with_a_long_deadline() {
    let opus = model("claude-opus-5-5");
    let restarted = Before {
        last_sent_ms: None,
        ..warm(&opus, &opus)
    };
    assert_eq!(
        ride(&restarted),
        Some(Ride {
            causes: vec![RideCause::CacheExpired],
            deadline_ms: COLD_DEADLINE_MS,
            request_tokens: None,
        })
    );
}

#[test]
fn a_tier_alone_is_not_a_model_change() {
    let opus = model("claude-opus-5-5");
    let priority = ModelRef {
        service_tier: Some("priority".into()),
        ..model("claude-opus-5-5")
    };
    assert_eq!(ride(&warm(&priority, &opus)), None);
}
