use cortexkit_role_compaction::ride::RideCause;
use cortexkit_role_compaction::setup::ModelRef;

use super::{ride, Before, Refused, Ride, ThinkingMode, DEADLINE_MS};

const MINUTE: u64 = 60_000;

fn model(name: &str) -> ModelRef {
    ModelRef::new("anthropic", name)
}

/// A session's next request: same model and surface, and it fits.
fn warm<'a>(now: &'a ModelRef, previous: &'a ModelRef) -> Before<'a> {
    Before {
        now_ms: 10 * MINUTE,
        cache_expired: false,
        model: now,
        previous_model: Some(previous),
        thinking_modes: None,
        effort_change_cache: None,
        surface: "s1",
        previous_surface: Some("s1"),
        account_changed: false,
        request_tokens: 100_000,
        usable_tokens: 968_000,
        refused: None,
        replanned: false,
    }
}

fn effort(cache: Option<bool>) -> Option<Ride> {
    effort_between(Some("high"), "low", cache)
}

fn effort_between(
    previous_level: Option<&str>,
    next_level: &str,
    cache: Option<bool>,
) -> Option<Ride> {
    let mut previous = model("claude-opus-5-5");
    previous.variant = previous_level.map(str::to_owned);
    let mut next = previous.clone();
    next.variant = Some(next_level.into());
    ride(&Before {
        effort_change_cache: cache,
        thinking_modes: Some((
            ThinkingMode::from_level(previous_level),
            ThinkingMode::from_level(Some(next_level)),
        )),
        ..warm(&next, &previous)
    })
}

#[test]
fn effort_change_rides_when_the_fact_is_false() {
    assert_eq!(
        effort(Some(false)).unwrap().causes,
        [RideCause::EffortChange]
    );
}

#[test]
fn effort_change_rides_when_the_fact_is_absent() {
    assert_eq!(effort(None).unwrap().causes, [RideCause::EffortChange]);
}

#[test]
fn effort_change_keeps_the_cache_when_the_fact_is_true() {
    assert_eq!(effort(Some(true)), None);
}

#[test]
fn default_effort_to_low_rides_even_when_the_fact_is_true() {
    for previous in [Some("default"), Some("none"), Some("off"), None] {
        let ride = effort_between(previous, "low", Some(true));
        assert_eq!(
            ride.map(|ride| ride.causes),
            Some(vec![RideCause::EffortChange]),
            "changing from {previous:?} enables thinking",
        );
    }
}

#[test]
fn a_thinking_mode_change_loses_the_cache_even_without_an_effort_change() {
    let model = model("claude-opus-5-5");
    let before = Before {
        effort_change_cache: Some(true),
        thinking_modes: Some((ThinkingMode::Enabled, ThinkingMode::Adaptive)),
        ..warm(&model, &model)
    };
    assert_eq!(ride(&before).unwrap().causes, [RideCause::EffortChange]);
}

#[test]
fn switching_models_with_a_new_effort_still_rides_only_model_change() {
    let mut previous = model("claude-opus-5-5");
    previous.variant = Some("low".into());
    let mut next = model("claude-sonnet-5-5");
    next.variant = Some("high".into());
    assert_eq!(
        ride(&warm(&next, &previous)).unwrap().causes,
        [RideCause::ModelChange]
    );
}

#[test]
fn a_warm_request_that_fits_rides_for_nothing() {
    let opus = model("claude-opus-5-5");
    assert_eq!(ride(&warm(&opus, &opus)), None);
    let first = Before {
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
        refused: Some(Refused {
            request_tokens: Some(213_456),
        }),
        ..warm(&sonnet, &opus)
    };
    assert_eq!(
        ride(&before),
        Some(Ride {
            causes: vec![
                RideCause::ModelChange,
                RideCause::AccountChange,
                RideCause::SurfaceChange,
                RideCause::OverLimit,
            ],
            deadline_ms: DEADLINE_MS,
            request_tokens: Some(213_456),
        })
    );
}

/// The runner's estimate decides nothing (compaction contract RD4): a request it
/// estimates over the usable window rides for no cause of its own.
#[test]
fn an_estimate_over_the_window_is_no_ride_cause() {
    let opus = model("claude-opus-5-5");
    let over = Before {
        request_tokens: 2_000_000,
        ..warm(&opus, &opus)
    };
    assert_eq!(ride(&over), None);
}

/// A request that rides on a model provider's length refusal rides `over_limit` with the
/// provider's count, and with no count when the provider stated none: never the
/// runner's estimate in its place.
#[test]
fn a_length_refusal_rides_over_limit_with_the_providers_count_only() {
    let opus = model("claude-opus-5-5");
    let counted = Before {
        refused: Some(Refused {
            request_tokens: Some(140_123),
        }),
        ..warm(&opus, &opus)
    };
    assert_eq!(
        ride(&counted),
        Some(Ride {
            causes: vec![RideCause::OverLimit],
            deadline_ms: DEADLINE_MS,
            request_tokens: Some(140_123),
        })
    );
    let uncounted = Before {
        refused: Some(Refused {
            request_tokens: None,
        }),
        ..warm(&opus, &opus)
    };
    assert_eq!(
        ride(&uncounted),
        Some(Ride {
            causes: vec![RideCause::OverLimit],
            deadline_ms: DEADLINE_MS,
            request_tokens: None,
        })
    );
}

/// The runner never claims the cache expired from its own sense of time: the auth plugin
/// decides how long it lives and may keep it warm, so neither a long idle gap nor a
/// restart is evidence. A step after hours idle, or the first after a restart, rides only
/// for a cause it can see, and the causes every Setup lists leave `cache_expired` out.
#[test]
fn idle_time_and_restarts_are_never_a_ride_cause() {
    let opus = model("claude-opus-5-5");
    let hours_later = Before {
        now_ms: 300 * MINUTE,
        ..warm(&opus, &opus)
    };
    assert_eq!(ride(&hours_later), None);
    let restarted = Before {
        previous_model: None,
        previous_surface: None,
        ..warm(&opus, &opus)
    };
    assert_eq!(ride(&restarted), None);
    assert!(!super::DETECTS.contains(&RideCause::CacheExpired));
    assert_eq!(super::detects(false, false), super::DETECTS);
}

/// A host that names each request's account before its step (Claude Code's gateway) has
/// Setup list `account_change`, after the causes every session lists; no other host does.
#[test]
fn only_a_host_naming_accounts_lists_account_change() {
    assert!(!super::DETECTS.contains(&RideCause::AccountChange));
    let mut listed = super::DETECTS.to_vec();
    listed.push(RideCause::AccountChange);
    assert_eq!(super::detects(false, true), listed);
    listed.insert(0, RideCause::CacheExpired);
    assert_eq!(super::detects(true, true), listed);
}

/// Where the runner's clock proves the cache expired, a step rides with `cache_expired`,
/// first among its causes, and Setup lists it.
#[test]
fn a_proven_expiry_rides_cache_expired() {
    let opus = model("claude-opus-5-5");
    let expired = Before {
        cache_expired: true,
        ..warm(&opus, &opus)
    };
    assert_eq!(
        ride(&expired),
        Some(Ride {
            causes: vec![RideCause::CacheExpired],
            deadline_ms: DEADLINE_MS,
            request_tokens: None,
        })
    );
    let changed = Before {
        previous_surface: Some("s0"),
        ..expired
    };
    assert_eq!(
        ride(&changed).unwrap().causes,
        vec![RideCause::CacheExpired, RideCause::SurfaceChange]
    );
    let mut listed = vec![RideCause::CacheExpired];
    listed.extend(super::DETECTS);
    assert_eq!(super::detects(true, false), listed);
}

#[test]
fn a_tier_alone_is_not_a_model_change() {
    let opus = model("claude-opus-5-5");
    let priority = model("claude-opus-5-5").with_service_tier("priority");
    let standard = opus.clone().with_service_tier("standard");
    for default in [&opus, &standard] {
        assert_eq!(
            ride(&warm(&priority, default)).unwrap().causes,
            [RideCause::TierChange]
        );
        assert_eq!(
            ride(&warm(default, &priority)).unwrap().causes,
            [RideCause::TierChange]
        );
        assert_eq!(ride(&warm(default, &opus)), None);
    }
    assert_eq!(ride(&warm(&priority, &priority)), None);
    let other = model("another");
    assert_eq!(
        ride(&warm(&other, &priority)).unwrap().causes,
        [RideCause::ModelChange, RideCause::TierChange]
    );
    let mut high = priority.clone();
    high.variant = Some("high".into());
    assert_eq!(
        ride(&warm(&high, &opus)).unwrap().causes,
        [RideCause::EffortChange, RideCause::TierChange]
    );
    assert_eq!(
        ride(&Before {
            effort_change_cache: Some(true),
            ..warm(&high, &opus)
        })
        .unwrap()
        .causes,
        [RideCause::TierChange]
    );
}
