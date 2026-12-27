//! What routing hears, and when it is asked, after the computer slept: the wall clock went on, and
//! the clock that the process counts with stood still.
use super::*;

/// Whoever reports a limit writes wall-clock times, and an account is chosen by the wall clock too.
#[tokio::test]
async fn a_usage_limit_after_a_sleep_reaches_routing() {
    for gateway in [false, true] {
        let fake = Fake::new();
        let store = scratch_store("routing-after-sleep");
        let mut outbox = outbox::Outbox::open(store.clone(), None).unwrap();
        outbox.sleep_for_test(3_600_000);
        let relay = Relay::with_outbox(fake.clone(), store, outbox).unwrap();
        let sent = crate::now().0;
        let chosen = relay
            .select("s", "r", "anthropic", "opus", None, None, None, || sent)
            .await;
        relay.record_question("s", "r", Some("q"), &chosen);
        relay.report(
            "s",
            1,
            &json!({"outcome":"served", "account_id":"a", "credential_id":"c",
                "request_id":"q", "started_at_ms":sent}),
        );
        if gateway {
            relay.rate_limited_for(
                "s",
                2,
                &RateLimited {
                    account: Choice {
                        account_id: "a".into(),
                        credential_id: "c".into(),
                        paid_credits: false,
                        method: None,
                        provider: None,
                    },
                    limit_window: Some("five_hour"),
                    pool: None,
                    resets_at: None,
                    headers: BTreeMap::new(),
                },
                Some("q"),
                Some(sent + 1),
                Some(sent + 2),
            );
        } else {
            relay.report(
                "s",
                2,
                &json!({"outcome":"exhausted", "account_id":"a", "credential_id":"c",
                    "window":"5h", "request_id":"q", "started_at_ms":sent + 1,
                    "observed_at_ms":sent + 2}),
            );
        }
        holding(&relay, 0).await;
        let limits = fake
            .observations(1)
            .await
            .iter()
            .filter(|told| told["kind"] == "account_limit_exhausted")
            .count();
        assert_eq!(limits, 1, "gateway={gateway}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_capacity_wait_asks_again_within_a_minute_of_waking() {
    use std::{
        cell::Cell,
        future::{pending, ready},
    };
    let (start, reset) = (10_000, 10_000 + 5 * 3_600_000);
    let relay = Relay::new(Fake::new());
    let clock = Cell::new(start);
    let asked = Cell::new(0);
    let mut wait = std::pin::pin!(relay.wait_for_capacity(
        "s",
        "r",
        || {
            asked.set(asked.get() + 1);
            let mut answer = Selection::of(Admission::Refused("no_route".into()));
            if asked.get() == 1 {
                answer.refused = Some("no_route".into());
                answer.capacity = Some(CapacityRefusal::Full(CapacityPause {
                    since_ms: start,
                    resets_at_ms: reset,
                }));
            }
            ready(answer)
        },
        pending(),
        || true,
        || false,
        || clock.get(),
    ));
    assert!(futures_util::poll!(&mut wait).is_pending());

    clock.set(start + 60_000);
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(futures_util::poll!(&mut wait).is_pending());
    assert_eq!(asked.get(), 1, "the reset isn't due yet");

    // The computer sleeps past the reset.
    clock.set(reset);
    tokio::time::advance(Duration::from_secs(60)).await;
    let answer = tokio::time::timeout(Duration::ZERO, wait)
        .await
        .expect("the wait is over");
    assert!(answer.waited);
    assert_eq!(asked.get(), 2);
}
