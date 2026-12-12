use crate::routing::{tests::Fake, Relay};
use serde_json::json;

#[tokio::test]
async fn health_reports_live_routing_relay_counters_without_changing_readiness() {
    let f = crate::runner::stand_in::fixture();
    let health = crate::health::Health::default();
    health.runner(&f.runner);
    let before = health.report();
    assert!(before.2.get("routing_relay").is_none());
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay.clone());
    assert_eq!(
        health.report().2["routing_relay"]["account_for"]["total"],
        0
    );
    *fake.module.lock().unwrap() = None;
    relay
        .account_for("s", "r", "anthropic", "opus", None, || 100)
        .await;
    let after = health.report();
    assert_eq!(after.0, before.0);
    assert_eq!(after.1, before.1);
    assert_eq!(
        after.2["routing_relay"]["account_for"],
        json!({
            "total":1,"chosen":0,"hold":0,"no_router":1,"refused":0,"unavailable":0,"timeout":0,"malformed":0,
        })
    );
    assert_eq!(after.2["routing_relay"]["reports"]["total"], 0);
    assert_eq!(after.2["routing_relay"]["observations"]["total"], 0);
}
