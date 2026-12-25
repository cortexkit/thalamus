//! The runner's fact streams (`thalamus_harness_runner::fact_events`), and the start of the
//! send-state publishers, which report to the module's health.
pub(crate) use thalamus_harness_runner::fact_events::*;

use crate::session_events::Bus;
use cortexkit_store::SqliteStore;
use std::sync::Arc;
use std::time::Duration;

/// Start a publisher for every committed send-state kind, now and as new kinds appear, and
/// report each to `health`. Stops once `health` is dropped.
pub(crate) fn start_send_publishers(
    store: Arc<SqliteStore>,
    bus: Arc<dyn Bus>,
    health: &Arc<crate::health::Health>,
) {
    let health = Arc::downgrade(health);
    tokio::spawn(async move {
        let mut started = std::collections::BTreeSet::new();
        loop {
            let Some(health) = health.upgrade() else {
                break;
            };
            let read_store = store.clone();
            let kinds = tokio::task::spawn_blocking(move || send_kinds(&read_store)).await;
            match kinds {
                Ok(Ok(kinds)) => {
                    for kind in kinds {
                        if started.contains(&kind) {
                            continue;
                        }
                        match Publisher::open(store.clone(), &kind) {
                            Ok(publisher) => {
                                // Discover committed kinds, not readers. A sender without a
                                // bus consumer retries independently of every other stream.
                                publisher.start(bus.clone());
                                health.fact_events(publisher);
                                started.insert(kind);
                            }
                            Err(error) => {
                                tracing::warn!(target: "fact_events", %kind, %error, "send-state publisher unavailable")
                            }
                        }
                    }
                }
                result => {
                    tracing::warn!(target: "fact_events", ?result, "send-state discovery unavailable")
                }
            }
            drop(health);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}
