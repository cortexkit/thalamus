use crate::fact_events::queue;
use crate::fact_events::route;
use crate::fact_events::skipped;
use crate::fact_events::warn_dropped;
use crate::fact_events::warn_skipped;
use crate::fact_events::Delivery;
use crate::fact_events::HOUR_MS;
use crate::fact_events::PENDING_CAP;
use crate::fact_events::PUBLISHED_RETENTION_MS;
use crate::fact_events::*;
use crate::session_events::Bus;
use crate::session_events::Notice;
use crate::session_events::ROUTE_FACT;
use crate::sqlite_integer::{read_u64, sql_i64};
use async_trait::async_trait;
use cortexkit_store::SqliteStore;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::{atomic::AtomicBool, Mutex};
use std::time::Duration;

#[derive(Default)]
struct FakeBus {
    down: AtomicBool,
    no_ack: AtomicBool,
    refuse_id: Mutex<Option<String>>,
    sent: Mutex<Vec<Notice>>,
}

#[async_trait]
impl Bus for FakeBus {
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        if self.down.load(Ordering::Relaxed) {
            return Err("bus_down");
        }
        if self.refuse_id.lock().unwrap().as_ref() == Some(&notice.event_key) {
            return Err("bus_publish");
        }
        self.sent.lock().unwrap().push(notice.clone());
        if self.no_ack.load(Ordering::Relaxed) {
            Err("bus_ack")
        } else {
            Ok(())
        }
    }
}

fn store(label: &str) -> Arc<SqliteStore> {
    let store = crate::routing::tests::scratch_store(label);
    crate::store_schema::migrate_main(&store).unwrap();
    store
}

fn observation(id: &str, kind: &str) -> Value {
    json!({"event_id":id,"admission_id":"admission-1","kind":kind,"run_id":"run-1"})
}

#[tokio::test]
async fn send_state_publishers_discover_new_kinds_without_blocking_other_streams() {
    let store = store("send-discovery");
    let health = Arc::new(crate::health::Health::default());
    let bus = Arc::new(FakeBus::default());
    *bus.refuse_id.lock().unwrap() = Some("stuck".into());
    start_send_publishers(store.clone(), bus.clone(), &health);
    // Discovery is already running when these senders first appear, as on a live start.
    tokio::task::yield_now().await;
    store
        .with_conn_fenced(|tx| {
            for (kind, id) in [
                ("send_state.no-consumer", "stuck"),
                ("send_state.new-reader", "accepted"),
            ] {
                queue(
                    tx,
                    &Notice::fact(
                        kind,
                        id.into(),
                        r#"{"send_id":"id","seq":1,"session_ref":"s","state":"pending","v":1}"#
                            .into(),
                    ),
                )?;
            }
            skipped(tx, "send_state.oversize-only", "body_too_large")?;
            route(
                tx,
                "route-ok",
                "route.account_observe",
                &observation("route-ok", "attempt"),
            )
        })
        .unwrap();
    let route = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    assert!(route.flush_batch(bus.as_ref()).await);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (_, _, metrics) = health.report();
            if metrics["components"]["send_state.new-reader"]["published"] == 1
                && metrics["components"]["send_state.no-consumer"]["failures"]
                    .as_u64()
                    .is_some_and(|n| n > 0)
                && metrics["components"]["send_state.oversize-only"]["call_only"]["body_too_large"]
                    == 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a missing consumer must not prevent another sender's publication");
    let sent = bus.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().any(|n| n.event_key == "accepted"));
    assert!(sent.iter().any(|n| n.event_key == "route-ok"));
    let skipped = Arc::new(Mutex::new(BTreeMap::new()));
    assert_eq!(
        warn_skipped(&store, "send_state.oversize-only", &skipped, 1).unwrap(),
        1
    );
    assert_eq!(
        warn_skipped(&store, "send_state.oversize-only", &skipped, 2).unwrap(),
        0
    );
}

#[tokio::test]
async fn bus_failure_is_counted_without_degrading_health() {
    let store = store("fact-health");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let health = crate::health::Health::default();
    health.storage(None);
    health.connected(true);
    health.fact_events(publisher.clone());
    store
        .with_conn_fenced(|tx| {
            route(
                tx,
                "event-health",
                "route.account_observe",
                &observation("event-health", "attempt"),
            )
        })
        .unwrap();
    let bus = FakeBus::default();
    bus.down.store(true, Ordering::Relaxed);
    assert!(!publisher.flush_batch(&bus).await);
    let (status, reason, metrics) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
    assert_eq!(reason, None);
    assert_eq!(metrics["components"]["route_fact"]["failures"], 1);
    assert_eq!(metrics["components"]["route_fact"]["pending"], 1);
}

#[tokio::test]
async fn fact_event_ids_are_unique_per_observation_not_admission() {
    let store = store("fact-ids");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    for (id, kind) in [
        ("admission-1:handed:admission_started", "admission_started"),
        ("admission-1:1:attempt", "attempt"),
        ("admission-1:end:run_finished", "run_finished"),
    ] {
        store
            .with_conn_fenced(|tx| route(tx, id, "route.account_observe", &observation(id, kind)))
            .unwrap();
    }
    let bus = FakeBus::default();
    assert!(publisher.flush_batch(&bus).await);
    assert!(!publisher.flush_batch(&bus).await);
    let sent = bus.sent.lock().unwrap();
    let ids: std::collections::BTreeSet<_> = sent
        .iter()
        .map(|n| n.headers()["Nats-Msg-Id"].clone())
        .collect();
    assert_eq!(ids.len(), 3);
    for notice in sent.iter() {
        let body: Value = serde_json::from_str(&notice.body).unwrap();
        assert_eq!(notice.headers()["Nats-Msg-Id"], body["params"]["event_id"]);
        assert_eq!(
            notice.subject("acct1").unwrap(),
            "ck.acct1.event.thalamus-harness.route_fact.v1"
        );
        assert_eq!(notice.headers().len(), 2);
        assert_eq!(
            notice.headers()["Ck-Content-Digest"],
            format!("{:x}", sha2::Sha256::digest(notice.body.as_bytes()))
        );
    }
}

#[tokio::test]
async fn fact_outbox_survives_restart_until_ack_and_replays_once() {
    let temp = tempfile::tempdir().unwrap();
    let descriptor = cortexkit_store::StorageDescriptor {
        module_id: "fact-restart".into(),
        storage_namespace: "fact-restart".into(),
        isolation: cortexkit_store::Isolation::Module,
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: temp.path().join("store.db").display().to_string(),
        },
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let params = observation("event-1", "attempt");
    let first = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let bus = FakeBus::default();
    bus.down.store(true, Ordering::Relaxed);
    store
        .with_conn_fenced(|tx| route(tx, "event-1", "route.account_observe", &params))
        .unwrap();
    assert!(!first.flush_batch(&bus).await);
    assert_eq!(first.snapshot()["pending"], 1);
    assert_eq!(first.snapshot()["failures"], 1);
    bus.down.store(false, Ordering::Relaxed);
    bus.no_ack.store(true, Ordering::Relaxed);
    assert!(!first.flush_batch(&bus).await);
    drop(first);
    drop(store);
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let second = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    bus.no_ack.store(false, Ordering::Relaxed);
    assert!(second.flush_batch(&bus).await);
    assert!(!second.flush_batch(&bus).await);
    drop(second);
    // Reoffering this observation after routing's RPC outbox discards its delivered
    // row must not queue another bus event.
    store
        .with_conn_fenced(|tx| route(tx, "event-1", "route.account_observe", &params))
        .unwrap();
    let third = Publisher::open(store, ROUTE_FACT).unwrap();
    assert!(!third.flush_batch(&bus).await);
    let sent = bus.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
}

#[tokio::test]
async fn routing_delivery_reports_acknowledgements_and_failures_for_the_exact_fact() {
    let store = store("fact-delivery");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    publisher.set_running_for_test(true);
    for id in ["first", "second"] {
        store
            .with_conn_fenced(|tx| {
                route(tx, id, "route.account_observe", &observation(id, "attempt"))
            })
            .unwrap();
    }
    assert_eq!(
        publisher.delivery("missing").unwrap(),
        Delivery::Unavailable
    );
    assert_eq!(publisher.delivery("first").unwrap(), Delivery::Pending);
    assert_eq!(publisher.delivery("second").unwrap(), Delivery::Pending);
    let bus = FakeBus::default();
    *bus.refuse_id.lock().unwrap() = Some("second".into());
    assert!(publisher.flush_batch(&bus).await);
    assert_eq!(publisher.delivery("first").unwrap(), Delivery::Acknowledged);
    assert_eq!(publisher.delivery("second").unwrap(), Delivery::Unavailable);
    *bus.refuse_id.lock().unwrap() = None;
    assert!(publisher.flush_batch(&bus).await);
    publisher.set_running_for_test(false);
    assert_eq!(
        publisher.delivery("second").unwrap(),
        Delivery::Acknowledged
    );
    let reopened = Publisher::open(store, ROUTE_FACT).unwrap();
    assert_eq!(reopened.delivery("first").unwrap(), Delivery::Acknowledged);
}

#[tokio::test]
async fn fact_rollback_publishes_nothing_and_header_shape_or_large_bodies_stay_call_only() {
    let store = store("fact-refusals");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let rolled_back = store.with_conn_fenced(|tx| {
        route(
            tx,
            "rollback",
            "route.account_observe",
            &observation("rollback", "attempt"),
        )?;
        Err::<(), _>(rusqlite::Error::InvalidQuery)
    });
    assert!(rolled_back.is_err());
    let mut malformed = observation("shape", "attempt");
    malformed["headers"] = json!([]);
    store
        .with_conn_fenced(|tx| route(tx, "shape", "route.account_observe", &malformed))
        .unwrap();
    let mut large = observation("large", "attempt");
    large["run_id"] = "x".repeat(4096).into();
    store
        .with_conn_fenced(|tx| route(tx, "large", "route.account_observe", &large))
        .unwrap();
    let bus = FakeBus::default();
    assert!(!publisher.flush_batch(&bus).await);
    assert!(bus.sent.lock().unwrap().is_empty());
    assert_eq!(
        publisher.snapshot()["call_only"],
        json!({"header_shape":1,"body_too_large":1})
    );
    let safe = json!({"event_id":"safe", "headers":{"anthropic-ratelimit-unified-5h-utilization":"0.42","anthropic-ratelimit-unified-5h-reset":"1794801910"}});
    store
        .with_conn_fenced(|tx| route(tx, "safe", "route.account_observe", &safe))
        .unwrap();
    assert!(publisher.flush_batch(&bus).await);
    assert_eq!(
        serde_json::from_str::<Value>(&bus.sent.lock().unwrap()[0].body).unwrap(),
        json!({"op":"route.account_observe","params":safe})
    );
}

#[tokio::test]
async fn route_preserves_missing_headers_and_future_decimal_anthropic_readings() {
    let store = store("fact-header-allowlist");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let no_headers = observation("no-headers", "attempt");
    let future_headers = json!({"event_id":"future", "headers": {
        "anthropic-ratelimit-future-limit":"123.5", "unrelated":"123.5"
    }});
    store
        .with_conn_fenced(|tx| {
            route(tx, "no-headers", "route.account_observe", &no_headers)?;
            route(tx, "future", "route.account_observe", &future_headers)
        })
        .unwrap();
    let bus = FakeBus::default();
    assert!(publisher.flush_batch(&bus).await);
    let sent = bus.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(&sent[0].body).unwrap(),
        json!({
            "op":"route.account_observe", "params":no_headers
        })
    );
    assert_eq!(
        serde_json::from_str::<Value>(&sent[1].body).unwrap(),
        json!({
            "op":"route.account_observe", "params": {
                "event_id":"future", "headers":{"anthropic-ratelimit-future-limit":"123.5"}
            }
        })
    );
    assert_eq!(publisher.snapshot()["call_only"], json!({}));
}

#[tokio::test]
async fn route_event_vector_survives_bus_failure() {
    let store = store("fact-vector");
    let route_publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let params = json!({"event_id":"admission-1:1:attempt","admission_id":"admission-1","kind":"attempt",
        "run_id":"run-1","served_account_id":"account-1","credential_id":"credential-1","attempt_outcome":{"status":"served"}});
    store
        .with_conn_fenced(|tx| {
            route(
                tx,
                "admission-1:1:attempt",
                "route.account_observe",
                &params,
            )
        })
        .unwrap();
    let down = FakeBus::default();
    down.down.store(true, Ordering::Relaxed);
    assert!(!route_publisher.flush_batch(&down).await);
    let up = FakeBus::default();
    assert!(route_publisher.flush_batch(&up).await);
    let sent = up.sent.lock().unwrap();
    record_vector("bus-route-fact-v1", "typed-success", &sent[0]);
}

fn queue_rows(store: &SqliteStore, kind: &str, start: usize, count: usize) {
    store
        .with_conn_fenced(|tx| {
            for i in start..start + count {
                queue(tx, &Notice::fact(kind, format!("row-{i}"), "{}".into()))?;
            }
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn batches_stop_at_failure_commit_earlier_acks_and_publish_at_most_64() {
    let store = store("fact-batches");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    queue_rows(&store, ROUTE_FACT, 0, 70);
    let bus = FakeBus::default();
    *bus.refuse_id.lock().unwrap() = Some("row-3".into());
    assert!(publisher.flush_batch(&bus).await);
    assert_eq!(bus.sent.lock().unwrap().len(), 3);
    assert_eq!(publisher.snapshot()["pending"], 67);
    assert_eq!(publisher.snapshot()["published"], 3);
    assert_eq!(publisher.snapshot()["failures"], 1);
    let acked: u64 = store.with_read(|conn|conn.query_row(
        "SELECT count(*) FROM harness_fact_outbox WHERE published=1 AND published_at_ms IS NOT NULL",[],|r|read_u64(r, 0))).unwrap();
    assert_eq!(acked, 3);
    *bus.refuse_id.lock().unwrap() = None;
    assert!(publisher.flush_batch(&bus).await);
    assert_eq!(publisher.snapshot()["published"], 67);
    assert_eq!(publisher.snapshot()["pending"], 3);
    assert_eq!(bus.sent.lock().unwrap()[3].event_key, "row-3");
    assert!(publisher.flush_batch(&bus).await);
    assert_eq!(publisher.snapshot()["pending"], 0);
    assert_eq!(bus.sent.lock().unwrap().len(), 70);
}

#[tokio::test]
async fn all_acknowledgements_in_a_batch_share_one_transaction() {
    let store = store("fact-ack-transaction");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    queue_rows(&store, ROUTE_FACT, 0, 3);
    store.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER reject_ack BEFORE UPDATE ON harness_fact_outbox WHEN NEW.event_id='row-1' AND NEW.published=1 BEGIN SELECT RAISE(ABORT,'rejected'); END;")).unwrap();
    let bus = FakeBus::default();
    assert!(!publisher.flush_batch(&bus).await);
    assert_eq!(bus.sent.lock().unwrap().len(), 3);
    assert_eq!(publisher.snapshot()["pending"], 3);
    let marked: u64 = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_fact_outbox WHERE published=1",
                [],
                |r| read_u64(r, 0),
            )
        })
        .unwrap();
    assert_eq!(
        marked, 0,
        "failure on the second mark must roll back the first mark too"
    );
    store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_ack"))
        .unwrap();
    assert!(publisher.flush_batch(&bus).await);
    assert_eq!(publisher.snapshot()["pending"], 0);
}

#[tokio::test]
async fn published_keys_expire_after_24_hours_on_hourly_maintenance_only() {
    let store = store("fact-retention");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    queue_rows(&store, ROUTE_FACT, 0, 2);
    let bus = FakeBus::default();
    assert!(publisher.flush_batch(&bus).await);
    queue_rows(&store, ROUTE_FACT, 2, 1);
    let now = 30 * HOUR_MS;
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_fact_outbox SET published_at_ms=?1 WHERE event_id='row-0'",
                [sql_i64(now - PUBLISHED_RETENTION_MS - 1)?],
            )?;
            tx.execute(
                "UPDATE harness_fact_outbox SET published_at_ms=?1 WHERE event_id='row-1'",
                [sql_i64(now - PUBLISHED_RETENTION_MS)?],
            )?;
            Ok(())
        })
        .unwrap();
    publisher.last_prune_ms.store(0, Ordering::Relaxed);
    publisher.prune(now).await.unwrap();
    let ids = || {
        store
            .with_read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT event_id FROM harness_fact_outbox ORDER BY seq")?;
                let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    assert_eq!(ids(), vec!["row-1", "row-2"]);
    publisher.prune(now + HOUR_MS - 1).await.unwrap();
    assert_eq!(ids(), vec!["row-1", "row-2"]);
    publisher.prune(now + HOUR_MS).await.unwrap();
    assert_eq!(ids(), vec!["row-2"]);
    assert_eq!(publisher.snapshot()["pending"], 1);
    queue_rows(&store, ROUTE_FACT, 0, 1);
    assert!(publisher.flush_batch(&bus).await);
    assert_eq!(publisher.snapshot()["pending"], 0);
    assert_eq!(
        bus.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|n| n.event_key == "row-0")
            .count(),
        2
    );
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Self;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[test]
fn skipped_facts_keep_durable_counts_and_warn_once_per_reason_per_hour() {
    let store = store("fact-skip-warnings");
    let publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(logs.clone())
        .finish();
    let large = json!({"event_id":"large", "run_id":"x".repeat(4096)});
    let warn = |at| warn_skipped(&store, ROUTE_FACT, &publisher.skip_warnings, at).unwrap();
    let output = || String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    tracing::subscriber::with_default(subscriber, || {
        let rollback = store.with_conn_fenced(|tx| {
            route(tx, "rollback", "route.account_observe", &large)?;
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(rollback.is_err());
        assert_eq!(warn(HOUR_MS), 0);
        for (id, at) in [("large-1", HOUR_MS), ("large-2", HOUR_MS + 1)] {
            store
                .with_conn_fenced(|tx| route(tx, id, "route.account_observe", &large))
                .unwrap();
            warn(at);
        }
        assert_eq!(
            publisher.snapshot()["call_only"],
            json!({"body_too_large":2})
        );
        assert_eq!(publisher.snapshot()["pending"], 0);
        assert_eq!(
            output()
                .matches("routing facts kept on the direct call only")
                .count(),
            1
        );
        assert!(output().contains("count=1"));
        assert!(output().contains("reason=\"body_too_large\""));
        assert_eq!(warn(2 * HOUR_MS - 1), 0);
        assert_eq!(warn(2 * HOUR_MS), 1);
        assert!(output().contains("count=2"));
        assert_eq!(warn(3 * HOUR_MS), 0);
        store
            .with_conn_fenced(|tx| {
                route(tx, "shape", "route.account_observe", &json!({"headers":[]}))
            })
            .unwrap();
        assert_eq!(warn(2 * HOUR_MS + 1), 1, "each reason has its own hour");
    });
    assert_eq!(
        output()
            .matches("routing facts kept on the direct call only")
            .count(),
        3
    );
    let reopened = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    assert_eq!(
        reopened.snapshot()["call_only"],
        json!({"body_too_large":2, "header_shape":1})
    );
    assert_eq!(
        warn_skipped(&store, ROUTE_FACT, &reopened.skip_warnings, HOUR_MS).unwrap(),
        2
    );
}

#[test]
fn pending_is_capped_per_kind_with_persistent_drop_counts_and_hourly_warnings() {
    let store = store("fact-cap");
    let route_publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(logs.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        store
            .with_conn_fenced(|tx| {
                for i in 0..=PENDING_CAP {
                    queue(
                        tx,
                        &Notice::fact(ROUTE_FACT, format!("row-{i}"), "{}".into()),
                    )?;
                }
                Ok(())
            })
            .unwrap();
        assert!(warn_dropped(&store, ROUTE_FACT, HOUR_MS).unwrap());
        store
            .with_conn_fenced(|tx| {
                queue(tx, &Notice::fact(ROUTE_FACT, "extra-1".into(), "{}".into()))
            })
            .unwrap();
        assert!(!warn_dropped(&store, ROUTE_FACT, HOUR_MS + 1).unwrap());
        store
            .with_conn_fenced(|tx| {
                queue(tx, &Notice::fact(ROUTE_FACT, "extra-2".into(), "{}".into()))?;
                route(
                    tx,
                    "unsafe",
                    "route.account_observe",
                    &json!({"headers":[]}),
                )
            })
            .unwrap();
        assert!(warn_dropped(&store, ROUTE_FACT, 2 * HOUR_MS).unwrap());
        assert!(!warn_dropped(&store, ROUTE_FACT, 3 * HOUR_MS).unwrap());
        let rollback = store.with_conn_fenced(|tx| {
            queue(
                tx,
                &Notice::fact(ROUTE_FACT, "rollback".into(), "{}".into()),
            )?;
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(rollback.is_err());
        assert!(!warn_dropped(&store, ROUTE_FACT, 3 * HOUR_MS).unwrap());
    });
    let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert_eq!(output.matches("oldest stream copies dropped").count(), 2);
    assert_eq!(route_publisher.snapshot()["pending"], 50_000);
    assert_eq!(route_publisher.snapshot()["dropped"], 3);
    assert_eq!(
        route_publisher.snapshot()["call_only"],
        json!({"header_shape":1})
    );
    let oldest: String = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT event_id FROM harness_fact_outbox WHERE event_name=?1 ORDER BY seq LIMIT 1",
                [ROUTE_FACT],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(oldest, "row-3");
    let count: u64 = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_fact_outbox WHERE event_name=?1 AND published=0",
                [ROUTE_FACT],
                |r| read_u64(r, 0),
            )
        })
        .unwrap();
    assert_eq!(count, 50_000);
    let reopened = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    assert_eq!(reopened.snapshot()["dropped"], 3);
    let health = crate::health::Health::default();
    health.storage(None);
    health.connected(true);
    health.fact_events(route_publisher);
    let (status, _, metrics) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
    assert_eq!(metrics["components"][ROUTE_FACT]["pending"], 50_000);
    assert_eq!(metrics["components"][ROUTE_FACT]["dropped"], 3);
    assert_eq!(
        metrics["components"][ROUTE_FACT]["call_only"],
        json!({"header_shape":1})
    );
}

fn record_vector(folder: &str, case: &str, notice: &Notice) {
    let directory = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors")
    .join(folder);
    let bytes = notice.body.as_bytes();
    let hash = format!("{:x}", sha2::Sha256::digest(bytes));
    if std::env::var_os("THALAMUS_WRITE_BUS_FACT_VECTORS").is_some() {
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(format!("{case}.json")), bytes).unwrap();
        std::fs::write(
            directory.join("SHA256SUMS"),
            format!("{hash}  {case}.json\n"),
        )
        .unwrap();
    } else {
        assert_eq!(
            std::fs::read(directory.join(format!("{case}.json"))).unwrap(),
            bytes
        );
        assert_eq!(
            std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
            format!("{hash}  {case}.json\n")
        );
    }
}
