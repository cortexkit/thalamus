use super::*;
use crate::session_events::{PAYER_ROW, ROUTE_FACT};
use async_trait::async_trait;
use sha2::Digest;
use std::sync::{atomic::AtomicBool, Mutex};

#[derive(Default)]
struct FakeBus {
    down: AtomicBool,
    no_ack: AtomicBool,
    sent: Mutex<Vec<Notice>>,
}

#[async_trait]
impl Bus for FakeBus {
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        if self.down.load(Ordering::Relaxed) {
            return Err("bus_down");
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
    enable(&store).unwrap();
    store
}

fn observation(id: &str, kind: &str) -> Value {
    json!({"event_id":id,"admission_id":"admission-1","kind":kind,"run_id":"run-1"})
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
    assert!(!publisher.flush_one(&bus).await);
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
    for _ in 0..3 {
        assert!(publisher.flush_one(&bus).await);
    }
    assert!(!publisher.flush_one(&bus).await);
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
    assert!(!first.flush_one(&bus).await);
    assert_eq!(first.snapshot()["pending"], 1);
    assert_eq!(first.snapshot()["failures"], 1);
    bus.down.store(false, Ordering::Relaxed);
    bus.no_ack.store(true, Ordering::Relaxed);
    assert!(!first.flush_one(&bus).await);
    drop(first);
    drop(store);
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let second = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    bus.no_ack.store(false, Ordering::Relaxed);
    assert!(second.flush_one(&bus).await);
    assert!(!second.flush_one(&bus).await);
    drop(second);
    // Reoffering this observation after routing's RPC outbox discards its delivered
    // row must not queue another bus event.
    store
        .with_conn_fenced(|tx| route(tx, "event-1", "route.account_observe", &params))
        .unwrap();
    let third = Publisher::open(store, ROUTE_FACT).unwrap();
    assert!(!third.flush_one(&bus).await);
    let sent = bus.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
}

#[tokio::test]
async fn fact_rollback_publishes_nothing_and_bad_headers_or_large_bodies_stay_call_only() {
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
    for (id, headers) in [
        ("shape", json!([])),
        ("name", json!({"authorization":"secret"})),
        ("value", json!({"retry-after":"secret with spaces"})),
        ("type", json!({"retry-after":5})),
    ] {
        let mut params = observation(id, "attempt");
        params["headers"] = headers;
        store
            .with_conn_fenced(|tx| route(tx, id, "route.account_observe", &params))
            .unwrap();
    }
    let mut large = observation("large", "attempt");
    large["run_id"] = "x".repeat(4096).into();
    store
        .with_conn_fenced(|tx| route(tx, "large", "route.account_observe", &large))
        .unwrap();
    let bus = FakeBus::default();
    assert!(!publisher.flush_one(&bus).await);
    assert!(bus.sent.lock().unwrap().is_empty());
    assert_eq!(
        publisher.snapshot()["call_only"],
        json!({"header_shape":1,"header_name":1,"header_value":2,"body_too_large":1})
    );
    let safe = json!({"event_id":"safe", "headers":{"retry-after":"1.5","anthropic-ratelimit-unified-reset":"2026-05-01T12:00:00Z","x-ratelimit-remaining-requests":"10"}});
    store
        .with_conn_fenced(|tx| route(tx, "safe", "route.account_observe", &safe))
        .unwrap();
    assert!(publisher.flush_one(&bus).await);
    assert_eq!(
        serde_json::from_str::<Value>(&bus.sent.lock().unwrap()[0].body).unwrap(),
        json!({"op":"route.account_observe","params":safe})
    );
}

fn payer_row() -> crate::payer::report::Row {
    serde_json::from_value(
        json!({"attempt_id":"attempt-1","harness":"opencode","session":"session-1",
        "request_kind":"main","step_ref":"msg-1","provider":"anthropic","model":"claude-sonnet-4-6",
        "auth_selection":"credential-1","account_ref":"account-1","outcome":"completed",
        "usage_json":"{\"cache_write_5m_tokens\":8192,\"cache_write_1h_tokens\":16384}"}),
    )
    .unwrap()
}

#[tokio::test]
async fn payer_rollback_never_leaves_a_bus_event() {
    let temp = tempfile::tempdir().unwrap();
    let (store, high_water) = crate::payer::store::open(&temp.path().join("payer.db")).unwrap();
    store.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER reject_second BEFORE INSERT ON payer_record WHEN NEW.attempt_id='reject' BEGIN SELECT RAISE(ABORT,'rejected'); END;")).unwrap();
    let first = payer_row();
    let second = crate::payer::report::Row {
        attempt_id: "reject".into(),
        ..first.clone()
    };
    assert!(crate::payer::store::insert(&store, &high_water, &[first, second], 100).is_err());
    let publisher = Publisher::open(store.clone(), PAYER_ROW).unwrap();
    let bus = FakeBus::default();
    assert!(!publisher.flush_one(&bus).await);
    assert!(bus.sent.lock().unwrap().is_empty());
    let records = store
        .with_read(|conn| {
            conn.query_row("SELECT count(*) FROM payer_record", [], |r| {
                r.get::<_, u64>(0)
            })
        })
        .unwrap();
    assert_eq!(records, 0);
}

#[tokio::test]
async fn payer_event_is_exact_committed_row_and_bus_failure_never_fails_insert() {
    let temp = tempfile::tempdir().unwrap();
    let (store, high_water) = crate::payer::store::open(&temp.path().join("payer.db")).unwrap();
    store.with_conn_fenced(|tx| {
        tx.execute("UPDATE payer_meta SET value='0123456789abcdef0123456789abcdef' WHERE key='incarnation'", [])?;
        Ok(())
    }).unwrap();
    let publisher = Publisher::open(store.clone(), PAYER_ROW).unwrap();
    let bus = FakeBus::default();
    bus.down.store(true, Ordering::Relaxed);
    let row = payer_row();
    assert_eq!(
        crate::payer::store::insert(&store, &high_water, std::slice::from_ref(&row), 100)
            .unwrap()
            .new,
        1
    );
    assert!(!publisher.flush_one(&bus).await);
    assert_eq!(
        crate::payer::store::insert(&store, &high_water, &[row], 101)
            .unwrap()
            .new,
        0
    );
    drop(publisher);
    let restarted = Publisher::open(store.clone(), PAYER_ROW).unwrap();
    bus.down.store(false, Ordering::Relaxed);
    assert!(restarted.flush_one(&bus).await);
    assert!(!restarted.flush_one(&bus).await);
    let sent = bus.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0].subject("acct1").unwrap(),
        "ck.acct1.event.thalamus-harness.payer_row.v1"
    );
    assert_eq!(sent[0].headers()["Nats-Msg-Id"], "attempt-1");
    let body: Value = serde_json::from_str(&sent[0].body).unwrap();
    let mut expected = store
        .with_read(|conn| {
            conn.query_row("SELECT * FROM payer_record", [], |r| {
                let mut fields = serde_json::Map::new();
                for (index, name) in r.as_ref().column_names().iter().enumerate() {
                    let value = match r.get_ref(index)? {
                        rusqlite::types::ValueRef::Null => Value::Null,
                        rusqlite::types::ValueRef::Integer(n) => n.into(),
                        rusqlite::types::ValueRef::Text(text) => {
                            String::from_utf8(text.to_vec()).unwrap().into()
                        }
                        _ => panic!("payer column has unexpected type"),
                    };
                    fields.insert((*name).into(), value);
                }
                Ok(Value::Object(fields))
            })
        })
        .unwrap();
    expected["incarnation"] = crate::payer::store::incarnation(&store).unwrap().into();
    assert_eq!(body, expected);
    assert_eq!(body["seq"], 1);
    assert_eq!(body["recorded_at_ms"], 100);
    assert_eq!(
        body["incarnation"],
        crate::payer::store::incarnation(&store).unwrap()
    );
    assert_eq!(body["attempt_id"], "attempt-1");
    assert_eq!(body["provider_request_id"], Value::Null);
    assert_eq!(body["usage_json"], payer_row().usage_json.unwrap());
    record_vector("bus-payer-row-v1", "main", &sent[0]);
}

#[tokio::test]
async fn route_event_vector_and_independent_kinds() {
    let store = store("fact-vector");
    let route_publisher = Publisher::open(store.clone(), ROUTE_FACT).unwrap();
    let payer_publisher = Publisher::open(store.clone(), PAYER_ROW).unwrap();
    let params = json!({"event_id":"admission-1:1:attempt","admission_id":"admission-1","kind":"attempt",
        "run_id":"run-1","served_account_id":"account-1","credential_id":"credential-1","attempt_outcome":{"status":"served"}});
    store
        .with_conn_fenced(|tx| {
            route(
                tx,
                "admission-1:1:attempt",
                "route.account_observe",
                &params,
            )?;
            queue(tx, &Notice::fact(PAYER_ROW, "payer-1".into(), "{}".into()))
        })
        .unwrap();
    let down = FakeBus::default();
    down.down.store(true, Ordering::Relaxed);
    assert!(!route_publisher.flush_one(&down).await);
    let up = FakeBus::default();
    assert!(payer_publisher.flush_one(&up).await);
    assert!(route_publisher.flush_one(&up).await);
    let sent = up.sent.lock().unwrap();
    record_vector("bus-route-fact-v1", "typed-success", &sent[1]);
}

fn record_vector(folder: &str, case: &str, notice: &Notice) {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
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
