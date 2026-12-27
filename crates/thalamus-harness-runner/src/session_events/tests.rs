use super::*;
use crate::sqlite_integer::read_usize;
use subc_protocol::{
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    Principal,
};
use thalamus_harness::{
    contract::*,
    ledger::{HoldLimit, Ledger},
    session_events::{self as contract, Observation, SessionBinding},
};

type Published = (String, BTreeMap<String, String>, String);
#[derive(Default)]
struct FakeBus {
    records: Mutex<Vec<Published>>,
    fail: std::sync::atomic::AtomicBool,
}
#[async_trait]
impl Bus for FakeBus {
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err("bus_outage");
        }
        self.records.lock().unwrap().push((
            notice.subject("acme").unwrap(),
            notice.headers(),
            notice.body.clone(),
        ));
        Ok(())
    }
}

impl Publisher {
    fn observe(
        &self,
        binding: Option<&SessionBinding>,
        scope: Option<crate::management::SessionScope>,
        agent: Option<String>,
        event: &AdapterEvent,
        observed: &Observation,
    ) {
        let Some(binding) = binding else {
            return;
        };
        if let Some(event) = contract::from_adapter_event(binding, event, observed) {
            self.enqueue(Notice::new(&event, agent, scope));
        }
    }
}

pub fn fixture() -> (
    tempfile::TempDir,
    Arc<cortexkit_store::SqliteStore>,
    Arc<Publisher>,
) {
    let root = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&root.path().join("store.db"));
    let publisher = Publisher::open(store.clone(), &crate::session_events::Unreported).unwrap();
    (root, store, publisher)
}
fn scope() -> crate::management::SessionScope {
    crate::management::SessionScope {
        owner: Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_ref: "session".into(),
        epoch: 3,
        project_id: None,
    }
}
pub fn stamp(agent: Option<&str>, flow: Option<&str>) -> ScopeStamp {
    ScopeStamp::new(scope().owner, "other-scope", 4, ScopeKind::Head)
        .with_owner_authorized(true)
        .with_attributes(
            ScopeAttributes::new()
                .with_agent_id(agent.map(str::to_owned))
                .with_flow_id(flow.map(str::to_owned)),
        )
}
pub fn notice() -> Notice {
    let binding = SessionBinding::new(
        crate::MODULE_ID,
        HarnessIdentity::Pi,
        "native-session",
        Some(contract::Scope::new("reserved:prefrontal-core", "session", 3).unwrap()),
    )
    .unwrap();
    let event = AdapterEvent {
        session: SessionId("module-session".into()),
        sequence: 1,
        quality: Quality::Strong,
        source: FactSource::Protocol,
        kind: AdapterEventKind::Idle,
    };
    Notice::new(
        &contract::from_adapter_event(
            &binding,
            &event,
            &Observation {
                at_ms: 42,
                ..Observation::default()
            },
        )
        .unwrap(),
        Some("agent-a".into()),
        Some(scope()),
    )
}
fn request(notice: &Notice) -> Get {
    Get {
        event_key: notice.event_key.clone(),
        event_name: notice.event_name.clone(),
        version: None,
    }
}
pub fn viewer(stamp: Option<&ScopeStamp>) -> Viewer<'_> {
    static PRINCIPAL: std::sync::LazyLock<Principal> =
        std::sync::LazyLock::new(|| Principal::Reserved {
            module_id: "basal".into(),
        });
    Viewer {
        principal: Some(&PRINCIPAL),
        stamp,
    }
}
fn visible(notice: &Notice, stamp: Option<&ScopeStamp>) -> bool {
    store::visible_to(notice, viewer(stamp))
}

#[tokio::test]
async fn fake_bus_publishes_v1_vectors_byte_for_byte() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../thalamus-harness/tests/vectors/session-events-v1.json"
    ))
    .unwrap();
    let (_root, _store, publisher) = fixture();
    let bus = FakeBus::default();
    let mut published = 0;
    for vector in vectors["vectors"].as_array().unwrap() {
        assert_eq!(vector["acct"], "acme", "FakeBus publishes for acme");
        let binding = SessionBinding::new(
            crate::MODULE_ID,
            serde_json::from_value(vector["bind"]["harness"].clone()).unwrap(),
            vector["bind"]["session"].as_str().unwrap(),
            serde_json::from_value(vector["bind"]["scope"].clone()).unwrap(),
        );
        let o = &vector["observation"];
        let observed = Observation {
            at_ms: o["at_ms"].as_u64().unwrap(),
            ended_at_ms: o["ended_at_ms"].as_u64(),
            reconciled_outcome: serde_json::from_value(o["reconciled_outcome"].clone()).unwrap(),
            error_class: serde_json::from_value(o["error_class"].clone()).unwrap(),
            detail: serde_json::from_value(o["detail"].clone()).unwrap(),
        };
        let event = serde_json::from_value(vector["adapter_event"].clone()).unwrap();
        publisher.observe(binding.as_ref(), None, None, &event, &observed);
        publisher.flush_one(&bus).await;
        if let Some(payload) = vector["payload"].as_str() {
            published += 1;
            let records = bus.records.lock().unwrap();
            let (subject, headers, body) = records.last().unwrap();
            assert_eq!(body.as_bytes(), payload.as_bytes(), "{}", vector["name"]);
            assert_eq!(subject, vector["subject"].as_str().unwrap());
            assert_eq!(headers[DIGEST_HEADER], digest(payload.as_bytes()));
            assert_eq!(
                headers["Nats-Msg-Id"],
                format!(
                    "{}:{}:{}",
                    vector["session_ref"].as_str().unwrap(),
                    vector["kind"].as_str().unwrap(),
                    vector["adapter_event"]["sequence"].as_u64().unwrap()
                )
            );
            assert!(!headers.contains_key("agent"));
        }
        assert_eq!(
            bus.records.lock().unwrap().len(),
            published,
            "{}",
            vector["name"]
        );
    }
    assert!(published >= 10);
}

#[test]
fn lifecycle_subjects_follow_the_bus_account_naming_rules() {
    let idle = notice();
    assert!(idle.subject(&"a".repeat(63)).is_ok());
    assert_eq!(
        AccountNames::derive("acme_2").unwrap().streams().event,
        "CK_ACME_2_EVENT"
    );
    let too_long = "a".repeat(64);
    for bad in [
        "", "a.b", "*", ">", "ac me", "acme\n", "Acme", "ac-me", "_acme", &too_long,
    ] {
        assert!(idle.subject(bad).is_err(), "{bad:?} accepted");
        assert!(AccountNames::derive(bad).is_err(), "{bad:?} has a stream");
    }
}

/// A body saved before the module stopped and never confirmed by the bus is published
/// after the next start, under its original key; a confirmed one is not sent again.
#[tokio::test]
async fn a_body_saved_before_a_stop_publishes_after_restart() {
    let (root, store, publisher) = fixture();
    let confirmed = notice();
    let bus = FakeBus::default();
    publisher.enqueue(confirmed.clone());
    publisher.flush_one(&bus).await;
    assert_eq!(bus.records.lock().unwrap().len(), 1);
    // Saved, then the process stops before the bus confirms it.
    let mut lost = notice();
    lost.event_key = format!("{}:host_exited:9", lost.session_ref);
    lost.event_name = "host_exited".into();
    publisher.bodies.save(&lost, crate::now().0).unwrap();
    drop(publisher);

    let restarted = Publisher::open(store, &crate::session_events::Unreported).unwrap();
    // Nothing else enqueues here: the queue holds the replay already, or never will.
    let pending = tokio::time::timeout(Duration::from_secs(1), restarted.pending_for_test(1))
        .await
        .expect("the unconfirmed body was not queued after restart");
    assert_eq!(
        pending
            .iter()
            .map(|n| n.event_key.as_str())
            .collect::<Vec<_>>(),
        [lost.event_key.as_str()]
    );
    let bus = FakeBus::default();
    restarted.flush_one(&bus).await;
    let records = bus.records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1["Nats-Msg-Id"], lost.event_key);
    drop(records);
    drop(root);
}

#[tokio::test]
async fn republish_preserves_key_body_and_digest_header() {
    let (_root, _store, publisher) = fixture();
    let bus = FakeBus::default();
    let original = notice();
    publisher.enqueue(original.clone());
    publisher.flush_one(&bus).await;
    let mut again = original.clone();
    again.body.push(' ');
    again.digest = digest(again.body.as_bytes());
    publisher.enqueue(again);
    publisher.flush_one(&bus).await;
    let records = bus.records.lock().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0], records[1]);
    assert_eq!(records[0].1["agent"], "agent-a");
    assert_eq!(records[0].1[DIGEST_HEADER], digest(records[0].2.as_bytes()));
    let reply = publisher
        .get(
            &request(&original),
            viewer(Some(&stamp(Some("agent-a"), None))),
        )
        .unwrap();
    assert_eq!(reply["body"], records[0].2);
    assert_eq!(reply["digest"], records[0].1[DIGEST_HEADER]);
    assert!(reply["published_at"].as_u64().is_some());
}

/// Publishing a notice whose body is stored reads it and never enters the store's writer.
#[test]
fn a_stored_body_is_published_without_another_write() {
    let (_root, store, publisher) = fixture();
    let stored = idle(1);
    publisher.enqueue(stored.clone());
    // A newer writer's fence makes the store refuse every fenced write from here on.
    store
        .with_conn_fenced(|db| {
            db.execute("UPDATE cortexkit_fence SET epoch=epoch+1 WHERE id=0", [])
        })
        .unwrap();
    assert!(publisher.bodies.save(&idle(2), crate::now().0).is_err());
    assert_eq!(
        publisher
            .bodies
            .save(&stored, crate::now().0)
            .unwrap()
            .unwrap(),
        stored
    );
}

/// A bus that hangs never holds up the turn that raises an event, and an outage longer
/// than the memory queue loses none of the events raised during it: they go out in
/// order once the bus is back.
#[tokio::test]
async fn an_outage_keeps_every_event_and_never_blocks_adapter_observation() {
    let (_root, store, _) = fixture();
    let publisher = Arc::new(small_publisher(store, 2));
    struct Hung(Arc<tokio::sync::Notify>);
    #[async_trait]
    impl Bus for Hung {
        async fn publish(&self, _: &Notice) -> Result<(), &'static str> {
            self.0.notify_one();
            std::future::pending().await
        }
    }
    let first = notice();
    publisher.enqueue(first.clone());
    let background = publisher.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let hung = Hung(entered.clone());
    let worker = tokio::spawn(async move { background.flush_one(&hung).await });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("fake bus was not reached");
    let binding = SessionBinding::new(
        crate::MODULE_ID,
        HarnessIdentity::Pi,
        "native-session",
        None,
    );
    // `observe` is synchronous, so the timeout can't cut it short: the elapsed check is
    // what catches a turn waiting on the hung bus, which would never return. Each event
    // is also stored before it is queued, a local write that a loaded machine can take
    // tens of milliseconds over, so the bound leaves room for that and still fails long
    // before any wait on the bus would end.
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), async {
        for sequence in 2..=4 {
            publisher.observe(
                binding.as_ref(),
                None,
                None,
                &AdapterEvent {
                    session: SessionId("module-session".into()),
                    sequence,
                    quality: Quality::Strong,
                    source: FactSource::Protocol,
                    kind: AdapterEventKind::Idle,
                },
                &Observation::default(),
            );
        }
    })
    .await
    .expect("a bus failure blocked adapter observation");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "a publish failure blocked the turn's adapter observation"
    );
    // Two wait in memory, the other two in the store.
    assert_eq!(publisher.snapshot()["queued"], 2);
    assert_eq!(publisher.snapshot()["dropped_oldest"], 0);
    worker.abort();
    let bus = FakeBus::default();
    bus.fail.store(true, std::sync::atomic::Ordering::Relaxed);
    publisher.flush_one(&bus).await;
    assert_eq!(publisher.snapshot()["reason"], "bus_outage");
    assert_eq!(publisher.snapshot()["queued"], 2);
    bus.fail.store(false, std::sync::atomic::Ordering::Relaxed);
    for _ in 0..6 {
        publisher.flush_one(&bus).await;
    }
    assert_eq!(published_sequences(&bus), [1, 2, 3, 4]);
}

/// The `idle` notice with event sequence `sequence`, so each one has its own key.
fn idle(sequence: u64) -> Notice {
    let binding = SessionBinding::new(
        crate::MODULE_ID,
        HarnessIdentity::Pi,
        "native-session",
        None,
    )
    .unwrap();
    let event = AdapterEvent {
        session: SessionId("module-session".into()),
        sequence,
        quality: Quality::Strong,
        source: FactSource::Protocol,
        kind: AdapterEventKind::Idle,
    };
    Notice::new(
        &contract::from_adapter_event(&binding, &event, &Observation::default()).unwrap(),
        None,
        None,
    )
}

/// A publisher over `store` whose memory queue holds only `capacity` notices.
pub fn small_publisher(store: Arc<cortexkit_store::SqliteStore>, capacity: usize) -> Publisher {
    Publisher {
        bodies: Bodies::open(store).unwrap(),
        buffer: Mutex::new(Buffer::default()),
        snapshot: Snapshot::default(),
        notify: tokio::sync::Notify::new(),
        capacity,
        failure_reporter: Arc::new(TracingFailureReporter),
        #[cfg(any(test, feature = "test-support"))]
        step_durability_log: None,
    }
}

/// The event sequences `bus` received, in the order it received them.
fn published_sequences(bus: &FakeBus) -> Vec<u64> {
    bus.records
        .lock()
        .unwrap()
        .iter()
        .map(|(_, headers, _)| {
            headers["Nats-Msg-Id"]
                .rsplit(':')
                .next()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

/// A burst longer than the memory queue loses nothing: every notice reaches the bus once
/// the ones ahead of it have, in the order they were queued, including notices queued
/// while the overflow is still being worked off.
#[tokio::test]
async fn a_burst_past_the_memory_queue_publishes_every_event_in_order() {
    let (_root, store, _) = fixture();
    let publisher = small_publisher(store, 2);
    let bus = FakeBus::default();
    for sequence in 1..=5 {
        publisher.enqueue(idle(sequence));
    }
    publisher.flush_one(&bus).await;
    publisher.enqueue(idle(6));
    for _ in 0..10 {
        publisher.flush_one(&bus).await;
    }
    publisher.enqueue(idle(7));
    for _ in 0..10 {
        publisher.flush_one(&bus).await;
    }
    assert_eq!(published_sequences(&bus), [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(publisher.snapshot()["dropped_oldest"], 0);
    assert_eq!(publisher.snapshot()["queued"], 0);
}

/// A notice queued but not yet published when the module stops goes out after the next
/// start, in queue order: the queue in memory is not its only copy.
#[tokio::test]
async fn a_queued_event_survives_a_stop_before_its_publish() {
    let (_root, store, publisher) = fixture();
    for sequence in 1..=3 {
        publisher.enqueue(idle(sequence));
    }
    drop(publisher);
    let restarted = Publisher::open(store, &crate::session_events::Unreported).unwrap();
    let bus = FakeBus::default();
    for _ in 0..5 {
        restarted.flush_one(&bus).await;
    }
    assert_eq!(published_sequences(&bus), [1, 2, 3]);
}

/// Notices left by a stop go out in the order they were stored, also when the wall clock
/// was set back between their writes.
#[tokio::test]
async fn a_replay_after_a_restart_keeps_the_stored_order_when_the_clock_went_back() {
    let (_root, store, publisher) = fixture();
    let now = crate::now().0 as i64;
    for (sequence, retained_at) in [(1, now), (2, now - 10), (3, now - 5)] {
        let stored = idle(sequence);
        publisher.enqueue(stored.clone());
        store
            .with_conn_fenced(|db| {
                db.execute(
                    "UPDATE harness_event_body SET retained_at=?1 WHERE event_key=?2",
                    rusqlite::params![retained_at, stored.event_key],
                )
            })
            .unwrap();
    }
    drop(publisher);
    let restarted = Publisher::open(store, &crate::session_events::Unreported).unwrap();
    let bus = FakeBus::default();
    for _ in 0..3 {
        restarted.flush_one(&bus).await;
    }
    assert_eq!(published_sequences(&bus), [1, 2, 3]);
}

/// When the store can't be read at the start, the notices it still holds are read again
/// later and go out ahead of newer ones, without another restart or a full queue.
#[tokio::test]
async fn a_failed_read_at_the_start_still_owes_the_stored_notices() {
    let (_root, store, publisher) = fixture();
    let older = idle(1);
    publisher.enqueue(older.clone());
    drop(publisher);
    let set_scope = |scope: Option<&str>| {
        store
            .with_conn_fenced(|db| {
                db.execute(
                    "UPDATE harness_event_body SET scope=?1 WHERE event_key=?2",
                    rusqlite::params![scope, older.event_key],
                )
            })
            .unwrap();
    };
    // A scope that doesn't decode fails the whole read.
    set_scope(Some("{}"));
    let restarted = Publisher::open(store.clone(), &crate::session_events::Unreported).unwrap();
    assert_eq!(restarted.snapshot()["reason"], "body_replay_failed");
    let bus = FakeBus::default();
    restarted.enqueue(idle(2));
    restarted.flush_one(&bus).await;
    assert_eq!(published_sequences(&bus), [0u64; 0]);
    assert_eq!(restarted.snapshot()["reason"], "body_replay_failed");

    set_scope(None);
    for _ in 0..3 {
        restarted.flush_one(&bus).await;
    }
    assert_eq!(published_sequences(&bus), [1, 2]);
    assert_eq!(restarted.snapshot()["reason"], Value::Null);
}

#[test]
fn visibility_is_core_authorized_agent_or_exact_own_scope() {
    let n = notice();
    let own = stamp(Some("agent-a"), None);
    let flow = stamp(Some("agent-a"), Some("flow-1"));
    assert!(visible(&n, Some(&own)));
    assert!(visible(&n, Some(&flow)));
    assert!(!visible(&n, None));
    for principal in [Principal::Direct, Principal::Unverified] {
        assert!(!store::visible_to(
            &n,
            Viewer {
                principal: Some(&principal),
                stamp: Some(&flow)
            }
        ));
    }
    assert!(!store::visible_to(
        &n,
        Viewer {
            principal: None,
            stamp: Some(&flow)
        }
    ));
    assert!(!visible(&n, Some(&stamp(Some("agent-b"), None))));
    assert!(!visible(&n, Some(&stamp(Some("agent-b"), Some("flow-1")))));
    assert!(!visible(&n, Some(&stamp(None, Some("global-flow")))));
    assert!(!visible(&n, Some(&stamp(Some("agent-a"), Some("")))));
    for owner in [
        Principal::Direct,
        Principal::Unverified,
        Principal::Reserved {
            module_id: "basal".into(),
        },
    ] {
        let mut wrong = flow.clone();
        wrong.owner = owner;
        assert!(!visible(&n, Some(&wrong)));
    }
    assert!(!visible(
        &n,
        Some(&flow.clone().with_owner_authorized(false))
    ));
    let mut anonymous = n.clone();
    anonymous.agent = None;
    assert!(!visible(&anonymous, Some(&flow)));
    let mut exact = stamp(None, None);
    exact.scope_ref = scope().scope_ref;
    exact.scope_epoch = scope().epoch;
    assert!(visible(&anonymous, Some(&exact)));
    exact.scope_epoch += 1;
    assert!(!visible(&anonymous, Some(&exact)));
    anonymous.scope = None;
    assert!(!visible(&anonymous, Some(&own)));
    assert!(!visible(&anonymous, Some(&flow)));
}

#[test]
fn invisible_name_mismatch_is_byte_identical_to_unknown() {
    let (_root, _store, publisher) = fixture();
    let n = notice();
    publisher.bodies.save(&n, crate::now().0).unwrap();
    let unknown = Get {
        event_key: "unknown".into(),
        event_name: "wrong".into(),
        version: None,
    };
    let wrong = Get {
        event_name: "wrong".into(),
        ..request(&n)
    };
    let hidden = stamp(Some("agent-b"), Some("flow"));
    let bytes = |q: &Get, caller: Option<&ScopeStamp>| {
        serde_json::to_vec(&publisher.get(q, viewer(caller)).unwrap_err()).unwrap()
    };
    assert_eq!(bytes(&unknown, Some(&hidden)), bytes(&wrong, Some(&hidden)));
    assert_eq!(bytes(&unknown, None), bytes(&request(&n), None));
    assert_eq!(
        bytes(&wrong, None),
        br#"{"code":"event_not_visible","message":"event not visible"}"#
    );
    let visible = stamp(Some("agent-a"), None);
    assert_eq!(
        publisher.get(&wrong, viewer(Some(&visible))).unwrap_err(),
        Refusal {
            code: "event_name_mismatch",
            message: "event_name mismatch: expected idle, got wrong".into(),
            reason: "wrong_event_name",
        }
    );
    let version = Get {
        version: Some(2),
        ..request(&n)
    };
    assert_eq!(
        bytes(&version, Some(&visible)),
        bytes(&unknown, Some(&visible))
    );
    let negative = Get {
        version: Some(-1),
        ..request(&n)
    };
    assert_eq!(
        bytes(&negative, Some(&visible)),
        bytes(&unknown, Some(&visible))
    );
    let reply = publisher.get(&request(&n), viewer(Some(&visible))).unwrap();
    assert_eq!(reply["body"], n.body);
    assert_eq!(reply["digest"], n.headers()[DIGEST_HEADER]);
    assert_eq!(reply["published_at"], Value::Null);
}

#[test]
fn reads_a_retained_turn_row_and_distinguishes_a_scope_decode_failure() {
    let (_root, store, publisher) = fixture();
    let session = "0123456789abcdef0123456789abcdef";
    let key = format!("{session}:turn_ended:853397504");
    let body = r#"{"session_ref":"0123456789abcdef0123456789abcdef","scope":{"owner":"reserved:prefrontal-core","ref":"scope-a","epoch":1},"harness":"pi","seq":853397504,"at_ms":1500,"turn_id":"fedcba9876543210fedcba9876543210","quality":"strong","source":"protocol_event","outcome":"completed","ended_at_ms":1500}"#;
    let scope =
        r#"{"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"scope-a","epoch":1}"#;
    let now = i64::try_from(crate::now().0).unwrap();
    store.with_conn_fenced(|db| {
        db.execute(
            "INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,agent,scope,retained_at,published_at)
             VALUES (?1,'turn_ended',?2,?3,?4,'agent-a',?5,?6,?6)",
            rusqlite::params![key, body, digest(body.as_bytes()), session, scope, now],
        )?;
        Ok(())
    }).unwrap();
    let request = Get {
        event_key: key,
        event_name: "turn_ended".into(),
        version: Some(1),
    };
    let reader = Principal::Reserved {
        module_id: "astrocyte".into(),
    };
    let viewer = Viewer {
        principal: Some(&reader),
        stamp: None,
    };
    let reply = publisher.get(&request, viewer).unwrap();
    assert_eq!(reply["body"], body);
    assert_eq!(reply["published_at"], now);

    // The body is opaque text on a fetch. The separately stored scope is decoded,
    // so an invalid scope can mask a retained key without changing the wire refusal.
    store
        .with_conn_fenced(|db| {
            db.execute(
                "UPDATE harness_event_body SET scope='{}' WHERE event_key=?1",
                [&request.event_key],
            )?;
            Ok(())
        })
        .unwrap();
    let unreadable = publisher.get(&request, viewer).unwrap_err();
    assert_eq!(unreadable.reason, "store_read_failed");
    let missing = publisher
        .get(
            &Get {
                event_key: "absent".into(),
                ..request
            },
            viewer,
        )
        .unwrap_err();
    assert_eq!(missing.reason, "unknown_or_expired_key");
    assert_eq!(
        serde_json::to_value(unreadable).unwrap(),
        serde_json::to_value(missing).unwrap()
    );
}

#[test]
fn session_agent_comes_only_from_matching_authorized_session_scope() {
    let mut session = stamp(Some("agent-a"), None);
    session.scope_ref = scope().scope_ref;
    session.scope_epoch = scope().epoch;
    assert_eq!(
        session_agent(Some(&scope()), Some(&session)),
        Some("agent-a".into())
    );
    assert_eq!(session_agent(None, Some(&session)), None);
    assert_eq!(session_agent(Some(&scope()), None), None);
    assert_eq!(
        session_agent(
            Some(&scope()),
            Some(&session.clone().with_owner_authorized(false))
        ),
        None
    );
    session.scope_epoch += 1;
    assert_eq!(session_agent(Some(&scope()), Some(&session)), None);
}

#[test]
fn events_get_hides_expired_bodies_without_pruning() {
    let (_root, store, publisher) = fixture();
    let expired = notice();
    publisher.bodies.insert(&expired, 1).unwrap();
    publisher.bodies.published(&expired.event_key, 1).unwrap();
    let retained = |key: &str| {
        store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_event_body WHERE event_key=?1)",
                    [key],
                    |row| row.get::<_, bool>(0),
                )
            })
            .unwrap()
    };
    let owner = stamp(Some("agent-a"), None);
    let mut missing = request(&expired);
    missing.event_key.push_str("-missing");
    let now = store::MAX_AGE_MS + 2;
    for (query, caller) in [
        (missing, viewer(Some(&owner))),
        (request(&expired), viewer(None)),
        (request(&expired), viewer(Some(&owner))),
    ] {
        assert!(publisher.bodies.get(&query, caller, now).is_err());
        assert!(retained(&expired.event_key), "events_get pruned a body");
    }
}

#[tokio::test]
async fn flushing_leaves_age_pruning_to_maintenance_and_keeps_unpublished_bodies() {
    let (_root, store, publisher) = fixture();
    let mut expired = notice();
    expired.event_key.push_str("-published");
    publisher.bodies.insert(&expired, 1).unwrap();
    publisher.bodies.published(&expired.event_key, 1).unwrap();
    let now = crate::now().0;
    let unpublished = notice();
    let waited = now - (store::SEND_WITHIN_MS - 60_000);
    publisher.bodies.insert(&unpublished, waited).unwrap();
    let mut late = notice();
    late.event_key.push_str("-late");
    let waited = now - (store::SEND_WITHIN_MS + 60_000);
    publisher.bodies.insert(&late, waited).unwrap();
    publisher.enqueue(idle(7));
    publisher.flush_one(&FakeBus::default()).await;

    let keys = || {
        store
            .with_conn(|conn| {
                let mut rows =
                    conn.prepare("SELECT event_key FROM harness_event_body ORDER BY event_key")?;
                let keys = rows
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>();
                keys
            })
            .unwrap()
    };
    assert!(
        keys().contains(&expired.event_key),
        "flush pruned an old body"
    );
    assert!(publisher.prune(crate::now().0).await);
    assert!(!keys().contains(&expired.event_key));
    assert!(
        keys().contains(&unpublished.event_key),
        "age pruning deleted a replay entry"
    );
    assert!(
        !keys().contains(&late.event_key),
        "an event of yesterday would still go out"
    );
}

/// The bus was away for more than a day, or the computer slept that long: what waited doesn't go
/// out any more, from the queue of the running module and after a restart alike.
#[tokio::test]
async fn an_event_that_waited_longer_than_a_day_never_goes_out() {
    let (_root, store, publisher) = fixture();
    let now = crate::now().0;
    let late = notice();
    publisher.enqueue(late.clone());
    let mut fresh = notice();
    fresh.event_key.push_str("-fresh");
    publisher.enqueue(fresh.clone());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_event_body SET retained_at = ?1 WHERE event_key = ?2",
                rusqlite::params![
                    (now - store::SEND_WITHIN_MS - 60_000) as i64,
                    late.event_key
                ],
            )
        })
        .unwrap();
    let sent = async |publisher: &Publisher| {
        let bus = FakeBus::default();
        for _ in 0..2 {
            publisher.flush_one(&bus).await;
        }
        let records = bus.records.lock().unwrap();
        records
            .iter()
            .map(|record| record.1["Nats-Msg-Id"].to_string())
            .collect::<Vec<_>>()
    };
    assert!(publisher.prune(now).await);
    assert_eq!(sent(&publisher).await, [fresh.event_key.as_str()]);
    let waited = now - store::SEND_WITHIN_MS - 60_000;
    publisher.bodies.insert(&late, waited).unwrap();
    let restarted = Publisher::open(store, &crate::session_events::Unreported).unwrap();
    let queue = restarted.buffer.lock().unwrap().notices.len();
    assert_eq!(queue, 0, "a restart queued the old event again");
}

/// The day is over between two maintenance passes.
#[tokio::test]
async fn an_event_whose_day_ends_before_the_next_maintenance_does_not_go_out() {
    let (_root, store, publisher) = fixture();
    let late = notice();
    publisher.enqueue(late.clone());
    let mut fresh = notice();
    fresh.event_key.push_str("-fresh");
    publisher.enqueue(fresh.clone());
    let waited = crate::now().0 - store::SEND_WITHIN_MS - 1;
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_event_body SET retained_at = ?1 WHERE event_key = ?2",
                rusqlite::params![waited as i64, late.event_key],
            )
        })
        .unwrap();
    let bus = FakeBus::default();
    for _ in 0..2 {
        publisher.flush_one(&bus).await;
    }
    let records = bus.records.lock().unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].1["Nats-Msg-Id"], fresh.event_key);
    assert_eq!(publisher.snapshot()["queued"], 0);
}

#[test]
fn event_namespace_does_not_raise_old_ledger_floor_and_retention_is_bounded() {
    let (root, store, publisher) = fixture();
    let n = notice();
    publisher.bodies.save(&n, 1).unwrap();
    publisher.bodies.published(&n.event_key, 1).unwrap();
    let old = Ledger::open(store.clone(), HoldLimit(60_000)).unwrap();
    assert_eq!(store.migrate("thalamus", &[]).unwrap().recorded, 1);
    publisher.bodies.prune(store::MAX_AGE_MS + 2).unwrap();
    assert!(publisher
        .bodies
        .get(
            &request(&n),
            viewer(Some(&stamp(Some("agent-a"), None))),
            store::MAX_AGE_MS + 2
        )
        .is_err());
    store.with_conn(|conn| {
        conn.execute_batch("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<=10000) INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,retained_at,published_at) SELECT CAST(x AS TEXT),'idle','{}','digest','ref',x+1,x+1 FROM n")?;
        // Older than every published body, but never published: the count bound keeps it.
        conn.execute_batch("INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,retained_at) VALUES ('waiting','idle','{}','digest','ref',1)")?;
        Ok(())
    }).unwrap();
    publisher.bodies.prune(20_000).unwrap();
    let waiting: Vec<String> = store
        .with_conn(|conn| {
            let mut query = conn
                .prepare("SELECT event_key FROM harness_event_body WHERE published_at IS NULL")?;
            let keys = query
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(keys)
        })
        .unwrap();
    assert_eq!(waiting, ["waiting"]);
    let total: usize = store
        .with_conn(|conn| {
            conn.query_row("SELECT COUNT(*) FROM harness_event_body", [], |r| {
                read_usize(r, 0)
            })
        })
        .unwrap();
    // The newest bodies up to the bound, and the unpublished one beyond it.
    assert_eq!(total, store::MAX_BODIES + 1);
    drop(old);
    drop(publisher);
    drop(store);
    let (_store, _old_ledger) = crate::tests::open(&root.path().join("store.db"));
}

mod visibility_conditions {
    use super::*;
    macro_rules! case {
        ($name:ident, $caller:expr, $allowed:expr) => {
            #[test]
            fn $name() {
                assert_eq!(visible(&notice(), Some(&$caller)), $allowed);
            }
        };
    }
    case!(same_agent_own_route, stamp(Some("agent-a"), None), true);
    case!(
        same_agent_flow_has_different_ref,
        stamp(Some("agent-a"), Some("flow")),
        true
    );
    case!(
        other_agent_own_route_refused,
        stamp(Some("agent-b"), None),
        false
    );
    case!(
        other_agent_flow_refused,
        stamp(Some("agent-b"), Some("flow")),
        false
    );
    case!(
        global_audience_flow_refused,
        stamp(None, Some("flow")),
        false
    );
    case!(empty_flow_refused, stamp(Some("agent-a"), Some("")), false);
    case!(
        unauthorized_owner_refused,
        stamp(Some("agent-a"), Some("flow")).with_owner_authorized(false),
        false
    );
    #[test]
    fn non_core_owner_refused() {
        let mut caller = stamp(Some("agent-a"), Some("flow"));
        caller.owner = Principal::Reserved {
            module_id: "basal".into(),
        };
        assert!(!visible(&notice(), Some(&caller)));
    }
    #[test]
    fn session_without_agent_invisible_to_flow() {
        let mut n = notice();
        n.agent = None;
        assert!(!visible(&n, Some(&stamp(Some("agent-a"), Some("flow")))));
    }
    #[test]
    fn unstamped_route_refused() {
        assert!(!visible(&notice(), None));
    }
    #[test]
    fn direct_route_refused_even_with_core_stamp() {
        assert!(!store::visible_to(
            &notice(),
            Viewer {
                principal: Some(&Principal::Direct),
                stamp: Some(&stamp(Some("agent-a"), None))
            }
        ));
    }
    #[test]
    fn unverified_route_refused_even_with_core_stamp() {
        assert!(!store::visible_to(
            &notice(),
            Viewer {
                principal: Some(&Principal::Unverified),
                stamp: Some(&stamp(Some("agent-a"), Some("flow")))
            }
        ));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn publication_failure_reports_reason_codes_never_a_body() {
    #[derive(Clone)]
    struct Reports(Arc<Mutex<Vec<String>>>);
    impl FailureReporter for Reports {
        fn report(&self, reason: &str) {
            self.0.lock().unwrap().push(reason.to_owned());
        }
    }
    let root = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&root.path().join("store.db"));
    let reports = Arc::new(Mutex::new(Vec::new()));
    let publisher = Publisher::open_with_failure_reporter(
        store,
        &crate::session_events::Unreported,
        Arc::new(Reports(reports.clone())),
    )
    .unwrap();
    let n = notice();
    publisher.enqueue(n.clone());
    let bus = FakeBus::default();
    bus.fail.store(true, std::sync::atomic::Ordering::Relaxed);
    publisher.flush_one(&bus).await;
    let reports = reports.lock().unwrap();
    assert_eq!(reports.as_slice(), ["bus_outage"]);
    let output = reports.join("\n");
    assert!(
        output.contains("bus_outage"),
        "no publication failure was reported: {output}"
    );
    assert!(!output.contains(&n.body), "a canonical body was logged");
    assert!(!output.contains(&n.session_ref), "session data was logged");
    assert!(!output.contains("agent-a"), "session agent was logged");
}

#[tokio::test]
async fn omp_binding_publishes_no_v1_event() {
    let (_root, _store, publisher) = fixture();
    let bus = FakeBus::default();
    let binding = SessionBinding::new(crate::MODULE_ID, HarnessIdentity::Omp, "omp-session", None);
    for (sequence, kind) in [
        AdapterEventKind::TurnStarted {
            turn_id: TurnId("turn".into()),
        },
        AdapterEventKind::TurnEnded {
            turn_id: TurnId("turn".into()),
            outcome: TurnOutcome::Succeeded,
        },
        AdapterEventKind::Idle,
        AdapterEventKind::HostExited {
            reason: ExitReason::Exited,
        },
    ]
    .into_iter()
    .enumerate()
    {
        publisher.observe(
            binding.as_ref(),
            None,
            None,
            &AdapterEvent {
                session: SessionId("omp-module-session".into()),
                sequence: sequence as u64 + 1,
                quality: Quality::Strong,
                source: FactSource::Protocol,
                kind,
            },
            &Observation::default(),
        );
        publisher.flush_one(&bus).await;
    }
    assert!(bus.records.lock().unwrap().is_empty());
    assert_eq!(publisher.snapshot()["queued"], 0);
    assert_eq!(publisher.snapshot()["published"], 0);

    // The same publisher and bus still publish a supported v1 identity.
    let pi = SessionBinding::new(crate::MODULE_ID, HarnessIdentity::Pi, "pi-session", None);
    publisher.observe(
        pi.as_ref(),
        None,
        None,
        &AdapterEvent {
            session: SessionId("pi-module-session".into()),
            sequence: 1,
            quality: Quality::Strong,
            source: FactSource::Protocol,
            kind: AdapterEventKind::Idle,
        },
        &Observation::default(),
    );
    publisher.flush_one(&bus).await;
    assert_eq!(bus.records.lock().unwrap().len(), 1);
}

#[test]
fn prefrontal_event_visibility_and_agent_follow_both_owner_names() {
    for recorded in ["prefrontal-core", "prefrontal"] {
        for caller in ["prefrontal-core", "prefrontal"] {
            let mut n = notice();
            let mut scope = scope();
            scope.owner = Principal::Reserved {
                module_id: recorded.into(),
            };
            n.scope = Some(scope.clone());
            n.agent = None;
            let mut caller_stamp = stamp(None, None);
            caller_stamp.owner = Principal::Reserved {
                module_id: caller.into(),
            };
            caller_stamp.scope_ref = scope.scope_ref.clone();
            caller_stamp.scope_epoch = scope.epoch;
            assert!(visible(&n, Some(&caller_stamp)));
            caller_stamp.attributes.agent_id = Some("agent-a".into());
            assert_eq!(
                store::session_agent(Some(&scope), Some(&caller_stamp)),
                Some("agent-a".into())
            );
            caller_stamp.owner_authorized = false;
            assert!(!visible(&n, Some(&caller_stamp)));
            assert!(store::session_agent(Some(&scope), Some(&caller_stamp)).is_none());
            assert_eq!(
                n.scope.as_ref().unwrap().owner,
                Principal::Reserved {
                    module_id: recorded.into()
                }
            );
        }
    }
}
