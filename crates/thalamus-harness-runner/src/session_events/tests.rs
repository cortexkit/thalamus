use super::*;
use crate::health::Health;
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

fn fixture() -> (
    tempfile::TempDir,
    Arc<cortexkit_store::SqliteStore>,
    Arc<Publisher>,
) {
    let root = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&root.path().join("store.db"));
    let publisher = Publisher::open(store.clone(), &Health::default()).unwrap();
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
fn stamp(agent: Option<&str>, flow: Option<&str>) -> ScopeStamp {
    ScopeStamp::new(scope().owner, "other-scope", 4, ScopeKind::Head)
        .with_owner_authorized(true)
        .with_attributes(
            ScopeAttributes::new()
                .with_agent_id(agent.map(str::to_owned))
                .with_flow_id(flow.map(str::to_owned)),
        )
}
pub(super) fn notice() -> Notice {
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
fn viewer(stamp: Option<&ScopeStamp>) -> Viewer<'_> {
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

    let restarted = Publisher::open(store, &Health::default()).unwrap();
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
fn small_publisher(store: Arc<cortexkit_store::SqliteStore>, capacity: usize) -> Publisher {
    Publisher {
        bodies: Bodies::open(store).unwrap(),
        buffer: Mutex::new(Buffer::default()),
        snapshot: Snapshot::default(),
        notify: tokio::sync::Notify::new(),
        capacity,
        failure_reporter: Arc::new(TracingFailureReporter),
    }
}

#[test]
fn snapshot_and_health_do_not_wait_for_an_enqueue_blocked_on_the_writer() {
    let (_root, store, publisher) = fixture();
    let health = Arc::new(Health::default());
    health.session_events(&publisher);
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        store
            .with_conn(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let enqueue = {
        let publisher = publisher.clone();
        std::thread::spawn(move || publisher.enqueue(notice()))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while publisher.buffer.try_lock().is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "enqueue never took the buffer"
        );
        std::thread::yield_now();
    }
    let (snapshot_tx, snapshot_rx) = std::sync::mpsc::channel();
    let report = std::thread::spawn(move || {
        snapshot_tx
            .send((publisher.snapshot(), health.report().2))
            .unwrap();
    });
    let result = snapshot_rx.recv_timeout(Duration::from_millis(100));
    // Release and join even on a failed assertion, so a regression cannot hang the suite.
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    enqueue.join().unwrap();
    report.join().unwrap();
    let (snapshot, metrics) = result.expect("snapshot and health waited for the store writer");
    assert_eq!(
        snapshot,
        json!({"configured":true,"queued":0,"dropped_oldest":0,"published":0,"reason":null})
    );
    assert_eq!(metrics["components"]["session_events"], snapshot);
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
    let restarted = Publisher::open(store, &Health::default()).unwrap();
    let bus = FakeBus::default();
    for _ in 0..5 {
        restarted.flush_one(&bus).await;
    }
    assert_eq!(published_sequences(&bus), [1, 2, 3]);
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
            message: "event_name mismatch: expected idle, got wrong".into()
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
fn events_get_is_management_only_and_tool_calls_are_refused() {
    let (_root, _store, publisher) = fixture();
    let n = notice();
    publisher.bodies.save(&n, crate::now().0).unwrap();
    let caller = stamp(Some("agent-a"), Some("flow"));
    let frame = |body: Value| {
        subc_protocol::Frame::build(
            subc_protocol::FrameType::Request,
            subc_protocol::Flags::new(false, subc_protocol::Priority::Passive, false),
            1,
            1,
            1,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap()
    };
    let args = json!({"event_key":n.event_key,"event_name":n.event_name});
    let management = crate::wire::event_request(
        &frame(json!({"method":"events_get","params":args.clone()})),
        Some(&publisher),
        viewer(Some(&caller)),
    )
    .unwrap();
    let result: Value = serde_json::from_slice(&management.body).unwrap();
    assert_eq!(result["result"]["body"].as_str(), Some(n.body.as_str()));
    assert_eq!(result["result"]["digest"].as_str(), Some(n.digest.as_str()));

    let tool_error = crate::wire::event_request(
        &frame(json!({"name":"events_get","arguments":args})),
        Some(&publisher),
        viewer(Some(&caller)),
    )
    .unwrap_err();
    assert_eq!(tool_error.to_string(), "invalid event operation");

    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    let provides = manifest["provides"].as_array().unwrap();
    assert!(!provides.iter().any(|role| role["role"] == "tool_provider"));
    let manifest_text = serde_json::to_string(&manifest).unwrap();
    assert!(manifest_text.contains(subc_protocol::scope::FLOW_SCOPES_CAPABILITY));
    assert!(manifest_text.contains(subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY));
    assert!(!manifest_text.contains(cortexkit_role_tool_provider::PROVIDES));
    assert_eq!(manifest["events"].as_array().unwrap().len(), 4);
    let management_role = provides
        .iter()
        .find(|role| role["role"] == "management_surface")
        .unwrap();
    assert!(management_role["operations"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| op["name"] == "events_get" && op["kind"] == "query"));
}

/// Compaction notices go to the provider on the session's own route
/// (`cortexkit-role-compaction`), so the bus event that carried them is gone.
#[test]
fn manifest_declares_no_compaction_bus_event() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    assert!(!manifest["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|event| event["name"] == "compaction.advanced"));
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
    let unpublished = notice();
    publisher.bodies.insert(&unpublished, 1).unwrap();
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
    publisher.bodies.prune(crate::now().0).unwrap();
    assert!(!keys().contains(&expired.event_key));
    assert!(
        keys().contains(&unpublished.event_key),
        "age pruning deleted a replay entry"
    );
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

#[test]
fn a_session_frozen_for_a_move_keeps_its_bodies_and_the_prune_goes_on() {
    let (_root, store, publisher) = fixture();
    store
        .with_conn(|conn| {
            // A stand-in for the move's backstop: the freeze row and a trigger that refuses
            // every delete of the frozen session's rows, as `agent_data::fences` installs.
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS runner_move_cut(cut_id TEXT PRIMARY KEY NOT NULL,
                   refs TEXT NOT NULL, step TEXT NOT NULL);
                 INSERT INTO runner_move_cut VALUES ('cut','[]','none');
                 CREATE TABLE IF NOT EXISTS runner_move_freeze(session_ref TEXT PRIMARY KEY NOT NULL,
                   cut_id TEXT NOT NULL, runner_session TEXT NOT NULL, native_session TEXT NOT NULL);
                 INSERT INTO runner_move_freeze VALUES ('frozen','cut','frozen','frozen');
                 CREATE TRIGGER block_frozen BEFORE DELETE ON harness_event_body
                   WHEN OLD.session_ref IN ('frozen') BEGIN SELECT RAISE(ABORT, 'session_moving'); END;",
            )?;
            // The oldest published bodies belong to the frozen session; the rest push the
            // table past the count bound.
            conn.execute_batch(
                "INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,retained_at,published_at)
                   VALUES ('frozen-1','idle','{}','digest','frozen',1,1),('frozen-2','idle','{}','digest','frozen',2,2);
                 WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<=10000)
                 INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,retained_at,published_at)
                   SELECT CAST(x AS TEXT),'idle','{}','digest','ref',x+10,x+10 FROM n",
            )?;
            Ok(())
        })
        .unwrap();
    publisher.bodies.prune(20_000).unwrap();
    let (frozen, others): (usize, usize) = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT SUM(session_ref='frozen'), SUM(session_ref='ref') FROM harness_event_body",
                [],
                |r| Ok((read_usize(r, 0)?, read_usize(r, 1)?)),
            )
        })
        .unwrap();
    assert_eq!(frozen, 2, "the frozen session's bodies stay");
    // Only the oldest body of the other session was past the bound.
    assert_eq!(others, store::MAX_BODIES);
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
        &Health::default(),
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
