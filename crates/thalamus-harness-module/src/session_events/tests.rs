use super::*;
use subc_protocol::{
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    Principal,
};
use thalamus_harness::{
    contract::*,
    ledger::{HoldLimit, Ledger},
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
        HarnessIdentity::Pi,
        "/project",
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
        let binding = SessionBinding::new(
            serde_json::from_value(vector["bind"]["harness"].clone()).unwrap(),
            vector["bind"]["project_root"].as_str().unwrap(),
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

#[tokio::test]
async fn outage_drops_oldest_and_never_blocks_adapter_observation() {
    let (_root, store, _) = fixture();
    let publisher = Arc::new(Publisher {
        bodies: Bodies::open(store).unwrap(),
        buffer: Mutex::new(Buffer::default()),
        notify: tokio::sync::Notify::new(),
        capacity: 2,
    });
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
    let binding = SessionBinding::new(HarnessIdentity::Pi, "/project", "native-session", None);
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_millis(200), async {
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
        started.elapsed() < Duration::from_millis(200),
        "a publish failure blocked the turn's adapter observation"
    );
    assert_eq!(publisher.snapshot()["queued"], 2);
    assert_eq!(publisher.snapshot()["dropped_oldest"], 2);
    worker.abort();
    let bus = FakeBus::default();
    bus.fail.store(true, std::sync::atomic::Ordering::Relaxed);
    publisher.flush_one(&bus).await;
    assert_eq!(publisher.snapshot()["reason"], "bus_outage");
    assert_eq!(publisher.snapshot()["queued"], 2);
    bus.fail.store(false, std::sync::atomic::Ordering::Relaxed);
    publisher.flush_one(&bus).await;
    publisher.flush_one(&bus).await;
    let records = bus.records.lock().unwrap();
    assert_eq!(records.len(), 2);
    assert!(records[0].1["Nats-Msg-Id"].ends_with(":idle:3"));
    assert!(records[1].1["Nats-Msg-Id"].ends_with(":idle:4"));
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
fn retrieval_routes_share_handler_and_catalog_metadata_matches_role_091() {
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
        &frame(json!({"method":"events_get","params":args})),
        Some(&publisher),
        viewer(Some(&caller)),
    )
    .unwrap();
    let tool = crate::wire::event_request(
        &frame(json!({"name":"events_get","arguments":args})),
        Some(&publisher),
        viewer(Some(&caller)),
    )
    .unwrap();
    assert_eq!(management.body, tool.body);
    // 0.9.1 src/catalog.rs:345-360 serializes Some(false) as a top-level boolean.
    // Its catalog has no query/kind field; query is the management operation's kind.
    let descriptor = catalog_tool();
    assert_eq!(
        serde_json::to_string(&descriptor).unwrap(),
        include_str!("../../testdata/events-get-tool-091.json").trim()
    );
    assert_eq!(
        serde_json::to_string(&descriptor["emits_events"]).unwrap(),
        "false"
    );
    assert_eq!(descriptor["name"], "events_get");
    assert!(descriptor.get("kind").is_none());
    assert_eq!(
        descriptor["input_schema"]["properties"]["version"]["type"],
        "integer"
    );
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    assert_eq!(manifest["events"].as_array().unwrap().len(), 4);
    let management_role = manifest["provides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["role"] == "management_surface")
        .unwrap();
    assert!(management_role["operations"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| op["name"] == "events_get" && op["kind"] == "query"));
    let config: crate::opencode::Config = serde_json::from_value(json!({})).unwrap();
    assert!(!config.session_events);
}

#[test]
fn event_namespace_does_not_raise_old_ledger_floor_and_retention_is_bounded() {
    let (root, store, publisher) = fixture();
    let n = notice();
    publisher.bodies.save(&n, 1).unwrap();
    let old = Ledger::open(store.clone(), HoldLimit(60_000)).unwrap();
    assert_eq!(store.migrate("harness_events", &[]).unwrap().recorded, 1);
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
        conn.execute_batch("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<=10000) INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,retained_at) SELECT CAST(x AS TEXT),'idle','{}','digest','ref',x FROM n")?;
        Ok(())
    }).unwrap();
    publisher.bodies.prune(20_000).unwrap();
    let count: usize = store
        .with_conn(|conn| {
            conn.query_row("SELECT COUNT(*) FROM harness_event_body", [], |r| r.get(0))
        })
        .unwrap();
    assert_eq!(count, store::MAX_BODIES);
    drop(old);
    drop(publisher);
    drop(store);
    let (_store, _old_ledger) = crate::tests::open(&root.path().join("store.db"));
}

#[tokio::test]
async fn scope_describe_uses_registered_connection_and_checks_epoch() {
    for matching in [true, false] {
        let queries = Arc::new(scope_query::Queries::default());
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let resolver = queries.clone();
        let task = tokio::spawn(async move { resolver.resolve(&scope(), &tx).await });
        let request = rx.recv().await.unwrap();
        let decoded: subc_protocol::session::ModuleControlRequestFromModule =
            serde_json::from_slice(&request.body).unwrap();
        assert!(
            matches!(decoded, subc_protocol::session::ModuleControlRequestFromModule::ScopeDescribe { owner, scope_ref } if owner == scope().owner && scope_ref == scope().scope_ref)
        );
        let mut stamp = stamp(Some("agent-a"), None);
        stamp.scope_ref = scope().scope_ref;
        stamp.scope_epoch = if matching {
            scope().epoch
        } else {
            scope().epoch + 1
        };
        let response = subc_protocol::Frame::build(
            subc_protocol::FrameType::Response,
            request.header.flags,
            0,
            request.header.epoch,
            request.header.corr,
            serde_json::to_vec(&json!({"op":"scope.describe","status":"live","scope":stamp}))
                .unwrap(),
        )
        .unwrap();
        assert!(queries.receive(&response));
        assert_eq!(task.await.unwrap().is_some(), matching);
        assert!(!queries.receive(&response));
    }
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
async fn publication_failure_logs_reason_codes_never_a_body() {
    use std::io::Write;
    use tracing::instrument::WithSubscriber;
    #[derive(Clone)]
    struct Output(Arc<Mutex<Vec<u8>>>);
    impl Write for Output {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let captured = Output(Arc::new(Mutex::new(Vec::new())));
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let (_root, _store, publisher) = fixture();
    let n = notice();
    publisher.enqueue(n.clone());
    let bus = FakeBus::default();
    bus.fail.store(true, std::sync::atomic::Ordering::Relaxed);
    publisher.flush_one(&bus).with_subscriber(subscriber).await;
    let output = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(
        output.contains("bus_outage"),
        "no publication failure was logged: {output}"
    );
    assert!(!output.contains(&n.body), "a canonical body was logged");
    assert!(!output.contains(&n.session_ref), "session data was logged");
    assert!(!output.contains("agent-a"), "session agent was logged");
}

#[tokio::test]
async fn omp_binding_publishes_no_v1_event() {
    let (_root, _store, publisher) = fixture();
    let bus = FakeBus::default();
    let binding = SessionBinding::new(HarnessIdentity::Omp, "/project", "omp-session", None);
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
    let pi = SessionBinding::new(HarnessIdentity::Pi, "/project", "pi-session", None);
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
