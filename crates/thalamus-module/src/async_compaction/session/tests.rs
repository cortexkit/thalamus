use super::*;
use crate::async_compaction::bus::Publication;
use contract::{lineage::MessageRef, view::ViewRange};
use serde_json::json;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};
use thalamus_runner_core::compaction::{Part, Plan, SignedPolicy};

const REFERENCE: &str = "357f07b24fd03982c83220c3c73f52fd";
struct Fake {
    store: Arc<SqliteStore>,
    describe_calls: AtomicUsize,
    setup_calls: AtomicUsize,
    fail_publish: AtomicBool,
    calls: Mutex<Vec<&'static str>>,
    setup: Mutex<serde_json::Value>,
    view: Mutex<CompactionView>,
}
fn fixture() -> (tempfile::TempDir, Fake, Session) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        cortexkit_store::open_sqlite(&cortexkit_store::StorageDescriptor {
            module_id: "async-gateway-tests".into(),
            storage_namespace: "async-gateway-tests".into(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: dir.path().join("store.db").to_string_lossy().into_owned(),
            },
        })
        .unwrap(),
    );
    store.with_conn_fenced(|conn| conn.execute_batch("CREATE TABLE usage_facts(unused TEXT); CREATE TABLE usage_boot_state(unused TEXT);")).unwrap();
    let session = Session::open(
        store.clone(),
        crate::high_water::test_handle(&store.clone()),
        REFERENCE,
    )
    .unwrap();
    let view = CompactionView::new(
        REFERENCE,
        1,
        "lineage",
        MessageRef {
            ordinal: 0,
            mid: "m0".into(),
        },
        vec![ViewRange::keep(0, 1)],
    );
    let fake = Fake {
        store,
        describe_calls: AtomicUsize::new(0),
        setup_calls: AtomicUsize::new(0),
        fail_publish: AtomicBool::new(false),
        calls: Mutex::new(Vec::new()),
        setup: Mutex::new(
            json!({"answer":"ready","request_id":"setup","serializer_profile":"anthropic-messages","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]}}),
        ),
        view: Mutex::new(view),
    };
    (dir, fake, session)
}
fn request() -> SetupRequest {
    SetupRequest::new(
        "native-session",
        "claude-code",
        "setup",
        serde_json::Map::new(),
        "model",
        1,
    )
    .with_item(
        None,
        serde_json::from_value(json!({"serializer_profile":"anthropic-messages"})).unwrap(),
    )
}
fn transcript() -> Vec<Transcript> {
    vec![Transcript {
        ordinal: 0,
        mid: "m0".into(),
        role: "user".into(),
        completed_turn: true,
        parts: vec![Part {
            key: "0".into(),
            bytes: r#"{"type":"text","text":"hello"}"#.into(),
        }],
    }]
}
/// Gives every part of the fixture transcript its tag, as the gateway's admission does in
/// the same commit that admits a message. A step refuses to reach a view boundary while any
/// part that needs a tag has none.
fn admit(session: &Session) {
    let kind = thalamus_runner_core::PartKind::new(thalamus_runner_core::PartKind::TEXT).unwrap();
    for entry in transcript() {
        for (index, part) in entry.parts.iter().enumerate() {
            let value: serde_json::Value = serde_json::from_str(&part.bytes).unwrap();
            let text = value["text"].as_str().unwrap();
            let digest = thalamus_runner_core::part_digest(text);
            session
                .tags
                .assign(
                    REFERENCE,
                    "lineage",
                    thalamus_runner_core::NewPart {
                        mid: &entry.mid,
                        part: u32::try_from(index).unwrap(),
                        kind: &kind,
                        digest: &digest,
                        content: text,
                    },
                )
                .unwrap();
        }
    }
}
struct Host;
impl Harness for Host {
    fn is_signed_reasoning(&self, _: &Part) -> bool {
        false
    }
    fn is_text(&self, _: &Part) -> bool {
        true
    }
    fn tool_pair_split(&self, _: &[Transcript], _: &Plan) -> bool {
        false
    }
}
#[async_trait]
impl Provider for Fake {
    async fn describe(&self) -> Result<serde_json::Value, String> {
        self.describe_calls.fetch_add(1, Ordering::Relaxed);
        Ok(
            json!({"majors":[{"version":"compaction-provider/v1","ops":["role.describe","compaction.setup","view.get","compaction.ride"],"stability":"alpha"}],"implementation_version":"fake","capabilities":[],"serializer_profiles":["anthropic-messages"]}),
        )
    }
    async fn setup(&self, _: &SetupRequest, _: Duration) -> Result<Vec<u8>, String> {
        self.setup_calls.fetch_add(1, Ordering::Relaxed);
        tokio::task::yield_now().await;
        Ok(serde_json::to_vec(&*self.setup.lock().unwrap()).unwrap())
    }
    async fn view_get(&self, _: &ViewGetRequest) -> Result<ViewGetAnswer, String> {
        self.calls.lock().unwrap().push("fetch");
        Ok(ViewGetAnswer::View {
            view: self.view.lock().unwrap().clone(),
        })
    }
}
#[async_trait]
impl Bus for Fake {
    async fn publish(&self, notice: &AdvanceNotice) -> Result<(), String> {
        let durable: String = self
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT headers FROM runner_compaction_notice WHERE session=?1 AND seq=?2",
                    params![REFERENCE, notice.seq.to_string()],
                    |r| r.get(0),
                )
            })
            .map_err(|e| e.to_string())?;
        assert_eq!(
            serde_json::from_str::<std::collections::BTreeMap<String, String>>(&durable).unwrap(),
            notice.to_headers()
        );
        self.calls.lock().unwrap().push("publish");
        if self.fail_publish.load(Ordering::Relaxed) {
            return Err("lost ack".into());
        }
        Ok(())
    }
    async fn receive(&self) -> Result<Option<Delivery>, String> {
        Ok(None)
    }
    async fn ack(&self, receipt: &str) -> Result<(), String> {
        let durable: bool = self.store.with_read(|conn| conn.query_row("SELECT EXISTS(SELECT 1 FROM cc_async_compaction_delivery WHERE session_ref=?1 AND receipt=?2)", params![REFERENCE, receipt], |r| r.get(0))).unwrap();
        assert!(durable, "ack must follow durable disposition");
        self.calls.lock().unwrap().push("ack");
        Ok(())
    }
}
fn advanced(session: &Session) -> AdvanceNotice {
    session
        .advanced(NoticeInput {
            lineage: "lineage",
            descent: None,
            through_ordinal: 0,
            message: &json!({"role":"user","content":"hello"}),
            est_tokens: 12,
            model: "model",
            window: Some(100),
            last_usage: None,
        })
        .unwrap()
}

#[tokio::test]
async fn setup_records_once_and_replays_after_reopen() {
    let (_dir, fake, session) = fixture();
    let answer = session
        .setup(&fake, &request(), Duration::from_secs(1))
        .await
        .unwrap();
    drop(session);
    let session = Session::open(
        fake.store.clone(),
        crate::high_water::test_handle(&fake.store.clone()),
        REFERENCE,
    )
    .unwrap();
    assert_eq!(
        session
            .setup(&fake, &request(), Duration::from_secs(1))
            .await
            .unwrap(),
        answer
    );
    assert_eq!(fake.describe_calls.load(Ordering::Relaxed), 1);
    assert_eq!(fake.setup_calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn overlapping_first_requests_share_one_recorded_setup() {
    let (_dir, fake, session) = fixture();
    let request = request();
    let (first, second) = tokio::join!(
        session.setup(&fake, &request, Duration::from_secs(1)),
        session.setup(&fake, &request, Duration::from_secs(1))
    );
    assert_eq!(first.unwrap(), second.unwrap());
    assert_eq!(fake.setup_calls.load(Ordering::Relaxed), 1);
}
#[tokio::test]
async fn setup_profile_echo_mismatch_refuses_without_recording() {
    let (_dir, fake, session) = fixture();
    fake.setup.lock().unwrap()["serializer_profile"] = "owned-broca".into();
    assert!(session
        .setup(&fake, &request(), Duration::from_secs(1))
        .await
        .is_err());
    assert!(session.recorded_setup().unwrap().is_none());
    assert!(session
        .boundary("lineage", &transcript(), &Host, SignedPolicy::Refuse)
        .is_err());
}
#[tokio::test]
async fn notices_are_durable_before_publish_and_replay_identical_after_lost_ack() {
    let (_dir, fake, session) = fixture();
    let notice = advanced(&session);
    let publication = Publication::advanced("account", &notice);
    assert_eq!(
        publication.subject,
        "ck.account.event.thalamus.compaction.advanced.v1"
    );
    assert_eq!(publication.message_id, format!("{REFERENCE}:advanced:1"));
    fake.fail_publish.store(true, Ordering::Relaxed);
    assert!(session.publish_pending(&fake).await.is_err());
    drop(session);
    let session = Session::open(
        fake.store.clone(),
        crate::high_water::test_handle(&fake.store.clone()),
        REFERENCE,
    )
    .unwrap();
    assert_eq!(session.engine.unpublished().unwrap(), vec![notice]);
    fake.fail_publish.store(false, Ordering::Relaxed);
    assert_eq!(session.publish_pending(&fake).await.unwrap(), 1);
    assert_eq!(session.publish_pending(&fake).await.unwrap(), 0);
}
#[tokio::test]
async fn view_ready_is_durable_before_ack_and_applies_only_at_a_boundary() {
    let (_dir, fake, session) = fixture();
    session
        .setup(&fake, &request(), Duration::from_secs(1))
        .await
        .unwrap();
    admit(&session);
    let ready = ViewReady::for_view(&fake.view.lock().unwrap());
    let delivery = Delivery {
        receipt: "stream-sequence-1".into(),
        headers: ready.to_headers(),
    };
    session
        .consume(&delivery, &fake, &fake, "lineage", &transcript())
        .await
        .unwrap();
    assert!(advanced(&session).applied_view_version.is_none());
    assert!(matches!(
        session
            .boundary("lineage", &transcript(), &Host, SignedPolicy::Refuse)
            .unwrap(),
        Boundary::View { version: 1, .. }
    ));
    session
        .consume(&delivery, &fake, &fake, "lineage", &transcript())
        .await
        .unwrap();
    assert_eq!(*fake.calls.lock().unwrap(), vec!["fetch", "ack", "ack"]);
    assert_eq!(advanced(&session).applied_view_version, Some(1));
}
#[tokio::test]
async fn mismatched_view_never_reaches_the_applied_boundary() {
    let (_dir, fake, session) = fixture();
    session
        .setup(&fake, &request(), Duration::from_secs(1))
        .await
        .unwrap();
    admit(&session);
    let ready = ViewReady::for_view(&fake.view.lock().unwrap());
    *fake.view.lock().unwrap() = CompactionView::new(
        REFERENCE,
        2,
        "lineage",
        MessageRef {
            ordinal: 0,
            mid: "m0".into(),
        },
        vec![ViewRange::keep(0, 1)],
    );
    session
        .consume(
            &Delivery {
                receipt: "bad".into(),
                headers: ready.to_headers(),
            },
            &fake,
            &fake,
            "lineage",
            &transcript(),
        )
        .await
        .unwrap();
    assert_eq!(
        session
            .boundary("lineage", &transcript(), &Host, SignedPolicy::Refuse)
            .unwrap(),
        Boundary::Initial
    );
}

struct Clock;
impl thalamus_runner_core::compaction::rides::Clock for Clock {
    fn now_ms(&self) -> u64 {
        1
    }
    async fn sleep_until(&self, _: u64) {}
}

#[tokio::test]
async fn overflow_is_durable_and_rides_only_without_changing_notice_bytes() {
    use thalamus_runner_core::compaction::rides::Action;
    let (_dir, fake, session) = fixture();
    fake.setup.lock().unwrap()["ceiling"] =
        json!({"at_share":0.9,"on_overflow":true,"wait_ms":300000});
    session
        .setup(&fake, &request(), Duration::from_secs(1))
        .await
        .unwrap();
    let before = advanced(&session);
    assert!(session
        .record_overflow(
            400,
            br#"{"error":{"message":"prompt is too long: 210000 tokens > 200000 maximum"}}"#,
            Some(7)
        )
        .unwrap());
    drop(session);
    let session = Session::open(
        fake.store.clone(),
        crate::high_water::test_handle(&fake.store.clone()),
        REFERENCE,
    )
    .unwrap();
    assert_eq!(
        session.pending_overflow().unwrap().unwrap().view_version,
        Some(7)
    );
    let after = advanced(&session);
    let mut before_headers = before.to_headers();
    before_headers.insert("seq".into(), "2".into());
    assert_eq!(before_headers, after.to_headers());
    let mut machine = session
        .ceiling_machine(
            &RequestBudget::admitted_at(tokio::time::Instant::now()),
            None,
        )
        .unwrap();
    let Action::Ride(ride) = session
        .begin_ceiling(&mut machine, &Clock, 50, 100, Some(8))
        .unwrap()
    else {
        panic!("overflow must trigger the retry ceiling")
    };
    assert_eq!(ride.cause, contract::ride::RideCause::Ceiling);
    assert_eq!(ride.overflow.unwrap().reported_limit_tokens, Some(200000));
    assert!(!session.clear_overflow_after_newer_view(7).unwrap());
    assert!(session.clear_overflow_after_newer_view(8).unwrap());
    assert!(session.pending_overflow().unwrap().is_none());
}

#[tokio::test]
async fn overflow_without_stated_limit_keeps_it_unknown_and_ignores_success_bodies() {
    let (_dir, _fake, session) = fixture();
    let body = br#"{"error":{"message":"prompt is too long"}}"#;
    assert!(!session.record_overflow(200, body, None).unwrap());
    assert!(session.record_overflow(422, body, None).unwrap());
    assert_eq!(
        session
            .pending_overflow()
            .unwrap()
            .unwrap()
            .overflow
            .reported_limit_tokens,
        None
    );
    assert!(!session
        .record_overflow(400, &vec![b'x'; 65537], None)
        .unwrap());
}

#[tokio::test]
async fn ceiling_policy_is_clipped_to_remaining_request_allowance() {
    let (_dir, fake, session) = fixture();
    fake.setup.lock().unwrap()["ceiling"] = json!({"at_share":0.9,"wait_ms":300000});
    session
        .setup(&fake, &request(), Duration::from_secs(1))
        .await
        .unwrap();
    let budget = RequestBudget::admitted_at(tokio::time::Instant::now() - Duration::from_secs(200));
    let mut machine = session.ceiling_machine(&budget, None).unwrap();
    let action = session
        .begin_ceiling(&mut machine, &Clock, 95, 100, None)
        .unwrap();
    let thalamus_runner_core::compaction::rides::Action::Ride(request) = action else {
        panic!()
    };
    assert!(request.deadline_ms <= 150000);
    assert!(request.deadline_ms > 0);
}

#[test]
fn async_attachment_requires_all_ops_and_the_exact_serializer_profile() {
    let base = json!({"majors":[{"version":"compaction-provider/v1","ops":["role.describe","compaction.setup","view.get","compaction.ride"]}],"implementation_version":"fake","serializer_profiles":["anthropic-messages"]});
    super::super::check_describe(&base).unwrap();
    let mut wrong = base.clone();
    wrong["serializer_profiles"] = json!(["owned-broca"]);
    assert!(super::super::check_describe(&wrong).is_err());
    wrong = base;
    wrong["majors"][0]["ops"] = json!(["role.describe", "compaction.setup", "view.get"]);
    assert!(super::super::check_describe(&wrong).is_err());
}

#[test]
fn async_namespace_removes_only_the_unused_usage_tables() {
    let (_dir, fake, _session) = fixture();
    let tables: usize = fake.store.with_read(|conn| conn.query_row("SELECT COUNT(*) FROM sqlite_master WHERE name IN ('usage_facts','usage_boot_state')", [], |r| r.get(0))).unwrap();
    assert_eq!(tables, 0);
    let version: u32 = fake
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace=?1",
                [NAMESPACE],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(version, MIGRATIONS.last().unwrap().version);
}
