use crate::{
    core_client::*,
    health::Health,
    management::{self, SharedLedger},
    wire, MODULE_ID,
};
use async_trait::async_trait;
use cortexkit_store::{Migration, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, Priority};
use subc_transport::{read_frame, write_frame};
use thalamus_harness::{contract::*, ledger::*};
#[path = "../tests/support/scratch.rs"]
pub(crate) mod scratch;

fn ack(path: &Path) -> ModuleHelloAckBody {
    ModuleHelloAckBody {
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: MODULE_ID.into(),
                storage_namespace: MODULE_ID.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        ),
    }
}
pub(crate) fn open(path: &Path) -> (Arc<SqliteStore>, SharedLedger) {
    let (store, ledger, _) = wire::open_ledger(&ack(path)).unwrap();
    (store, ledger)
}

#[test]
fn absent_opencode_rows_config_keeps_agent_data_byte_identical() {
    use cortexkit_role_agent_data::Op;
    use serde_json::json;
    use subc_protocol::Principal;
    use thalamus_harness::agent_data::UnwiredDoor;
    let root = scratch::scratch("absent-opencode-rows");
    let (store, ledger) = open(&root.join("ledger.db"));
    let (_, rows) = wire::parse_runtime_config(br#"{"executable":"","plugin":""}"#).unwrap();
    assert!(rows.is_none());
    let participant = crate::agent_data::Participant::open(store.clone(), rows).unwrap();
    assert!(participant.is_none());
    let caller = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    for op in [
        Op::Describe,
        Op::Busy,
        Op::Status,
        Op::Prepare,
        Op::Export,
        Op::Abort,
    ] {
        let params = if op == Op::Describe {
            json!({})
        } else if op == Op::Busy {
            json!({"refs":[]})
        } else {
            json!({"refs":[],"cutId":"0123456789abcdef0123456789abcdef"})
        };
        let bytes = serde_json::to_vec(&json!({"method":op.method(),"params":params})).unwrap();
        let before = crate::agent_data::dispatch_with_door(
            Some(&ledger),
            Some(&caller),
            &bytes,
            &UnwiredDoor,
        );
        let after = crate::agent_data::dispatch_with_participant(
            Some(&ledger),
            Some(&caller),
            &bytes,
            &UnwiredDoor,
            participant.as_ref(),
        );
        assert_eq!(
            serde_json::to_vec(&before).unwrap(),
            serde_json::to_vec(&after).unwrap()
        );
    }
    assert_eq!(
        store
            .with_conn(|c| c.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name LIKE 'oc_%'",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
        0
    );
}

#[test]
fn runtime_config_extracts_only_the_optional_rows_block() {
    let (launch,rows)=wire::parse_runtime_config(br#"{"executable":"/bin/oc","plugin":"/plugin","opencode_rows":{"database":"/private/opencode.db","server_url":"http://127.0.0.1:12345"}}"#).unwrap();
    assert_eq!(launch.unwrap().executable, Path::new("/bin/oc"));
    let rows = rows.unwrap();
    assert_eq!(rows.database, Path::new("/private/opencode.db"));
    assert_eq!(rows.busy_timeout_ms, 1000);
    assert!(
        wire::parse_runtime_config(br#"{"executable":"","plugin":"","unknown":true}"#)
            .unwrap()
            .0
            .is_err()
    );
    assert!(wire::parse_runtime_config(br#"{"opencode_rows":{"database":"/db","server_url":"http://127.0.0.1:12345","unknown":true}}"#).is_err());
}
fn delivery(id: &str) -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: SessionId("session".into()),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::Person,
        text: "exact\0text\n🧭".into(),
        caller: DeliveryCaller::Core,
        hold_limit: None,
    }
}
fn add_callback(ledger: &SharedLedger, id: &str) -> Callback {
    let mut ledger = ledger.lock().unwrap();
    ledger.accept(delivery(id), Timestamp(10)).unwrap();
    ledger
        .transition(
            &DeliveryId(id.into()),
            ReceiptState::NotSent {
                reason: NotSentReason::AdapterRefused {
                    refusal: DeliverError::NoAdapter,
                },
            },
            Timestamp(11),
        )
        .unwrap();
    ledger.pending_callbacks().unwrap().last().unwrap().clone()
}

#[derive(Default)]
struct Fake {
    replies: Mutex<VecDeque<Result<Vec<u8>, CoreError>>>,
    calls: Mutex<Vec<(String, Vec<u8>)>>,
}
impl Fake {
    fn replies(replies: impl IntoIterator<Item = Result<Vec<u8>, CoreError>>) -> Self {
        Self {
            replies: Mutex::new(replies.into_iter().collect()),
            ..Self::default()
        }
    }
}
#[async_trait]
impl CoreClient for Fake {
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        self.calls.lock().unwrap().push((op.into(), body));
        self.replies.lock().unwrap().pop_front().unwrap_or_else(|| {
            Err(CoreError {
                code: None,
                message: "core unreachable".into(),
            })
        })
    }
}
#[derive(Default)]
struct Hung;
#[async_trait]
impl CoreClient for Hung {
    async fn call(&self, _: &str, _: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        std::future::pending().await
    }
}

#[test]
fn daemon_descriptor_is_required_owned_and_leased() {
    let dir = scratch::scratch("descriptor");
    let path = dir.join("store.db");
    let mut missing = ack(&path);
    missing.storage = None;
    assert!(wire::open_ledger(&missing).is_err());
    missing.storage = Some(serde_json::json!({"path":"not-a-descriptor"}));
    assert!(wire::open_ledger(&missing).is_err());
    missing = ack(&path);
    missing.storage.as_mut().unwrap()["module_id"] = serde_json::json!("thalamus");
    assert!(wire::open_ledger(&missing).is_err());
    assert!(!path.exists(), "invalid descriptors must not open a store");
    let (_store, _ledger) = open(&path);
    assert!(
        wire::open_ledger(&ack(&path)).is_err(),
        "a second writer cannot share the lease"
    );
}

#[test]
fn schema_ahead_is_refused_without_opening_ledger() {
    let path = scratch::scratch("schema-ahead").join("store.db");
    {
        let (store, _ledger) = open(&path);
        store
            .migrate(
                HARNESS_LEDGER_NAMESPACE,
                &[Migration {
                    version: 6,
                    statements: "SELECT 1;",
                }],
            )
            .unwrap();
    }
    let error = wire::open_ledger(&ack(&path))
        .err()
        .expect("schema-ahead store was admitted")
        .to_string();
    assert!(
        error.contains("SchemaAhead")
            && error.contains("recorded: 6")
            && error.contains("supported: 5"),
        "{error}"
    );
}

#[test]
fn closed_delivery_contract_records_no_adapter_for_every_class_and_origin() {
    let path = scratch::scratch("deliver").join("store.db");
    let (_store, ledger) = open(&path);
    for (n, (class, origin)) in [
        (DeliveryClass::Steer, DeliveryOrigin::Person),
        (DeliveryClass::Queue, DeliveryOrigin::Person),
        (DeliveryClass::Steer, DeliveryOrigin::SystemNotice),
        (DeliveryClass::Queue, DeliveryOrigin::SystemNotice),
    ]
    .into_iter()
    .enumerate()
    {
        let mut request = delivery(&format!("effect-{n}"));
        request.class = class;
        request.origin = origin;
        let body = serde_json::json!({"method":"harness.deliver","params":request});
        let result =
            management::dispatch(serde_json::from_value(body.clone()).unwrap(), &ledger).unwrap();
        assert_eq!(result["ok"], false);
        assert_eq!(result["error"], "no_adapter");
        assert_eq!(result["receipt"]["state"]["state"], "not_sent");
        assert_eq!(result["receipt"]["request"]["text"], request.text);
        assert_eq!(
            management::dispatch(serde_json::from_value(body).unwrap(), &ledger).unwrap(),
            result,
            "duplicate returns the stored refusal"
        );
    }
    assert_eq!(ledger.lock().unwrap().pending_callbacks().unwrap().len(), 4);
    let mut body = serde_json::json!({"method":"harness.deliver","params":delivery("effect-0")});
    body["params"]["text"] = serde_json::json!("different");
    assert!(management::dispatch(serde_json::from_value(body).unwrap(), &ledger).is_err());
    for body in [
        serde_json::json!({"method":"harness.unknown"}),
        serde_json::json!({"method":"harness.describe","extra":true}),
        serde_json::json!({"method":"harness.deliver","params":{"class":"teleport"}}),
    ] {
        assert!(serde_json::from_value::<management::Request>(body).is_err());
    }
    let mut unknown = serde_json::json!({"method":"harness.deliver","params":delivery("fresh")});
    unknown["params"]["extra"] = serde_json::json!(true);
    assert!(serde_json::from_value::<management::Request>(unknown).is_err());
    assert_eq!(management::describe()["adapters"][0]["harness"], "opencode");
    assert_eq!(management::describe()["admitted_adapters"], 0);
}

#[tokio::test]
async fn receipt_wire_body_is_callback_and_ack_is_explicit() {
    let path = scratch::scratch("receipt-ack").join("store.db");
    let (_store, ledger) = open(&path);
    let callback = add_callback(&ledger, "effect");
    let fake = Fake::replies([
        Ok(br#"{"ok":false}"#.to_vec()),
        Ok(br#"{"ok":"true"}"#.to_vec()),
        Ok(br#"{"result":{"ok":true}}"#.to_vec()),
        Ok(br#"{"ok":true}"#.to_vec()),
    ]);
    let health = Health::default();
    for _ in 0..3 {
        assert_eq!(drain_once(&ledger, &fake, &health).await.unwrap(), 0);
        assert_eq!(
            ledger.lock().unwrap().pending_callbacks().unwrap(),
            vec![callback.clone()]
        );
    }
    assert_eq!(drain_once(&ledger, &fake, &health).await.unwrap(), 1);
    assert!(ledger
        .lock()
        .unwrap()
        .pending_callbacks()
        .unwrap()
        .is_empty());
    for (op, bytes) in fake.calls.lock().unwrap().iter() {
        assert_eq!(op, "delivery.receipt");
        assert_eq!(bytes, &serde_json::to_vec(&callback).unwrap());
        let wire: serde_json::Value =
            serde_json::from_slice(&management_envelope(op, bytes).unwrap()).unwrap();
        assert_eq!(
            wire,
            serde_json::json!({"method":"delivery.receipt","params":callback})
        );
    }
}

#[tokio::test]
async fn refused_callback_is_left_unacknowledged_across_restart() {
    for code in [
        "unauthorized_caller",
        "conflicting_receipt",
        "backwards_transition",
        "unknown_effect",
    ] {
        let path = scratch::scratch(code).join("store.db");
        let callback;
        {
            let (_store, ledger) = open(&path);
            callback = add_callback(&ledger, "refused-effect");
            let fake = Fake::replies([Ok(serde_json::to_vec(
                &serde_json::json!({"error":{"code":code}}),
            )
            .unwrap())]);
            let health = Health::default();
            health.storage(None);
            health.connected(true);
            assert_eq!(drain_once(&ledger, &fake, &health).await.unwrap(), 0);
            assert_eq!(
                ledger.lock().unwrap().pending_callbacks().unwrap(),
                vec![callback.clone()],
                "refused callback must remain unacknowledged"
            );
            let refusals = ledger.lock().unwrap().callback_refusals().unwrap();
            assert_eq!(refusals.len(), 1);
            assert_eq!(refusals[0].code, code);
            assert!(refusals[0].refused_at.0 > 0);
            assert_eq!(drain_once(&ledger, &fake, &health).await.unwrap(), 0);
            assert_eq!(fake.calls.lock().unwrap().len(), 1);
            assert_eq!(
                health.report().0,
                subc_protocol::session::HealthStatus::Degraded
            );
            assert!(health.report().1.unwrap().contains("refused-effect"));
        }
        let (_store, ledger) = open(&path);
        let fake = Fake::replies([Ok(br#"{"ok":true}"#.to_vec())]);
        let health = Health::default();
        assert_eq!(drain_once(&ledger, &fake, &health).await.unwrap(), 0);
        assert_eq!(fake.calls.lock().unwrap().len(), 0);
        assert_eq!(
            ledger.lock().unwrap().pending_callbacks().unwrap(),
            vec![callback]
        );
        assert!(health.report().2["components"]["receipt_outbox"]["reason"]
            .as_str()
            .unwrap()
            .contains(code));
    }
}

#[tokio::test]
async fn transport_terminal_refusal_is_durable_too() {
    let path = scratch::scratch("error-frame").join("store.db");
    let (_store, ledger) = open(&path);
    add_callback(&ledger, "effect");
    let fake = Fake::replies([Err(CoreError {
        code: Some("unauthorized_caller".into()),
        message: "refused".into(),
    })]);
    drain_once(&ledger, &fake, &Health::default())
        .await
        .unwrap();
    assert_eq!(
        ledger.lock().unwrap().callback_refusals().unwrap()[0].code,
        "unauthorized_caller"
    );
}

#[tokio::test]
async fn transient_callback_retries_after_restart_in_sequence() {
    let path = scratch::scratch("retry").join("store.db");
    let first;
    let second;
    {
        let (_store, ledger) = open(&path);
        first = add_callback(&ledger, "effect-a");
        second = add_callback(&ledger, "effect-b");
        let fake = Fake::default();
        assert_eq!(
            drain_once(&ledger, &fake, &Health::default())
                .await
                .unwrap(),
            0
        );
        assert!(ledger
            .lock()
            .unwrap()
            .callback_refusals()
            .unwrap()
            .is_empty());
    }
    let (_store, ledger) = open(&path);
    let fake = Fake::replies([
        Ok(br#"{"ok":true}"#.to_vec()),
        Ok(br#"{"ok":true}"#.to_vec()),
    ]);
    assert_eq!(
        drain_once(&ledger, &fake, &Health::default())
            .await
            .unwrap(),
        2
    );
    let calls = fake.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(_, b)| serde_json::from_slice::<Callback>(b).unwrap().sequence)
            .collect::<Vec<_>>(),
        [first.sequence, second.sequence]
    );
}

#[tokio::test]
async fn a_resolution_cannot_overtake_its_unacknowledged_recipient() {
    let path = scratch::scratch("recipient-order").join("store.db");
    let (_store, ledger) = open(&path);
    {
        let mut l = ledger.lock().unwrap();
        l.accept(delivery("effect"), Timestamp(1)).unwrap();
        l.transition(
            &DeliveryId("effect".into()),
            ReceiptState::HandedToHost,
            Timestamp(2),
        )
        .unwrap();
        l.transition(
            &DeliveryId("effect".into()),
            ReceiptState::OutcomeUnknown,
            Timestamp(3),
        )
        .unwrap();
        l.transition(
            &DeliveryId("effect".into()),
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: MessageId("row".into()),
                },
            },
            Timestamp(4),
        )
        .unwrap();
    }
    let fake = Fake::replies([
        Ok(br#"{"ok":false}"#.to_vec()),
        Ok(br#"{"ok":true}"#.to_vec()),
        Ok(br#"{"ok":true}"#.to_vec()),
    ]);
    assert_eq!(
        drain_once(&ledger, &fake, &Health::default())
            .await
            .unwrap(),
        0
    );
    assert_eq!(fake.calls.lock().unwrap().len(), 1);
    assert_eq!(
        drain_once(&ledger, &fake, &Health::default())
            .await
            .unwrap(),
        2
    );
    let calls = fake.calls.lock().unwrap();
    let seq: Vec<_> = calls
        .iter()
        .map(|(_, b)| serde_json::from_slice::<Callback>(b).unwrap().sequence)
        .collect();
    assert_eq!(seq[0], seq[1]);
    assert!(seq[2] > seq[1]);
}

#[tokio::test(start_paused = true)]
async fn still_current_is_closed_and_timeout_never_means_current() {
    let request = CurrentRequest {
        effect_id: DeliveryId("effect".into()),
        session: SessionId("session".into()),
        class: DeliveryClass::Queue,
    };
    let fake = Fake::replies([
        Ok(br#"{"current":true}"#.to_vec()),
        Ok(br#"{"current":false,"reason":"stale"}"#.to_vec()),
        Ok(br#"{"current":false}"#.to_vec()),
        Ok(br#"{"current":true,"extra":1}"#.to_vec()),
        Err(CoreError {
            code: None,
            message: "unreachable".into(),
        }),
    ]);
    assert_eq!(still_current(&fake, &request).await, Currentness::Current);
    assert_eq!(
        still_current(&fake, &request).await,
        Currentness::NotCurrent {
            reason: "stale".into()
        }
    );
    for _ in 0..3 {
        assert!(matches!(
            still_current(&fake, &request).await,
            Currentness::Unavailable { .. }
        ));
    }
    let started = tokio::time::Instant::now();
    assert!(matches!(
        still_current(&Hung, &request).await,
        Currentness::Unavailable { .. }
    ));
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    let calls = fake.calls.lock().unwrap();
    assert_eq!(calls[0].0, "delivery.still_current");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&calls[0].1).unwrap(),
        serde_json::json!({"effect_id":"effect","session":"session","class":"queue"})
    );
}

fn frame(channel: u16, corr: u64, body: serde_json::Value) -> Frame {
    Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        channel,
        if channel == 0 { 0 } else { 7 },
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn hello_announces_independent_identity_health_and_storage() {
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let task = tokio::spawn(async move { wire::handshake(&mut module, None).await });
    let hello = read_frame(&mut daemon).await.unwrap().unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    assert_eq!(hello.header.channel, 0);
    let body: subc_protocol::ModuleHelloBody = serde_json::from_slice(&hello.body).unwrap();
    assert_eq!(body.manifest.module_id, MODULE_ID);
    assert_eq!(body.control_ops.unwrap(), ["health.check"]);
    assert!(body.manifest.bindings.unwrap().storage.owns_schema);
    assert!(body.launch_nonce.is_none());
    let ack = ack(&scratch::scratch("hello").join("store.db"));
    write_frame(
        &mut daemon,
        &Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(task.await.unwrap().unwrap().storage, ack.storage);
}

#[tokio::test(start_paused = true)]
async fn hello_timeout_and_rejection_are_bounded() {
    let (mut module, _daemon) = tokio::io::duplex(16_384);
    assert!(wire::handshake(&mut module, None)
        .await
        .unwrap_err()
        .to_string()
        .contains("timed out"));
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let task = tokio::spawn(async move { wire::handshake(&mut module, None).await });
    read_frame(&mut daemon).await.unwrap().unwrap();
    write_frame(
        &mut daemon,
        &Frame::build(
            FrameType::Error,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            br#"{"code":"unauthorized","message":"bad nonce"}"#.to_vec(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert!(task
        .await
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("unauthorized"));
}

#[tokio::test]
async fn exits_successfully_on_daemon_eof() {
    let (mut module, daemon) = tokio::io::duplex(16_384);
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    drop(daemon);
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        wire::serve(&mut module, &tx, None, Arc::new(Health::default())),
    )
    .await
    .expect("daemon EOF did not stop control loop");
    assert!(
        result.is_ok(),
        "daemon EOF must be a successful exit: {result:?}"
    );
}

#[tokio::test]
async fn control_stays_responsive_during_hung_core_and_correlates_replies() {
    let path = scratch::scratch("responsive").join("store.db");
    let (store, ledger) = open(&path);
    add_callback(&ledger, "effect");
    let health = Arc::new(Health::default());
    health.storage(None);
    health.connected(true);
    let drainer = spawn_drainer(ledger.clone(), store, Arc::new(Hung), health.clone());
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let control =
        tokio::spawn(async move { wire::serve(&mut module, &tx, Some(ledger), health).await });
    for (corr, body) in [
        (2, serde_json::json!({"op":"health.check"})),
        (3, serde_json::json!({"op":"unknown"})),
        (4, serde_json::json!({"op":"health.check"})),
    ] {
        write_frame(&mut daemon, &frame(0, corr, body))
            .await
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.header.corr, corr);
        assert_eq!(
            response.header.ty,
            if corr == 3 {
                FrameType::Error
            } else {
                FrameType::Response
            }
        );
        if corr != 3 {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["status"],
                "ok"
            );
        }
    }
    write_frame(
        &mut daemon,
        &frame(2, 5, serde_json::json!({"method":"harness.describe"})),
    )
    .await
    .unwrap();
    let response = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.header.epoch, 7);
    assert_eq!(response.header.channel, 2);
    assert_eq!(response.header.corr, 5);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["result"]
            ["admitted_adapters"],
        0
    );
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
    drainer.abort();
}

/// A runner operation is routed by its method at any size the transport carries. A
/// ~100 KB `session.send` (Magic Context's historian sends are larger than 64 KiB)
/// reaches the runner surface, here unwired, rather than the management parser and its
/// 64 KiB cap; a frame exactly at the llm-runner contract's 4,194,304-byte limit is
/// still a runner request; one byte over it gets the runner's own refusal naming the
/// size and the limit. A management request keeps the 64 KiB cap.
#[tokio::test]
async fn runner_requests_are_routed_by_method_up_to_the_contract_frame_limit() {
    let (mut module, mut daemon) = tokio::io::duplex(1 << 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let control = tokio::spawn(async move {
        wire::serve(&mut module, &tx, None, Arc::new(Health::default())).await
    });
    let send = |prompt: usize| serde_json::json!({"method":"session.send","params":{"prompt":"x".repeat(prompt),"send_id":"s"}});
    // The prompt length that makes the whole frame, header included, exactly the limit.
    let base = serde_json::to_vec(&send(0)).unwrap().len();
    let at_limit = wire::RUNNER_FRAME_LIMIT - subc_protocol::HEADER_LEN - base;
    let cases = [
        (1, send(100_000)),
        (
            2,
            serde_json::json!({"method":"harness.describe","params":{"pad":"x".repeat(100_000)}}),
        ),
        (3, send(at_limit)),
        (4, send(at_limit + 1)),
    ];
    let mut answers = Vec::new();
    for (corr, body) in cases {
        let request = frame(2, corr, body);
        let length = request.body.len() + subc_protocol::HEADER_LEN;
        write_frame(&mut daemon, &request).await.unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.header.corr, corr);
        assert_eq!(response.header.ty, FrameType::Error);
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        answers.push((length, body));
    }
    let unwired = |body: &serde_json::Value| {
        body["code"] == "transient" && body["message"] == "the llm-runner surface is not available"
    };
    assert!(unwired(&answers[0].1), "{}", answers[0].1);
    assert_eq!(answers[1].1["code"], "invalid_request");
    assert_eq!(answers[1].1["message"], "request exceeds 64 KiB");
    assert_eq!(answers[2].0, wire::RUNNER_FRAME_LIMIT);
    assert!(unwired(&answers[2].1), "{}", answers[2].1);
    assert_eq!(answers[3].0, 4_194_305);
    assert_eq!(
        answers[3].1,
        serde_json::json!({
            "code": "invalid_params",
            "message": "the request exceeds the transport frame limit",
            "detail": {"field": "request", "bytes": 4_194_305, "limit": 4_194_304},
        })
    );
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
}

/// Entorhinal must discover the harness's agent-data service now that exports use Engram.
#[test]
fn manifest_announces_agent_data_with_all_harness_session_types() {
    let manifest = serde_json::to_value(wire::manifest(None)).unwrap();
    let text = manifest.to_string();
    assert!(
        text.contains(cortexkit_role_agent_data::PROVIDES),
        "manifest omits {}: {manifest}",
        cortexkit_role_agent_data::PROVIDES
    );
    assert!(
        text.contains(cortexkit_role_agent_data::SERVICE_ID),
        "manifest omits service {}: {manifest}",
        cortexkit_role_agent_data::SERVICE_ID
    );
    let root = scratch::scratch("announced-agent-data-kinds");
    let (_, ledger) = open(&root.join("ledger.db"));
    let principal = subc_protocol::Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let described = crate::agent_data::dispatch(
        Some(&ledger),
        Some(&principal),
        br#"{"method":"agent_data.describe","params":{}}"#,
    )
    .unwrap();
    assert_eq!(
        described["ref_kinds"],
        serde_json::json!(["opencode-session", "pi-session", "claude-code-session"])
    );
    drop(ledger);
    std::fs::remove_dir_all(root).unwrap();
}
