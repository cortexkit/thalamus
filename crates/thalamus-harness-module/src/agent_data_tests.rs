use crate::{
    agent_data_files::NativeFiles,
    tests::{open, scratch},
};
use cortexkit_role_agent_data::{errors::*, refs::*, Op};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Mutex};
use thalamus_harness::{agent_data::*, contract::*, ledger::*};
const CUT: &str = "0123456789abcdef0123456789abcdef";
#[derive(Default)]
struct MemoryDoor {
    items: Mutex<Vec<CutItem>>,
    refusal: Mutex<Option<RefusalCode>>,
}
impl Door for MemoryDoor {
    fn cover(&self, _: &str, stream: &str, _: &[u8]) -> Result<(), ErrorBody> {
        assert_eq!(stream, STREAM);
        Ok(())
    }
    fn admit(&self, item: &CutItem) -> Result<(), ErrorBody> {
        self.items.lock().unwrap().push(item.clone());
        Ok(())
    }
    fn read(&self, _: &CutId, _: &Refs) -> Result<Vec<CutItem>, ErrorBody> {
        if let Some(code) = self.refusal.lock().unwrap().clone() {
            return Err(ErrorBody::new(code, "door refusal"));
        }
        Ok(self.items.lock().unwrap().clone())
    }
}
struct Fixture {
    root: PathBuf,
    // Weak so restart tests release the writer lease when they drop the ledger.
    store: std::sync::Weak<cortexkit_store::SqliteStore>,
    ledger: crate::management::SharedLedger,
    record: SessionRecord,
    reference: Ref,
    session: SessionId,
    native: PathBuf,
}
impl Fixture {
    fn new(name: &str, held: bool) -> Self {
        let root = scratch::scratch(name);
        let (store, ledger) = open(&root.join("ledger.db"));
        let record = SessionRecord {
            harness: HarnessIdentity::Pi,
            native_id: NativeSessionId("native-session".into()),
            project_root: "/work/./project/".into(),
            lane: "rpc".into(),
        };
        let reference = record.reference().unwrap();
        let session = if held {
            SessionId("source-local-handle".into())
        } else {
            SessionId(reference.r#ref.clone())
        };
        let native = root.join("native-session.jsonl");
        let fixture = Self {
            root,
            store: std::sync::Arc::downgrade(&store),
            ledger,
            record,
            reference,
            session,
            native,
        };
        if held {
            fixture.messages(2);
            fixture
                .ledger
                .lock()
                .unwrap()
                .register_agent_session(&fixture.session, &fixture.record, Some(&fixture.native))
                .unwrap();
            fixture.accept("source-receipt");
        }
        fixture
    }
    fn messages(&self, count: usize) {
        let bytes = (0..count).map(|i| format!("{}\n", json!({"type":"message","id":format!("message-{i}"),"message":{"role":"assistant","stopReason":"stop","content":format!("row {i}")}}))).collect::<String>();
        std::fs::write(&self.native, bytes).unwrap();
    }
    fn accept(&self, id: &str) -> Receipt {
        self.ledger
            .lock()
            .unwrap()
            .accept(
                DeliveryRequest {
                    delivery_id: DeliveryId(id.into()),
                    session: self.session.clone(),
                    class: DeliveryClass::Queue,
                    origin: DeliveryOrigin::Person,
                    text: "exact text".into(),
                    template: None,
                    caller: DeliveryCaller::Core,
                    hold_limit: None,
                },
                Timestamp(10),
            )
            .unwrap()
            .receipt
    }
    fn params_for(&self, op: Op, cut: &str) -> Value {
        let mut params = json!({"refs":[self.reference],"cutId":cut});
        if op == Op::Busy {
            params.as_object_mut().unwrap().remove("cutId");
        }
        if op == Op::Release {
            params["holder"] = json!("receiving-mac");
        }
        params
    }
    fn call(&self, op: Op, door: &dyn Door) -> Result<Value, ErrorBody> {
        self.call_for(op, CUT, door)
    }
    fn call_for(&self, op: Op, cut: &str, door: &dyn Door) -> Result<Value, ErrorBody> {
        let bytes =
            serde_json::to_vec(&json!({"method":op.method(), "params":self.params_for(op,cut)}))
                .unwrap();
        crate::agent_data::dispatch_with_host(
            Some(&self.ledger),
            Some(&subc_protocol::Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            &bytes,
            door,
            None,
            &NativeFiles {
                roots: vec![self.root.clone()],
            },
        )
    }
    fn step(&self) -> Value {
        self.call(Op::Status, &UnwiredDoor).unwrap()["step"].clone()
    }
    fn rows(&self) -> Vec<Receipt> {
        self.ledger
            .lock()
            .unwrap()
            .session_receipts(&self.session)
            .unwrap()
    }
    fn register(&self) {
        self.ledger
            .lock()
            .unwrap()
            .register_agent_session(&self.session, &self.record, Some(&self.native))
            .unwrap();
    }
}

const NEXT_CUT: &str = "abcdefabcdefabcdefabcdefabcdefab";
const BASE_CUT: &str = "123456789abcdef0123456789abcdef0";

fn prepared_item(source: &Fixture, cut: &str) -> CutItem {
    source
        .ledger
        .lock()
        .unwrap()
        .prepared_agent_items(&CutId::new(cut).unwrap())
        .unwrap()
        .remove(0)
}

fn large_snapshot(source: &Fixture) {
    source
        .ledger
        .lock()
        .unwrap()
        .accept(
            DeliveryRequest {
                delivery_id: DeliveryId("large-receipt".into()),
                session: source.session.clone(),
                class: DeliveryClass::Queue,
                origin: DeliveryOrigin::Person,
                text: "x".repeat(2 * crate::engram_door::PAYLOAD_CAP + 127),
                template: None,
                caller: DeliveryCaller::Core,
                hold_limit: None,
            },
            Timestamp(11),
        )
        .unwrap();
}

fn aborted_partial_export(
    has_baseline: bool,
) -> (
    Fixture,
    std::sync::Arc<crate::engram_door::tests::FakeDoor>,
    CutItem,
    u64,
) {
    use crate::engram_door::{tests::FakeDoor, EngramDoor, PAYLOAD_CAP};
    let source = Fixture::new("session-door-aborted-partial", true);
    let fake = std::sync::Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    if has_baseline {
        source.call_for(Op::Prepare, BASE_CUT, &door).unwrap();
        source.call_for(Op::Export, BASE_CUT, &door).unwrap();
        source.call_for(Op::Abort, BASE_CUT, &door).unwrap();
    }
    let baseline_end = fake.stream(&source.reference.r#ref, STREAM).len();
    large_snapshot(&source);
    source.call(Op::Prepare, &door).unwrap();
    let item = prepared_item(&source, CUT);
    fake.lose_next_admit_reply();
    error(&source, Op::Export, &door, RefusalCode::Unavailable);
    let durable = fake.stream(&source.reference.r#ref, STREAM);
    assert_eq!(durable.len(), baseline_end + PAYLOAD_CAP);
    assert!(durable.len() < item.bytes.len());
    assert_eq!(durable, item.bytes[..durable.len()]);
    let calls_before_abort = fake.calls().len();
    source.call(Op::Abort, &door).unwrap();
    assert_eq!(
        fake.calls().len(),
        calls_before_abort,
        "abort must remain local"
    );
    source.accept("after-abort");
    source.messages(3);
    (source, fake, item, durable.len() as u64)
}

fn check_aborted_partial_export(has_baseline: bool) {
    use crate::engram_door::EngramDoor;
    let (source, fake, a, durable) = aborted_partial_export(has_baseline);
    let door = EngramDoor::new(fake.client());
    let start = fake.calls().len();
    source.call_for(Op::Prepare, NEXT_CUT, &door).unwrap();
    assert!(
        fake.stream(&source.reference.r#ref, STREAM) == a.bytes,
        "recovery must finish A before preparing B"
    );
    let b = prepared_item(&source, NEXT_CUT);
    source.call_for(Op::Export, NEXT_CUT, &door).unwrap();
    assert!(
        b.bytes.starts_with(&a.bytes),
        "fresh snapshot lost abandoned byte history"
    );
    assert!(
        fake.stream(&source.reference.r#ref, STREAM) == b.bytes,
        "aborted snapshot splice"
    );
    let mut end = durable;
    for (_, params) in fake
        .calls()
        .into_iter()
        .skip(start)
        .filter(|(op, _)| op == "session.admit")
    {
        assert_eq!(
            params["fromOffset"], end,
            "admit resumed inside stale durable bytes"
        );
        end += params["bytes"].as_str().unwrap().len() as u64 / 2;
    }
    assert_eq!(end, b.end_offset);
    fake.publish(NEXT_CUT);
    let receiver = Fixture::new("session-door-abort-receiver", false);
    receiver.messages(3);
    receiver.call_for(Op::Import, NEXT_CUT, &door).unwrap();
    receiver.call_for(Op::Activate, NEXT_CUT, &door).unwrap();
    assert!(
        receiver
            .rows()
            .iter()
            .any(|r| r.request.delivery_id.0 == "after-abort"),
        "receiver must fold the fresh full snapshot, not activate abandoned A"
    );
}

#[test]
fn session_door_partial_export_abort_then_prepare_keeps_complete_history() {
    check_aborted_partial_export(true);
}

#[test]
fn session_door_empty_baseline_abort_then_prepare_never_splices() {
    check_aborted_partial_export(false);
}

#[test]
fn session_door_successful_export_abort_then_prepare_appends_fresh_snapshot() {
    use crate::engram_door::{tests::FakeDoor, EngramDoor};
    let source = Fixture::new("session-door-abort-exported", true);
    let fake = std::sync::Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    source.call(Op::Prepare, &door).unwrap();
    let a = prepared_item(&source, CUT);
    source.call(Op::Export, &door).unwrap();
    source.call(Op::Abort, &door).unwrap();
    source.accept("after-abort");
    source.messages(3);
    let start = fake.calls().len();
    source.call_for(Op::Prepare, NEXT_CUT, &door).unwrap();
    assert!(!fake
        .calls()
        .into_iter()
        .skip(start)
        .any(|(op, _)| op == "session.admit"));
    let b = prepared_item(&source, NEXT_CUT);
    source.call_for(Op::Export, NEXT_CUT, &door).unwrap();
    assert!(b.bytes.starts_with(&a.bytes));
    assert_eq!(fake.stream(&source.reference.r#ref, STREAM), b.bytes);
    let admits = fake
        .calls()
        .into_iter()
        .skip(start)
        .filter(|(op, _)| op == "session.admit")
        .collect::<Vec<_>>();
    assert_eq!(admits.len(), 1);
    assert_eq!(admits[0].1["fromOffset"], a.end_offset);
}

fn check_damaged_abandoned_payload(missing: bool) {
    use crate::engram_door::EngramDoor;
    let (source, fake, mut item, _) = aborted_partial_export(false);
    let connection = rusqlite::Connection::open(source.root.join("ledger.db")).unwrap();
    if missing {
        connection
            .execute("DELETE FROM harness_agent_payload WHERE cut=?1", [CUT])
            .unwrap();
    } else {
        // Damage an as-yet-unadmitted byte, so only the original prepare digest
        // (not a comparison with the already-durable prefix) can detect it.
        let last = item.bytes.len() - 2;
        item.bytes[last] ^= 1;
        connection
            .execute(
                "UPDATE harness_agent_payload SET payload=?2 WHERE cut=?1",
                rusqlite::params![CUT, item.bytes],
            )
            .unwrap();
    }
    let before = fake.calls().len();
    let door = EngramDoor::new(fake.client());
    let error = source.call_for(Op::Prepare, NEXT_CUT, &door).unwrap_err();
    assert_eq!(error.code, RefusalCode::Unavailable);
    assert!(
        error.message.contains(if missing {
            "abandoned export payload missing"
        } else {
            "abandoned export payload checksum mismatch"
        }),
        "{}",
        error.message
    );
    assert_eq!(
        fake.calls().len(),
        before,
        "damaged history must be refused before any resume"
    );
    source.accept("after-refusal");
}

#[test]
fn session_door_missing_abandoned_payload_is_refused_before_resume() {
    check_damaged_abandoned_payload(true);
}

#[test]
fn session_door_corrupt_abandoned_payload_is_refused_before_resume() {
    check_damaged_abandoned_payload(false);
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn exported() -> (Fixture, MemoryDoor) {
    let source = Fixture::new("agent-data-source", true);
    let door = MemoryDoor::default();
    let prepared = source.call(Op::Prepare, &door).unwrap();
    assert_eq!(
        prepared["items"][0]["sessionRef"],
        thalamus_harness::frozen_ref::frozen_ref(
            "pi",
            &source.record.project_root,
            &source.record.native_id.0
        )
    );
    source.call(Op::Export, &door).unwrap();
    (source, door)
}

/// The bytes this module sends Entorhinal for a session in Prepare (`ref`,
/// `sessionRef`) and Export (`sessionRef`) are the frozen folder-based reference, written
/// out by hand: Entorhinal and Engram key on them, and they must equal the head's
/// Engram backup stream name, so neither may follow a change to the llm-runner
/// session reference.
#[test]
fn prepare_and_export_send_the_frozen_reference_bytes() {
    const PINNED: &str = "113c8847561ee3fc76459d5355ec03ce";
    let source = Fixture::new("agent-data-pinned-ref", true);
    assert_eq!(
        (
            source.record.project_root.as_str(),
            source.record.native_id.0.as_str()
        ),
        ("/work/./project/", "native-session"),
        "the pinned bytes are for this exact head"
    );
    let door = MemoryDoor::default();
    let prepared = source.call(Op::Prepare, &door).unwrap();
    assert_eq!(prepared["items"][0]["ref"], PINNED);
    assert_eq!(prepared["items"][0]["sessionRef"], PINNED);
    assert_eq!(prepared["external"][0]["ref"], PINNED);
    let exported = source.call(Op::Export, &door).unwrap();
    assert_eq!(exported["items"][0]["sessionRef"], PINNED);
    assert_eq!(
        crate::head_backup::stream_ref("pi", "/work/./project/", "native-session"),
        PINNED,
        "agent data and the head's backup stream must name the session alike"
    );
}
fn error(fixture: &Fixture, op: Op, door: &dyn Door, code: RefusalCode) {
    let refused = fixture.call(op, door).unwrap_err();
    assert_eq!(refused.code, code, "{}", op.method());
    assert!(may_refuse(op, &refused.code));
    refused.typed_detail().unwrap();
}
#[test]
fn activate_checks_native_files_missing_behind_equal_and_ahead() {
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-external", false);
    assert_eq!(
        receiver.call(Op::Diverged, &door).unwrap()["refs"][0]["state"],
        "at_cut"
    );
    receiver.call(Op::Import, &door).unwrap();
    assert!(receiver.rows().is_empty(), "staging touched live rows");
    error(
        &receiver,
        Op::Activate,
        &door,
        RefusalCode::ExternalNotPresent,
    );
    assert_eq!(receiver.step(), "imported");
    receiver.messages(1);
    error(
        &receiver,
        Op::Activate,
        &door,
        RefusalCode::ExternalNotPresent,
    );
    receiver.messages(3);
    error(&receiver, Op::Activate, &door, RefusalCode::LocalAdvanced);
    assert!(receiver.rows().is_empty());
    receiver.messages(2);
    receiver.call(Op::Activate, &door).unwrap();
    assert_eq!(receiver.step(), "activated");
    assert_eq!(receiver.rows()[0].request.delivery_id.0, "source-receipt");
}
#[test]
fn native_copy_ahead_is_a_fork_and_a_same_length_fork_is_not_equal() {
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-fork", false);
    receiver.messages(3);
    assert_eq!(
        receiver.call(Op::Diverged, &door).unwrap()["refs"][0]["state"],
        "advanced"
    );
    error(&receiver, Op::Import, &door, RefusalCode::LocalAdvanced);
    receiver.messages(2);
    let bytes = std::fs::read_to_string(&receiver.native)
        .unwrap()
        .replace("row 1", "fork!");
    std::fs::write(&receiver.native, bytes).unwrap();
    assert_eq!(
        receiver.call(Op::Diverged, &door).unwrap()["refs"][0]["state"],
        "advanced"
    );
}
#[test]
fn busy_prepare_import_activate_including_an_unregistered_native_turn() {
    let source = Fixture::new("agent-data-busy-source", true);
    let door = MemoryDoor::default();
    source
        .ledger
        .lock()
        .unwrap()
        .save_adapter_checkpoint("pi", &source.session, &json!({"active":true}))
        .unwrap();
    error(&source, Op::Prepare, &door, RefusalCode::Busy);
    assert_eq!(source.step(), "none");
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-busy-receiver", false);
    // A user can start the native session before the module has a session record.
    std::fs::write(&receiver.native, format!("{}\n", json!({"type":"message","id":"person-turn","message":{"role":"user","content":"new turn"}}))).unwrap();
    error(&receiver, Op::Import, &door, RefusalCode::Busy);
    receiver.messages(2);
    receiver.call(Op::Diverged, &door).unwrap();
    receiver.call(Op::Import, &door).unwrap();
    receiver.register();
    receiver
        .ledger
        .lock()
        .unwrap()
        .save_adapter_checkpoint("pi", &receiver.session, &json!({"active":true}))
        .unwrap();
    error(&receiver, Op::Activate, &door, RefusalCode::Busy);
    assert_eq!(receiver.step(), "imported");
}
#[test]
fn activate_preserves_live_and_staged_state_on_local_advanced() {
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-local-advance", false);
    receiver.messages(2);
    receiver.call(Op::Diverged, &door).unwrap();
    receiver.call(Op::Import, &door).unwrap();
    receiver.register();
    let advanced = receiver.accept("local-new-receipt");
    error(&receiver, Op::Activate, &door, RefusalCode::LocalAdvanced);
    assert_eq!(receiver.rows(), vec![advanced]);
    assert_eq!(receiver.step(), "imported");
    assert_eq!(
        receiver
            .ledger
            .lock()
            .unwrap()
            .prepared_agent_items(&CutId::new(CUT).unwrap())
            .unwrap()
            .len(),
        1
    );
}
#[test]
fn import_preserves_local_advanced_and_refusals_do_not_record_replies() {
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-import-advance", false);
    receiver.messages(2);
    receiver.call(Op::Diverged, &door).unwrap();
    receiver.register();
    let advanced = receiver.accept("local-new");
    error(&receiver, Op::Import, &door, RefusalCode::LocalAdvanced);
    assert_eq!(receiver.rows(), vec![advanced]);
    assert_eq!(receiver.step(), "none");
    *door.refusal.lock().unwrap() = Some(RefusalCode::CutNotReady);
    error(&receiver, Op::Diverged, &door, RefusalCode::CutNotReady);
    error(&receiver, Op::Import, &door, RefusalCode::CutNotReady);
}
#[test]
fn versions_digests_and_exact_items_refuse_before_staging() {
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-cut-validation", false);
    door.items.lock().unwrap()[0].format = "future/v9".into();
    error(
        &receiver,
        Op::Diverged,
        &door,
        RefusalCode::IncompatibleVersion,
    );
    error(
        &receiver,
        Op::Import,
        &door,
        RefusalCode::IncompatibleVersion,
    );
    door.items.lock().unwrap()[0].format = FORMAT.into();
    let original = door.items.lock().unwrap()[0].clone();
    door.items.lock().unwrap()[0].bytes[0] ^= 1;
    error(&receiver, Op::Import, &door, RefusalCode::DigestMismatch);
    *door.items.lock().unwrap() = vec![original.clone(), original.clone()];
    error(&receiver, Op::Import, &door, RefusalCode::InvalidRequest);
    *door.items.lock().unwrap() = vec![];
    error(&receiver, Op::Import, &door, RefusalCode::InvalidRequest);
    let mut unrelated = original;
    unrelated.reference = Ref::new("pi-session", "different");
    *door.items.lock().unwrap() = vec![unrelated];
    error(&receiver, Op::Import, &door, RefusalCode::InvalidRequest);
    assert_eq!(receiver.step(), "none");
    assert!(receiver.rows().is_empty());
}
#[test]
fn refusal_code_outside_its_step_row_never_escapes() {
    assert_eq!(
        constrain_refusal(
            Op::Export,
            ErrorBody::new(RefusalCode::Busy, "dependency busy")
        )
        .code,
        RefusalCode::Unavailable
    );
    assert_eq!(
        constrain_refusal(
            Op::Activate,
            ErrorBody::new(RefusalCode::IncompatibleVersion, "dependency version")
        )
        .code,
        RefusalCode::Unavailable
    );
    for op in Op::ALL {
        for code in RefusalCode::KNOWN {
            let answer = constrain_refusal(op, ErrorBody::new(code.clone(), "refusal"));
            assert!(
                may_refuse(op, &answer.code),
                "{} escaped {}",
                answer.code,
                op.method()
            );
        }
    }
}
#[test]
fn release_enforces_and_hides_source_and_abort_unfreezes() {
    let (source, door) = exported();
    assert!(matches!(
        source.ledger.lock().unwrap().accept(
            DeliveryRequest {
                delivery_id: DeliveryId("late".into()),
                session: source.session.clone(),
                class: DeliveryClass::Queue,
                origin: DeliveryOrigin::Person,
                text: "late".into(),
                template: None,
                caller: DeliveryCaller::Core,
                hold_limit: None
            },
            Timestamp(11)
        ),
        Err(LedgerError::Refused(LedgerRefusal::SessionMoving {
            holder: None
        }))
    ));
    assert_eq!(
        source.call(Op::Release, &door).unwrap(),
        json!({"enforced":true})
    );
    assert!(source.rows().is_empty());
    assert!(source
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId("source-receipt".into()))
        .unwrap()
        .is_none());
    assert!(
        matches!(source.ledger.lock().unwrap().agent_write_allowed(&source.session), Err(LedgerError::Refused(LedgerRefusal::SessionMoving { holder: Some(holder) })) if holder == "receiving-mac")
    );
    assert_eq!(
        source.call(Op::Release, &door).unwrap(),
        json!({"enforced":true})
    );
    error(&source, Op::Abort, &door, RefusalCode::InvalidState);
    let source = Fixture::new("agent-data-abort", true);
    let first = source.call(Op::Prepare, &door).unwrap();
    source.call(Op::Abort, &door).unwrap();
    source.accept("after-abort");
    assert_eq!(source.call(Op::Prepare, &door).unwrap(), first);
    error(&source, Op::Import, &door, RefusalCode::InvalidState);
}
#[test]
fn reopen_between_staging_and_activate_and_sql_failure_never_mix_live_rows() {
    let (_source, door) = exported();
    let mut receiver = Fixture::new("agent-data-crash", false);
    receiver.messages(2);
    receiver.call(Op::Import, &door).unwrap();
    let old = receiver.ledger.clone();
    drop(old);
    // Drop the last store owner before reopening: the persisted stage is the recovery source.
    let temporary = Fixture::new("agent-data-reopen-placeholder", false);
    let original = std::mem::replace(&mut receiver.ledger, temporary.ledger.clone());
    drop(original);
    receiver.ledger = open(&receiver.root.join("ledger.db")).1;
    assert_eq!(receiver.step(), "imported");
    assert!(receiver.rows().is_empty());
    let db = rusqlite::Connection::open(receiver.root.join("ledger.db")).unwrap();
    db.execute_batch("CREATE TRIGGER reject_activation BEFORE INSERT ON harness_agent_session BEGIN SELECT RAISE(ABORT,'simulated crash before session swap'); END;").unwrap();
    error(&receiver, Op::Activate, &door, RefusalCode::Unavailable);
    assert!(
        receiver.rows().is_empty(),
        "receipt swap survived a failed session swap"
    );
    assert_eq!(receiver.step(), "imported");
    db.execute_batch("DROP TRIGGER reject_activation").unwrap();
    receiver.call(Op::Activate, &door).unwrap();
    assert_eq!(receiver.rows().len(), 1);
    assert_eq!(receiver.step(), "activated");
}

#[tokio::test]
async fn internal_service_route_is_declared_and_admission_is_daemon_stamped() {
    use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};
    use subc_transport::write_frame;
    let manifest = crate::wire::manifest(None);
    assert!(manifest
        .capabilities
        .as_ref()
        .unwrap()
        .provides
        .iter()
        .any(|c| c == cortexkit_role_agent_data::PROVIDES));
    assert!(manifest.provides.iter().any(|r| matches!(r, subc_protocol::manifest::ProviderRole::InternalService { service_id, agent_facing, operations, .. } if service_id == cortexkit_role_agent_data::SERVICE_ID && !agent_facing && operations == cortexkit_role_agent_data::REQUIRED_OPS)));
    let fixture = Fixture::new("agent-data-wire", false);
    let (mut client, mut provider) = tokio::io::duplex(64 * 1024);
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let ledger = fixture.ledger.clone();
    let server = tokio::spawn(async move {
        crate::wire::serve(
            &mut provider,
            &tx,
            Some(ledger),
            std::sync::Arc::new(crate::health::Health::default()),
        )
        .await
    });
    let flags = Flags::new(false, Priority::Passive, false);
    for (channel, principal) in [
        (7u16, json!({"kind":"reserved","module_id":"entorhinal"})),
        (8, Value::Null),
    ] {
        let bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,"identity":BindIdentity::new("test", "session"),"principal":principal,"target":RouteTarget::InternalService { module_id: crate::MODULE_ID.into(), service_id: cortexkit_role_agent_data::SERVICE_ID.into() }});
        write_frame(
            &mut client,
            &Frame::build(
                FrameType::Request,
                flags,
                0,
                0,
                channel.into(),
                serde_json::to_vec(&bind).unwrap(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
    }
    write_frame(
        &mut client,
        &Frame::build(
            FrameType::Request,
            flags,
            7,
            1,
            100,
            br#"{"method":"agent_data.describe","params":{}}"#.to_vec(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let response = rx.recv().await.unwrap();
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["result"]["ref_kinds"], json!(REF_KINDS));
    write_frame(
        &mut client,
        &Frame::build(
            FrameType::Request,
            flags,
            8,
            1,
            101,
            b"invalid JSON".to_vec(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let response = rx.recv().await.unwrap();
    assert_eq!(response.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<ErrorBody>(&response.body)
            .unwrap()
            .code,
        RefusalCode::CallerForbidden
    );
    write_frame(
        &mut client,
        &Frame::build(FrameType::Goodbye, flags, 0, 0, 102, vec![]).unwrap(),
    )
    .await
    .unwrap();
    server.await.unwrap().unwrap();
}

#[test]
fn session_door_export_cover_import_activate_round_trip() {
    use crate::engram_door::{tests::FakeDoor, EngramDoor};
    let fake = std::sync::Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    let source = Fixture::new("session-door-round-trip-source", true);
    let receiver = Fixture::new("session-door-round-trip-receiver", false);
    source.call(Op::Prepare, &door).unwrap();
    fake.lag(true);
    error(&source, Op::Export, &door, RefusalCode::Unavailable);
    assert_eq!(
        source.step(),
        "prepared",
        "local durability is not export readiness"
    );
    fake.lag(false);
    source.call(Op::Export, &door).unwrap();
    assert_eq!(source.step(), "exported");
    fake.publish(CUT);
    receiver.call(Op::Import, &door).unwrap();
    assert!(receiver.rows().is_empty());
    receiver.messages(3);
    error(&receiver, Op::Activate, &door, RefusalCode::LocalAdvanced);
    assert_eq!(receiver.step(), "imported");
    receiver.messages(2);
    receiver.call(Op::Activate, &door).unwrap();
    assert_eq!(receiver.rows()[0].request.delivery_id.0, "source-receipt");
    assert_eq!(receiver.step(), "activated");
    source.call(Op::Release, &door).unwrap();
    assert_eq!(source.step(), "released");
    let calls = fake.calls();
    assert!(calls.iter().any(|(op, _)| op == "session.cover"));
    assert!(calls
        .iter()
        .any(|(op, params)| op == "session.read" && params["cutId"] == CUT));
    assert!(calls.iter().all(|(op, _)| [
        "session.admit",
        "session.read",
        "session.offsets",
        "session.cover"
    ]
    .contains(&op.as_str())));
}

#[test]
fn session_door_bad_digest_never_stages_or_activates() {
    use crate::engram_door::{tests::FakeDoor, EngramDoor};
    let fake = std::sync::Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    let source = Fixture::new("session-door-digest-source", true);
    let receiver = Fixture::new("session-door-digest-receiver", false);
    source.call(Op::Prepare, &door).unwrap();
    source.call(Op::Export, &door).unwrap();
    fake.publish(CUT);
    fake.corrupt_digest();
    error(&receiver, Op::Import, &door, RefusalCode::DigestMismatch);
    assert_eq!(receiver.step(), "none");
    assert!(receiver.rows().is_empty());
}

#[test]
fn session_door_keeps_opencode_and_pi_containers_separate() {
    use crate::engram_door::{tests::FakeDoor, EngramDoor};
    let fake = std::sync::Arc::new(FakeDoor::default());
    let door = EngramDoor::new(fake.client());
    let pi = SessionRecord {
        harness: HarnessIdentity::Pi,
        native_id: NativeSessionId("same-native-id".into()),
        project_root: "/work/project".into(),
        lane: "rpc".into(),
    };
    let opencode = SessionRecord {
        harness: HarnessIdentity::Opencode,
        ..pi.clone()
    };
    let pi_ref = pi.reference().unwrap();
    let oc_ref = opencode.reference().unwrap();
    assert_ne!(
        pi_ref.r#ref, oc_ref.r#ref,
        "one principal must not mix two harnesses in a container"
    );
    for (reference, bytes) in [
        (pi_ref.clone(), b"pi bytes".to_vec()),
        (oc_ref.clone(), b"opencode bytes".to_vec()),
    ] {
        door.admit(&CutItem {
            session_ref: reference.r#ref.clone(),
            reference,
            stream: STREAM.into(),
            format: FORMAT.into(),
            end_offset: bytes.len() as u64,
            digest: digest(&bytes),
            bytes,
        })
        .unwrap();
    }
    fake.publish(CUT);
    let items = door
        .read(
            &CutId::new(CUT).unwrap(),
            &Refs::new(vec![pi_ref.clone(), oc_ref.clone()]).unwrap(),
        )
        .unwrap();
    assert_eq!(items[0].bytes, b"pi bytes");
    assert_eq!(items[1].bytes, b"opencode bytes");
    assert_eq!(fake.stream(&pi_ref.r#ref, STREAM), b"pi bytes");
    assert_eq!(fake.stream(&oc_ref.r#ref, STREAM), b"opencode bytes");
}

#[test]
fn native_readers_use_jsonl_headers_and_opencode_storage_not_arrival_markers() {
    let fixture = Fixture::new("agent-data-native-formats", false);
    let files = NativeFiles {
        roots: vec![fixture.root.clone()],
    };
    std::fs::write(&fixture.native, "not a transcript").unwrap();
    assert_eq!(
        files.read(&fixture.record, None).busy,
        cortexkit_role_agent_data::busy::BusyState::Unknown
    );
    std::fs::write(
        &fixture.native,
        format!("{}\n", json!({"type":"session","id":"wrong-native"})),
    )
    .unwrap();
    assert!(files.read(&fixture.record, None).messages.is_none());
    std::fs::write(
        &fixture.native,
        format!(
            "{}\n",
            json!({"type":"session","id":fixture.record.native_id.0})
        ),
    )
    .unwrap();
    assert_eq!(files.read(&fixture.record, None).messages.unwrap().len(), 0);
    let path = fixture.root.join("opencode.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE message(id TEXT,session_id TEXT,data TEXT); CREATE TABLE part(id TEXT,message_id TEXT,data TEXT);").unwrap();
    db.execute(
        "INSERT INTO message VALUES ('message-0','native-session',?1)",
        [json!({"role":"assistant","time":{"completed":1}}).to_string()],
    )
    .unwrap();
    db.execute(
        "INSERT INTO part VALUES ('part-0','message-0',?1)",
        [json!({"type":"text","text":"native text"}).to_string()],
    )
    .unwrap();
    let mut record = fixture.record.clone();
    record.harness = HarnessIdentity::Opencode;
    record.lane = "v2".into();
    let view = files.read(&record, Some(&path));
    assert_eq!(view.busy, cortexkit_role_agent_data::busy::BusyState::Idle);
    let check = view.check(&record.native_id).unwrap();
    assert_eq!(check.last_message_id.as_deref(), Some("message-0"));
    db.execute(
        "UPDATE part SET data=?1",
        [json!({"type":"text","text":"changed native text"}).to_string()],
    )
    .unwrap();
    assert_eq!(
        external_state(&files.read(&record, Some(&path)), &check),
        ExternalState::Ahead
    );
}

#[test]
fn activate_marks_moved_sessions_and_preserves_monotonic_event_numbers() {
    use thalamus_harness::ledger::{HoldLimit, Ledger};
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-move-floor", false);
    let store = receiver.store.upgrade().unwrap();
    let path = receiver.root.join("ledger.db");
    let handle = crate::high_water::open(store.clone(), &path).unwrap();
    *receiver.ledger.lock().unwrap() = Ledger::open(store.clone(), HoldLimit(60_000))
        .unwrap()
        .with_high_water(handle.clone());
    receiver
        .ledger
        .lock()
        .unwrap()
        .save_adapter_checkpoint(
            "pi",
            &receiver.session,
            &json!({"sequence":2,"turn":"unchanged"}),
        )
        .unwrap();
    receiver.call(Op::Import, &door).unwrap();
    assert!(
        !store
            .with_read(|conn| thalamus_harness::high_water::is_moved(conn, &receiver.session.0))
            .unwrap(),
        "staging is not activation"
    );
    receiver.messages(2);
    let earliest = thalamus_high_water::now_ms();
    receiver.call(Op::Activate, &door).unwrap();
    assert!(store
        .with_read(|conn| thalamus_harness::high_water::is_moved(conn, &receiver.session.0))
        .unwrap());
    assert!(
        store
            .with_read(|conn| thalamus_harness::high_water::is_moved_reference(
                conn,
                &receiver.reference.r#ref
            ))
            .unwrap(),
        "activation must retain a stable bind-reference marker too"
    );
    let mut ledger = receiver.ledger.lock().unwrap();
    let restored: Value = ledger
        .adapter_checkpoint("pi", &receiver.session)
        .unwrap()
        .unwrap();
    let sequence = restored["sequence"].as_u64().unwrap();
    assert!(
        sequence >= earliest,
        "an earlier local checkpoint must not repeat the source's event ids"
    );
    assert_eq!(restored["turn"], "unchanged");
    let absent: Option<Value> = ledger
        .adapter_checkpoint("other-adapter", &receiver.session)
        .unwrap();
    assert!(absent.is_none());
    assert!(
        ledger
            .adapter_sequence_floor_for(&receiver.session)
            .unwrap()
            >= earliest,
        "an absent imported checkpoint must also start at the clock"
    );
    ledger
        .save_adapter_checkpoint(
            "pi",
            &receiver.session,
            &json!({"sequence":sequence+1,"turn":"unchanged"}),
        )
        .unwrap();
    let clock: u64 = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT value FROM high_water_clock WHERE family='session_event'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        clock,
        sequence + 1,
        "the imported gap and next event must count in the checkpoint transaction"
    );
    let alias = thalamus_harness::SessionHandle {
        id: SessionId("pi:native-session@new-host".into()),
        host: thalamus_harness::HostHandle {
            id: thalamus_harness::HostId("new-host".into()),
            harness: HarnessIdentity::Pi,
        },
        native_id: receiver.record.native_id.clone(),
    };
    assert_ne!(alias.id, receiver.session);
    ledger
        .prepare_adapter_session(&alias, &HarnessIdentity::Pi, None)
        .unwrap();
    assert!(
        ledger.adapter_sequence_floor_for(&alias.id).unwrap() >= earliest,
        "native identity must inherit the move floor before manager registration"
    );
    let unrelated = thalamus_harness::SessionHandle {
        id: SessionId("unrelated-local".into()),
        native_id: NativeSessionId("unrelated-native".into()),
        ..alias.clone()
    };
    ledger
        .prepare_adapter_session(&unrelated, &HarnessIdentity::Pi, None)
        .unwrap();
    assert_eq!(
        ledger.adapter_sequence_floor_for(&unrelated.id).unwrap(),
        0,
        "another native session must not inherit the marker"
    );
    let known_other_root = thalamus_harness::SessionHandle {
        id: SessionId("known-other-root".into()),
        ..alias.clone()
    };
    ledger
        .prepare_adapter_session(
            &known_other_root,
            &HarnessIdentity::Pi,
            Some("/not/the/imported/root"),
        )
        .unwrap();
    assert_eq!(
        ledger
            .adapter_sequence_floor_for(&known_other_root.id)
            .unwrap(),
        0,
        "a known root must use its exact bind reference"
    );
    ledger
        .register_agent_session(&alias.id, &receiver.record, Some(&receiver.native))
        .unwrap();
    let remapped = SessionId("registered-new-local-handle".into());
    ledger
        .register_agent_session(&remapped, &receiver.record, Some(&receiver.native))
        .unwrap();
    assert!(
        ledger.adapter_sequence_floor_for(&remapped).unwrap() >= earliest,
        "register_agent_session must carry the marker through local-id remapping"
    );
    drop(ledger);
    handle.close().unwrap();
    let reopened = crate::high_water::open(store.clone(), &path).unwrap();
    assert!(
        !reopened.report().scrubbed,
        "an agent move is not a store rewind"
    );
    assert!(
        store
            .with_read(|conn| thalamus_harness::high_water::is_moved(conn, &receiver.session.0))
            .unwrap(),
        "the v1 tag restriction must survive a restart"
    );
}

#[test]
fn dispatched_activation_keeps_checked_high_water_for_the_moved_checkpoint_jump() {
    use thalamus_harness::ledger::{HoldLimit, Ledger};
    let (_source, door) = exported();
    let receiver = Fixture::new("agent-data-dispatch-high-water", false);
    let store = receiver.store.upgrade().unwrap();
    let handle = crate::high_water::open(store.clone(), &receiver.root.join("ledger.db")).unwrap();
    *receiver.ledger.lock().unwrap() = Ledger::open(store.clone(), HoldLimit(60_000))
        .unwrap()
        .with_high_water(handle.clone());
    receiver
        .ledger
        .lock()
        .unwrap()
        .save_adapter_checkpoint(
            "pi",
            &receiver.session,
            &json!({"sequence":2,"turn":"unchanged"}),
        )
        .unwrap();
    receiver.call(Op::Import, &door).unwrap();
    receiver.messages(2);
    let earliest = thalamus_high_water::now_ms();
    receiver.call(Op::Activate, &door).unwrap();
    let mut dispatched = receiver.ledger.lock().unwrap().agent_data_handle();
    assert!(std::sync::Arc::ptr_eq(
        &handle,
        &dispatched
            .high_water()
            .expect("dispatched ledger dropped the original checked high-water handle")
    ));
    let checkpoint: Value = dispatched
        .adapter_checkpoint("pi", &receiver.session)
        .unwrap()
        .unwrap();
    let sequence = checkpoint["sequence"].as_u64().unwrap();
    assert!(
        sequence >= earliest,
        "moved event floor did not cross the dispatched handle"
    );
    assert_eq!(checkpoint["turn"], "unchanged");
    let clock = || {
        store
            .with_read(|c| {
                c.query_row(
                    "SELECT value FROM high_water_clock WHERE family='session_event'",
                    [],
                    |r| r.get::<_, u64>(0),
                )
            })
            .unwrap()
    };
    assert_eq!(
        clock(),
        sequence,
        "dispatched checkpoint jump was not counted on the original store clock"
    );
    dispatched
        .save_adapter_checkpoint(
            "pi",
            &receiver.session,
            &json!({"sequence":sequence+3,"turn":"unchanged"}),
        )
        .unwrap();
    assert_eq!(
        clock(),
        sequence + 3,
        "dispatched checkpoint growth was not counted on the original store clock"
    );
    handle.close().unwrap();
}
