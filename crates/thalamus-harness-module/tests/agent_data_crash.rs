use cortexkit_role_agent_data::{errors::ErrorBody, refs::*, request::Request};
use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::{
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
};
use thalamus_harness::{agent_data::*, contract::*, ledger::*};
use thalamus_harness_module::agent_data_files::NativeFiles;
#[path = "support/process.rs"]
mod process;
#[path = "support/scratch.rs"]
mod scratch;
const CUT: &str = "fedcba9876543210fedcba9876543210";
fn open(root: &Path) -> Ledger {
    let descriptor = StorageDescriptor {
        module_id: "thalamus-harness".into(),
        storage_namespace: "thalamus-harness".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: root.join("ledger.db").display().to_string(),
        },
    };
    Ledger::open(
        Arc::new(thalamus_harness_module::removals::open(&descriptor).unwrap()),
        HoldLimit(1000),
    )
    .unwrap()
}
#[derive(Default)]
struct MemoryDoor(Mutex<Vec<CutItem>>);
impl Door for MemoryDoor {
    fn cover(&self, _: &str, _: &str, _: &[u8]) -> Result<(), ErrorBody> {
        Ok(())
    }
    fn admit(&self, item: &CutItem) -> Result<(), ErrorBody> {
        self.0.lock().unwrap().push(item.clone());
        Ok(())
    }
    fn read(&self, _: &CutId, _: &Refs) -> Result<Vec<CutItem>, ErrorBody> {
        Ok(self.0.lock().unwrap().clone())
    }
}
fn request(method: &str, refs: &[Ref]) -> Request {
    Request::decode(method, &json!({"refs":refs,"cutId":CUT})).unwrap()
}
fn receipts(ledger: &Ledger, refs: &[Ref]) -> Vec<usize> {
    refs.iter()
        .map(|r| {
            ledger
                .session_receipts(&SessionId(r.r#ref.clone()))
                .unwrap()
                .len()
        })
        .collect()
}
#[test]
fn abrupt_exit_before_during_and_after_activation_recovers_whole_state() {
    let root = scratch::scratch("agent-data-abrupt-exit");
    let source_root = root.join("source");
    let receiver_root = root.join("receiver");
    scratch::create_private_dir_all(&source_root).unwrap();
    scratch::create_private_dir_all(&receiver_root).unwrap();
    let mut source = open(&source_root);
    let mut refs = Vec::new();
    for i in 0..2 {
        let native = format!("native-{i}");
        let path = source_root.join(format!("{native}.jsonl"));
        std::fs::write(&path, format!("{}\n", json!({"type":"message","id":format!("message-{i}"),"message":{"role":"assistant","content":"complete","stopReason":"stop"}}))).unwrap();
        std::fs::copy(&path, receiver_root.join(format!("{native}.jsonl"))).unwrap();
        let session = SessionId(format!("source-{i}"));
        let record = SessionRecord {
            harness: HarnessIdentity::Pi,
            native_id: NativeSessionId(native),
            project_root: "/work/./project/".into(),
            lane: "rpc".into(),
        };
        source
            .register_agent_session(&session, &record, Some(&path))
            .unwrap();
        source
            .accept(
                DeliveryRequest {
                    delivery_id: DeliveryId(format!("receipt-{i}")),
                    session,
                    class: DeliveryClass::Queue,
                    origin: DeliveryOrigin::Person,
                    text: "held".into(),
                    template: None,
                    caller: DeliveryCaller::Core,
                    hold_limit: None,
                },
                Timestamp(0),
            )
            .unwrap();
        refs.push(record.reference().unwrap());
    }
    let door = MemoryDoor::default();
    let source_files = NativeFiles {
        roots: vec![source_root],
    };
    source
        .agent_data(&request("agent_data.prepare", &refs), &source_files, &door)
        .unwrap();
    source
        .agent_data(&request("agent_data.export", &refs), &source_files, &door)
        .unwrap();
    let mut receiver = open(&receiver_root);
    receiver
        .agent_data(
            &request("agent_data.import", &refs),
            &NativeFiles {
                roots: vec![receiver_root.clone()],
            },
            &door,
        )
        .unwrap();
    assert_eq!(receipts(&receiver, &refs), vec![0, 0]);
    drop(receiver);
    for (mode, exit, expected) in [
        ("before", 91, vec![0, 0]),
        ("during", 92, vec![0, 0]),
        ("after", 93, vec![1, 1]),
    ] {
        let mut child = Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", "agent_data_crash_child", "--nocapture"])
            .env("THALAMUS_AGENT_CRASH_ROOT", &receiver_root)
            .env("THALAMUS_AGENT_CRASH_MODE", mode);
        process::set_test_child_umask(&mut child);
        let output = child.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(exit),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let receiver = open(&receiver_root);
        assert_eq!(
            receipts(&receiver, &refs),
            expected,
            "mixed rows after {mode}"
        );
        let status = receiver
            .prepared_agent_items(&CutId::new(CUT).unwrap())
            .unwrap();
        assert_eq!(status.len(), if mode == "after" { 0 } else { 2 });
        drop(receiver);
    }
    drop(source);
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn agent_data_crash_child() {
    let Some(root) = std::env::var_os("THALAMUS_AGENT_CRASH_ROOT") else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    let mut ledger = open(&root);
    let mode = std::env::var("THALAMUS_AGENT_CRASH_MODE").unwrap();
    if mode == "before" {
        std::process::exit(91);
    }
    let items = ledger
        .prepared_agent_items(&CutId::new(CUT).unwrap())
        .unwrap();
    if mode == "during" {
        let descriptor = StorageDescriptor {
            module_id: "thalamus-harness".into(),
            storage_namespace: "thalamus-harness".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: root.join("ledger.db").display().to_string(),
            },
        };
        drop(ledger);
        let store: SqliteStore = thalamus_harness_module::removals::open(&descriptor).unwrap();
        store
            .with_conn_fenced::<()>(|tx| {
                tx.execute("UPDATE harness_agent_swap SET active=1", [])?;
                let snapshot: Snapshot = serde_json::from_slice(
                    items[0]
                        .bytes
                        .split(|b| *b == b'\n')
                        .rev()
                        .find(|b| !b.is_empty())
                        .unwrap(),
                )
                .unwrap();
                let receipt = &snapshot.receipts[0];
                tx.execute(
                    "INSERT INTO harness_delivery VALUES (?1,?2,'accepted',?3,'crash-fixture',?1)",
                    rusqlite::params![
                        receipt.request.delivery_id.0,
                        receipt.request.session.0,
                        serde_json::to_string(receipt).unwrap()
                    ],
                )?;
                // Exit with an uncommitted half-swap; neither Drop nor rollback gets to run.
                std::process::exit(92);
            })
            .unwrap();
        unreachable!();
    }
    let refs: Vec<_> = items.iter().map(|i| i.reference.clone()).collect();
    ledger
        .agent_data(
            &request("agent_data.activate", &refs),
            &NativeFiles { roots: vec![root] },
            &UnwiredDoor,
        )
        .unwrap();
    std::process::exit(93);
}
