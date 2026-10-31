use super::*;
use crate::compaction::{
    client::{Client, Error as ClientError, Transport},
    service::{Compaction, Item, Project, Routes, SessionCompaction, SetupInput},
};
use std::{
    io::{BufRead, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

const ROOT: &str = "THALAMUS_SETUP_REPLAY_TEST_ROOT";
const PROBE: &str = "runner::tests::setup_crash::setup_replay_child";
const POINT: &str = "SetupAcceptedBeforeReceipt";

struct FileProvider(PathBuf);

fn durable(path: &Path, bytes: &[u8]) {
    let mut file = std::fs::File::create(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

#[async_trait::async_trait]
impl Transport for FileProvider {
    async fn request(
        &self,
        bytes: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<Vec<u8>, ClientError> {
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        if request["method"] == "role.describe" {
            return Ok(json!({"majors":[{"version":"compaction-provider/v1","ops":crate::compaction::contract::REQUIRED_OPS}],"implementation_version":"setup-crash-test","capabilities":[]}).to_string().into_bytes());
        }
        assert_eq!(request["method"], "compaction.setup");
        let first = self.0.join("request-1.bin");
        let response = self.0.join("accepted-response.json");
        if first.exists() {
            assert_eq!(
                std::fs::read(&first).unwrap(),
                bytes,
                "crash resend changed the exact Setup request"
            );
            assert!(
                !self.0.join("request-2.bin").exists(),
                "a durable accepted receipt must prevent a third RPC"
            );
            durable(&self.0.join("request-2.bin"), &bytes);
            return Ok(std::fs::read(response).unwrap());
        }
        durable(&first, &bytes);
        let reply = json!({"answer":"ready","request_id":request["params"]["request_id"],"initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"head"}]}]}});
        durable(&response, reply.to_string().as_bytes());
        Ok(reply.to_string().into_bytes())
    }
}

impl Routes for FileProvider {
    fn client(&self, _: &str, _: Project<'_>) -> Client {
        Client::new(Arc::new(FileProvider(self.0.clone())))
    }
}

#[tokio::test]
async fn setup_replay_child() {
    let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) else {
        return;
    };
    let (db, _) = crate::tests::open(&root.join("store.db"));
    let handle = crate::high_water::test_handle(&db);
    let now = if root.join("request-1.bin").exists() {
        2_000_000
    } else {
        1_000_000
    };
    let service = Compaction::open(
        db.clone(),
        handle,
        Arc::new(FileProvider(root.clone())),
        Arc::new(compaction_tests::Bus::default()),
        Arc::new(move || now),
    )
    .unwrap();
    let mut record = SessionCompaction {
        item: Item {
            provider: "test-provider".into(),
            preset: Some("preset".into()),
            params: serde_json::Map::new(),
            composition: serde_json::Map::new(),
            render_tags: false,
        },
        setup: None,
        tag_floor: 0,
        applied_floor: 0,
        notice_floor: 0,
    };
    let root_text = root.to_str().unwrap();
    for _invocation in 0..2 {
        let setup = service
            .setup(
                &record,
                SetupInput {
                    session_ref: "setup-replay-ref",
                    harness: "opencode",
                    session: "setup-replay",
                    project: Project {
                        root: root_text,
                        id: None,
                        scope: None,
                    },
                    model: "fake/model",
                    variant: None,
                    lineage: Some("lin_setup_replay"),
                    descends_from: None,
                    newest: None,
                },
            )
            .await
            .unwrap();
        record.setup = Some(setup);
    }
    let (count,receipts):(u64,u64)=db.with_read(|conn|conn.query_row("SELECT COUNT(*),COUNT(receipt) FROM harness_compaction_setup WHERE session_ref='setup-replay-ref'",[],|row|Ok((row.get(0)?,row.get(1)?)))).unwrap();
    assert_eq!((count, receipts), (1, 1));
}

#[test]
fn setup_sigkill_replays_the_same_durable_intent_and_request_bytes() {
    use std::os::unix::{fs::PermissionsExt, process::ExitStatusExt};
    let root = tempfile::tempdir().unwrap();
    let crash = root.path().join("crash");
    std::fs::create_dir(&crash).unwrap();
    std::fs::set_permissions(&crash, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(crash.join("arm"), POINT).unwrap();
    let spawn = |armed: bool| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", PROBE, "--nocapture", "--test-threads=1"])
            .env(ROOT, root.path())
            .stdin(Stdio::null())
            .stdout(if armed { Stdio::piped() } else { Stdio::null() })
            .stderr(Stdio::inherit());
        if armed {
            command.env(crate::runner::crash_hook::CRASH_DIR_ENV, &crash);
        } else {
            command.env_remove(crate::runner::crash_hook::CRASH_DIR_ENV);
        }
        command.spawn().unwrap()
    };
    let mut first = spawn(true);
    let mut output = std::io::BufReader::new(first.stdout.take().unwrap());
    let mut reached = None;
    for line in (&mut output).lines() {
        let line = line.unwrap();
        if let Some((_, payload)) = line.split_once("RUNNER_CRASH_REACHED ") {
            reached = Some(serde_json::from_str::<Value>(payload).unwrap());
            break;
        }
    }
    let reached = reached.expect("child exited before the accepted-before-receipt point");
    assert_eq!(reached["point"], POINT);
    assert_eq!(reached["pid"], first.id());
    assert!(!crash.join("arm").exists());
    let conn = rusqlite::Connection::open_with_flags(
        root.path().join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (count, receipts): (u64, u64) = conn
        .query_row(
            "SELECT COUNT(*),COUNT(receipt) FROM harness_compaction_setup",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((count, receipts), (1, 0));
    first.kill().unwrap();
    assert_eq!(first.wait().unwrap().signal(), Some(9));
    drop(conn);
    assert!(spawn(false).wait().unwrap().success());
    let first = std::fs::read(root.path().join("request-1.bin")).unwrap();
    let second = std::fs::read(root.path().join("request-2.bin")).unwrap();
    assert_eq!(first, second);
    let request: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(request["params"]["lineage_id"], "lin_setup_replay");
    assert!(request["params"]["request_id"].is_string());
}
