use super::*;
use crate::engram_door::{tests::FakeDoor, EngramDoor};
use crate::opencode_rows::{reference_for, Cell, Root};
use rusqlite::Connection;
use subc_protocol::Principal;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};

const CUT: &str = "0123456789abcdef0123456789abcdef";
const NEXT: &str = "1123456789abcdef0123456789abcdef";

#[path = "ref_formats.rs"]
mod ref_formats;

struct Server {
    url: String,
    task: JoinHandle<()>,
}
impl Server {
    async fn new(database: PathBuf) -> Self {
        Self::for_session(database, "ses_root").await
    }
    async fn for_session(database: PathBuf, native: &str) -> Self {
        let native = native.to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buffer = vec![];
                loop {
                    let mut chunk = [0; 4096];
                    let count = socket.read(&mut chunk).await.unwrap();
                    if count == 0 {
                        break;
                    }
                    buffer.extend_from_slice(&chunk[..count]);
                    if let Some(end) = buffer.windows(4).position(|b| b == b"\r\n\r\n") {
                        let header = String::from_utf8_lossy(&buffer[..end]);
                        let length = header
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|s| s.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        if buffer.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                if buffer.starts_with(b"PATCH ") {
                    let end = buffer.windows(4).position(|b| b == b"\r\n\r\n").unwrap();
                    let body: Value = serde_json::from_slice(&buffer[end + 4..]).unwrap();
                    let conn = Connection::open(&database).unwrap();
                    conn.set_db_config(
                        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                        true,
                    )
                    .unwrap();
                    conn.execute(
                        "UPDATE session SET time_archived=?1 WHERE id=?2",
                        params![body["time"]["archived"].as_i64().unwrap(), native],
                    )
                    .unwrap();
                }
                let _=socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").await;
            }
        });
        Self { url, task }
    }
    async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

struct Fixture {
    directory: tempfile::TempDir,
    store: Arc<SqliteStore>,
    ledger: crate::management::SharedLedger,
    config: crate::opencode_rows::Config,
    participant: Arc<Participant>,
    reference: Ref,
}
impl Fixture {
    fn new(source: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("opencode.db");
        let db = Connection::open(&database).unwrap();
        db.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
        db.execute_batch(include_str!("../../opencode_rows/tests/schema.sql"))
            .unwrap();
        db.execute_batch("CREATE TABLE project(id TEXT PRIMARY KEY); INSERT INTO project VALUES ('proj'); PRAGMA foreign_keys=ON;").unwrap();
        if source {
            db.execute_batch("INSERT INTO session(id,project_id,parent_id,slug,directory,title,version,time_created,time_updated) VALUES ('ses_root','proj',NULL,'root','/same/./repo','root title','1.18.35',1,1),('aaa_child','proj','ses_root','child','/same/./repo','child title','1.18.35',2,2); INSERT INTO message VALUES ('msg_root','ses_root',3,3,'{ \"role\": \"assistant\", \"time\":{\"completed\":4} }'),('msg_child','aaa_child',5,5,'{\"role\":\"user\"}'); INSERT INTO part VALUES ('part_root','msg_root','ses_root',3,3,'{ \"text\":\"雪\\n exact bytes\", \"type\":\"text\" }'),('part_child','msg_child','aaa_child',5,5,'{\"type\":\"patch\",\"hash\":\"source-only\"}'); INSERT INTO todo VALUES ('ses_root','keep exact','pending','high',0,3,3),('aaa_child','child todo','done','low',2,5,5);").unwrap();
        }
        drop(db);
        let (store, ledger) = crate::tests::open(&directory.path().join("module.db"));
        let config = crate::opencode_rows::Config {
            database,
            server_url: "http://127.0.0.1:1".into(),
            busy_timeout_ms: 100,
        };
        let participant = Arc::new(
            Participant::open(store.clone(), Some(config.clone()))
                .unwrap()
                .unwrap(),
        );
        let reference = Ref::new(
            "opencode-session",
            reference_for(&Root {
                id: "ses_root".into(),
                directory: "/same/./repo".into(),
            }),
        );
        Self {
            directory,
            store,
            ledger,
            config,
            participant,
            reference,
        }
    }
    fn use_server(&mut self, url: &str) {
        self.config.server_url = url.into();
        self.participant = Arc::new(
            Participant::open(self.store.clone(), Some(self.config.clone()))
                .unwrap()
                .unwrap(),
        );
    }
    fn reopen(&mut self) {
        // Release every handle retaining the store's single-writer lease before
        // reopening the original file, as a module process restart would do.
        let temporary = Self::new(false);
        self.ledger = temporary.ledger;
        self.participant = temporary.participant;
        self.store = temporary.store;
        let (store, ledger) = crate::tests::open(&self.directory.path().join("module.db"));
        self.participant = Arc::new(
            Participant::open(store.clone(), Some(self.config.clone()))
                .unwrap()
                .unwrap(),
        );
        self.store = store;
        self.ledger = ledger;
    }
    async fn call(
        &self,
        op: Op,
        cut: &str,
        door: Arc<dyn Door + Send + Sync>,
    ) -> std::result::Result<Value, ErrorBody> {
        let mut params = json!({"refs":[self.reference],"cutId":cut});
        if op == Op::Describe {
            params = json!({});
        }
        if op == Op::Busy {
            params.as_object_mut().unwrap().remove("cutId");
        }
        if op == Op::Release {
            params["holder"] = json!("receiver");
        }
        let bytes = serde_json::to_vec(&json!({"method":op.method(),"params":params})).unwrap();
        let ledger = self.ledger.clone();
        let participant = self.participant.clone();
        tokio::task::spawn_blocking(move || {
            crate::agent_data::dispatch_with_participant(
                Some(&ledger),
                Some(&Principal::Reserved {
                    module_id: "entorhinal".into(),
                }),
                &bytes,
                door.as_ref(),
                Some(&crate::agent_data::Participant {
                    opencode: Some(participant),
                    backup: None,
                }),
            )
        })
        .await
        .unwrap()
    }
    fn rows(&self) -> BTreeMap<String, Vec<Vec<Cell>>> {
        let conn = Connection::open(&self.config.database).unwrap();
        let mut result = BTreeMap::new();
        for table in ["session", "message", "part", "todo"] {
            let mut query = conn
                .prepare(&format!(
                    "SELECT * FROM {table} ORDER BY {}",
                    if table == "todo" {
                        "session_id,position"
                    } else {
                        "id"
                    }
                ))
                .unwrap();
            let columns = query.column_count();
            let rows = query
                .query_map([], |row| {
                    (0..columns)
                        .map(|i| row.get_ref(i).map(Cell::from_sql))
                        .collect::<std::result::Result<Vec<_>, _>>()
                })
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            result.insert(table.into(), rows);
        }
        result
    }
}

#[tokio::test]
async fn full_participant_root_child_round_trip_and_release() {
    let mut source = Fixture::new(true);
    let mut target = Fixture::new(false);
    let large = format!(
        "{{ \"type\":\"text\",\"text\":\"{}\" }}",
        "雪".repeat(700_000)
    );
    Connection::open(&source.config.database)
        .unwrap()
        .execute("UPDATE part SET data=?1 WHERE id='part_root'", [&large])
        .unwrap();
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    {
        use thalamus_harness::ledger::*;
        use thalamus_harness::{DeliveryClass, DeliveryId, DeliveryOrigin};
        let mut ledger = source.ledger.lock().unwrap();
        source
            .participant
            .register(&mut ledger, &source.reference)
            .unwrap();
        ledger
            .accept(
                DeliveryRequest {
                    delivery_id: DeliveryId("retained-receipt".into()),
                    session: SessionId(source.reference.r#ref.clone()),
                    class: DeliveryClass::Queue,
                    origin: DeliveryOrigin::Person,
                    text: "exact ledger text".into(),
                    template: None,
                    caller: DeliveryCaller::Core,
                    hold_limit: None,
                },
                Timestamp(10),
            )
            .unwrap();
        ledger
            .transition(
                &DeliveryId("retained-receipt".into()),
                ReceiptState::NotSent {
                    reason: NotSentReason::NoLongerCurrent,
                },
                Timestamp(11),
            )
            .unwrap();
    }
    let description = source.call(Op::Describe, CUT, door.clone()).await.unwrap();
    assert!(description["stores"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["name"] == "opencode-sessions"));
    assert_eq!(
        source.call(Op::Busy, CUT, door.clone()).await.unwrap()["refs"][0]["state"],
        "idle"
    );
    let prepared = source.call(Op::Prepare, CUT, door.clone()).await.unwrap();
    assert_eq!(prepared["items"][0]["frozen"], false);
    assert!(prepared["external"].as_array().unwrap().is_empty());
    assert!(source
        .participant
        .engine
        .index(&source.reference.r#ref)
        .unwrap()
        .is_none());
    source.reopen();
    assert_eq!(
        source.call(Op::Prepare, CUT, door.clone()).await.unwrap(),
        prepared
    );
    let exported = source.call(Op::Export, CUT, door.clone()).await.unwrap();
    assert_eq!(
        exported["items"][0]["endOffset"],
        prepared["items"][0]["endOffset"]
    );
    fake.publish(CUT);
    assert_eq!(
        target.call(Op::Diverged, CUT, door.clone()).await.unwrap()["refs"][0]["state"],
        "at_cut"
    );
    target.call(Op::Import, CUT, door.clone()).await.unwrap();
    assert!(target.rows()["session"].is_empty());
    target.reopen();
    target.call(Op::Activate, CUT, door.clone()).await.unwrap();
    assert_eq!(source.rows(), target.rows());
    assert_eq!(
        Connection::open(&target.config.database)
            .unwrap()
            .query_row("SELECT data FROM part WHERE id='part_root'", [], |r| r
                .get::<_, String>(
                0
            ))
            .unwrap()
            .as_bytes(),
        large.as_bytes()
    );
    assert_eq!(
        target
            .ledger
            .lock()
            .unwrap()
            .agent_session_records()
            .unwrap()[0]
            .native_id
            .0,
        "ses_root"
    );
    assert_eq!(
        target
            .ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::DeliveryId("retained-receipt".into()))
            .unwrap()
            .unwrap()
            .request
            .text,
        "exact ledger text"
    );
    let before = target.rows();
    assert_eq!(
        target.call(Op::Activate, CUT, door.clone()).await.unwrap(),
        json!({})
    );
    assert_eq!(target.rows(), before);
    assert_eq!(
        source.call(Op::Release, CUT, door.clone()).await.unwrap()["enforced"],
        false
    );
    assert!(source
        .participant
        .engine
        .released(&source.reference.r#ref, "receiver", CUT)
        .unwrap());
    let db = Connection::open(&source.config.database).unwrap();
    assert!(db
        .query_row(
            "SELECT time_archived FROM session WHERE id='ses_root'",
            [],
            |r| r.get::<_, Option<i64>>(0)
        )
        .unwrap()
        .is_some());
    drop(db);
    server.stop().await;
}

#[tokio::test]
async fn participant_incremental_edits_deletion_and_advanced_import() {
    let mut source = Fixture::new(true);
    let target = Fixture::new(false);
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    source.call(Op::Prepare, CUT, door.clone()).await.unwrap();
    source.call(Op::Export, CUT, door.clone()).await.unwrap();
    fake.publish(CUT);
    target.call(Op::Diverged, CUT, door.clone()).await.unwrap();
    target.call(Op::Import, CUT, door.clone()).await.unwrap();
    target.call(Op::Activate, CUT, door.clone()).await.unwrap();
    source.call(Op::Abort, CUT, door.clone()).await.unwrap();
    fake.handoff_complete();
    Connection::open(&source.config.database).unwrap().execute_batch("UPDATE part SET data='{ \"type\":\"text\", \"text\":\"edited\" }' WHERE id='part_root'; DELETE FROM todo WHERE session_id='aaa_child'; DELETE FROM part WHERE id='part_child';").unwrap();
    source.call(Op::Prepare, NEXT, door.clone()).await.unwrap();
    source.call(Op::Export, NEXT, door.clone()).await.unwrap();
    fake.publish(NEXT);
    assert_eq!(
        target.call(Op::Diverged, NEXT, door.clone()).await.unwrap()["refs"][0]["state"],
        "at_cut"
    );
    target.call(Op::Import, NEXT, door.clone()).await.unwrap();
    target.call(Op::Activate, NEXT, door.clone()).await.unwrap();
    assert_eq!(source.rows(), target.rows());
    fake.handoff_complete();
    source.call(Op::Abort, NEXT, door.clone()).await.unwrap();
    let third = "2123456789abcdef0123456789abcdef";
    source.call(Op::Prepare, third, door.clone()).await.unwrap();
    source.call(Op::Export, third, door.clone()).await.unwrap();
    fake.publish(third);
    Connection::open(&target.config.database).unwrap().execute("UPDATE message SET data='{\"role\":\"user\",\"text\":\"receiver fork\"}' WHERE id='msg_child'",[]).unwrap();
    assert_eq!(
        target
            .call(Op::Diverged, third, door.clone())
            .await
            .unwrap()["refs"][0]["state"],
        "advanced"
    );
    assert_eq!(
        target
            .call(Op::Import, third, door.clone())
            .await
            .unwrap_err()
            .code,
        RefusalCode::LocalAdvanced
    );
    server.stop().await;
}

#[tokio::test]
async fn sealed_digest_failure_does_not_stage_or_advance_import() {
    let mut source = Fixture::new(true);
    let target = Fixture::new(false);
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    source.call(Op::Prepare, CUT, door.clone()).await.unwrap();
    source.call(Op::Export, CUT, door.clone()).await.unwrap();
    fake.publish(CUT);
    fake.corrupt_digest();
    assert_eq!(
        target
            .call(Op::Import, CUT, door.clone())
            .await
            .unwrap_err()
            .code,
        RefusalCode::DigestMismatch
    );
    assert!(target
        .participant
        .bundle(
            &serde_json::from_value(json!(CUT)).unwrap(),
            &target.reference
        )
        .unwrap()
        .is_none());
    assert!(target.rows()["session"].is_empty());
    server.stop().await;
}

#[tokio::test]
async fn activate_holds_imported_for_server_and_missing_project() {
    let mut source = Fixture::new(true);
    let mut target = Fixture::new(false);
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    source.call(Op::Prepare, CUT, door.clone()).await.unwrap();
    source.call(Op::Export, CUT, door.clone()).await.unwrap();
    fake.publish(CUT);
    target.call(Op::Diverged, CUT, door.clone()).await.unwrap();
    target.call(Op::Import, CUT, door.clone()).await.unwrap();
    Connection::open(&target.config.database)
        .unwrap()
        .execute("DELETE FROM project", [])
        .unwrap();
    let error = target
        .call(Op::Activate, CUT, door.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::ExternalNotPresent);
    assert!(error
        .message
        .contains("open the project in OpenCode on this Mac once"));
    assert_eq!(
        target.call(Op::Status, CUT, door.clone()).await.unwrap()["step"],
        "imported"
    );
    Connection::open(&target.config.database)
        .unwrap()
        .execute("INSERT INTO project VALUES ('proj')", [])
        .unwrap();
    let running = Server::new(target.config.database.clone()).await;
    target.use_server(&running.url);
    let error = target
        .call(Op::Activate, CUT, door.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::Busy);
    assert!(error.detail.is_some());
    assert_eq!(
        target.call(Op::Status, CUT, door.clone()).await.unwrap()["step"],
        "imported"
    );
    assert!(target.rows()["session"].is_empty());
    running.stop().await;
    target.call(Op::Activate, CUT, door.clone()).await.unwrap();
    assert_eq!(source.rows(), target.rows());
    server.stop().await;
}

#[tokio::test]
async fn status_reports_activation_without_waiting_and_clears_after_success_or_failure() {
    for fail_install in [false, true] {
        let mut source = Fixture::new(true);
        let target = Fixture::new(false);
        let server = Server::new(source.config.database.clone()).await;
        source.use_server(&server.url);
        let fake = Arc::new(FakeDoor::default());
        let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
        source.call(Op::Prepare, CUT, door.clone()).await.unwrap();
        source.call(Op::Export, CUT, door.clone()).await.unwrap();
        fake.publish(CUT);
        target.call(Op::Diverged, CUT, door.clone()).await.unwrap();
        target.call(Op::Import, CUT, door.clone()).await.unwrap();
        if fail_install {
            Connection::open(&target.config.database).unwrap().execute_batch("CREATE TRIGGER reject_part BEFORE INSERT ON part BEGIN SELECT RAISE(ABORT,'injected insert failure'); END;").unwrap();
        }
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        *target.participant.activation_hook.lock().unwrap() = Some(Box::new(move || {
            started.send(()).unwrap();
            paused
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        }));
        let observe = async {
            waiting.await.unwrap();
            let status = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                target.call(Op::Status, CUT, door.clone()),
            )
            .await;
            let unrelated = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                target.call(Op::Status, NEXT, door.clone()),
            )
            .await;
            resume.send(()).unwrap();
            (status, unrelated)
        };
        let (activation, (status, unrelated)) =
            tokio::join!(target.call(Op::Activate, CUT, door.clone()), observe);
        let status = status
            .expect("status must not wait for activation")
            .unwrap_err();
        assert_eq!(status.code, RefusalCode::Unavailable);
        assert_eq!(
            status.message,
            "activation in progress: don't start OpenCode on this database until it finishes"
        );
        assert_eq!(
            unrelated
                .expect("other cuts must not wait for activation")
                .unwrap()["step"],
            "none"
        );
        assert_eq!(
            target.call(Op::Status, CUT, door.clone()).await.unwrap()["step"],
            if fail_install {
                "imported"
            } else {
                "activated"
            }
        );
        if fail_install {
            assert!(activation
                .unwrap_err()
                .message
                .contains("injected insert failure"));
            assert!(target.rows()["session"].is_empty());
            Connection::open(&target.config.database)
                .unwrap()
                .execute_batch("DROP TRIGGER reject_part")
                .unwrap();
            target.call(Op::Activate, CUT, door.clone()).await.unwrap();
            assert_eq!(
                target.call(Op::Status, CUT, door.clone()).await.unwrap()["step"],
                "activated"
            );
        } else {
            activation.unwrap();
        }
        assert_eq!(source.rows(), target.rows());
        server.stop().await;
    }
}

#[tokio::test]
async fn enabling_rows_refuses_an_existing_ledger_only_stream_before_appending() {
    let mut source = Fixture::new(true);
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    {
        let mut ledger = source.ledger.lock().unwrap();
        source
            .participant
            .register(&mut ledger, &source.reference)
            .unwrap();
    }
    let ledger = source.ledger.clone();
    let reference = source.reference.clone();
    let legacy_door = door.clone();
    tokio::task::spawn_blocking(move || {
        let mut ledger = ledger.lock().unwrap();
        for op in [Op::Prepare, Op::Export, Op::Abort] {
            let request =
                Request::decode(op.method(), &json!({"refs":[reference],"cutId":CUT})).unwrap();
            ledger
                .agent_data(
                    &request,
                    &MetadataHost(NativeFiles::from_home()),
                    legacy_door.as_ref(),
                )
                .unwrap();
        }
    })
    .await
    .unwrap();
    let original = fake.stream(&source.reference.r#ref, ledger_data::STREAM);
    assert!(original.starts_with(b"{"));
    let error = source
        .call(Op::Prepare, NEXT, door.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::NotExportable);
    assert!(error.message.contains("ledger-only stream"));
    assert_eq!(
        fake.stream(&source.reference.r#ref, ledger_data::STREAM),
        original
    );
    assert!(source
        .participant
        .engine
        .index(&source.reference.r#ref)
        .unwrap()
        .is_none());
    assert_eq!(
        source.call(Op::Status, NEXT, door).await.unwrap()["step"],
        "none"
    );
    server.stop().await;
}

#[tokio::test]
async fn concurrent_activations_of_one_stopped_receiver_admit_one_and_refuse_one_busy() {
    let mut source = Fixture::new(true);
    let target = Fixture::new(false);
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    let fake = Arc::new(FakeDoor::default());
    let door: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    source.call(Op::Prepare, CUT, door.clone()).await.unwrap();
    source.call(Op::Export, CUT, door.clone()).await.unwrap();
    fake.publish(CUT);
    target.call(Op::Diverged, CUT, door.clone()).await.unwrap();
    target.call(Op::Import, CUT, door.clone()).await.unwrap();
    let (started, waiting) = tokio::sync::oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    *target.participant.activation_hook.lock().unwrap() = Some(Box::new(move || {
        started.send(()).unwrap();
        paused
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
    }));
    let second = async {
        waiting.await.unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            target.call(Op::Activate, CUT, door.clone()),
        )
        .await;
        resume.send(()).unwrap();
        result
    };
    let (first, second) = tokio::join!(target.call(Op::Activate, CUT, door.clone()), second);
    first.unwrap();
    assert_eq!(
        second
            .expect("concurrent activation waited instead of refusing busy")
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    assert_eq!(
        source.rows(),
        target.rows(),
        "concurrent activation left a partial receiver install"
    );
    assert_eq!(
        target.call(Op::Status, CUT, door).await.unwrap()["step"],
        "activated"
    );
    server.stop().await;
}

struct BlockFirstAdmission {
    inner: crate::engram_door::tests::FakeClient,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}
impl crate::engram_door::Client for BlockFirstAdmission {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, crate::engram_door::DoorError> {
        if method == "session.admit" {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                entered.send(()).unwrap();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(15))
                    .unwrap();
            }
        }
        crate::engram_door::Client::call(&self.inner, method, params)
    }
}
fn export_through_dispatcher(
    source: &Fixture,
    reference: &Ref,
    cut: &str,
    door: &dyn Door,
) -> std::result::Result<Value, ErrorBody> {
    let bytes = serde_json::to_vec(
        &json!({"method":"agent_data.export","params":{"cutId":cut,"refs":[reference]}}),
    )
    .unwrap();
    crate::agent_data::dispatch_with_participant(
        Some(&source.ledger),
        Some(&Principal::Reserved {
            module_id: "entorhinal".into(),
        }),
        &bytes,
        door,
        Some(&crate::agent_data::Participant {
            opencode: Some(source.participant.clone()),
            backup: None,
        }),
    )
}
#[tokio::test]
async fn dispatcher_exports_different_sessions_during_a_slow_move_but_serializes_the_same_session()
{
    let mut source = Fixture::new(true);
    let server = Server::new(source.config.database.clone()).await;
    source.use_server(&server.url);
    Connection::open(&source.config.database).unwrap().execute_batch("INSERT INTO session(id,project_id,parent_id,slug,directory,title,version,time_created,time_updated) VALUES ('ses_other','proj',NULL,'other','/same/./repo','other title','1.18.35',1,1); INSERT INTO message VALUES ('msg_other','ses_other',1,1,'{}');").unwrap();
    let fake = Arc::new(FakeDoor::default());
    let plain: Arc<dyn Door + Send + Sync> = Arc::new(EngramDoor::new(fake.client()));
    let a = source.reference.clone();
    source.call(Op::Prepare, CUT, plain.clone()).await.unwrap();
    source.reference = Ref::new(
        "opencode-session",
        reference_for(&Root {
            id: "ses_other".into(),
            directory: "/same/./repo".into(),
        }),
    );
    source.call(Op::Prepare, NEXT, plain.clone()).await.unwrap();
    let b = source.reference.clone();
    source.reference = a.clone();
    let (entered, waiting) = std::sync::mpsc::channel();
    let (release, paused) = std::sync::mpsc::channel();
    let slow = EngramDoor::new(BlockFirstAdmission {
        inner: fake.client(),
        entered: Mutex::new(Some(entered)),
        release: Mutex::new(paused),
    });
    tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Handle::current();
        std::thread::scope(|scope| {
            let source_ref = &source;
            let a_ref = &a;
            let b_ref = &b;
            let slow_ref = &slow;
            let runtime_ref = &runtime;
            let first = scope.spawn(move || {
                let _enter = runtime_ref.enter();
                export_through_dispatcher(source_ref, a_ref, CUT, slow_ref)
            });
            waiting
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            let locks = crate::agent_data::locks::for_store(&source.store);
            let (acquired, acquisitions) = std::sync::mpsc::channel();
            *locks.acquisitions.lock().unwrap() = Some(acquired);
            let (same_tx, same_rx) = std::sync::mpsc::channel();
            let plain_ref = plain.as_ref();
            let same = scope.spawn(move || {
                let _enter = runtime_ref.enter();
                let result = export_through_dispatcher(source_ref, a_ref, CUT, plain_ref);
                same_tx.send(()).unwrap();
                result
            });
            let (other_tx, other_rx) = std::sync::mpsc::channel();
            let other = scope.spawn(move || {
                let _enter = runtime_ref.enter();
                let result = export_through_dispatcher(source_ref, b_ref, NEXT, plain_ref);
                other_tx.send(()).unwrap();
                result
            });
            let other_proceeded = other_rx.recv_timeout(std::time::Duration::from_secs(3));
            let same_blocked = loop {
                match acquisitions.recv_timeout(std::time::Duration::from_secs(3)) {
                    Ok((reference, blocked)) if reference == a.r#ref => break blocked,
                    Ok(_) => continue,
                    Err(_) => break false,
                }
            };
            let same_waited = same_rx.try_recv().is_err();
            release.send(()).unwrap();
            let first = first.join().unwrap();
            let same = same.join().unwrap();
            let other = other.join().unwrap();
            assert!(
                other_proceeded.is_ok(),
                "different-session move waited behind an unrelated door upload"
            );
            assert!(
                same_blocked && same_waited,
                "same-session Export crossed its in-flight upload"
            );
            first.unwrap();
            same.unwrap();
            other.unwrap();
        });
    })
    .await
    .unwrap();
    server.stop().await;
}
