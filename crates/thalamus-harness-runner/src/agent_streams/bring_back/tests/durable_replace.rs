use super::*;
use crate::agent_streams::{
    frame::{encode, Kind},
    restore::ImportHost,
    sources::opencode2_database,
};
use std::io::Read;
use std::path::Path;

struct Importer {
    db: PathBuf,
    fail: AtomicBool,
}

#[async_trait::async_trait]
impl ImportHost for Importer {
    async fn holds(&self, _: &str, native: &str) -> Result<bool, String> {
        let conn = Connection::open(&self.db).unwrap();
        Ok(conn
            .query_row(
                "SELECT count(*) FROM session_message WHERE session_id=?1",
                [native],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
            != 0)
    }
    async fn version(&self, _: &str) -> Result<String, String> {
        Ok("2.0.0".into())
    }
    async fn start(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn remove(&self, _: &str, native: &str) -> Result<(), String> {
        Connection::open(&self.db)
            .unwrap()
            .execute("DELETE FROM session_message WHERE session_id=?1", [native])
            .unwrap();
        Ok(())
    }
    async fn import(&self, _: &str, _: Vec<u8>) -> Result<Value, String> {
        panic!("the replacement must be streamed")
    }
    fn supports_import_file(&self) -> bool {
        true
    }
    async fn import_file(&self, _: &str, mut file: std::fs::File, _: u64) -> Result<Value, String> {
        if self.fail.swap(false, SeqCst) {
            return Err("lost the import after native removal".into());
        }
        let mut data = String::new();
        file.read_to_string(&mut data).unwrap();
        let data: Value = serde_json::from_str(&data).unwrap();
        let native = data["info"]["id"].as_str().unwrap();
        let conn = Connection::open(&self.db).unwrap();
        for (i, message) in data["messages"].as_array().unwrap().iter().enumerate() {
            conn.execute(
                "INSERT INTO session_message VALUES (?1,?2,?3,?4)",
                params![
                    native,
                    message["id"].as_str(),
                    (i + 1) as i64,
                    message.to_string()
                ],
            )
            .unwrap();
        }
        Ok(json!({"id":native}))
    }
}

fn messages(db: &Path) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare("SELECT id FROM session_message ORDER BY seq")
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[tokio::test]
async fn a_failed_import_of_a_held_chat_retries_its_spool_after_restart() {
    let harness = crate::runner::host::OPENCODE2;
    let f = stand_in::fixture_for(harness);
    let mut owner = stand_in::owner();
    owner.identity = subc_protocol::BindIdentity::new(harness, "chat");
    let key = owner.session_ref().unwrap();
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"first", "send_id":"first", "retention_policy":
            {"keep":"forever", "archive_after_days":0, "backup":true, "request_dumps":false}}),
    )
    .await
    .unwrap();
    f.handover_finished(&key).await;
    let mut rig = Rig {
        f,
        door: Arc::new(StandInDoor::uploading()),
        agents: Arc::default(),
    };
    let root = rig.f._dir.path();
    let server = root.join("opencode2-server").to_string_lossy().into_owned();
    let db = opencode2_database(&server);
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    Connection::open(&db).unwrap().execute_batch(
        "CREATE TABLE session_message(session_id TEXT, id TEXT PRIMARY KEY, seq INT, data TEXT);
         INSERT INTO session_message VALUES ('native-chat','a',1,'{}');"
    ).unwrap();
    let mut record = rig.f.runner.session(&key).unwrap().unwrap();
    record.launch.agent = Some(AGENT.into());
    record.content = Some(ContentLocator::Opencode2 {
        session: "native-chat".into(),
        server: server.clone(),
    });
    record.host.as_mut().unwrap().native_id.0 = "native-chat".into();
    crate::runner::store::Store::open(rig.f.store.clone())
        .unwrap()
        .write(&key, |tx| tx.put_session(&record, 1))
        .unwrap();
    rig.f.runner.enable_billing(root, None).unwrap();
    let door = Door::new(rig.door.clone());
    let mut end = 0;
    for (kind, body) in [
        (
            Kind::Header,
            json!({"session_ref":key,"native_session":"native-chat","harness":harness,"host_version":"2.0.0"}),
        ),
        (Kind::SessionInfo, json!({"id":"native-chat"})),
        (Kind::RecordPut, json!({"id":"a","type":"user"})),
        (Kind::RecordPut, json!({"id":"b","type":"user"})),
    ] {
        end = door
            .admit(&key, end, &encode(kind, body.to_string().as_bytes()))
            .await
            .unwrap()
            .durable_offset;
    }
    rig.residence(
        "chat",
        Ok(json!({"state":"elsewhere", "holder_name":"Example"})),
    );
    rig.f.clock.fetch_add(SECOND, SeqCst);
    assert!(rig.start(true));
    assert_eq!(rig.work(&rig.worker()).await, Some(REST));
    assert_eq!(messages(&db), ["a"]);
    let importer = Arc::new(Importer {
        db: db.clone(),
        fail: AtomicBool::new(true),
    });
    let worker = |rig: &Rig| {
        rig.f
            .runner
            .set_harness_move_root(rig.f._dir.path().to_owned());
        rig.f
            .runner
            .enable_billing(rig.f._dir.path(), None)
            .unwrap();
        let restorer = Restorer::new(
            rig.f.store.clone(),
            rig.door.clone(),
            &rig.f.runner,
            Some(importer.clone()),
        )
        .unwrap()
        .with_move_cursors(rig.f.store.clone())
        .unwrap();
        Worker::new(
            rig.f.store.clone(),
            rig.door.clone(),
            rig.agents.clone(),
            Arc::new(restorer),
            &rig.f.runner,
        )
    };
    rig.residence("chat", Ok(json!({"state":"here"})));
    rig.f.clock.fetch_add(REST, SeqCst);
    let first = worker(&rig);
    assert_eq!(rig.work(&first).await, Some(FIRST_PAUSE));
    let row = rows(&rig.f.store).unwrap().pop().unwrap();
    assert_eq!(
        row.code.as_deref(),
        Some("agent_stream_import_refused"),
        "{row:?}"
    );
    assert_eq!(row.state, IMPORTING);
    assert!(messages(&db).is_empty());
    let read = rig.door.calls("session.read");
    assert!(rig.start(false));
    assert_eq!(
        rig.f
            .call(
                &owner,
                "session.send",
                json!({"prompt":"next","send_id":"next"})
            )
            .await
            .unwrap_err()
            .code,
        "session_restoring"
    );
    rig.f.clock.fetch_add(FIRST_PAUSE, SeqCst);
    let second = worker(&rig);
    assert_eq!(rig.work(&second).await, None);
    assert_eq!(messages(&db), ["a", "b"]);
    assert_eq!(
        rig.door.calls("session.read"),
        read,
        "the retry used the verified spool"
    );
    assert!(!rig.f.runner.is_returning(&key));
}
