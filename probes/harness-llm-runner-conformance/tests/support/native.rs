use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::AttributionFixture;
use rusqlite::{params, Connection, OpenFlags};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}
pub fn session(root: &Path, name: &str) -> Result<Value, HarnessError> {
    let binding = thalamus_harness_module::runner::Binding {
        identity: subc_protocol::BindIdentity::new(root.join("project"), "opencode", name),
        principal: None,
        stamp: None,
        role_versions: None,
    };
    let conn = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let record: String = conn
        .query_row(
            "SELECT record FROM harness_runner_session WHERE session_ref=?1",
            [binding.session_ref().map_err(|r| error(r.message))?],
            |r| r.get(0),
        )
        .map_err(error)?;
    serde_json::from_str(&record).map_err(error)
}
pub fn database(root: &Path, record: &Value) -> Result<PathBuf, HarnessError> {
    let launch = record["host"]["host"]["id"]
        .as_str()
        .ok_or_else(|| error("session has no native host"))?;
    if !launch.starts_with("launch-")
        || !launch
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
    {
        return Err(error("invalid private host directory"));
    }
    Ok(root
        .join("data/cortexkit/thalamus-harness")
        .join(launch)
        .join("data/opencode/opencode.db"))
}
pub fn install_unattributed(root: &Path, name: &str) -> Result<AttributionFixture, HarnessError> {
    let record = session(root, name)?;
    let native = record["host"]["native_id"]
        .as_str()
        .ok_or_else(|| error("session has no native id"))?;
    let mut db =
        Connection::open_with_flags(database(root, &record)?, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(error)?;
    db.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(error)?;
    insert_unattributed(&mut db, native)
}
fn insert_unattributed(
    db: &mut Connection,
    native: &str,
) -> Result<AttributionFixture, HarnessError> {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(error)?
        .as_nanos();
    let marker = format!("UNATTRIBUTED_NATIVE_IMPORT_{unique}");
    let message = format!("msg_zzzz_conformance_{unique}");
    let part = format!("prt_zzzz_conformance_{unique}");
    let tx = db.transaction().map_err(error)?;
    let ordinal: u64 = tx
        .query_row(
            "SELECT count(*) FROM message WHERE session_id=?1",
            [native],
            |r| r.get(0),
        )
        .map_err(error)?;
    let time: i64 = tx
        .query_row(
            "SELECT COALESCE(max(time_created),0)+1 FROM message WHERE session_id=?1",
            [native],
            |r| r.get(0),
        )
        .map_err(error)?;
    // Imported native user messages have no runner delivery receipt or parent run.
    // The ordinal comes from the insertion transaction, never from session.read.
    let info = json!({"role":"user","time":{"created":time},"agent":"build","model":{"providerID":"conformance","modelID":"script-0"}});
    let text = json!({"type":"text","text":marker});
    tx.execute(
        "INSERT INTO message(id,session_id,time_created,time_updated,data) VALUES (?1,?2,?3,?3,?4)",
        params![message, native, time, info.to_string()],
    )
    .map_err(error)?;
    tx.execute("INSERT INTO part(id,message_id,session_id,time_created,time_updated,data) VALUES (?1,?2,?3,?4,?4,?5)",params![part,message,native,time,text.to_string()]).map_err(error)?;
    tx.commit().map_err(error)?;
    Ok(AttributionFixture::Installed { ordinal, marker })
}
#[test]
fn attribution_fixture_ordinal_and_marker_come_from_native_insertion() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT,time_created INTEGER,time_updated INTEGER,data TEXT); CREATE TABLE part(id TEXT PRIMARY KEY,message_id TEXT,session_id TEXT,time_created INTEGER,time_updated INTEGER,data TEXT); INSERT INTO message VALUES('msg_first','native',1,1,'{}');").unwrap();
    let AttributionFixture::Installed { ordinal, marker } =
        insert_unattributed(&mut db, "native").unwrap()
    else {
        panic!("fixture not installed");
    };
    assert_eq!(ordinal, 1);
    let rows: Vec<(String,String)> = db.prepare("SELECT message.data,part.data FROM message JOIN part ON part.message_id=message.id WHERE message.session_id='native' ORDER BY message.id").unwrap().query_map([],|r|Ok((r.get(0)?,r.get(1)?))).unwrap().collect::<Result<_,_>>().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].0.contains("run"));
    assert_eq!(
        serde_json::from_str::<Value>(&rows[0].1).unwrap()["text"],
        marker
    );
}
