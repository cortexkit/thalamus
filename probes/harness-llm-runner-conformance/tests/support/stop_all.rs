//! Requests received by real session-bound providers and read-only runner-store evidence.
use super::*;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::path::{Path, PathBuf};

pub struct Fixture {
    root: PathBuf,
    fails: bool,
    run: Option<String>,
    next: u64,
    observation: cortexkit_role_llm_runner_conformance::StopAllObservation,
}

fn connection(root: &Path) -> Result<Connection, String> {
    Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(|e| e.to_string())
}

fn expand(conn: &Connection, value: &mut Value) -> Result<(), String> {
    if let Some(digest) = value["$part"].as_str() {
        let raw: String = conn
            .query_row(
                "SELECT json FROM harness_runner_session_part WHERE digest=?1",
                [digest],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())?;
        *value = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    }
    match value {
        Value::Object(fields) => {
            for child in fields.values_mut() {
                expand(conn, child)?;
            }
        }
        Value::Array(items) => {
            for child in items {
                expand(conn, child)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn providers(root: &Path, session: &str) -> Result<Vec<String>, String> {
    let conn = connection(root)?;
    let mut record = crate::native::session(root, session).map_err(|e| e.message)?;
    expand(&conn, &mut record)?;
    let mut providers = std::collections::BTreeSet::new();
    for rows in [&record["launch"]["selections"], &record["registrations"]] {
        for row in rows.as_array().ok_or("stored plan has no provider list")? {
            providers.insert(
                row["module_id"]
                    .as_str()
                    .ok_or("stored provider has no module id")?
                    .to_owned(),
            );
        }
    }
    providers.remove("thalamus-harness");
    Ok(providers.into_iter().collect())
}

pub fn install(state: &mut State, session: &str, root: PathBuf, fails: bool) {
    state.stop_all.insert(
        session.into(),
        Fixture {
            root,
            fails,
            run: None,
            next: 0,
            observation: Default::default(),
        },
    );
}

/// Read the applied plan while the model request is held, before any Stop is sent.
pub fn freeze(state: &mut State, session: &str) -> Result<(), String> {
    let Some(fixture) = state.stop_all.get_mut(session) else {
        return Ok(());
    };
    let conn = connection(&fixture.root)?;
    let reference = crate::native::session_reference(session).map_err(|e| e.message)?;
    fixture.run = Some(
        conn.query_row(
            "SELECT run_id FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq DESC LIMIT 1",
            [&reference],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?,
    );
    fixture.observation.frozen_providers = providers(&fixture.root, session)?;
    Ok(())
}

fn observe_end(fixture: &mut Fixture, session: &str) -> Result<(), String> {
    let conn = connection(&fixture.root)?;
    let reference = crate::native::session_reference(session).map_err(|e| e.message)?;
    let run = fixture
        .run
        .as_ref()
        .ok_or("the active run was not observed")?;
    let raw: String = conn
        .query_row(
            "SELECT record FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
            [&reference, run],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    let record: Value = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    if record["ended_at"].is_number()
        && !matches!(record["state"].as_str(), Some("pending" | "active"))
        && fixture.observation.turn_end_sequence.is_none()
    {
        fixture.next += 1;
        fixture.observation.turn_end_sequence = Some(fixture.next);
    }
    Ok(())
}

pub fn answer(state: &mut State, body: &Value) -> Result<(bool, Value), String> {
    let session = body["bind"]["identity"]["session"]
        .as_str()
        .ok_or("stop request has no bound session")?;
    let fixture = state
        .stop_all
        .get_mut(session)
        .ok_or("stop fixture not installed")?;
    let provider = body["provider"]
        .as_str()
        .ok_or("stop request has no provider")?;
    let id = body["request"]["arguments"]["request_id"]
        .as_str()
        .ok_or("stop request has no request id")?;
    // Read at request intake, before assigning its position, so an early fan-out cannot
    // be excused by a terminal row that only appears after the provider has answered.
    observe_end(fixture, session)?;
    fixture.next += 1;
    fixture.observation.requests.push(json!({"provider":provider,"request_id":id,"sequence":fixture.next,"bind":body["bind"],"request":body["request"]}));
    let failed = fixture.fails && provider == "conformance-compaction";
    let reply = if failed {
        json!({"code":"scripted_stop_failure","message":"the second provider deliberately refuses Stop"})
    } else {
        serde_json::to_value(
            cortexkit_role_tool_provider::stop_session::StopSessionReply::new(vec![
                cortexkit_role_tool_provider::stop_session::StopItem::new(
                    "call",
                    "Scripted provider work",
                    "stopped",
                )
                .with_id(format!("{provider}-work")),
            ])
            .with_more(2),
        )
        .map_err(|e| e.to_string())?
    };
    let request = fixture.observation.requests.last_mut().unwrap();
    request["response"] = reply.clone();
    request["error_frame"] = json!(failed);
    if !failed {
        fixture
            .observation
            .provider_replies
            .push(json!({"provider":provider,"reply":reply}));
    }
    Ok((failed, reply))
}

pub fn observe(
    state: &mut State,
    session: &str,
    id: &str,
) -> Result<cortexkit_role_llm_runner_conformance::StopAllObservation, String> {
    let fixture = state
        .stop_all
        .get_mut(session)
        .ok_or("stop fixture not installed")?;
    observe_end(fixture, session)?;
    fixture.observation.applied_providers = providers(&fixture.root, session)?;
    let conn = connection(&fixture.root)?;
    let reference = crate::native::session_reference(session).map_err(|e| e.message)?;
    let reply: Option<String> = conn
        .query_row(
            "SELECT reply FROM harness_runner_stop_all WHERE session_ref=?1 AND request_id=?2",
            [&reference, id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    fixture.observation.stored_reply = reply
        .map(|raw| serde_json::from_str(&raw))
        .transpose()
        .map_err(|e| e.to_string())?;
    use std::io::Write;
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(fixture.root.join("stop-all-observation.log"))
        .map_err(|e| e.to_string())?;
    writeln!(
        log,
        "session={session} request_id={id}\n{:#?}",
        fixture.observation
    )
    .map_err(|e| e.to_string())?;
    Ok(fixture.observation.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_all_capture_orders_intake_against_store_and_keeps_replays_and_failure() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data/cortexkit/thalamus-harness");
        std::fs::create_dir_all(&dir).unwrap();
        let conn = Connection::open(dir.join("store.db")).unwrap();
        conn.execute_batch("CREATE TABLE harness_runner_session(session_ref TEXT, record TEXT); CREATE TABLE harness_runner_run(session_ref TEXT,run_id TEXT,seq INTEGER,record TEXT); CREATE TABLE harness_runner_stop_all(session_ref TEXT,request_id TEXT,reply TEXT); CREATE TABLE harness_runner_session_part(digest TEXT,json TEXT);").unwrap();
        let reference = crate::native::session_reference("capture").unwrap();
        conn.execute("INSERT INTO harness_runner_session VALUES (?1,?2)", [&reference, &json!({"launch":{"selections":{"$part":"selection"}},"registrations":[{"module_id":"conformance-tools"}]}).to_string()]).unwrap();
        conn.execute(
            "INSERT INTO harness_runner_session_part VALUES ('selection',?1)",
            [
                json!([{"module_id":"conformance-compaction"},{"module_id":"conformance-tools"}])
                    .to_string(),
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO harness_runner_run VALUES (?1,'run',1,'{\"state\":\"active\"}')",
            [&reference],
        )
        .unwrap();
        let mut state = State::default();
        install(&mut state, "capture", root.path().into(), true);
        freeze(&mut state, "capture").unwrap();
        let request = |provider| json!({"provider":provider,"bind":{"identity":{"session":"capture"}},"request":{"name":"tool.stop_session","arguments":{"request_id":"stop"}}});
        let (failed, reply) = answer(&mut state, &request("conformance-tools")).unwrap();
        assert!(!failed);
        let decoded: cortexkit_role_tool_provider::stop_session::StopSessionReply =
            serde_json::from_value(reply.clone()).unwrap();
        decoded.validate().unwrap();
        assert_eq!(decoded.more, Some(2));
        assert_eq!(
            state.stop_all["capture"].observation.turn_end_sequence,
            None
        );
        conn.execute(
            "UPDATE harness_runner_run SET record='{\"state\":\"cancelled\",\"ended_at\":1}'",
            [],
        )
        .unwrap();
        assert!(
            answer(&mut state, &request("conformance-compaction"))
                .unwrap()
                .0
        );
        answer(&mut state, &request("conformance-tools")).unwrap();
        conn.execute(
            "INSERT INTO harness_runner_stop_all VALUES (?1,'stop',?2)",
            [&reference, &reply.to_string()],
        )
        .unwrap();
        let observation = observe(&mut state, "capture", "stop").unwrap();
        assert_eq!(
            observation.frozen_providers,
            ["conformance-compaction", "conformance-tools"]
        );
        assert_eq!(observation.applied_providers, observation.frozen_providers);
        assert_eq!(
            observation.requests.len(),
            3,
            "provider replay must not be deduplicated by the observer"
        );
        assert_eq!(observation.turn_end_sequence, Some(2));
        assert_eq!(observation.requests[0]["sequence"], 1);
        assert_eq!(observation.requests[1]["sequence"], 3);
        assert_eq!(observation.provider_replies.len(), 2);
        assert_eq!(observation.stored_reply, Some(reply));
        assert!(observe(&mut state, "capture", "unknown")
            .unwrap()
            .stored_reply
            .is_none());
    }
}
