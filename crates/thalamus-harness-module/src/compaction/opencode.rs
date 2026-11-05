//! What the runner needs to know about stored OpenCode 1 messages: which are message
//! rows the contract counts, which are compaction markers, and which are sends the
//! runner delivered with a tool result.
use serde_json::Value;

/// A message OpenCode will not change in a way the model sees: a user message, or an
/// assistant message whose step has finished.
pub fn finished(message: &Value) -> bool {
    message["info"]["role"] == "user"
        || (message["info"]["role"] == "assistant"
            && message["info"]["time"]["completed"].is_number())
}

/// Which of a session's stored OpenCode 1 messages, in host order, are entries the
/// runner counts and serves (W4.2 in `cortexkit-role-compaction`'s contract): every
/// message except the two rows of a compaction pair whose summary completed, that is the
/// assistant summary (`summary`, a `finish`, no `error`) and the user message carrying
/// the `compaction` part it answers. Until its summary completes, the opener is an entry:
/// OpenCode sends it to the model. A step that died before its model call counts.
pub fn counted_rows(messages: &[Value]) -> Vec<bool> {
    let completed_summary = |info: &Value| {
        info["role"] == "assistant"
            && info["summary"] == true
            && truthy(&info["finish"])
            && !truthy(&info["error"])
    };
    let completed: std::collections::HashSet<&str> = messages
        .iter()
        .filter(|message| completed_summary(&message["info"]))
        .filter_map(|message| message["info"]["parentID"].as_str())
        .collect();
    messages
        .iter()
        .map(|message| {
            let info = &message["info"];
            let opener = info["role"] == "user"
                && info["id"].as_str().is_some_and(|id| completed.contains(id))
                && message["parts"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|part| part["type"] == "compaction"));
            !(completed_summary(info) || opener)
        })
        .collect()
}

/// JavaScript truthiness of a stored value, as OpenCode tests these fields.
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::String(s) => !s.is_empty(),
        Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        _ => true,
    }
}

/// A message whose every part is a `compaction` part: the marker a native cut writes.
pub fn compaction_only(message: &Value) -> bool {
    message["parts"].as_array().is_some_and(|parts| {
        !parts.is_empty() && parts.iter().all(|part| part["type"] == "compaction")
    })
}

/// OpenCode's native compaction records: the user message carrying a `compaction`
/// part and the assistant summary answering it. The runner writes them as host
/// bookkeeping; they are never transcript entries, read entries or tagged parts.
pub fn marker(message: &Value) -> bool {
    message["info"]["summary"] == true
        || message["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "compaction"))
}

/// The `info` member that marks a transcript entry the runner wrote itself: a send
/// delivered with a tool result. OpenCode never stores such an entry; its text reached
/// the model appended to that tool result's output, so the host's message array has no
/// message with its id.
pub const DELIVERED_SEND: &str = "thalamus_delivery";

/// Whether `message` is a runner-written entry for a send delivered with a tool
/// result (see [`DELIVERED_SEND`]) rather than a host message.
pub fn delivered_send(message: &Value) -> bool {
    message["info"][DELIVERED_SEND].is_object()
}

/// Store messages in OpenCode 1.x's own tables the way its projector does: each
/// message row's `data` is the message without `id` and `sessionID`, and each part
/// row's `data` the part without `id`, `messageID` and `sessionID`. One transaction,
/// so OpenCode never reads the compaction message without its summary.
pub fn store_messages(database: &std::path::Path, messages: &[Value]) -> Result<(), crate::Error> {
    let mut conn = rusqlite::Connection::open(database)?;
    conn.busy_timeout(std::time::Duration::from_millis(1500))?;
    let tx = conn.transaction()?;
    for message in messages {
        let info = &message["info"];
        let mut data = info.clone();
        let object = data.as_object_mut().ok_or("marker_message")?;
        let id = object.remove("id").ok_or("marker_message")?;
        let session = object.remove("sessionID").ok_or("marker_message")?;
        let created = info["time"]["created"].as_u64().ok_or("marker_message")?;
        tx.execute(
            "INSERT OR IGNORE INTO message (id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?3,?4)",
            rusqlite::params![id.as_str(), session.as_str(), created as i64, data.to_string()],
        )?;
        for part in message["parts"].as_array().ok_or("marker_message")? {
            let mut data = part.clone();
            let object = data.as_object_mut().ok_or("marker_part")?;
            let part_id = object.remove("id").ok_or("marker_part")?;
            object.remove("messageID");
            object.remove("sessionID");
            tx.execute(
                "INSERT OR IGNORE INTO part (id, message_id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?4,?4,?5)",
                rusqlite::params![part_id.as_str(), id.as_str(), session.as_str(), created as i64, data.to_string()],
            )?;
        }
    }
    tx.commit()?;
    // Retries keep the same native IDs. An existing row is accepted only after
    // reading back exactly the marker and summary that the hook will adopt.
    for message in messages {
        let mut expected = message["info"].clone();
        let info = expected.as_object_mut().ok_or("marker_message")?;
        let id = info.remove("id").ok_or("marker_message")?;
        let session = info.remove("sessionID").ok_or("marker_message")?;
        let (stored_session, raw): (String, String) = conn.query_row(
            "SELECT session_id,data FROM message WHERE id=?1",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if stored_session != session.as_str().ok_or("marker_message")?
            || serde_json::from_str::<Value>(&raw)? != expected
        {
            return Err("marker_readback_mismatch".into());
        }
        let parts = message["parts"].as_array().ok_or("marker_message")?;
        let count: usize = conn.query_row(
            "SELECT COUNT(*) FROM part WHERE message_id=?1",
            [id.as_str()],
            |row| row.get(0),
        )?;
        if count != parts.len() {
            return Err("marker_readback_mismatch".into());
        }
        for part in parts {
            let mut expected = part.clone();
            let data = expected.as_object_mut().ok_or("marker_part")?;
            let part_id = data.remove("id").ok_or("marker_part")?;
            data.remove("messageID");
            data.remove("sessionID");
            let raw: String = conn.query_row(
                "SELECT data FROM part WHERE id=?1 AND message_id=?2 AND session_id=?3",
                rusqlite::params![part_id.as_str(), id.as_str(), session.as_str()],
                |row| row.get(0),
            )?;
            if serde_json::from_str::<Value>(&raw)? != expected {
                return Err("marker_readback_mismatch".into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod counting_tests {
    use super::counted_rows;
    use serde_json::json;

    /// A compaction pair stops being two entries only when its summary completes; until
    /// then OpenCode sends the opener to the model, so it counts. A dead step counts too.
    #[test]
    fn only_a_completed_pair_is_left_out() {
        let user =
            |id: &str, kind: &str| json!({"info":{"id":id,"role":"user"},"parts":[{"type":kind}]});
        let summary = |parent: &str, finish: Option<&str>| {
            json!({"info":{"id":format!("s-{parent}"),"role":"assistant","summary":true,
                "parentID":parent,"finish":finish},"parts":[{"type":"text","text":"so far"}]})
        };
        let dead = json!({"info":{"id":"dead","role":"assistant"},"parts":[]});
        let rows = [
            user("u1", "text"),
            user("done", "compaction"),
            summary("done", Some("stop")),
            user("open", "compaction"),
            summary("open", None),
            dead,
        ];
        assert_eq!(
            counted_rows(&rows),
            [true, false, false, true, true, true],
            "a completed pair is left out; an unfinished pair's opener and summary count"
        );
    }
}
