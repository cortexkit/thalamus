use super::*;

fn field<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter().try_fold(value, |at, key| at.get(*key))
}

// Plan fields stay on the receiver's record. The notes are the already delivered
// part of a plan change, not the pending plan or its requests.
const MEMBERS: &[&[&str]] = &[
    &["harness"],
    &["session"],
    &["lineage"],
    &["lineage_no"],
    &["lineage_generation"],
    &["incarnation"],
    &["history_version"],
    &["render_seq"],
    &["last_activity"],
    &["retention"],
    &["retention_policy"],
    &["released"],
    &["imported_calls"],
    &["launch", "host_text_rules"],
    &["change", "notes"],
    &["change", "noted"],
    &["change", "replayed_notes"],
];

fn set(record: &mut Map<String, Value>, path: &[&str], value: Option<&Value>) {
    match (path, value) {
        ([member], Some(value)) => {
            record.insert((*member).into(), value.clone());
        }
        ([member], None) => {
            record.remove(*member);
        }
        ([object, member], _) => {
            if let Some(value) = value {
                let at = record
                    .entry(*object)
                    .or_insert_with(|| Value::Object(Map::new()));
                if !at.is_object() {
                    *at = Value::Object(Map::new());
                }
                at[member] = value.clone();
            } else if let Some(at) = record.get_mut(*object).and_then(Value::as_object_mut) {
                at.remove(*member);
                if at.is_empty() {
                    record.remove(*object);
                }
            }
        }
        _ => unreachable!("portable members are at most two levels deep"),
    }
}

pub(super) fn portable(record: &Value) -> Map<String, Value> {
    let mut copy = Map::new();
    for path in MEMBERS {
        set(&mut copy, path, field(record, path));
    }
    copy
}

pub(super) fn read(tx: &Transaction<'_>, reference: &str) -> Result<Option<Value>, Error> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT record FROM harness_runner_session WHERE session_ref=?1",
            [reference],
            |row| row.get(0),
        )
        .optional()?;
    Ok(raw.map(|raw| serde_json::from_str(&raw)).transpose()?)
}

pub(super) fn check_identity(reference: &str, record: &Map<String, Value>) -> Result<(), Error> {
    let harness = record
        .get("harness")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let session = record
        .get("session")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let lineage = record
        .get("lineage")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !matches!(harness, "opencode2" | "pi" | "claude-code")
        || session.is_empty()
        || lineage.is_empty()
        || move_sessions::session_ref(crate::MODULE_ID, harness, session) != reference
    {
        return Err(invalid(
            "session identity does not match the snapshot reference",
        ));
    }
    Ok(())
}

pub(super) fn merge(tx: &Transaction<'_>, snapshot: &Snapshot) -> Result<(), Error> {
    let reference = &snapshot.session_ref;
    let mut admitted = read(tx, reference)?
        .and_then(|value| value.as_object().cloned())
        .ok_or_else(|| refuse("session_not_admitted", reference))?;
    let portable = Value::Object(snapshot.session.clone());
    let original = admitted
        .get("lineage")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if ["harness", "session"]
        .iter()
        .any(|key| admitted.get(*key) != portable.get(*key))
    {
        return Err(invalid(
            "receiver admission names a different native session",
        ));
    }
    // Admission may have opened an empty line of its own. Remove only empty window
    // and lineage rows. The caller must merge the staged snapshot before ingesting
    // history into the receiver's session.
    tx.execute(
        "DELETE FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2 AND row_count=0",
        params![reference, original],
    )?;
    tx.execute(
        "DELETE FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2 AND host_count=0
           AND NOT EXISTS(SELECT 1 FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2)",
        params![reference, original],
    )?;
    for path in MEMBERS {
        set(&mut admitted, path, field(&portable, path));
    }
    tx.execute(
        "UPDATE harness_runner_session SET record=?2 WHERE session_ref=?1",
        params![reference, Value::Object(admitted).to_string()],
    )?;
    Ok(())
}
