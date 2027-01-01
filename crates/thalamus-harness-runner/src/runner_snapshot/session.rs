use super::*;
use crate::runner::{call_identity::ImportedCalls, plan_notes, retention::FrozenPolicy};
use cortexkit_role_llm_runner::session_retention::Released;
use serde::de::DeserializeOwned;

fn field<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter().try_fold(value, |at, key| at.get(*key))
}

struct Member {
    path: &'static [&'static str],
    required: bool,
    decodes: fn(&Value) -> bool,
}

impl Member {
    const fn new<T: DeserializeOwned>(path: &'static [&'static str], required: bool) -> Self {
        Self {
            path,
            required,
            decodes: |value| T::deserialize(value).is_ok(),
        }
    }
}

// Match the types and missing-field defaults of the runner's stored record. The
// destination session keeps its own plan; only delivered notes travel with the history.
const MEMBERS: &[Member] = &[
    Member::new::<String>(&["harness"], true),
    Member::new::<String>(&["session"], true),
    Member::new::<String>(&["lineage"], true),
    Member::new::<u64>(&["lineage_no"], true),
    Member::new::<u64>(&["lineage_generation"], false),
    Member::new::<String>(&["incarnation"], false),
    Member::new::<u64>(&["history_version"], false),
    Member::new::<u64>(&["pi_seal_boundary"], false),
    Member::new::<u64>(&["render_seq"], false),
    Member::new::<u64>(&["last_activity"], true),
    Member::new::<Option<u64>>(&["retention"], false),
    Member::new::<Option<FrozenPolicy>>(&["retention_policy"], false),
    Member::new::<Option<Released>>(&["released"], false),
    Member::new::<Option<crate::runner::hold::State>>(&["hold"], false),
    Member::new::<Vec<ImportedCalls>>(&["imported_calls"], false),
    Member::new::<Option<u32>>(&["launch", "host_text_rules"], false),
    Member::new::<Vec<plan_notes::PlanNote>>(&["change", "notes"], false),
    Member::new::<Option<plan_notes::NotedSurface>>(&["change", "noted"], false),
    Member::new::<Vec<usize>>(&["change", "replayed_notes"], false),
    LEFT_OUT,
    STOPPED,
    SIGNS_AFTER,
    OWN_SIGNS,
];

/// What the session leaves out of the messages in the harness's own store. It travels whole
/// for Antigravity: its reader is told what to leave out (`HarnessContent::leaves_out`), so
/// without this a moved chat would show it. Of the other harnesses' lists only what is in
/// [`STOPPED`] travels.
const LEFT_OUT: Member =
    Member::new::<std::collections::BTreeSet<String>>(&["excluded_message_ids"], false);

/// The messages that a stop left out: the harness still stores them after the move, and no
/// request may carry them. A receiver from before this member refuses a chat that has any: it
/// would show them and number the messages after them otherwise.
const STOPPED: Member =
    Member::new::<std::collections::BTreeSet<String>>(&["stopped_message_ids"], false);

/// From which message on the replies keep their own section signs. It travels only when one of them
/// has any: the harness's files have a reply as the model wrote it, so without the number the chat
/// would show it otherwise on the other computer, and its compaction provider would take it for
/// changed. A receiver from before this member refuses such a chat. Any other chat gets a number of
/// its own there.
const SIGNS_AFTER: Member = Member::new::<Option<u64>>(&["signs_after"], false);

const OWN_SIGNS: Member = Member::new::<bool>(&["own_signs"], false);

const MEDIA_SIZE_BOUNDARY: Member = Member::new::<u64>(&["media_size_boundary"], false);

fn members() -> impl Iterator<Item = &'static Member> {
    MEMBERS.iter().chain(std::iter::once(&MEDIA_SIZE_BOUNDARY))
}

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
    for &Member { path, .. } in members() {
        let from = if path == LEFT_OUT.path && record["harness"] != crate::runner::host::ANTIGRAVITY
        {
            STOPPED.path
        } else {
            path
        };
        set(&mut copy, path, field(record, from));
    }
    copy
}

/// What of `record` goes to another computer.
pub(super) fn traveling(record: &Value) -> Map<String, Value> {
    let mut copy = portable(record);
    if record["own_signs"] != true {
        set(&mut copy, SIGNS_AFTER.path, None);
    }
    copy
}

pub(super) fn check_members(record: &Value) -> Result<(), Error> {
    for &Member {
        path,
        required,
        decodes,
    } in members()
    {
        if let [object, _] = path {
            if record.get(object).is_some_and(|value| !value.is_object()) {
                return Err(invalid(format!("session.{object} must be an object")));
            }
        }
        if !field(record, path).map_or(!required, decodes) {
            return Err(invalid(format!(
                "session.{} is missing or has an invalid value",
                path.join(".")
            )));
        }
    }
    Ok(())
}

pub(super) fn read(tx: &Transaction<'_>, reference: &str) -> Result<Option<Value>, Error> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT record FROM harness_runner_session WHERE session_ref=?1",
            [reference],
            |row| row.get(0),
        )
        .optional()?;
    let mut record: Option<Value> = raw.map(|raw| serde_json::from_str(&raw)).transpose()?;
    if let Some(record) = record.as_mut().and_then(Value::as_object_mut) {
        let boundary: Option<i64> = tx
            .query_row(
                "SELECT ordinal FROM harness_runner_media_boundary WHERE session_ref=?1",
                [reference],
                |row| row.get(0),
            )
            .optional()?;
        set(
            record,
            MEDIA_SIZE_BOUNDARY.path,
            boundary.map(Value::from).as_ref(),
        );
    }
    Ok(record)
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
    if !matches!(harness, "opencode2" | "pi" | "claude-code" | "antigravity")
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
    for &Member { path, .. } in members() {
        set(&mut admitted, path, field(&portable, path));
    }
    match admitted
        .remove("media_size_boundary")
        .and_then(|value| value.as_u64())
    {
        Some(ordinal) => tx.execute(
            "INSERT INTO harness_runner_media_boundary(session_ref,ordinal) VALUES (?1,?2)
             ON CONFLICT(session_ref) DO UPDATE SET ordinal=excluded.ordinal",
            params![
                reference,
                i64::try_from(ordinal)
                    .map_err(|_| invalid("media_size_boundary exceeds the stored ordinal range"))?
            ],
        )?,
        None => tx.execute(
            "DELETE FROM harness_runner_media_boundary WHERE session_ref=?1",
            [reference],
        )?,
    };
    admitted.remove("media_notes");
    tx.execute(
        "UPDATE harness_runner_session SET record=?2 WHERE session_ref=?1",
        params![reference, Value::Object(admitted).to_string()],
    )?;
    Ok(())
}
