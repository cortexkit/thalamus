//! Durable fixture observation and narrowly scoped legacy receipt setup.

use super::{error, native, OWNER};
use cortexkit_role_harness::HarnessError;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Duration};

fn db_path(root: &Path) -> std::path::PathBuf {
    root.join("data/cortexkit/thalamus-harness/store.db")
}

fn open(root: &Path, flags: OpenFlags) -> Result<Connection, HarnessError> {
    let db = Connection::open_with_flags(db_path(root), flags).map_err(error)?;
    db.busy_timeout(Duration::from_secs(5)).map_err(error)?;
    Ok(db)
}

pub(in super::super) fn audit_installed(root: &Path) -> Result<bool, HarnessError> {
    if !db_path(root).exists() {
        return Ok(false);
    }
    let db = open(root, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='kit_selected_turn_write')",
        [],
        |r| r.get(0),
    )
    .map_err(error)
}

/// A SQLite commit makes the evidence durable even when a later commit deletes the
/// original row. A transaction which never committed did not write durably.
pub(in super::super) fn install_audit(root: &Path) -> Result<(), HarnessError> {
    if audit_installed(root)? {
        return Ok(());
    }
    let mut db = open(root, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let tx = db.transaction().map_err(error)?;
    tx.execute_batch("CREATE TABLE kit_selected_turn_write (session TEXT NOT NULL, kind TEXT NOT NULL, identity TEXT);
                      CREATE INDEX kit_selected_turn_session ON kit_selected_turn_write(session);").map_err(error)?;
    for (table, session, identity) in [
        ("harness_runner_send", "session_ref", "send_id"),
        (
            "harness_runner_run",
            "session_ref",
            "json_extract($ROW.record, '$.send_id')",
        ),
        ("harness_runner_landing_intent", "session_ref", "send_id"),
        ("harness_runner_run_steer", "session_ref", "send_id"),
        ("harness_runner_run_summary", "session_ref", "run_id"),
        ("harness_runner_event", "session_ref", "event"),
        ("harness_delivery", "session", "id"),
        (
            "harness_outbox",
            "json_extract($ROW.receipt, '$.request.session')",
            "json_extract($ROW.receipt, '$.request.delivery_id')",
        ),
        ("harness_runner_entry", "session_ref", "mid"),
        ("harness_runner_entry_fact", "session_ref", "mid"),
    ] {
        for (op, row) in [
            ("INSERT", "NEW"),
            ("UPDATE", "NEW"),
            ("UPDATE", "OLD"),
            ("DELETE", "OLD"),
        ] {
            let qualify = |column: &str| {
                if column.contains("$ROW") {
                    column.replace("$ROW", row)
                } else {
                    format!("{row}.{column}")
                }
            };
            let scope = qualify(session);
            let key = qualify(identity);
            tx.execute_batch(&format!(
                "CREATE TRIGGER kit_selected_turn_{table}_{op}_{row} AFTER {op} ON {table}
                 WHEN {scope} IS NOT NULL BEGIN
                   INSERT INTO kit_selected_turn_write VALUES ({scope}, '{table}', {key});
                 END;",
            ))
            .map_err(error)?;
        }
    }
    tx.commit().map_err(error)
}

fn key(id: &str) -> String {
    json!([OWNER, id]).to_string()
}

fn delivery_stem(reference: &str, lineage: &Value, id: &str) -> String {
    format!("llmr:{reference}:{lineage}:{}:", short(&key(id)))
}

fn short(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))[..24].to_owned()
}

pub(super) fn wrote_send(root: &Path, session: &str, id: &str) -> Result<bool, HarnessError> {
    let db = open(root, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let reference = native::session_ref(session)?;
    let session_record = native::session(root, session)?;
    let delivery = delivery_stem(&reference, &session_record["lineage_no"], id);
    let send_key = key(id);
    let lineage = session_record["lineage"]
        .as_str()
        .ok_or_else(|| error("the fixture session has no lineage"))?;
    let run = format!(
        "run_{}",
        short(&format!("{reference}:{lineage}:{send_key}"))
    );
    // At these refusal assertions the kit has not sent any other prompt to
    // this session. A history write here is evidence even without a send row.
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM kit_selected_turn_write
         WHERE (session=?1 AND (identity IN (?2, ?3, ?5)
           OR kind IN ('harness_runner_entry', 'harness_runner_entry_fact')
           OR kind='harness_runner_event' AND EXISTS (
               SELECT 1 FROM json_tree(identity) WHERE atom IN (?2, ?3, ?5))))
         OR kind IN ('harness_delivery', 'harness_outbox') AND substr(identity, 1, length(?4))=?4)",
        params![reference, send_key, id, delivery, run],
        |r| r.get(0),
    )
    .map_err(error)
}

fn read_json(
    db: &Connection,
    sql: &str,
    bindings: impl rusqlite::Params,
) -> Result<Option<Value>, HarnessError> {
    db.query_row(sql, bindings, |r| r.get::<_, String>(0))
        .optional()
        .map_err(error)?
        .map(|s| serde_json::from_str(&s).map_err(error))
        .transpose()
}

fn send(db: &Connection, reference: &str, id: &str) -> Result<Value, HarnessError> {
    read_json(
        db,
        "SELECT record FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2",
        params![reference, key(id)],
    )?
    .ok_or_else(|| error(format!("no stored fixture send {id}")))
}

fn receipt(db: &Connection, id: &Value) -> Result<Option<Value>, HarnessError> {
    read_json(
        db,
        "SELECT receipt FROM harness_delivery WHERE id=?1",
        [id.as_str()
            .ok_or_else(|| error("fixture has no delivery ID"))?],
    )
}

pub(super) fn template(root: &Path, session: &str, id: &str) -> Result<Value, HarnessError> {
    let db = open(root, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let send = send(&db, &native::session_ref(session)?, id)?;
    let receipt = receipt(&db, &send["delivery_id"])?
        .ok_or_else(|| error("disposable send has no ledger receipt"))?;
    if receipt["state"]["state"] != "landed" || receipt["request"]["class"] != "queue" {
        return Err(error(
            "the disposable receipt is not a landed queue receipt",
        ));
    }
    Ok(receipt)
}

/// Convert a real never-started, terminal refusal into a receipt as an older
/// writer might have stored it. Its real run, session and sender stay intact.
pub(super) fn seed(
    root: &Path,
    session: &str,
    id: &str,
    template: Option<Value>,
) -> Result<(), HarnessError> {
    let reference = native::session_ref(session)?;
    let session_record = native::session(root, session)?;
    let mut db = open(root, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let tx = db.transaction().map_err(error)?;
    let mut old = send(&tx, &reference, id)?;
    verify_never_started(&tx, &reference, id, &old)?;
    if old["not_delivered"]["reason"] != "routing_refused" || !old["prompt"].is_null() {
        return Err(error("the old send was not retired by preflight routing"));
    }
    old.as_object_mut().unwrap().remove("not_delivered");
    old.as_object_mut().unwrap().remove("delivered");
    if let Some(mut receipt) = template {
        let delivery = old["delivery_id"]
            .as_str()
            .ok_or_else(|| error("the old send has no delivery ID"))?;
        if !delivery.starts_with(&delivery_stem(
            &reference,
            &session_record["lineage_no"],
            id,
        )) {
            return Err(error(format!(
                "old send has unexpected delivery ID {delivery}"
            )));
        }
        receipt["request"]["delivery_id"] = json!(delivery);
        receipt["request"]["session"] = json!(reference);
        receipt["request"]["text"] = json!("");
        receipt["request"]
            .as_object_mut()
            .unwrap()
            .remove("text_sha256");
        receipt["request"]["model"] = old["model"].clone();
        receipt["state"] = json!({"state":"not_sent", "reason":{
            "reason":"adapter_refused", "refusal":"not_admitted"
        }});
        receipt["run_error"] = json!("host_configuration_invalid");
        receipt.as_object_mut().unwrap().remove("host_metadata");
        if let Some(existing) = self::receipt(&tx, &old["delivery_id"])? {
            if existing["state"]["reason"]["reason"] != "no_longer_current" {
                return Err(error("old delivery already has unexpected ledger evidence"));
            }
            tx.execute("DELETE FROM harness_delivery WHERE id=?1", [delivery])
                .map_err(error)?;
        }
        tx.execute("INSERT INTO harness_delivery (id, session, state, receipt, caller_namespace, caller_id)
                    VALUES (?1, ?2, 'not_sent', ?3, 'core', ?1)",
            params![delivery, reference, receipt.to_string()]).map_err(error)?;
    }
    let changed = tx
        .execute(
            "UPDATE harness_runner_send SET record=?3 WHERE session_ref=?1 AND send_id=?2",
            params![reference, key(id), old.to_string()],
        )
        .map_err(error)?;
    if changed != 1 {
        return Err(error("the legacy fixture did not update exactly one send"));
    }
    tx.commit().map_err(error)
}

fn verify_never_started(
    db: &Connection,
    reference: &str,
    id: &str,
    send: &Value,
) -> Result<(), HarnessError> {
    let run_id = send["run_id"]
        .as_str()
        .ok_or_else(|| error("old send lacks its run"))?;
    let run = read_json(
        db,
        "SELECT record FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
        params![reference, run_id],
    )?
    .ok_or_else(|| error("old send's run is missing"))?;
    if send["sender"] != OWNER
        || send["send_id"] != key(id)
        || send["delivery"] != "queue"
        || run["send_id"] != key(id)
        || run["state"] != "error"
        || run["error"].is_null()
        || run["lineage"] != send["lineage"]
        || !run["started_at"].is_null()
        || !run["start_message"].is_null()
    {
        return Err(error(
            "old send was not an owner queue send with a never-started error run",
        ));
    }
    Ok(())
}

pub(super) fn verify_seed(
    root: &Path,
    session: &str,
    id: &str,
    queued: bool,
) -> Result<(), HarnessError> {
    let db = open(root, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let reference = native::session_ref(session)?;
    let send = send(&db, &reference, id)?;
    verify_never_started(&db, &reference, id, &send)?;
    if !send["not_delivered"].is_null() || !send["delivered"].is_null() {
        return Err(error("seeded send still has a direct outcome marker"));
    }
    let receipt = receipt(&db, &send["delivery_id"])?;
    if queued
        && !receipt.is_some_and(|receipt| {
            receipt["state"]["reason"]["reason"] == "adapter_refused"
                && receipt["run_error"] == "host_configuration_invalid"
                && receipt["request"]["session"] == reference
        })
    {
        return Err(error("seeded legacy queue refusal receipt is missing"));
    }
    Ok(())
}

pub(super) fn runnable(root: &Path, session: &str) -> Result<bool, HarnessError> {
    let db = open(root, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let reference = native::session_ref(session)?;
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1
                         AND json_extract(record,'$.state') IN ('pending','active'))
                  OR EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref=?1
                         AND json_extract(record,'$.state')='accepted'
                         AND json_extract(record,'$.not_delivered') IS NULL
                         AND COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending'
                         AND json_extract(record,'$.ordered.landed_as') IS NULL
                         AND NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=?1
                               AND r.run_id=json_extract(harness_runner_send.record,'$.run_id')))",
        [reference],
        |r| r.get(0),
    )
    .map_err(error)
}
