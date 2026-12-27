//! Carry a stopped runner's own chats into a staged backup without moving them to another host.

mod sealed;

use super::{columns_of, quote, CarryTreatment, TABLES};
use crate::agent_data::{cuts, fences};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use thalamus_high_water::restore_install::{progress, CarryFiles, Refusal};

pub fn chats(files: &CarryFiles<'_>) -> Result<(Vec<String>, u64), Refusal> {
    let failed =
        |error: rusqlite::Error| Refusal::VerifyFailed(format!("carry live chats: {error}"));
    let mut db = Connection::open_with_flags(
        files.staged,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_URI,
    )
    .map_err(failed)?;
    cortexkit_store::prepare_sqlite_connection(&db)
        .map_err(|error| Refusal::VerifyFailed(format!("carry live chats: {error}")))?;
    let live = Connection::open_with_flags(files.live_copy, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(failed)?;
    let live_path = files.live_copy.to_str().ok_or_else(|| {
        Refusal::VerifyFailed("the live snapshot path is not representable in SQLite".into())
    })?;
    // Validate foreign keys after both sides of each relationship have been carried. Cascades
    // during the exchange of one chat could otherwise delete data shared with another chat.
    db.execute_batch("PRAGMA foreign_keys=OFF;")
        .map_err(failed)?;
    db.execute("ATTACH DATABASE ?1 AS local", [live_path])
        .map_err(failed)?;
    let (kept, old_parts, new_parts, backup_parts) =
        progress::conn_phase(&mut db, files.reporter, |db| {
            let tx = db.unchecked_transaction()?;
            let kept = select(&tx, &live, files.same_store)?;
            if kept.is_empty() {
                return Ok((kept, BTreeSet::new(), BTreeSet::new(), BTreeSet::new()));
            }
            let old_parts = sealed::addresses(
                &tx,
                "main",
                "t.session_ref IN (SELECT ref FROM replaced_chats)",
            )?;
            let new_parts = sealed::addresses(
                &tx,
                "local",
                "t.session_ref IN (SELECT ref FROM restore_chats)",
            )?;
            let backup_parts = sealed::addresses(
                &tx,
                "main",
                "t.session_ref NOT IN (SELECT ref FROM replaced_chats)",
            )?;
            fences::lifted(&tx, || carry_rows(&tx))?;
            tx.commit()?;
            Ok((kept, old_parts, new_parts, backup_parts))
        })
        .map_err(failed)?;
    drop(db);
    let bytes = sealed::copy(files, &old_parts, &new_parts, &backup_parts)?;
    Ok((kept, bytes))
}

/// Keep the current copy, except when the backup is from the same store or the
/// current copy was demonstrably left behind and the backup was not.
fn select(db: &Connection, live: &Connection, same_store: bool) -> rusqlite::Result<Vec<String>> {
    db.execute_batch(
        "CREATE TEMP TABLE restore_chats(ref TEXT PRIMARY KEY, harness TEXT, session TEXT, native TEXT, host TEXT);
         CREATE TEMP TABLE replaced_chats AS SELECT * FROM restore_chats WHERE 0;",
    )?;
    let candidates: Vec<String> = db
        .prepare(
            "SELECT session_ref FROM local.harness_runner_session
          WHERE json_extract(record,'$.expired_at') IS NULL ORDER BY session_ref",
        )?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut kept = Vec::new();
    for key in candidates {
        let duplicate = db
            .query_row(
                "SELECT 1 FROM main.harness_runner_session WHERE session_ref=?1",
                [&key],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if duplicate && (same_store || (cuts::is_held(live, &key)? && !cuts::is_held(db, &key)?)) {
            continue;
        }
        for (database, table) in [("local", "restore_chats"), ("main", "replaced_chats")] {
            db.execute(&format!(
                "INSERT INTO {table} SELECT session_ref, json_extract(record,'$.harness'),
                    json_extract(record,'$.session'),
                    COALESCE(json_extract(record,'$.host.native_id'),
                             json_extract(record,'$.launch.native_id'), json_extract(record,'$.session')),
                    json_extract(record,'$.host.id')
                   FROM {database}.harness_runner_session WHERE session_ref=?1"
            ), [&key])?;
        }
        kept.push(key);
    }
    Ok(kept)
}

fn predicate(rule: CarryTreatment, database: &str, selected: &str) -> Option<String> {
    let condition = match rule {
        CarryTreatment::Ref => {
            return Some(format!("t.session_ref IN (SELECT ref FROM {selected})"))
        }
        CarryTreatment::Where(condition) | CarryTreatment::Numbered(_, condition) => condition,
        _ => return None,
    };
    Some(format!(
        "EXISTS(SELECT 1 FROM {selected} c WHERE {})",
        condition.replace("{db}", database)
    ))
}

fn keys(db: &Connection, table: &str) -> rusqlite::Result<String> {
    let cols = db
        .prepare("SELECT name FROM pragma_table_info(?1, 'main') WHERE pk>0 ORDER BY pk")?
        .query_map([table], |row| row.get::<_, String>(0))?
        .map(|column| column.map(|name| quote(&name)))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(if cols.is_empty() {
        "rowid".into()
    } else {
        cols.join(",")
    })
}

fn carry_rows(db: &Connection) -> rusqlite::Result<()> {
    // Take keys before deleting parent rows: an import receipt or a fork ask can be
    // identified only by joining its parent.
    let mut delete = Vec::new();
    let replaced: bool =
        db.query_row("SELECT EXISTS(SELECT 1 FROM replaced_chats)", [], |row| {
            row.get(0)
        })?;
    for &(table, _, rule, _) in TABLES.iter().filter(|_| replaced) {
        let filter = match rule {
            CarryTreatment::Callback => {
                predicate(outbox_rule(), "main", "replaced_chats").map(|p| {
                    format!(
                        "t.sequence IN (SELECT t.sequence FROM main.harness_outbox t WHERE {p})"
                    )
                })
            }
            CarryTreatment::Leave(_) if table == "harness_runner_routing_admissions" => {
                predicate(CarryTreatment::Ref, "main", "replaced_chats")
            }
            _ => predicate(rule, "main", "replaced_chats"),
        };
        let Some(filter) = filter else { continue };
        let key = keys(db, table)?;
        let name = quote(table);
        let dropping = quote(&format!("drop_{table}"));
        db.execute_batch(&format!(
            "CREATE TEMP TABLE {dropping} AS SELECT {key} FROM main.{name} t WHERE {filter};"
        ))?;
        delete.push((name, key, dropping));
    }
    db.execute("UPDATE main.harness_agent_swap SET active=1", [])?;
    delete.sort_by_key(|(name, _, _)| name != "\"runner_retention\"");
    for (name, key, dropping) in delete {
        db.execute(
            &format!("DELETE FROM main.{name} WHERE ({key}) IN (SELECT * FROM temp.{dropping})"),
            [],
        )?;
        db.execute_batch(&format!("DROP TABLE temp.{dropping}"))?;
    }
    for &(table, _, rule, _) in TABLES
        .iter()
        .filter(|r| r.0 != "runner_retention")
        .chain(TABLES.iter().filter(|r| r.0 == "runner_retention"))
    {
        match rule {
            CarryTreatment::Content => copy_parts(db)?,
            CarryTreatment::Trigger | CarryTreatment::Leave(_) => {}
            CarryTreatment::Callback => {} // Follows its numbered parent in `copy_numbered`.
            CarryTreatment::Numbered(sequence, _) => copy_numbered(db, table, sequence, rule)?,
            _ => copy_rows(db, table, rule)?,
        }
    }
    db.execute("UPDATE main.harness_agent_swap SET active=0", [])?;
    // The pending gauge belongs to the combined outbox, not to either input store.
    db.execute_batch(
        "UPDATE main.harness_fact_metrics AS m SET pending=(SELECT count(*) FROM harness_fact_outbox o
            WHERE o.event_name=m.event_name AND o.published=0);
         INSERT INTO main.harness_fact_metrics(event_name,pending)
            SELECT event_name,count(*) FROM main.harness_fact_outbox o WHERE o.published=0
              AND NOT EXISTS(SELECT 1 FROM main.harness_fact_metrics m WHERE m.event_name=o.event_name)
            GROUP BY event_name;",
    )?;
    let violation = db
        .query_row(
            "SELECT \"table\", parent FROM pragma_foreign_key_check",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    if let Some((table, parent)) = violation {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "{table} refers to a missing {parent}"
        )));
    }
    Ok(())
}

fn outbox_rule() -> CarryTreatment {
    TABLES
        .iter()
        .find(|table| table.0 == "harness_outbox")
        .expect("callback parent is classified")
        .2
}

fn copy_rows(db: &Connection, table: &str, rule: CarryTreatment) -> rusqlite::Result<()> {
    let columns = columns_of(db, table)?
        .iter()
        .map(|name| quote(name))
        .collect::<Vec<_>>();
    let fields = columns.join(",");
    let unchanged = columns
        .iter()
        .map(|col| format!("t.{col} IS other.{col}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let filter = predicate(rule, "local", "restore_chats").expect("row selector");
    let table = quote(table);
    // A row shared by several chats (for example a move cut) may already be present.
    // Deduplicate only exact matches; a different row with the same key is an error.
    db.execute(
        &format!(
            "INSERT INTO main.{table}({fields})
             SELECT {fields} FROM local.{table} t WHERE {filter}
             AND NOT EXISTS(SELECT 1 FROM main.{table} other WHERE {unchanged})"
        ),
        [],
    )?;
    Ok(())
}

fn copy_numbered(
    db: &Connection,
    table: &str,
    sequence: &str,
    rule: CarryTreatment,
) -> rusqlite::Result<()> {
    let columns = columns_of(db, table)?
        .iter()
        .filter(|name| *name != sequence)
        .map(|name| quote(name))
        .collect::<Vec<_>>()
        .join(",");
    let filter = predicate(rule, "local", "restore_chats").expect("numbered row selector");
    let q = quote(table);
    let seq = quote(sequence);
    let floor: i64 = db.query_row(
        &format!(
            "SELECT MAX(COALESCE((SELECT MAX({seq}) FROM main.{q}),0),
                    COALESCE((SELECT MAX({seq}) FROM local.{q}),0),
                    COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name=?1),0),
                    COALESCE((SELECT seq FROM local.sqlite_sequence WHERE name=?1),0))"
        ),
        [table],
        |row| row.get(0),
    )?;
    db.execute(
        "UPDATE main.sqlite_sequence SET seq=MAX(seq,?2) WHERE name=?1",
        params![table, floor],
    )?;
    db.execute(
        "INSERT INTO main.sqlite_sequence(name,seq) SELECT ?1,?2
                WHERE ?2>0 AND NOT EXISTS (SELECT 1 FROM main.sqlite_sequence WHERE name=?1)",
        params![table, floor],
    )?;
    db.execute(
        &format!(
            "CREATE TEMP TABLE carried_numbers AS
          SELECT {seq} AS old, ?1 + row_number() OVER (ORDER BY {seq}) AS new
            FROM local.{q} t WHERE {filter}"
        ),
        [floor],
    )?;
    db.execute(&format!(
        "INSERT INTO main.{q}({seq},{columns})
         SELECT n.new,{columns} FROM local.{q} t JOIN carried_numbers n ON t.{seq}=n.old ORDER BY n.new"
    ), [])?;
    if table == "harness_outbox" {
        db.execute(
            "INSERT INTO main.harness_callback_refusal(sequence,code,refused_at)
             SELECT n.new,r.code,r.refused_at FROM local.harness_callback_refusal r
             JOIN carried_numbers n ON n.old=r.sequence",
            [],
        )?;
    }
    db.execute_batch("DROP TABLE temp.carried_numbers")
}

fn copy_parts(db: &Connection) -> rusqlite::Result<()> {
    // Part references can be nested in other parts. Read and check each only once.
    let mut pending = BTreeSet::new();
    let mut query = db.prepare(
        "SELECT record FROM local.harness_runner_session
        WHERE session_ref IN (SELECT ref FROM restore_chats)",
    )?;
    for row in query.query_map([], |row| row.get::<_, String>(0))? {
        digests(&json(&row?)?, &mut pending);
    }
    let mut copied = BTreeSet::new();
    while let Some(digest) = pending.pop_first() {
        if !copied.insert(digest.clone()) {
            continue;
        }
        let value: String = db.query_row(
            "SELECT json FROM local.harness_runner_session_part WHERE digest=?1",
            [&digest],
            |row| row.get(0),
        )?;
        if format!("{:x}", Sha256::digest(&value)) != digest {
            return Err(rusqlite::Error::InvalidParameterName(format!(
                "invalid session record part {digest}"
            )));
        }
        digests(&json(&value)?, &mut pending);
        db.execute("INSERT INTO main.harness_runner_session_part SELECT ?1,?2
                    WHERE NOT EXISTS (SELECT 1 FROM main.harness_runner_session_part WHERE digest=?1 AND json=?2)", params![digest,value])?;
    }
    Ok(())
}

fn json(text: &str) -> rusqlite::Result<Value> {
    serde_json::from_str(text)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn digests(value: &Value, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(object) => {
            if object.len() == 1 {
                if let Some(Value::String(digest)) = object.get("$part") {
                    found.insert(digest.clone());
                    return;
                }
            }
            for value in object.values() {
                digests(value, found);
            }
        }
        Value::Array(values) => {
            for value in values {
                digests(value, found);
            }
        }
        _ => {}
    }
}
