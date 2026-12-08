use super::{
    host_unavailable, internal, not_found, source_changed, unreadable, unsupported, MoveHosts,
    Refusal, Snapshot,
};
use crate::{agent_streams::records::record, host_db, runner::import::list};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    fs::File,
    io::{BufWriter, ErrorKind, Write},
    path::{Path, PathBuf},
};

pub(super) fn resolve(location: &Path, root: &Path) -> Result<PathBuf, Refusal> {
    let path = location
        .canonicalize()
        .map_err(|error| match error.kind() {
            ErrorKind::NotFound => not_found(),
            _ => host_unavailable(error),
        })?;
    if list::opencode2::is_own_database(&path, root) {
        return Err(not_found());
    }
    Ok(path)
}

#[derive(PartialEq, Serialize)]
struct Fingerprint {
    version: Option<String>,
    updated: i64,
    messages: i64,
    seq: Option<i64>,
    last_message_update: Option<i64>,
    parts: i64,
    last_part_update: Option<i64>,
}

fn header(conn: &Connection, native: &str) -> rusqlite::Result<Option<(Option<String>, i64)>> {
    conn.query_row(
        "SELECT version, time_updated FROM session_v2 WHERE id=?1 AND parent_id IS NULL",
        [native],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

fn fingerprint(
    conn: &Connection,
    native: &str,
    (version, updated): (Option<String>, i64),
) -> rusqlite::Result<Fingerprint> {
    let (messages, seq, last_message_update) = conn.query_row(
        "SELECT COUNT(*), MAX(seq), MAX(time_updated) FROM session_message WHERE session_id=?1",
        [native],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let (parts, last_part_update) = conn.query_row(
        "SELECT COUNT(*), MAX(time_updated) FROM session_part WHERE session_id=?1",
        [native],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(Fingerprint {
        version,
        updated,
        messages,
        seq,
        last_message_update,
        parts,
        last_part_update,
    })
}

pub(super) fn snapshot(
    hosts: &dyn MoveHosts,
    location: &Path,
    root: &Path,
    native: &str,
    image: &Path,
) -> Result<Snapshot, Refusal> {
    let path = resolve(location, root)?;
    let (folder, rows, expected) = host_db::open_readonly(&path)
        .map_err(read_error)?
        .read(|conn| Ok(capture(conn, hosts, native, image)))
        .map_err(read_error)??;
    let (location, root, native) = (location.to_owned(), root.to_owned(), native.to_owned());
    let check = move || {
        if resolve(&location, &root).map_err(|_| source_changed())? != path {
            return Err(source_changed());
        }
        let current = host_db::open_readonly(&path)
            .map_err(read_error)?
            .read(|conn| {
                let tx = conn.unchecked_transaction()?;
                Ok(header(&tx, &native)?
                    .map(|row| fingerprint(&tx, &native, row))
                    .transpose()?)
            })
            .map_err(read_error)?;
        if current.as_ref() != Some(&expected) {
            return Err(source_changed());
        }
        serde_json::to_value(expected).map_err(internal)
    };
    Ok(Snapshot {
        folder,
        rows,
        check: Box::new(check),
    })
}

fn read_error(error: crate::Error) -> Refusal {
    if error.to_string() == "database_read_busy" {
        source_changed()
    } else {
        host_unavailable(error)
    }
}

fn capture(
    conn: &Connection,
    hosts: &dyn MoveHosts,
    native: &str,
    image: &Path,
) -> Result<(String, Vec<Value>, Fingerprint), Refusal> {
    let tx = conn.unchecked_transaction().map_err(host_unavailable)?;
    let row = header(&tx, native)
        .map_err(host_unavailable)?
        .ok_or_else(not_found)?;
    list::classify_opencode2(row.0.as_deref()).map_err(unsupported)?;
    let stamp = fingerprint(&tx, native, row).map_err(host_unavailable)?;
    let (folder, info) = tx
        .query_row("SELECT * FROM session_v2 WHERE id=?1", [native], info)
        .map_err(host_unavailable)?;
    let mut out = BufWriter::new(File::create_new(image).map_err(internal)?);
    out.write_all(b"{\"info\":").map_err(internal)?;
    serde_json::to_writer(&mut out, &info).map_err(internal)?;
    out.write_all(b",\"messages\":[").map_err(internal)?;
    let rows = messages(&tx, hosts, native, &mut out)?;
    out.write_all(b"],\"location\":").map_err(internal)?;
    serde_json::to_writer(&mut out, &json!({"directory": folder})).map_err(internal)?;
    out.write_all(b"}").map_err(internal)?;
    out.flush().map_err(internal)?;
    out.get_ref().sync_all().map_err(internal)?;
    Ok((folder, rows, stamp))
}

fn messages(
    conn: &Connection,
    hosts: &dyn MoveHosts,
    native: &str,
    out: &mut impl Write,
) -> Result<Vec<Value>, Refusal> {
    let mut page = conn
        .prepare(
            "SELECT id, type, seq, data FROM session_message
         WHERE session_id=?1 AND seq>?2 ORDER BY seq LIMIT 128",
        )
        .map_err(host_unavailable)?;
    let mut parts = conn
        .prepare(
            "SELECT data FROM session_part WHERE session_id=?1 AND message_id=?2 ORDER BY ordinal",
        )
        .map_err(host_unavailable)?;
    let mut rows = Vec::new();
    let mut after = i64::MIN;
    loop {
        let mut batch = page
            .query(params![native, after])
            .map_err(host_unavailable)?;
        let mut seen = 0;
        while let Some(row) = batch.next().map_err(host_unavailable)? {
            let id: String = row.get(0).map_err(host_unavailable)?;
            let kind: String = row.get(1).map_err(host_unavailable)?;
            after = row.get(2).map_err(host_unavailable)?;
            let data: String = row.get(3).map_err(host_unavailable)?;
            let parts = parts
                .query_map(params![native, id], |row| row.get::<_, String>(0))
                .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
                .map_err(host_unavailable)?;
            // Use the move envelope's byte splice, not a Value re-encoding of the row.
            let message = String::from_utf8(record(&id, &kind, &data)).map_err(internal)?;
            let hydrated = hosts
                .hydrate_opencode(&message, &parts)
                .map_err(|_| unreadable(Some(id.clone())))?;
            let value: Value = serde_json::from_str(&hydrated).map_err(|_| unreadable(Some(id)))?;
            if !rows.is_empty() {
                out.write_all(b",").map_err(internal)?;
            }
            out.write_all(hydrated.as_bytes()).map_err(internal)?;
            rows.push(value);
            seen += 1;
        }
        if seen < 128 {
            return Ok(rows);
        }
    }
}

// session_v2 stores typed columns, unlike the stored JSON of messages and parts.
// Render the public session info before writing the move receiver's import envelope.
fn info(row: &Row<'_>) -> rusqlite::Result<(String, Value)> {
    let folder = row
        .get::<_, Option<String>>("directory")?
        .unwrap_or_default();
    let mut info = json!({
        "id": row.get::<_, String>("id")?,
        "projectID": row.get::<_, String>("project_id")?,
        "location": { "directory": folder },
        "time": { "created": row.get::<_, i64>("time_created")?, "updated": row.get::<_, i64>("time_updated")? },
        "cost": row.get::<_, f64>("cost")?,
        "tokens": {
            "input": row.get::<_, i64>("tokens_input")?,
            "output": row.get::<_, i64>("tokens_output")?,
            "reasoning": row.get::<_, i64>("tokens_reasoning")?,
            "cache": { "read": row.get::<_, i64>("tokens_cache_read")?, "write": row.get::<_, i64>("tokens_cache_write")? }
        }
    });
    for (field, column) in [
        ("title", "title"),
        ("agent", "agent"),
        ("outcome", "idle_outcome"),
    ] {
        if let Some(value) = row.get::<_, Option<String>>(column)? {
            info[field] = json!(value);
        }
    }
    for (field, column) in [
        ("model", "model"),
        ("metadata", "metadata"),
        ("revert", "revert"),
        ("permission", "permission"),
    ] {
        if let Some(value) = row.get::<_, Option<String>>(column)? {
            info[field] = serde_json::from_str(&value).map_err(super::sql_error)?;
        }
    }
    for (field, column) in [
        ("busy", "time_busy"),
        ("idle", "time_idle"),
        ("viewed", "time_viewed"),
        ("compacting", "time_compacting"),
        ("archived", "time_archived"),
        ("suspended", "time_suspended"),
    ] {
        if let Some(value) = row.get::<_, Option<i64>>(column)? {
            info["time"][field] = json!(value);
        }
    }
    Ok((folder, info))
}
