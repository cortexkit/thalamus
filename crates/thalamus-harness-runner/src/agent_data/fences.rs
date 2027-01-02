//! SQL backstops for writers that don't enter the runner's in-memory gate.
//!
//! A session that is frozen for a move, and the copy that stays behind after one, must not
//! change. One trigger per table and operation refuses every write that names such a session.
//! The triggers look the session up in [`NAMES`], which holds a few rows per frozen session.
//! So a chat that moves or changes its harness costs a few rows, however many did before it.
//!
//! The triggers and [`NAMES`] are temporary: they live on the store's one writer connection and
//! end with it. What is frozen is recorded in `runner_move_freeze`, and [`restore`] sets the
//! fences up from there at each start. Every writer of this process uses that connection, and
//! the store's lease keeps other processes out. An older build finds none of this in the file,
//! and sets up its own fences from the same records.

use rusqlite::{Connection, OptionalExtension};

/// The names of the fenced sessions: `(name, cut)`. `is_ref` is 1 for a session's own reference
/// and 0 for the ids that its runner and its host give it. `closed` is 1 after the move's
/// release, when the session goes on elsewhere.
const NAMES: &str = "runner_move_fence";
const PREFIX: &str = "runner_move_fence_";
/// Builds up to 5ac46c8a8 installed 336 triggers in the file for every move, for good.
const OLD_PREFIX: &str = "runner_move_block_";

// Some older writers address the host's session instead of the runner's reference.
const NATIVE_KEYS: &[(&str, &str)] = &[
    ("harness_delivery", "session"),
    ("harness_provider_target", "session"),
    ("harness_emulated_steer", "session"),
    ("harness_adapter_checkpoint", "session"),
    ("harness_shim_message", "session"),
    ("harness_shim_cursor", "session"),
];
const REF_KEYS: &[(&str, &str)] = &[
    ("runner_retention", "session"),
    ("runner_tag_session", "session_id"),
    ("runner_tag_message", "session_id"),
    ("runner_tag_part", "session_id"),
];

/// Set the fences up from the recorded freezes, in place of whatever stands.
pub(crate) fn restore(conn: &Connection) -> rusqlite::Result<()> {
    lift_all(conn)?;
    let ids = conn
        .prepare("SELECT DISTINCT cut_id FROM runner_move_freeze")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        install(conn, &id)?;
    }
    Ok(())
}

/// Fence the sessions that move `cut` froze, all but those whose rows are being erased.
pub(crate) fn install(conn: &Connection, cut: &str) -> rusqlite::Result<()> {
    remove(conn, cut)?;
    let harness_move = crate::runner::harness_move::owns_cut(conn, cut)?;
    let rows = conn
        .prepare(
            "SELECT f.session_ref, f.runner_session, f.native_session, c.step='released'
             FROM runner_move_freeze f
             JOIN runner_move_cut c ON c.cut_id=f.cut_id
             WHERE f.cut_id=?1 AND NOT ((c.step='released' OR ?2) AND EXISTS (
               SELECT 1 FROM harness_runner_cleanup h
               JOIN harness_runner_session s ON s.session_ref=h.session_ref
               WHERE h.session_ref=f.session_ref
                 AND h.lineage=json_extract(s.record,'$.lineage')))",
        )?
        .query_map(rusqlite::params![cut, harness_move], |row| {
            Ok(([row.get(0)?, row.get(1)?, row.get(2)?], row.get(3)?))
        })?
        .collect::<rusqlite::Result<Vec<([String; 3], bool)>>>()?;
    if rows.is_empty() {
        return Ok(());
    }
    install_triggers(conn)?;
    let mut insert = conn.prepare(&format!(
        "INSERT OR IGNORE INTO temp.{NAMES} (name, cut, is_ref, closed) VALUES (?1,?2,?3,?4)"
    ))?;
    for (names, closed) in rows {
        // The reference comes first, so it stays one when another id is the same text.
        for (index, name) in names.iter().enumerate().filter(|(_, n)| !n.is_empty()) {
            insert.execute(rusqlite::params![name, cut, index == 0, closed])?;
        }
    }
    Ok(())
}

/// Lift the fences of move `cut`. A writer that must reach its sessions while they stay frozen
/// calls [`install`] before its transaction commits.
pub(crate) fn remove(conn: &Connection, cut: &str) -> rusqlite::Result<()> {
    if installed(conn)? {
        conn.execute(&format!("DELETE FROM temp.{NAMES} WHERE cut=?1"), [cut])?;
    }
    Ok(())
}

/// Lifts every fence, whatever move it belongs to. A writer that must reach frozen sessions
/// calls this inside its transaction and [`restore`] before that transaction commits, so no
/// other writer ever runs without the fences.
pub(crate) fn lift_all(conn: &Connection) -> rusqlite::Result<()> {
    if installed(conn)? {
        conn.execute(&format!("DELETE FROM temp.{NAMES}"), [])?;
    }
    let old = conn
        .prepare("SELECT name FROM main.sqlite_schema WHERE type='trigger' AND name GLOB ?1")?
        .query_map([format!("{OLD_PREFIX}*")], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for trigger in old {
        conn.execute_batch(&format!("DROP TRIGGER main.{}", quote(&trigger)))?;
    }
    Ok(())
}

/// Run `write` with every move fence lifted, in the caller's transaction.
pub(crate) fn lifted<T>(
    conn: &Connection,
    write: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let fenced: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='runner_move_freeze')",
        [],
        |row| row.get(0),
    )?;
    if fenced {
        lift_all(conn)?;
    }
    let written = write()?;
    if fenced {
        restore(conn)?;
    }
    Ok(written)
}

fn installed(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM temp.sqlite_schema WHERE type='table' AND name=?1)",
        [NAMES],
        |row| row.get(0),
    )
}

/// Create [`NAMES`] and the triggers, once per connection and only when something is frozen.
fn install_triggers(conn: &Connection) -> rusqlite::Result<()> {
    if installed(conn)? {
        return Ok(());
    }
    conn.execute_batch(&format!(
        "CREATE TEMP TABLE {NAMES} (
           name TEXT NOT NULL, cut TEXT NOT NULL, is_ref INTEGER NOT NULL,
           closed INTEGER NOT NULL, PRIMARY KEY (name, cut)) WITHOUT ROWID;
         CREATE INDEX temp.{NAMES}_cut ON {NAMES} (cut);"
    ))?;
    // The producer must still catch up and cover the stream while the head is frozen. And what
    // this computer has to send on its own account doesn't move: bills for requests it made, and
    // events of what happened here. One that couldn't be marked as sent would hold up those of
    // every other session, for good after a move. Restore eligibility is also local:
    // the restore records it even for a session that the backup held frozen. The local
    // deletion queue also records proof for a closed copy before that copy is erased.
    let tables = conn
        .prepare(
            "SELECT m.name FROM main.sqlite_schema m, pragma_table_info(m.name) p
             WHERE m.type='table' AND p.name='session_ref' AND m.name NOT IN
              ('runner_move_freeze','runner_move_receive','harness_runner_stream_discard',
               'harness_runner_fragment_delete',
               'harness_runner_restored_session',
              'harness_runner_agent_stream','harness_runner_agent_stream_id',
              'harness_runner_move_stream','harness_runner_move_stream_id',
              'harness_runner_journal_position','harness_runner_bring_back',
              'harness_runner_fetched',
              'harness_runner_stream_version','harness_event_body',
              'harness_runner_payer_report','harness_runner_payer_awaiting',
              'harness_runner_payer_pending_run')",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (table, key, only_refs) in tables
        .iter()
        .map(|name| (name.as_str(), "session_ref", true))
        .chain(REF_KEYS.iter().map(|(table, key)| (*table, *key, true)))
        .chain(NATIVE_KEYS.iter().map(|(table, key)| (*table, *key, false)))
    {
        let has_key = conn
            .query_row(
                "SELECT 1 FROM pragma_table_info(?1) WHERE name=?2",
                [table, key],
                |_| Ok(()),
            )
            .optional()?;
        if has_key.is_none() {
            continue;
        }
        let table_sql = quote(table);
        let key = quote(key);
        let refs = if only_refs { "is_ref AND " } else { "" };
        for (op, named) in [
            ("INSERT", format!("NEW.{key}")),
            ("UPDATE", format!("OLD.{key}, NEW.{key}")),
            ("DELETE", format!("OLD.{key}")),
        ] {
            let trigger = quote(&format!("{PREFIX}{op}_{table}"));
            let fenced = format!("FROM temp.{NAMES} WHERE {refs}name IN ({named})");
            // `RAISE` takes only a literal, so each code has its own.
            conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER {trigger} BEFORE {op} ON main.{table_sql}
                 WHEN EXISTS (SELECT 1 {fenced})
                 BEGIN SELECT CASE WHEN (SELECT max(closed) {fenced})
                   THEN RAISE(ABORT, '{elsewhere}') ELSE RAISE(ABORT, '{moving}') END; END;",
                elsewhere = cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE,
                moving = super::freeze::CODE,
            ))?;
        }
    }
    Ok(())
}

fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
