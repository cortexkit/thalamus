//! SQL backstops for writers that don't enter the runner's in-memory gate.

use rusqlite::{Connection, OptionalExtension};
use std::collections::BTreeSet;

const PREFIX: &str = "runner_move_block_";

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

pub(crate) fn restore(conn: &Connection) -> rusqlite::Result<()> {
    let ids = conn
        .prepare("SELECT DISTINCT cut_id FROM runner_move_freeze")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        install(conn, &id)?;
    }
    Ok(())
}

pub(crate) fn install(conn: &Connection, cut: &str) -> rusqlite::Result<()> {
    let cut = checked_cut(cut)?;
    let harness_move = crate::runner::harness_move::owns_cut(conn, cut)?;
    let rows = conn.prepare("SELECT f.session_ref, f.runner_session, f.native_session FROM runner_move_freeze f
         JOIN runner_move_cut c ON c.cut_id=f.cut_id WHERE f.cut_id=?1 AND NOT ((c.step='released' OR ?2) AND EXISTS (
           SELECT 1 FROM harness_runner_cleanup h JOIN harness_runner_session s ON s.session_ref=h.session_ref
           WHERE h.session_ref=f.session_ref AND h.lineage=json_extract(s.record,'$.lineage')))")?
         .query_map(rusqlite::params![cut, harness_move], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(());
    }
    let closed = conn.query_row(
        "SELECT step='released' FROM runner_move_cut WHERE cut_id=?1",
        [cut],
        |row| row.get::<_, bool>(0),
    )?;
    let code = if closed {
        cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE
    } else {
        super::freeze::CODE
    };
    let refs = sql_values(rows.iter().map(|(r, _, _)| r));
    let native = sql_values(
        rows.iter()
            .flat_map(|(r, runner, native)| [r, runner, native]),
    );
    // The producer must still catch up and cover the stream while the head is frozen.
    let tables = conn
        .prepare(
            "SELECT m.name FROM sqlite_schema m, pragma_table_info(m.name) p
         WHERE m.type='table' AND p.name='session_ref' AND m.name NOT IN
         ('runner_move_freeze','runner_move_receive','harness_runner_stream_discard',
           'harness_runner_agent_stream','harness_runner_agent_stream_id',
          'harness_runner_move_stream','harness_runner_move_stream_id',
          'harness_runner_journal_position','harness_runner_bring_back',
          'harness_runner_stream_version')",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (table, key, values) in tables
        .iter()
        .map(|name| (name.as_str(), "session_ref", &refs))
        .chain(REF_KEYS.iter().map(|(table, key)| (*table, *key, &refs)))
        .chain(
            NATIVE_KEYS
                .iter()
                .map(|(table, key)| (*table, *key, &native)),
        )
    {
        if conn
            .query_row(
                "SELECT 1 FROM pragma_table_info(?1) WHERE name=?2",
                [table, key],
                |_| Ok(()),
            )
            .optional()?
            .is_none()
        {
            continue;
        }
        // Literal membership adds no store lookup on another session's step. Use main
        // schema triggers so also a writer using a different connection must obey them.
        let table_sql = quote(table);
        let key = quote(key);
        for (op, predicate) in [
            ("INSERT", format!("NEW.{key} IN ({values})")),
            (
                "UPDATE",
                format!("OLD.{key} IN ({values}) OR NEW.{key} IN ({values})"),
            ),
            ("DELETE", format!("OLD.{key} IN ({values})")),
        ] {
            let trigger = quote(&format!("{PREFIX}{cut}_{op}_{table}"));
            conn.execute_batch(&format!(
                "CREATE TRIGGER IF NOT EXISTS {trigger} BEFORE {op} ON {table_sql}
                 WHEN {predicate} BEGIN SELECT RAISE(ABORT, '{code}'); END;",
            ))?;
        }
    }
    Ok(())
}

/// Drops every move fence's triggers, whatever cut they belong to. A writer that must
/// reach frozen sessions calls this inside its transaction and [`restore`] before that
/// transaction commits, so no other writer ever runs without the fences.
pub(crate) fn lift_all(conn: &Connection) -> rusqlite::Result<()> {
    let triggers = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='trigger' AND name GLOB ?1")?
        .query_map([format!("{PREFIX}*")], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for trigger in triggers {
        conn.execute_batch(&format!("DROP TRIGGER {}", quote(&trigger)))?;
    }
    Ok(())
}

pub(crate) fn remove(conn: &Connection, cut: &str) -> rusqlite::Result<()> {
    let pattern = format!("{PREFIX}{}_*", checked_cut(cut)?);
    let triggers = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='trigger' AND name GLOB ?1")?
        .query_map([pattern], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for trigger in triggers {
        conn.execute_batch(&format!("DROP TRIGGER {}", quote(&trigger)))?;
    }
    Ok(())
}

fn checked_cut(cut: &str) -> rusqlite::Result<&str> {
    cortexkit_role_agent_data::refs::CutId::new(cut)
        .map(|_| cut)
        .map_err(|_| rusqlite::Error::InvalidQuery)
}

fn sql_values<'a>(values: impl Iterator<Item = &'a String>) -> String {
    values
        .filter(|value| !value.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|value| {
            format!(
                "CAST(X'{}' AS TEXT)",
                crate::agent_streams::door::hex(value.as_bytes())
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
