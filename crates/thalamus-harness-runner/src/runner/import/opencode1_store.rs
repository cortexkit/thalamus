//! Test stores with OpenCode 1's real tables and made-up chats. The harness module's tests
//! include this file too.
use rusqlite::{params, Connection};
use serde_json::json;
use std::path::Path;

pub const SCHEMA_1_19: &str = include_str!("testdata/opencode1-1.19.6.sql");
/// The harness module's tests need only the newer one.
#[allow(dead_code)]
pub const SCHEMA_1_2: &str = include_str!("testdata/opencode1-1.2.21.sql");

/// A new store with one project, `prj`. It keeps the write-ahead log, as OpenCode's does.
pub fn create(path: &Path, schema: &str) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON")
        .unwrap();
    conn.execute_batch(schema).unwrap();
    project(&conn, "prj");
    conn
}

pub fn project(conn: &Connection, id: &str) {
    conn.execute(
        "INSERT INTO project (id, worktree, time_created, time_updated, sandboxes)
         VALUES (?1, '/work', 1, 1, '[]')",
        [id],
    )
    .unwrap();
}

/// A main chat of project `prj` that was last used at `updated`.
pub fn chat(conn: &Connection, id: &str, title: &str, version: &str, updated: i64) {
    conn.execute(
        "INSERT INTO session (id, project_id, slug, directory, title, version, time_created, time_updated)
         VALUES (?1, 'prj', 'slug', '/work/chat', ?2, ?3, 1, ?4)",
        params![id, title, version, updated],
    )
    .unwrap();
}

pub fn message(conn: &Connection, chat: &str, id: &str, role: &str, at: i64) {
    let data = if role == "user" {
        json!({"role": role, "time": {"created": at}, "agent": "build",
               "model": {"providerID": "fixture", "modelID": "model"}})
    } else {
        json!({"role": role, "time": {"created": at, "completed": at + 1}, "agent": "build",
               "providerID": "fixture", "modelID": "model"})
    };
    conn.execute(
        "INSERT INTO message (id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?3,?4)",
        params![id, chat, at, data.to_string()],
    )
    .unwrap();
}

pub fn part(conn: &Connection, chat: &str, message: &str, id: &str, data: serde_json::Value) {
    conn.execute(
        "INSERT INTO part (id, message_id, session_id, time_created, time_updated, data)
         VALUES (?1,?2,?3,1,1,?4)",
        params![id, message, chat, data.to_string()],
    )
    .unwrap();
}

/// `turns` prompts with an answer each.
pub fn turns(conn: &Connection, chat: &str, turns: usize) {
    let tx = conn.unchecked_transaction().unwrap();
    for turn in 0..turns {
        let at = 100 + 10 * turn as i64;
        for (role, at) in [("user", at), ("assistant", at + 5)] {
            let id = format!(
                "msg_{chat}_{turn:06}_{}",
                if role == "user" { "a" } else { "b" }
            );
            message(&tx, chat, &id, role, at);
            let text = format!("{role} {turn} of {chat}");
            part(
                &tx,
                chat,
                &id,
                &format!("prt_{id}"),
                json!({"type": "text", "text": text}),
            );
        }
    }
    tx.commit().unwrap();
}
