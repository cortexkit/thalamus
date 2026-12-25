//! The chats of a store that only OpenCode 1 has opened. OpenCode 2 keeps its store in the
//! same file, in tables of its own, which it adds when it opens the file for the first time.
use super::{clean_title, nonnegative_integer, opencode2, Session, Subagent};
use rusqlite::{Connection, OptionalExtension};

/// Whether `conn` is such a store. One with OpenCode 2's tables was converted by it.
pub(in crate::runner::import) fn is_store(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(has(conn, "table", "session")? && !has(conn, "table", "session_v2")?)
}

pub(in crate::runner::import) fn has(
    conn: &Connection,
    kind: &str,
    name: &str,
) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type=?1 AND name=?2)",
    )?
    .query_row([kind, name], |row| row.get(0))
}

/// The index that finds a chat's messages, quoted for `INDEXED BY`. OpenCode 1.2 has one on
/// the chat alone, later releases one that also orders by time. A store without any is an
/// error: each count would read the whole table, which can hold tens of gigabytes.
pub(in crate::runner::import) fn message_index(conn: &Connection) -> rusqlite::Result<String> {
    let name: String = conn.query_row(
        "SELECT list.name FROM pragma_index_list('message') AS list
         JOIN pragma_index_info(list.name) AS info
         WHERE info.seqno=0 AND info.name='session_id' AND list.partial=0
         ORDER BY list.name LIMIT 1",
        [],
        |row| row.get(0),
    )?;
    Ok(format!("\"{}\"", name.replace('"', "\"\"")))
}

/// The page is chosen before the messages are counted, and the counts read only the index.
pub fn page_query(message_index: &str) -> String {
    format!(
        "SELECT id, title, directory, time_created, time_updated, version,
            (SELECT COUNT(*) FROM message INDEXED BY {message_index} WHERE session_id = page.id)
         FROM (
            SELECT id, title, directory, time_created, time_updated, version FROM session
            WHERE parent_id IS NULL AND (
                ?1 IS NULL OR time_updated < ?1 OR (time_updated = ?1 AND id > ?2)
            )
            ORDER BY time_updated DESC, id LIMIT ?3
         ) AS page ORDER BY time_updated DESC, id"
    )
}

/// Up to `limit` and one more main chats after the cursor, newest first.
pub(super) fn sessions(
    conn: &Connection,
    time: Option<i64>,
    id: Option<&str>,
    limit: u16,
) -> rusqlite::Result<Vec<Session>> {
    let index = message_index(conn)?;
    let mut rows = conn
        .prepare(&page_query(&index))?
        .query_map((time, id, i64::from(limit) + 1), |row| {
            Ok(Session {
                session: row.get(0)?,
                title: row
                    .get::<_, Option<String>>(1)?
                    .as_deref()
                    .and_then(clean_title)
                    .unwrap_or_default(),
                folder: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                created_at_ms: nonnegative_integer(row, 3)?,
                updated_at_ms: nonnegative_integer(row, 4)?,
                writer_version: row.get(5)?,
                message_count: nonnegative_integer(row, 6)?,
                subagent: Subagent::No,
                supported: true,
                unsupported: None,
                installed: None,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let api = has(conn, "index", "session_message_session_type_seq_idx")?;
    // The extra row only signals another page.
    for row in rows.iter_mut().take(usize::from(limit)) {
        if !row
            .writer_version
            .as_deref()
            .is_some_and(opencode2::stable_open_code_1)
        {
            row.refuse(opencode2::unproven_version());
        }
        // A chat made through OpenCode 1's newer API has no row in `message`. Its messages
        // are in `session_message`, in the form that OpenCode 2 keeps them in, and OpenCode 2
        // takes them over as they are.
        let api = api && row.message_count == 0;
        if api {
            row.message_count = conn
                .prepare_cached(
                    "SELECT COUNT(*) FROM session_message
                     INDEXED BY session_message_session_type_seq_idx
                     WHERE session_id=?1 AND type IN ('user', 'assistant')",
                )?
                .query_row([&row.session], |count| nonnegative_integer(count, 0))?;
        }
        if row.title.is_empty() {
            row.title = if api {
                opencode2::first_user_text(conn, &row.session, None, None)?
            } else {
                first_prompt(conn, &index, &row.session)?
            }
            .as_deref()
            .and_then(clean_title)
            .unwrap_or_default();
        }
    }
    Ok(rows)
}

/// What the person wrote in the first message of theirs: its text parts, without the ones
/// that OpenCode added or left out of the request.
fn first_prompt(conn: &Connection, index: &str, session: &str) -> rusqlite::Result<Option<String>> {
    let mut messages = conn.prepare(&format!(
        "SELECT id FROM message INDEXED BY {index} WHERE session_id=?1 ORDER BY time_created, id"
    ))?;
    let mut messages = messages.query([session])?;
    while let Some(message) = messages.next()? {
        let id: String = message.get(0)?;
        let role: Option<String> = conn
            .prepare_cached(
                "SELECT CASE WHEN json_valid(data) THEN json_extract(data, '$.role') END
                 FROM message WHERE id=?1",
            )?
            .query_row([&id], |row| row.get(0))
            .optional()?
            .flatten();
        if role.as_deref() != Some("user") {
            continue;
        }
        let text = conn
            .prepare_cached(
                "SELECT CASE WHEN json_valid(data) AND json_extract(data, '$.type')='text'
                        AND json_extract(data, '$.synthetic') IS NOT 1
                        AND json_extract(data, '$.ignored') IS NOT 1
                    THEN json_extract(data, '$.text') END
                 FROM part WHERE message_id=?1 ORDER BY id",
            )?
            .query_map([&id], |row| row.get::<_, Option<String>>(0))?
            .filter_map(Result::transpose)
            .collect::<rusqlite::Result<Vec<_>>>()?;
        return Ok((!text.is_empty()).then(|| text.join("\n")));
    }
    Ok(None)
}

#[cfg(test)]
#[path = "list_opencode1_tests.rs"]
mod tests;
